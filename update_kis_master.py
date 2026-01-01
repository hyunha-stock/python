"""
KIS KOSPI/KOSDAQ .mst 마스터를 PostgreSQL에 저장/갱신 + 운영용 Slack 알림/가드/중복실행방지(advisory lock)

정책
- 파일에서 빠지면 즉시 MISSING
- MISSING이 20 "정상 수집일(ok run)" 연속 또는 30 캘린더일 이상이면 DELIST_CANDIDATE
- 2차 데이터(상폐 확정 리스트)가 있으면 DELISTED 확정
- 가드: stage row count가 비정상적으로 작으면 missing/delist 업데이트 스킵(업서트만 수행)

실행
  python update_kis_master.py

필수 환경변수
  DATABASE_URL=postgresql://user:pass@host:5432/dbname

옵션 환경변수
  BASE_DIR=/workdir                  (기본: 현재 디렉토리)
  AS_OF_DATE=YYYY-MM-DD              (기본: 오늘)

  # Slack
  SLACK_WEBHOOK_URL=https://hooks.slack.com/services/...
  SLACK_SILENT_SUCCESS=false         (기본 false)  # true면 성공 메시지 생략(경고/실패만)

  # 중복 실행 방지
  PG_ADVISORY_LOCK_KEY=987654321     (기본 987654321)

  # 다운로드/SSL
  DOWNLOAD_TIMEOUT_SEC=30            (기본 30)
  DOWNLOAD_RETRY=3                   (기본 3)
  INSECURE_SSL=false                 (기본 false)  # true면 SSL 검증 끔(권장X)

  # Guard (비정상 stage rows 스킵)
  STAGE_MIN_RATIO=0.70               (기본 0.70)  # stage_rows < expected*ratio면 ok=false
  MIN_STAGE_ROWS_KOSPI=500           (기본 500)
  MIN_STAGE_ROWS_KOSDAQ=500          (기본 500)

  # 후보 전환 규칙
  DELIST_AFTER_OK_RUNS=20            (기본 20)    # ok run 기준 누락 기간
  DELIST_AFTER_CALENDAR_DAYS=30      (기본 30)

  # 2차 확정 (선택)
  DELISTED_SYMBOLS_CSV=/path/to/delisted.csv  # 파일 또는 URL(http/https)
    - CSV에 'symbol' 컬럼이 있으면 사용, 없으면 첫 컬럼을 symbol로 간주
    - 숫자 6자리로 정규화

  # DELISTED가 다시 mst에 나타났을 때 ACTIVE로 되살릴지
  REVIVE_DELISTED=false              (기본 false)

의존성
  pip install pandas psycopg2-binary python-dotenv
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import ssl
import tempfile
import traceback
import urllib.request
import zipfile
from dataclasses import dataclass
from datetime import date, datetime
from typing import Optional, Set, Tuple

import pandas as pd
import psycopg2
from dotenv import load_dotenv

load_dotenv()


# -----------------------------
# CA bundle fix (k3s/container stability)
# - If SSL_CERT_FILE is not set, prefer certifi bundle when available.
# - This prevents CERTIFICATE_VERIFY_FAILED in environments with odd CA stores.
# -----------------------------
def ensure_ssl_ca_bundle() -> None:
    # If user explicitly set SSL_CERT_FILE, respect it.
    if os.getenv("SSL_CERT_FILE"):
        return

    try:
        import certifi  # type: ignore
        cafile = certifi.where()
        if cafile and os.path.exists(cafile):
            os.environ["SSL_CERT_FILE"] = cafile
            # (optional) some libs also look at REQUESTS_CA_BUNDLE / CURL_CA_BUNDLE
            os.environ.setdefault("REQUESTS_CA_BUNDLE", cafile)
            os.environ.setdefault("CURL_CA_BUNDLE", cafile)
            print(f"[SSL] using certifi CA bundle: {cafile}")
    except Exception:
        # If certifi is unavailable, fall back to system CA.
        # (On Debian with ca-certificates installed, this is usually fine.)
        print("[SSL] certifi not available; using system CA bundle")

ensure_ssl_ca_bundle()


# -----------------------------
# KIS 다운로드 URL
# -----------------------------
KOSPI_ZIP_URL = "https://new.real.download.dws.co.kr/common/master/kospi_code.mst.zip"
KOSDAQ_ZIP_URL = "https://new.real.download.dws.co.kr/common/master/kosdaq_code.mst.zip"

TAIL_LEN = 228

FIELD_SPECS = [
    2, 1, 4, 4, 4,
    1, 1, 1, 1, 1,
    1, 1, 1, 1, 1,
    1, 1, 1, 1, 1,
    1, 1, 1, 1, 1,
    1, 1, 1, 1, 1,
    1, 9, 5, 5, 1,
    1, 1, 2, 1, 1,
    1, 2, 2, 2, 3,
    1, 3, 12, 12, 8,
    15, 21, 2, 7, 1,
    1, 1, 1, 1, 9,
    9, 9, 5, 9, 8,
    9, 3, 1, 1, 1
]

PART2_COLUMNS = [
    '그룹코드', '시가총액규모', '지수업종대분류', '지수업종중분류', '지수업종소분류',
    '제조업', '저유동성', '지배구조지수종목', 'KOSPI200섹터업종', 'KOSPI100',
    'KOSPI50', 'KRX', 'ETP', 'ELW발행', 'KRX100',
    'KRX자동차', 'KRX반도체', 'KRX바이오', 'KRX은행', 'SPAC',
    'KRX에너지화학', 'KRX철강', '단기과열', 'KRX미디어통신', 'KRX건설',
    'Non1', 'KRX증권', 'KRX선박', 'KRX섹터_보험', 'KRX섹터_운송',
    'SRI', '기준가', '매매수량단위', '시간외수량단위', '거래정지',
    '정리매매', '관리종목', '시장경고', '경고예고', '불성실공시',
    '우회상장', '락구분', '액면변경', '증자구분', '증거금비율',
    '신용가능', '신용기간', '전일거래량', '액면가', '상장일자',
    '상장주수', '자본금', '결산월', '공모가', '우선주',
    '공매도과열', '이상급등', 'KRX300', 'KOSPI', '매출액',
    '영업이익', '경상이익', '당기순이익', 'ROE', '기준년월',
    '시가총액', '그룹사코드', '회사신용한도초과', '담보대출가능', '대주가능'
]

PART1_COLUMNS = ['단축코드', '표준코드', '한글명']

KEEP = {
    "단축코드": "symbol",
    "표준코드": "std_code",
    "한글명": "name_ko",
    "지수업종대분류": "sector_l",
    "지수업종중분류": "sector_m",
    "지수업종소분류": "sector_s",
    "시가총액": "market_cap",
    "상장주수": "listed_shares",
    "기준가": "price_base",
    "거래정지": "is_trading_halt",
    "정리매매": "is_liquidation",
    "관리종목": "is_managed",
    "시장경고": "is_warning",
    "경고예고": "is_watch",
    "단기과열": "is_overheat",
}

YN_COLS = [
    "is_trading_halt", "is_liquidation", "is_managed",
    "is_warning", "is_watch", "is_overheat"
]


@dataclass(frozen=True)
class MarketConfig:
    market: str
    zip_url: str
    mst_name: str


MARKETS = [
    MarketConfig("KOSPI", KOSPI_ZIP_URL, "kospi_code.mst"),
    MarketConfig("KOSDAQ", KOSDAQ_ZIP_URL, "kosdaq_code.mst"),
]


# -----------------------------
# Env helpers
# -----------------------------
def env_str(name: str, default: Optional[str] = None) -> Optional[str]:
    v = os.getenv(name)
    return default if v is None or v == "" else v


def env_int(name: str, default: int) -> int:
    v = os.getenv(name)
    return default if not v else int(v)


def env_float(name: str, default: float) -> float:
    v = os.getenv(name)
    return default if not v else float(v)


def env_bool(name: str, default: bool) -> bool:
    v = os.getenv(name)
    if not v:
        return default
    return v.strip().lower() in ("1", "true", "t", "yes", "y", "on")


# -----------------------------
# Slack
# -----------------------------
def post_slack(text: str) -> None:
    url = env_str("SLACK_WEBHOOK_URL")
    if not url:
        return
    payload = {"text": text}
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            resp.read()
    except Exception:
        # Slack 실패로 배치가 깨지면 안 됨
        pass


def slack_ok_enabled() -> bool:
    return not env_bool("SLACK_SILENT_SUCCESS", False)


# -----------------------------
# Utils
# -----------------------------
def yn_to_bool(v) -> bool:
    return str(v).strip().upper() == "Y"


def make_row_hash(row: dict) -> str:
    keys = [
        "std_code", "name_ko", "sector_l", "sector_m", "sector_s",
        "market_cap", "listed_shares", "price_base",
        "is_trading_halt", "is_liquidation", "is_managed",
        "is_warning", "is_watch", "is_overheat"
    ]
    s = "|".join("" if row.get(k) is None else str(row.get(k)) for k in keys)
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def parse_as_of_date() -> date:
    s = env_str("AS_OF_DATE")
    if not s:
        return date.today()
    return datetime.strptime(s, "%Y-%m-%d").date()


def safe_mkdir(p: str) -> None:
    os.makedirs(p, exist_ok=True)


# -----------------------------
# Download / Extract (retry + atomic + optional insecure ssl)
# -----------------------------
def _ssl_context():
    if env_bool("INSECURE_SSL", False):
        return ssl._create_unverified_context()
    return None  # default verify


def download_file_atomic(url: str, dst_path: str, timeout: int, retry: int) -> None:
    headers = {"User-Agent": "kis-master-updater/1.0"}
    last_err = None
    for i in range(1, retry + 1):
        try:
            req = urllib.request.Request(url, headers=headers)
            ctx = _ssl_context()
            with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
                data = resp.read()
            # atomic write
            tmp_dir = os.path.dirname(dst_path) or "."
            with tempfile.NamedTemporaryFile(dir=tmp_dir, delete=False) as tf:
                tf.write(data)
                tmp_name = tf.name
            os.replace(tmp_name, dst_path)
            return
        except Exception as e:
            last_err = e
            print(f"[DL][RETRY {i}/{retry}] failed: {e}")
    raise RuntimeError(f"download failed after {retry} retries: {url}") from last_err


def download_and_extract_zip(url: str, base_dir: str, out_zip_name: str) -> None:
    timeout = env_int("DOWNLOAD_TIMEOUT_SEC", 30)
    retry = env_int("DOWNLOAD_RETRY", 3)
    zip_path = os.path.join(base_dir, out_zip_name)

    print(f"[DL] {url}")
    download_file_atomic(url, zip_path, timeout=timeout, retry=retry)

    # zip validate + extract
    print(f"[UNZIP] {zip_path}")
    with zipfile.ZipFile(zip_path) as zf:
        bad = zf.testzip()
        if bad:
            raise RuntimeError(f"corrupted zip member: {bad}")
        zf.extractall(base_dir)

    os.remove(zip_path)


# -----------------------------
# mst parsing
# -----------------------------
def parse_mst_to_dataframe(base_dir: str, mst_filename: str, tail_len: int = TAIL_LEN) -> pd.DataFrame:
    mst_path = os.path.join(base_dir, mst_filename)
    if not os.path.exists(mst_path):
        raise FileNotFoundError(f"mst not found: {mst_path}")

    tmp1 = os.path.join(base_dir, f"{mst_filename}.part1.tmp.csv")
    tmp2 = os.path.join(base_dir, f"{mst_filename}.part2.tmp.fwf")

    with open(tmp1, "w", encoding="utf-8", newline="") as wf1, open(tmp2, "w", encoding="utf-8", newline="") as wf2:
        with open(mst_path, "r", encoding="cp949", errors="replace") as f:
            for row in f:
                row = row.rstrip("\r\n")
                if len(row) < tail_len:
                    continue

                part1 = row[0:len(row) - tail_len]
                rf1_1 = part1[0:9].rstrip()
                rf1_2 = part1[9:21].rstrip()
                rf1_3 = part1[21:].strip()
                wf1.write(f"{rf1_1},{rf1_2},{rf1_3}\n")

                part2 = row[-tail_len:]
                wf2.write(part2 + "\n")

    df1 = pd.read_csv(tmp1, header=None, names=PART1_COLUMNS, encoding="utf-8")
    df2 = pd.read_fwf(tmp2, widths=FIELD_SPECS, names=PART2_COLUMNS)
    df = pd.merge(df1, df2, how="outer", left_index=True, right_index=True)

    os.remove(tmp1)
    os.remove(tmp2)
    return df


def prepare_min_df(df: pd.DataFrame, market: str, as_of: date) -> pd.DataFrame:
    need_src_cols = list(KEEP.keys())
    missing = [c for c in need_src_cols if c not in df.columns]
    if missing:
        raise ValueError(f"df is missing columns: {missing}")

    df2 = df[need_src_cols].rename(columns=KEEP).copy()
    df2["market"] = market
    df2["as_of_date"] = as_of

    for c in YN_COLS:
        df2[c] = df2[c].apply(yn_to_bool)

    for c in ["market_cap", "listed_shares", "price_base"]:
        df2[c] = pd.to_numeric(df2[c], errors="coerce").fillna(0).astype("int64")

    df2["row_hash"] = df2.apply(lambda r: make_row_hash(r.to_dict()), axis=1)
    df2["symbol"] = df2["symbol"].astype(str).str.strip()
    df2["name_ko"] = df2["name_ko"].astype(str).str.strip()

    return df2


# -----------------------------
# DB schema
# -----------------------------
DDL_MAIN = """
CREATE TABLE IF NOT EXISTS stock_master (
  market        TEXT NOT NULL,
  symbol        TEXT NOT NULL,
  std_code      TEXT,
  name_ko       TEXT,

  sector_l      TEXT,
  sector_m      TEXT,
  sector_s      TEXT,

  market_cap    BIGINT,
  listed_shares BIGINT,
  price_base    BIGINT,

  is_trading_halt BOOLEAN DEFAULT FALSE,
  is_liquidation  BOOLEAN DEFAULT FALSE,
  is_managed      BOOLEAN DEFAULT FALSE,
  is_warning      BOOLEAN DEFAULT FALSE,
  is_watch        BOOLEAN DEFAULT FALSE,
  is_overheat     BOOLEAN DEFAULT FALSE,

  status        TEXT NOT NULL DEFAULT 'ACTIVE',  -- ACTIVE / MISSING / DELIST_CANDIDATE / DELISTED
  missing_since DATE,
  candidate_since DATE,
  delisted_at   DATE,

  as_of_date    DATE NOT NULL,
  row_hash      TEXT NOT NULL,
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),

  PRIMARY KEY (market, symbol)
);

CREATE INDEX IF NOT EXISTS idx_stock_master_sector
  ON stock_master (market, sector_l, sector_m, sector_s);

CREATE INDEX IF NOT EXISTS idx_stock_master_status
  ON stock_master (market, status);

CREATE INDEX IF NOT EXISTS idx_stock_master_symbol
  ON stock_master (symbol);
"""

DDL_RUNS = """
CREATE TABLE IF NOT EXISTS stock_master_runs (
  market TEXT NOT NULL,
  as_of_date DATE NOT NULL,
  stage_rows BIGINT NOT NULL,
  expected_rows BIGINT NOT NULL,
  ok BOOLEAN NOT NULL,
  guard_reason TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (market, as_of_date)
);

CREATE INDEX IF NOT EXISTS idx_stock_master_runs_ok
  ON stock_master_runs (market, ok, as_of_date);
"""

DDL_STAGE = """
CREATE TEMP TABLE IF NOT EXISTS stock_master_stage (
  market TEXT,
  symbol TEXT,
  std_code TEXT,
  name_ko TEXT,

  sector_l TEXT,
  sector_m TEXT,
  sector_s TEXT,

  market_cap BIGINT,
  listed_shares BIGINT,
  price_base BIGINT,

  is_trading_halt BOOLEAN,
  is_liquidation BOOLEAN,
  is_managed BOOLEAN,
  is_warning BOOLEAN,
  is_watch BOOLEAN,
  is_overheat BOOLEAN,

  as_of_date DATE,
  row_hash TEXT
);
"""

DDL_CONFIRM = """
CREATE TEMP TABLE IF NOT EXISTS delisted_confirm (
  market TEXT,
  symbol TEXT
);
"""

TRUNC_STAGE = "TRUNCATE stock_master_stage;"
TRUNC_CONFIRM = "TRUNCATE delisted_confirm;"


UPSERT_RUN_SQL = """
INSERT INTO stock_master_runs (market, as_of_date, stage_rows, expected_rows, ok, guard_reason)
VALUES (%(market)s, %(as_of)s, %(stage_rows)s, %(expected_rows)s, %(ok)s, %(reason)s)
ON CONFLICT (market, as_of_date) DO UPDATE
SET stage_rows = EXCLUDED.stage_rows,
    expected_rows = EXCLUDED.expected_rows,
    ok = EXCLUDED.ok,
    guard_reason = EXCLUDED.guard_reason,
    created_at = now();
"""

# named param: %(revive)s 를 여러 번 재사용 가능
UPSERT_SQL = """
INSERT INTO stock_master (
  market, symbol, std_code, name_ko,
  sector_l, sector_m, sector_s,
  market_cap, listed_shares, price_base,
  is_trading_halt, is_liquidation, is_managed, is_warning, is_watch, is_overheat,
  status, missing_since, candidate_since, delisted_at,
  as_of_date, row_hash, updated_at
)
SELECT
  market, symbol, std_code, name_ko,
  sector_l, sector_m, sector_s,
  market_cap, listed_shares, price_base,
  is_trading_halt, is_liquidation, is_managed, is_warning, is_watch, is_overheat,
  'ACTIVE'::text, NULL::date, NULL::date, NULL::date,
  as_of_date, row_hash, now()
FROM stock_master_stage
ON CONFLICT (market, symbol) DO UPDATE
SET
  std_code = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.std_code
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN EXCLUDED.std_code ELSE stock_master.std_code END,

  name_ko = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.name_ko
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN EXCLUDED.name_ko ELSE stock_master.name_ko END,

  sector_l = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.sector_l
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN EXCLUDED.sector_l ELSE stock_master.sector_l END,

  sector_m = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.sector_m
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN EXCLUDED.sector_m ELSE stock_master.sector_m END,

  sector_s = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.sector_s
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN EXCLUDED.sector_s ELSE stock_master.sector_s END,

  market_cap = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.market_cap
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN EXCLUDED.market_cap ELSE stock_master.market_cap END,

  listed_shares = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.listed_shares
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN EXCLUDED.listed_shares ELSE stock_master.listed_shares END,

  price_base = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.price_base
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN EXCLUDED.price_base ELSE stock_master.price_base END,

  is_trading_halt = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.is_trading_halt
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN EXCLUDED.is_trading_halt ELSE stock_master.is_trading_halt END,

  is_liquidation = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.is_liquidation
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN EXCLUDED.is_liquidation ELSE stock_master.is_liquidation END,

  is_managed = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.is_managed
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN EXCLUDED.is_managed ELSE stock_master.is_managed END,

  is_warning = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.is_warning
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN EXCLUDED.is_warning ELSE stock_master.is_warning END,

  is_watch = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.is_watch
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN EXCLUDED.is_watch ELSE stock_master.is_watch END,

  is_overheat = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.is_overheat
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN EXCLUDED.is_overheat ELSE stock_master.is_overheat END,

  status = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.status
    ELSE 'ACTIVE' END,

  missing_since = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.missing_since
    ELSE NULL END,

  candidate_since = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.candidate_since
    ELSE NULL END,

  delisted_at = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.delisted_at
    ELSE NULL END,

  as_of_date = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.as_of_date
    ELSE EXCLUDED.as_of_date END,

  row_hash = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.row_hash
    ELSE EXCLUDED.row_hash END,

  updated_at = CASE
    WHEN (stock_master.status='DELISTED' AND %(revive)s = FALSE) THEN stock_master.updated_at
    WHEN stock_master.row_hash <> EXCLUDED.row_hash THEN now() ELSE stock_master.updated_at END
;
"""

MARK_MISSING_SQL = """
UPDATE stock_master m
SET
  status = 'MISSING',
  missing_since = COALESCE(missing_since, %(as_of)s::date),
  as_of_date = %(as_of)s::date,
  updated_at = now()
WHERE
  m.market = %(market)s
  AND m.status <> 'DELISTED'
  AND NOT EXISTS (
    SELECT 1 FROM stock_master_stage s
    WHERE s.market = m.market AND s.symbol = m.symbol
  );
"""

MARK_CANDIDATE_SQL = """
UPDATE stock_master m
SET
  status = 'DELIST_CANDIDATE',
  candidate_since = COALESCE(m.candidate_since, %(as_of)s::date),
  as_of_date = %(as_of)s::date,
  updated_at = now()
WHERE
  m.market = %(market)s
  AND m.status = 'MISSING'
  AND m.missing_since IS NOT NULL
  AND (
    (%(as_of)s::date - m.missing_since) >= %(cal_days)s
    OR (
      SELECT COUNT(*)
      FROM stock_master_runs r
      WHERE r.market = m.market
        AND r.ok = TRUE
        AND r.as_of_date >= m.missing_since
        AND r.as_of_date <= %(as_of)s::date
    ) >= %(ok_runs)s
  );
"""

CONFIRM_DELISTED_JOIN_SQL = """
UPDATE stock_master m
SET
  status = 'DELISTED',
  delisted_at = COALESCE(m.delisted_at, %(as_of)s::date),
  updated_at = now()
FROM delisted_confirm d
WHERE
  d.market = m.market
  AND d.symbol = m.symbol
  AND m.market = %(market)s
  AND m.status <> 'DELISTED';
"""


# -----------------------------
# Advisory lock
# -----------------------------
def try_advisory_lock(cur) -> bool:
    key = env_int("PG_ADVISORY_LOCK_KEY", 987654321)
    cur.execute("SELECT pg_try_advisory_lock(%s);", (key,))
    return bool(cur.fetchone()[0])


# -----------------------------
# Secondary delisted list (optional)
# -----------------------------
def load_delisted_symbols_csv() -> Set[str]:
    src = env_str("DELISTED_SYMBOLS_CSV")
    if not src:
        return set()

    def _read_bytes(path_or_url: str) -> bytes:
        if path_or_url.startswith("http://") or path_or_url.startswith("https://"):
            ctx = _ssl_context()
            with urllib.request.urlopen(path_or_url, timeout=30, context=ctx) as resp:
                return resp.read()
        with open(path_or_url, "rb") as f:
            return f.read()

    raw = _read_bytes(src)
    text = ""
    for enc in ("utf-8-sig", "utf-8", "cp949"):
        try:
            text = raw.decode(enc)
            break
        except Exception:
            continue
    if not text:
        raise RuntimeError("Failed to decode DELISTED_SYMBOLS_CSV")

    df = pd.read_csv(io.StringIO(text))
    if df.empty:
        return set()

    cols_lower = [c.strip().lower() for c in df.columns]
    if "symbol" in cols_lower:
        c = df.columns[cols_lower.index("symbol")]
        symbols = df[c].astype(str).str.strip()
    else:
        c = df.columns[0]
        symbols = df[c].astype(str).str.strip()

    symbols = symbols.str.replace(r"\D", "", regex=True).str.zfill(6)
    return set(s for s in symbols.tolist() if s and s != "000000")


# -----------------------------
# COPY helpers
# -----------------------------
def copy_df_to_stage(cur, df_min: pd.DataFrame) -> None:
    cols = [
        "market", "symbol", "std_code", "name_ko",
        "sector_l", "sector_m", "sector_s",
        "market_cap", "listed_shares", "price_base",
        "is_trading_halt", "is_liquidation", "is_managed",
        "is_warning", "is_watch", "is_overheat",
        "as_of_date", "row_hash"
    ]
    df_use = df_min[cols].copy()

    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerows(df_use.itertuples(index=False, name=None))
    buf.seek(0)

    sql = "COPY stock_master_stage (" + ",".join(cols) + ") FROM STDIN WITH CSV"
    cur.copy_expert(sql, buf)


def copy_confirm_symbols(cur, market: str, symbols: Set[str]) -> None:
    if not symbols:
        return
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    for s in symbols:
        writer.writerow([market, s])
    buf.seek(0)
    cur.copy_expert("COPY delisted_confirm (market, symbol) FROM STDIN WITH CSV", buf)


# -----------------------------
# Guard helpers
# -----------------------------
def get_expected_rows(cur, market: str) -> int:
    cur.execute("SELECT COUNT(*) FROM stock_master WHERE market=%s AND status <> 'DELISTED';", (market,))
    return int(cur.fetchone()[0])


def get_stage_rows(cur, market: str) -> int:
    cur.execute("SELECT COUNT(*) FROM stock_master_stage WHERE market=%s;", (market,))
    return int(cur.fetchone()[0])


def compute_ok_guard(market: str, stage_rows: int, expected_rows: int) -> Tuple[bool, str]:
    ratio = env_float("STAGE_MIN_RATIO", 0.70)
    min_rows = env_int(f"MIN_STAGE_ROWS_{market}", 500)

    if stage_rows < min_rows:
        return False, f"stage_rows({stage_rows}) < min_rows({min_rows})"

    if expected_rows > 0:
        threshold = int(expected_rows * ratio)
        if stage_rows < threshold:
            return False, f"stage_rows({stage_rows}) < expected*ratio({threshold}={expected_rows}*{ratio})"

    return True, "ok"


# -----------------------------
# Market update
# -----------------------------
def run_market_update(
    conn,
    df_min: pd.DataFrame,
    market: str,
    as_of: date,
    delisted_symbols_secondary: Set[str],
) -> dict:
    revive_delisted = env_bool("REVIVE_DELISTED", False)
    delist_after_ok_runs = env_int("DELIST_AFTER_OK_RUNS", 20)
    delist_after_calendar_days = env_int("DELIST_AFTER_CALENDAR_DAYS", 30)

    result = {
        "market": market,
        "stage_rows": 0,
        "expected_rows": 0,
        "ok": False,
        "guard_reason": "",
        "missing_marked": 0,
        "candidate_marked": 0,
        "confirmed_delisted": 0,
    }

    with conn.cursor() as cur:
        cur.execute(DDL_STAGE)
        cur.execute(TRUNC_STAGE)

        copy_df_to_stage(cur, df_min)

        expected = get_expected_rows(cur, market)
        stage_rows = get_stage_rows(cur, market)
        ok, reason = compute_ok_guard(market, stage_rows, expected)

        result["stage_rows"] = stage_rows
        result["expected_rows"] = expected
        result["ok"] = ok
        result["guard_reason"] = reason

        cur.execute(
            UPSERT_RUN_SQL,
            {"market": market, "as_of": as_of, "stage_rows": stage_rows, "expected_rows": expected, "ok": ok, "reason": reason},
        )

        # ✅ upsert는 항상 수행(일부 데이터라도 들어온 경우 ACTIVE 복귀 등 반영)
        cur.execute(UPSERT_SQL, {"revive": revive_delisted})

        if not ok:
            # missing/delist 업데이트는 스킵
            return result

        # 1) missing 마킹
        cur.execute(MARK_MISSING_SQL, {"market": market, "as_of": as_of})
        result["missing_marked"] = cur.rowcount

        # 2) candidate 마킹
        cur.execute(
            MARK_CANDIDATE_SQL,
            {"market": market, "as_of": as_of, "cal_days": delist_after_calendar_days, "ok_runs": delist_after_ok_runs},
        )
        result["candidate_marked"] = cur.rowcount

        # 3) secondary confirm
        if delisted_symbols_secondary:
            cur.execute(DDL_CONFIRM)
            cur.execute(TRUNC_CONFIRM)
            copy_confirm_symbols(cur, market, delisted_symbols_secondary)
            cur.execute(CONFIRM_DELISTED_JOIN_SQL, {"market": market, "as_of": as_of})
            result["confirmed_delisted"] = cur.rowcount

    return result


# -----------------------------
# Main
# -----------------------------
def main() -> None:
    db_url = env_str("DATABASE_URL")
    if not db_url:
        raise RuntimeError("DATABASE_URL env var is required")

    base_dir = env_str("BASE_DIR") or os.getcwd()
    safe_mkdir(base_dir)

    as_of = parse_as_of_date()

    secondary_delisted = load_delisted_symbols_csv()
    if secondary_delisted:
        print(f"[SECONDARY] delisted symbols loaded: {len(secondary_delisted):,}")
    else:
        print("[SECONDARY] delisted symbols not provided")

    if slack_ok_enabled():
        post_slack(f"▶️ [KIS MASTER] start as_of={as_of}")

    # download first (빠르게 실패 감지)
    for m in MARKETS:
        zip_name = f"{m.market.lower()}_code.zip"
        download_and_extract_zip(m.zip_url, base_dir, zip_name)

    totals = {
        "missing_marked": 0,
        "candidate_marked": 0,
        "confirmed_delisted": 0,
        "guard_fail_markets": [],
    }

    with psycopg2.connect(db_url) as conn:
        conn.autocommit = False

        with conn.cursor() as cur:
            # single runner
            if not try_advisory_lock(cur):
                msg = f"⚠️ [KIS MASTER] already running. skip. as_of={as_of}"
                print(msg)
                post_slack(msg)
                return

            # schema
            cur.execute(DDL_MAIN)
            cur.execute(DDL_RUNS)

        conn.commit()

        try:
            results = []

            for m in MARKETS:
                print(f"[PARSE] {m.market}")
                df_raw = parse_mst_to_dataframe(base_dir, m.mst_name, tail_len=TAIL_LEN)
                df_min = prepare_min_df(df_raw, market=m.market, as_of=as_of)
                print(f"[ROWS] {m.market} = {len(df_min):,}")

                r = run_market_update(conn, df_min, m.market, as_of, secondary_delisted)
                results.append(r)

                if not r["ok"]:
                    warn = (
                        f"⚠️ [KIS MASTER][{m.market}] GUARD FAIL ok=false "
                        f"stage_rows={r['stage_rows']} expected={r['expected_rows']} reason={r['guard_reason']} "
                        f"-> skip missing/delist (upsert only)"
                    )
                    print(warn)
                    post_slack(warn)
                    totals["guard_fail_markets"].append(m.market)

                totals["missing_marked"] += r["missing_marked"]
                totals["candidate_marked"] += r["candidate_marked"]
                totals["confirmed_delisted"] += r["confirmed_delisted"]

            conn.commit()

            if slack_ok_enabled():
                lines = [
                    f"✅ [KIS MASTER] done as_of={as_of}",
                    f"- missing_marked: {totals['missing_marked']:,}",
                    f"- candidate_marked: {totals['candidate_marked']:,}",
                    f"- confirmed_delisted: {totals['confirmed_delisted']:,}",
                ]
                if totals["guard_fail_markets"]:
                    lines.append(f"- guard_fail_markets: {', '.join(totals['guard_fail_markets'])}")
                post_slack("\n".join(lines))

            print("[DONE] commit complete")

        except Exception:
            conn.rollback()
            tb = traceback.format_exc()
            tb = tb[-3000:]  # Slack 너무 길면 잘라냄
            msg = f"❌ [KIS MASTER] failed as_of={as_of}\n```{tb}```"
            print(msg)
            post_slack(msg)
            raise


if __name__ == "__main__":
    main()
