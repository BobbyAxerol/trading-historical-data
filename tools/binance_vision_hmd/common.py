"""Shared S3 listing, resumable SQLite checkpoint, retryable downloader, and Parquet helpers."""

from __future__ import annotations

import io
import math
import random
import sqlite3
import time
import urllib.parse
import xml.etree.ElementTree as ET
import zipfile
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

from tools.deribit_options_live.common import PHYSICAL_STORAGE, atomic_write_json, atomic_write_parquet
from tools.macro_onchain_live.common import DISK_FREE_FLOOR_BYTES, check_disk_floor

BV_ROOT = PHYSICAL_STORAGE / "crypto/binance_vision"
STATE_ROOT = Path("/mnt/primus_market_data_01/primus/historical-market-data/state/binance_vision/v1")
CHECKPOINT_PATH = STATE_ROOT / "checkpoint.sqlite"
S3_LIST_URL = "https://s3-ap-northeast-1.amazonaws.com/data.binance.vision"
CDN_BASE_URL = "https://data.binance.vision"
S3_NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}

CORE9_UM = (
    "BTCUSDT",
    "ETHUSDT",
    "SOLUSDT",
    "BNBUSDT",
    "DOGEUSDT",
    "XRPUSDT",
    "ADAUSDT",
    "AVAXUSDT",
    "LINKUSDT",
)
CORE_CM_PERPS = (
    "BTCUSD_PERP",
    "ETHUSD_PERP",
    "SOLUSD_PERP",
    "BNBUSD_PERP",
    "XRPUSD_PERP",
    "DOGEUSD_PERP",
    "ADAUSD_PERP",
    "LINKUSD_PERP",
)

TRANSIENT_STATUS = frozenset({429, 500, 502, 503, 504})


def _make_session() -> requests.Session:
    s = requests.Session()
    s.headers["User-Agent"] = "primus-hmd-binance-vision/1.0"
    return s


def list_s3_keys(prefix: str, *, suffix: str = ".zip", session: requests.Session | None = None) -> list[tuple[str, int]]:
    """Return sorted list of (s3_key, size_bytes) under prefix."""
    sess = session or _make_session()
    results: list[tuple[str, int]] = []
    marker: str | None = None
    while True:
        params: dict[str, str] = {"prefix": prefix, "max-keys": "1000"}
        if marker:
            params["marker"] = marker
        raw = None
        for attempt in range(1, 6):
            try:
                r = sess.get(S3_LIST_URL, params=params, timeout=(10.0, 30.0))
                if r.status_code in TRANSIENT_STATUS:
                    time.sleep(min(15.0, 0.5 * (2**attempt)))
                    continue
                r.raise_for_status()
                raw = r.content
                break
            except requests.RequestException:
                if attempt == 5:
                    raise
                time.sleep(min(15.0, 0.5 * (2**attempt)))
        assert raw is not None
        root = ET.fromstring(raw)
        contents = root.findall("s3:Contents", S3_NS)
        for el in contents:
            key_el = el.find("s3:Key", S3_NS)
            sz_el = el.find("s3:Size", S3_NS)
            if key_el is None or sz_el is None or not key_el.text:
                continue
            key = key_el.text
            if not suffix or key.endswith(suffix):
                results.append((key, int(sz_el.text or 0)))
        trunc = root.find("s3:IsTruncated", S3_NS)
        if trunc is None or trunc.text != "true" or not contents:
            break
        last_key = contents[-1].find("s3:Key", S3_NS)
        if last_key is None or not last_key.text:
            break
        marker = last_key.text
    results.sort(key=lambda x: x[0])
    return results


def list_s3_common_prefixes(prefix: str, *, session: requests.Session | None = None) -> list[str]:
    """Return sorted list of child directory prefixes (delimiter='/')."""
    sess = session or _make_session()
    out: list[str] = []
    marker: str | None = None
    while True:
        params: dict[str, str] = {"prefix": prefix, "delimiter": "/", "max-keys": "1000"}
        if marker:
            params["marker"] = marker
        raw = None
        for attempt in range(1, 6):
            try:
                r = sess.get(S3_LIST_URL, params=params, timeout=(10.0, 30.0))
                if r.status_code in TRANSIENT_STATUS:
                    time.sleep(min(15.0, 0.5 * (2**attempt)))
                    continue
                r.raise_for_status()
                raw = r.content
                break
            except requests.RequestException:
                if attempt == 5:
                    raise
                time.sleep(min(15.0, 0.5 * (2**attempt)))
        assert raw is not None
        root = ET.fromstring(raw)
        for cp in root.findall("s3:CommonPrefixes", S3_NS):
            p_el = cp.find("s3:Prefix", S3_NS)
            if p_el is not None and p_el.text:
                out.append(p_el.text)
        trunc = root.find("s3:IsTruncated", S3_NS)
        if trunc is None or trunc.text != "true":
            break
        nxt = root.find("s3:NextMarker", S3_NS)
        if nxt is None or not nxt.text:
            if not out:
                break
            marker = out[-1]
        else:
            marker = nxt.text
    return sorted(set(out))


def download_zip_bytes(s3_key: str, *, session: requests.Session | None = None, max_retries: int = 5) -> bytes | None:
    """Download a single zip archive from data.binance.vision CDN; returns None on 404."""
    check_disk_floor()
    sess = session or _make_session()
    url = f"{CDN_BASE_URL}/{urllib.parse.quote(s3_key, safe='/')}"
    last_err = "unknown"
    for attempt in range(1, max_retries + 1):
        try:
            r = sess.get(url, timeout=(10.0, 60.0))
            if r.status_code == 404:
                return None
            if r.status_code in TRANSIENT_STATUS:
                last_err = f"HTTP {r.status_code}"
                time.sleep(min(20.0, 0.5 * (2**attempt) + random.uniform(0, 0.5)))
                continue
            r.raise_for_status()
            return r.content
        except requests.RequestException as exc:
            last_err = f"{type(exc).__name__}: {exc}"
            if attempt == max_retries:
                break
            time.sleep(min(20.0, 0.5 * (2**attempt) + random.uniform(0, 0.5)))
    raise RuntimeError(f"Failed to download {url}: {last_err}")


def read_zip_csv_text(zip_bytes: bytes) -> str:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        names = [n for n in zf.namelist() if n.endswith(".csv")] or zf.namelist()
        return zf.read(names[0]).decode("utf-8", errors="replace")


def download_zip_to_file(
    s3_key: str,
    dst: Path,
    *,
    session: requests.Session | None = None,
    max_retries: int = 5,
    min_free_bytes: int = DISK_FREE_FLOOR_BYTES,
) -> Path | None:
    """Stream-download a large zip file to dst (for aggTrades), checking disk floor first."""
    check_disk_floor(min_free_bytes=min_free_bytes)
    dst.parent.mkdir(parents=True, exist_ok=True)
    sess = session or _make_session()
    url = f"{CDN_BASE_URL}/{urllib.parse.quote(s3_key, safe='/')}"
    tmp = dst.with_name(f".{dst.name}.part")
    last_err = "unknown"
    for attempt in range(1, max_retries + 1):
        try:
            with sess.get(url, stream=True, timeout=(15.0, 180.0)) as r:
                if r.status_code == 404:
                    tmp.unlink(missing_ok=True)
                    return None
                if r.status_code in TRANSIENT_STATUS:
                    last_err = f"HTTP {r.status_code}"
                    time.sleep(min(30.0, 1.0 * (2**attempt)))
                    continue
                r.raise_for_status()
                with tmp.open("wb") as fh:
                    for chunk in r.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            fh.write(chunk)
            tmp.replace(dst)
            return dst
        except requests.RequestException as exc:
            tmp.unlink(missing_ok=True)
            last_err = f"{type(exc).__name__}: {exc}"
            if attempt == max_retries:
                break
            time.sleep(min(30.0, 1.0 * (2**attempt)))
    raise RuntimeError(f"Failed streaming {url}: {last_err}")


class CheckpointDB:
    def __init__(self, path: Path = CHECKPOINT_PATH) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=30.0)) as db:
            db.execute(
                """
                CREATE TABLE IF NOT EXISTS progress (
                    dataset TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    period_key TEXT NOT NULL,
                    status TEXT NOT NULL,
                    rows INTEGER NOT NULL DEFAULT 0,
                    bytes INTEGER NOT NULL DEFAULT 0,
                    sha256 TEXT,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (dataset, symbol, period_key)
                )
                """
            )
            db.commit()

    def is_done(self, dataset: str, symbol: str, period_key: str) -> bool:
        with closing(sqlite3.connect(self.path, timeout=30.0)) as db:
            row = db.execute(
                "SELECT status FROM progress WHERE dataset=? AND symbol=? AND period_key=?",
                (dataset, symbol, period_key),
            ).fetchone()
        return row is not None and row[0] in ("DONE", "SKIPPED_EMPTY")

    def mark(
        self,
        dataset: str,
        symbol: str,
        period_key: str,
        status: str,
        *,
        rows: int = 0,
        size_bytes: int = 0,
        sha256: str | None = None,
    ) -> None:
        ts = datetime.now(timezone.utc).isoformat()
        with closing(sqlite3.connect(self.path, timeout=30.0)) as db:
            db.execute(
                """
                INSERT INTO progress (dataset, symbol, period_key, status, rows, bytes, sha256, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(dataset, symbol, period_key) DO UPDATE SET
                    status=excluded.status,
                    rows=excluded.rows,
                    bytes=excluded.bytes,
                    sha256=excluded.sha256,
                    updated_at=excluded.updated_at
                """,
                (dataset, symbol, period_key, status, int(rows), int(size_bytes), sha256, ts),
            )
            db.commit()


def finite_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        fv = float(val)
    except (TypeError, ValueError):
        return None
    return fv if math.isfinite(fv) else None


__all__ = [
    "BV_ROOT",
    "STATE_ROOT",
    "CHECKPOINT_PATH",
    "CORE9_UM",
    "CORE_CM_PERPS",
    "list_s3_keys",
    "list_s3_common_prefixes",
    "download_zip_bytes",
    "download_zip_to_file",
    "read_zip_csv_text",
    "CheckpointDB",
    "finite_float",
    "atomic_write_json",
    "atomic_write_parquet",
    "check_disk_floor",
]
