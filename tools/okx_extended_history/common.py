"""Shared constants, paced OKX HTTP session, SQLite checkpoint, and overlap-only Arrow merge helper."""

from __future__ import annotations

import gc
import math
import random
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests

from tools.deribit_options_live.common import PHYSICAL_STORAGE, atomic_write_json, atomic_write_parquet
from tools.macro_onchain_live.common import check_disk_floor

DAY_MS = 86_400_000
HOUR_MS = 3_600_000
MIN_MS = 60_000
STEP_5M_MS = 300_000

OKX_EXT_ROOT = PHYSICAL_STORAGE / "crypto/okx_extended"
OKX_EXT_META_ROOT = OKX_EXT_ROOT / "_metadata"
DELIVERY_ROOT = OKX_EXT_ROOT / "delivery_1m"
RUBIK_ROOT = OKX_EXT_ROOT / "rubik_metrics"
BORROW_ROOT = OKX_EXT_ROOT / "borrow_rates_1h"

STATE_ROOT = Path("/mnt/primus_market_data_01/primus/historical-market-data/state/okx_extended/v1")
CHECKPOINT_PATH = STATE_ROOT / "checkpoint.sqlite"

OKX_BASE_URL = "https://www.okx.com"
OKX_CDN_CANDLES_MONTHLY = (
    "https://static.okx.com/cdn/okex/traderecords/candlesticks/monthly/{ymc}/{fam}-futureschain-candlesticks-{ym}.zip?v=1001"
)
OKX_CDN_CANDLES_DAILY = (
    "https://static.okx.com/cdn/okex/traderecords/candlesticks/daily/{ymd_c}/{fam}-futureschain-candlesticks-{ymd}.zip?v=1001"
)

TRANSIENT_HTTP = frozenset({429, 500, 502, 503, 504})
OKX_RATE_LIMIT_CODES = frozenset({"50011", "50013", "50026"})


def finite_float(val: Any) -> float | None:
    if val is None or val == "" or val == "None":
        return None
    try:
        fv = float(val)
    except (TypeError, ValueError):
        return None
    return fv if math.isfinite(fv) else None


def int_or_none(val: Any) -> int | None:
    if val is None or val == "" or val == "None":
        return None
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return None


def utc_iso_from_ms(ms: int | None) -> str | None:
    if ms is None:
        return None
    return datetime.fromtimestamp(int(ms) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class OkxHttpSession:
    """Rate-limited OKX REST & CDN session handling HTTP 429 and OKX code 50011 backoff."""

    def __init__(
        self,
        *,
        requests_per_second: float = 3.0,
        max_retries: int = 8,
        timeout: tuple[float, float] = (10.0, 60.0),
        user_agent: str = "primus-hmd-okx-extended/1.0",
    ) -> None:
        self.min_interval = 1.0 / float(requests_per_second)
        self.max_retries = int(max_retries)
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers["User-Agent"] = user_agent
        self._last = 0.0
        self.request_count = 0

    def _throttle(self) -> None:
        now = time.monotonic()
        wait = self.min_interval - (now - self._last)
        if wait > 0:
            time.sleep(wait)
        self._last = time.monotonic()

    def get_json(self, path_or_url: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        url = path_or_url if path_or_url.startswith("http") else f"{OKX_BASE_URL}{path_or_url}"
        last_err: Exception | None = None
        for attempt in range(self.max_retries):
            self._throttle()
            self.request_count += 1
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout)
            except requests.RequestException as exc:
                last_err = exc
                sleep_s = min(30.0, (1.5 ** attempt) + random.uniform(0.1, 0.5))
                time.sleep(sleep_s)
                continue

            if resp.status_code in TRANSIENT_HTTP:
                retry_after = resp.headers.get("Retry-After")
                try:
                    sleep_s = float(retry_after) if retry_after else min(30.0, (1.6 ** attempt) + random.uniform(0.2, 0.8))
                except ValueError:
                    sleep_s = min(30.0, (1.6 ** attempt) + random.uniform(0.2, 0.8))
                last_err = RuntimeError(f"HTTP {resp.status_code} for {url}")
                time.sleep(sleep_s)
                continue

            resp.raise_for_status()
            payload = resp.json()
            code = str(payload.get("code", "0"))
            if code in OKX_RATE_LIMIT_CODES:
                sleep_s = min(30.0, (1.6 ** attempt) + random.uniform(0.2, 0.9))
                last_err = RuntimeError(f"OKX code={code} msg={payload.get('msg')!r} for {url}")
                time.sleep(sleep_s)
                continue
            return payload

        raise RuntimeError(f"OKX GET failed after {self.max_retries} retries ({url}, params={params}): {last_err}")

    def get_bytes_or_none(self, url: str) -> bytes | None:
        """Download binary archive; returns None cleanly on HTTP 404."""
        last_err: Exception | None = None
        for attempt in range(self.max_retries):
            self._throttle()
            self.request_count += 1
            try:
                resp = self.session.get(url, timeout=self.timeout)
            except requests.RequestException as exc:
                last_err = exc
                time.sleep(min(30.0, (1.5 ** attempt) + random.uniform(0.1, 0.5)))
                continue

            if resp.status_code == 404:
                return None
            if resp.status_code in TRANSIENT_HTTP:
                retry_after = resp.headers.get("Retry-After")
                try:
                    sleep_s = float(retry_after) if retry_after else min(30.0, (1.6 ** attempt) + random.uniform(0.2, 0.8))
                except ValueError:
                    sleep_s = min(30.0, (1.6 ** attempt) + random.uniform(0.2, 0.8))
                last_err = RuntimeError(f"HTTP {resp.status_code} for {url}")
                time.sleep(sleep_s)
                continue

            resp.raise_for_status()
            return resp.content

        raise RuntimeError(f"OKX archive download failed after {self.max_retries} retries ({url}): {last_err}")


def init_checkpoint(path: Path = CHECKPOINT_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path, timeout=30.0)) as db:
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS delivery_months (
                margin_regime TEXT NOT NULL,
                inst_family TEXT NOT NULL,
                ym TEXT NOT NULL,
                status TEXT NOT NULL,
                rows INTEGER NOT NULL,
                rejected_recycled INTEGER NOT NULL DEFAULT 0,
                rejected_post_expiry INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (margin_regime, inst_family, ym)
            )
            """
        )
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS borrow_backfilled (
                ccy TEXT PRIMARY KEY,
                rows INTEGER NOT NULL,
                first_ms INTEGER,
                last_ms INTEGER,
                updated_at TEXT NOT NULL
            )
            """
        )
        db.commit()


def overlap_merge_parquet(
    dst: Path,
    new_rows: list[dict[str, Any]],
    schema: pa.Schema,
    *,
    ts_col: str,
    key_fn: Callable[[dict[str, Any]], Any],
    sort_cols: list[tuple[str, str]],
    acl_stop_at: Path = PHYSICAL_STORAGE,
    compression_level: int = 6,
) -> int:
    """Overlap-only PyArrow merge using ParquetFile.read() to avoid Hive inference & RAM spikes."""
    if not new_rows:
        return 0
    ts_set = pa.array(sorted({int(r[ts_col]) for r in new_rows}), type=pa.int64())
    merged: dict[Any, dict[str, Any]] = {}
    non_overlap: pa.Table | None = None
    if dst.is_file():
        with pq.ParquetFile(dst) as pf:
            old_tbl = pf.read()
        if old_tbl.schema != schema:
            old_tbl = old_tbl.select(schema.names).cast(schema)
        mask = pc.is_in(old_tbl[ts_col], value_set=ts_set)
        non_overlap = old_tbl.filter(pc.invert(mask))
        overlap = old_tbl.filter(mask)
        if overlap.num_rows > 0:
            for r in overlap.to_pylist():
                merged[key_fn(r)] = r
        del old_tbl, overlap, mask

    for r in new_rows:
        merged[key_fn(r)] = r

    ov_tbl = pa.Table.from_pylist(list(merged.values()), schema=schema)
    if non_overlap is not None and non_overlap.num_rows > 0:
        out_tbl = pa.concat_tables([non_overlap, ov_tbl]).sort_by(sort_cols)
    else:
        out_tbl = ov_tbl.sort_by(sort_cols)

    total = int(out_tbl.num_rows)
    atomic_write_parquet(
        out_tbl,
        dst,
        compression="zstd",
        compression_level=compression_level,
        acl_stop_at=acl_stop_at,
    )
    del out_tbl, ov_tbl, non_overlap, merged, ts_set
    gc.collect()
    pa.default_memory_pool().release_unused()
    return total


__all__ = [
    "DAY_MS",
    "HOUR_MS",
    "MIN_MS",
    "STEP_5M_MS",
    "OKX_EXT_ROOT",
    "OKX_EXT_META_ROOT",
    "DELIVERY_ROOT",
    "RUBIK_ROOT",
    "BORROW_ROOT",
    "STATE_ROOT",
    "CHECKPOINT_PATH",
    "OKX_BASE_URL",
    "OKX_CDN_CANDLES_MONTHLY",
    "OKX_CDN_CANDLES_DAILY",
    "OkxHttpSession",
    "atomic_write_json",
    "atomic_write_parquet",
    "check_disk_floor",
    "finite_float",
    "init_checkpoint",
    "int_or_none",
    "overlap_merge_parquet",
    "utc_iso_from_ms",
]
