"""Shared constants, GET/POST rate-limited session, SQLite checkpoint, and disk floor helpers."""

from __future__ import annotations

import math
import random
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

from tools.deribit_options_live.common import PHYSICAL_STORAGE, atomic_write_json, atomic_write_parquet
from tools.macro_onchain_live.common import check_disk_floor

DAY_MS = 86_400_000
HOUR_MS = 3_600_000
STEP_5M_MS = 300_000

HL_ROOT = PHYSICAL_STORAGE / "crypto/hyperliquid"
BYBIT_ROOT = PHYSICAL_STORAGE / "crypto/bybit_perps"
LIQ_ROOT = PHYSICAL_STORAGE / "crypto/liquidations"
CROSS_VENUE_META_ROOT = PHYSICAL_STORAGE / "crypto/_metadata"
STATE_ROOT = Path("/mnt/primus_market_data_01/primus/historical-market-data/state/cross_venue_perps/v1")
CHECKPOINT_PATH = STATE_ROOT / "checkpoint.sqlite"

CORE9_COINS = ("BTC", "ETH", "SOL", "BNB", "DOGE", "XRP", "ADA", "AVAX", "LINK")
TRANSIENT_HTTP = frozenset({429, 500, 502, 503, 504})


def finite_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        fv = float(val)
    except (TypeError, ValueError):
        return None
    return fv if math.isfinite(fv) else None


def pos_float(val: Any) -> float | None:
    fv = finite_float(val)
    return fv if fv is not None and fv > 0.0 else None


def int_or_none(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(float(val))
    except (TypeError, ValueError):
        return None


class VenueHttpSession:
    """Rate-limited GET/POST JSON session with Retry-After and exponential backoff."""

    def __init__(
        self,
        *,
        requests_per_second: float = 3.0,
        max_retries: int = 6,
        timeout: tuple[float, float] = (10.0, 45.0),
        user_agent: str = "primus-hmd-cross-venue/1.0",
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

    @staticmethod
    def _delay(attempt: int, retry_after: str | None = None) -> float:
        if retry_after:
            try:
                v = float(retry_after)
                if math.isfinite(v) and v > 0:
                    return min(30.0, max(0.5, v))
            except ValueError:
                pass
        base = min(30.0, 0.75 * (2.0 ** max(0, attempt - 1)))
        return base + random.uniform(0.0, min(1.0, base * 0.25))

    def request_json(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
    ) -> Any:
        last_err = "unknown"
        for attempt in range(1, self.max_retries + 1):
            self._throttle()
            self.request_count += 1
            try:
                r = self.session.request(method, url, params=params, json=json_body, timeout=self.timeout)
            except requests.RequestException as exc:
                last_err = f"{type(exc).__name__}: {exc}"
                if attempt == self.max_retries:
                    break
                time.sleep(self._delay(attempt))
                continue
            if r.status_code in TRANSIENT_HTTP:
                last_err = f"HTTP {r.status_code}: {r.text[:240]}"
                if attempt == self.max_retries:
                    break
                time.sleep(self._delay(attempt, r.headers.get("Retry-After")))
                continue
            if r.status_code != 200:
                raise RuntimeError(f"HTTP {r.status_code} for {method} {url}: {r.text[:300]}")
            try:
                return r.json()
            except ValueError as exc:
                last_err = f"bad JSON: {exc}"
                if attempt == self.max_retries:
                    break
                time.sleep(self._delay(attempt))
        raise RuntimeError(f"Exhausted {self.max_retries} attempts for {method} {url}: {last_err}")

    def get_json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        return self.request_json("GET", url, params=params)

    def post_json(self, url: str, body: dict[str, Any]) -> Any:
        return self.request_json("POST", url, json_body=body)


class CheckpointDB:
    def __init__(self, path: Path = CHECKPOINT_PATH) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path, timeout=30.0)) as db:
            db.execute(
                """
                CREATE TABLE IF NOT EXISTS cursors (
                    lane TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    watermark_ms INTEGER NOT NULL,
                    rows INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (lane, symbol)
                )
                """
            )
            db.commit()

    def get_watermark(self, lane: str, symbol: str) -> int | None:
        with closing(sqlite3.connect(self.path, timeout=30.0)) as db:
            row = db.execute("SELECT watermark_ms FROM cursors WHERE lane=? AND symbol=?", (lane, symbol)).fetchone()
        return int(row[0]) if row is not None else None

    def set_watermark(self, lane: str, symbol: str, watermark_ms: int, rows: int = 0) -> None:
        with closing(sqlite3.connect(self.path, timeout=30.0)) as db:
            db.execute(
                """
                INSERT INTO cursors (lane, symbol, watermark_ms, rows, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(lane, symbol) DO UPDATE SET
                    watermark_ms=excluded.watermark_ms,
                    rows=excluded.rows,
                    updated_at=excluded.updated_at
                """,
                (lane, symbol, int(watermark_ms), int(rows), datetime.now(timezone.utc).isoformat()),
            )
            db.commit()


__all__ = [
    "DAY_MS",
    "HOUR_MS",
    "STEP_5M_MS",
    "PHYSICAL_STORAGE",
    "HL_ROOT",
    "BYBIT_ROOT",
    "LIQ_ROOT",
    "CROSS_VENUE_META_ROOT",
    "STATE_ROOT",
    "CHECKPOINT_PATH",
    "CORE9_COINS",
    "finite_float",
    "pos_float",
    "int_or_none",
    "VenueHttpSession",
    "CheckpointDB",
    "atomic_write_json",
    "atomic_write_parquet",
    "check_disk_floor",
]
