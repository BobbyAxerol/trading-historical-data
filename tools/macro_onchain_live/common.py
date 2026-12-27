"""Shared constants, disk floor checks, and rate-limited HTTP session for macro/onchain HMD."""

from __future__ import annotations

import math
import random
import shutil
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import requests

from tools.deribit_options_live.common import PHYSICAL_STORAGE, atomic_write_json, atomic_write_parquet

DAY_MS = 86_400_000
US_CLOSE_OFFSET_MS = 21 * 3_600_000  # 21:00 UTC conservative US cash close (covers EDT 20:00 & EST 21:00)

MACRO_ROOT = PHYSICAL_STORAGE / "macro/cross_asset"
ONCHAIN_ROOT = PHYSICAL_STORAGE / "onchain"
MACRO_ONCHAIN_META_ROOT = PHYSICAL_STORAGE / "macro/_metadata"
STATE_ROOT = Path("/mnt/primus_market_data_01/primus/historical-market-data/state/macro_onchain/live_v1")
DISK_FREE_FLOOR_BYTES = 105 * (1024**3)

TRANSIENT_HTTP_STATUS = frozenset({429, 500, 502, 503, 504})


class PublicApiError(RuntimeError):
    """Non-retryable or exhausted HTTP error."""


def check_disk_floor(path: Path = PHYSICAL_STORAGE, *, min_free_bytes: int = DISK_FREE_FLOOR_BYTES) -> int:
    free = int(shutil.disk_usage(path).free)
    if free < min_free_bytes:
        raise RuntimeError(
            f"DISK_FREE_FLOOR_BREACHED: {path} free={free / (1024**3):.2f} GiB < {min_free_bytes / (1024**3):.2f} GiB"
        )
    return free


def date_to_utc_ms(d: date | str) -> int:
    if isinstance(d, str):
        d = date.fromisoformat(d[:10])
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp() * 1000)


def ms_to_iso_date(ms: int) -> str:
    return datetime.fromtimestamp(int(ms) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")


class HttpSession:
    """Rate-limited requests.Session with retries, Retry-After support, and clean error reporting."""

    def __init__(
        self,
        *,
        requests_per_second: float = 2.0,
        max_retries: int = 5,
        timeout: tuple[float, float] = (10.0, 45.0),
        user_agent: str = "primus-hmd-macro-onchain/1.0",
        session: requests.Session | None = None,
    ) -> None:
        if requests_per_second <= 0:
            raise ValueError("requests_per_second must be positive")
        self.min_interval = 1.0 / float(requests_per_second)
        self.max_retries = int(max_retries)
        self.timeout = timeout
        self.session = session or requests.Session()
        self.session.headers["User-Agent"] = user_agent
        self._last_req = 0.0
        self.request_count = 0

    def _throttle(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_req
        if elapsed < self.min_interval:
            time.sleep(self.min_interval - elapsed)
        self._last_req = time.monotonic()

    @staticmethod
    def _retry_delay(attempt: int, retry_after: str | None = None) -> float:
        if retry_after:
            try:
                v = float(retry_after)
                if math.isfinite(v) and v > 0:
                    return min(30.0, max(0.5, v))
            except ValueError:
                pass
        base = min(30.0, 0.75 * (2.0 ** max(0, attempt - 1)))
        return base + random.uniform(0.0, min(1.0, base * 0.25))

    def get_response(
        self,
        url: str,
        params: dict[str, Any] | None = None,
        *,
        allow_404: bool = False,
        timeout: tuple[float, float] | None = None,
        headers: dict[str, str] | None = None,
    ) -> requests.Response | None:
        req_timeout = timeout or self.timeout
        last_err = "unknown"
        for attempt in range(1, self.max_retries + 1):
            self._throttle()
            self.request_count += 1
            try:
                resp = self.session.get(url, params=params, timeout=req_timeout, headers=headers)
            except requests.RequestException as exc:
                last_err = f"{type(exc).__name__}: {exc}"
                if attempt == self.max_retries:
                    break
                time.sleep(self._retry_delay(attempt))
                continue
            if allow_404 and resp.status_code == 404:
                return None
            if resp.status_code in TRANSIENT_HTTP_STATUS:
                last_err = f"HTTP {resp.status_code}: {resp.text[:240]}"
                if attempt == self.max_retries:
                    break
                time.sleep(self._retry_delay(attempt, resp.headers.get("Retry-After")))
                continue
            if resp.status_code != 200:
                raise PublicApiError(f"HTTP {resp.status_code} for {url}: {resp.text[:300]}")
            return resp
        raise PublicApiError(f"Exhausted {self.max_retries} attempts for {url}: {last_err}")

    def get_text(self, url: str, params: dict[str, Any] | None = None, *, allow_404: bool = False) -> str | None:
        resp = self.get_response(url, params=params, allow_404=allow_404)
        return None if resp is None else resp.text

    def get_json(self, url: str, params: dict[str, Any] | None = None, *, allow_404: bool = False) -> Any:
        resp = self.get_response(url, params=params, allow_404=allow_404)
        if resp is None:
            return None
        return resp.json()


__all__ = [
    "DAY_MS",
    "US_CLOSE_OFFSET_MS",
    "PHYSICAL_STORAGE",
    "MACRO_ROOT",
    "ONCHAIN_ROOT",
    "MACRO_ONCHAIN_META_ROOT",
    "STATE_ROOT",
    "DISK_FREE_FLOOR_BYTES",
    "PublicApiError",
    "HttpSession",
    "check_disk_floor",
    "date_to_utc_ms",
    "ms_to_iso_date",
    "atomic_write_json",
    "atomic_write_parquet",
]
