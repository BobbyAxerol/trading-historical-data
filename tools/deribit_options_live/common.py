"""Shared constants, rate-limited Deribit public client, atomic Parquet + ACL writer, and Black-76 Greeks."""

from __future__ import annotations

import json
import math
import os
import random
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import requests

from tools.okx_overnight import n03_acl

PHYSICAL_STORAGE = Path("/mnt/primus_market_data_01/primus/historical-market-data/storage")
STATE_ROOT = Path("/mnt/primus_market_data_01/primus/historical-market-data/state/deribit_options/live_v1")
HISTORY_BASE_URL = "https://history.deribit.com/api/v2/public"
LIVE_BASE_URL = "https://www.deribit.com/api/v2/public"
ETH_HISTORY_FLOOR_DAY = date(2024, 11, 21)
BTC_EXISTING_LAST_DAY = date(2026, 9, 1)
DERIBIT_CONFIG_PATH = Path("/srv/primus/src/historical-market-data/configs/deribit_historical_v1.yml")

TRANSIENT_HTTP_STATUS = frozenset({429, 500, 502, 503, 504})
TRANSIENT_RPC_CODES = frozenset({10028, 13028})
MAX_RETRIES = 8


class DeribitApiError(RuntimeError):
    """Non-retryable or exhausted Deribit public API error."""


class DeribitPublicSession:
    """Rate-limited requests.Session wrapper with Retry-After and exponential backoff."""

    def __init__(
        self,
        *,
        requests_per_second: float = 8.0,
        max_retries: int = MAX_RETRIES,
        timeout: tuple[float, float] = (10.0, 60.0),
        session: requests.Session | None = None,
    ) -> None:
        if requests_per_second <= 0:
            raise ValueError("requests_per_second must be positive")
        self.min_interval = 1.0 / float(requests_per_second)
        self.max_retries = int(max_retries)
        self.timeout = timeout
        self.session = session or requests.Session()
        self.session.headers.setdefault("User-Agent", "primus-hmd-deribit-options-live/1.0")
        self._last_request_monotonic = 0.0
        self.request_count = 0

    def _throttle(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_request_monotonic
        if elapsed < self.min_interval:
            time.sleep(self.min_interval - elapsed)
        self._last_request_monotonic = time.monotonic()

    @staticmethod
    def _retry_delay(attempt: int, retry_after_header: str | None = None) -> float:
        if retry_after_header:
            try:
                header_val = float(retry_after_header)
                if math.isfinite(header_val) and header_val > 0:
                    return min(30.0, max(0.5, header_val))
            except ValueError:
                pass
        base = min(30.0, 0.5 * (2.0 ** max(0, attempt - 1)))
        return base + random.uniform(0.0, min(1.0, base * 0.25))

    def get_json(
        self,
        url: str,
        params: dict[str, Any] | None = None,
        *,
        timeout: tuple[float, float] | None = None,
    ) -> dict[str, Any]:
        req_timeout = timeout or self.timeout
        last_error: str = "unknown error"
        for attempt in range(1, self.max_retries + 1):
            self._throttle()
            self.request_count += 1
            try:
                response = self.session.get(url, params=params, timeout=req_timeout)
            except requests.RequestException as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                if attempt == self.max_retries:
                    break
                time.sleep(self._retry_delay(attempt))
                continue

            if response.status_code in TRANSIENT_HTTP_STATUS:
                last_error = f"HTTP {response.status_code}: {response.text[:300]}"
                if attempt == self.max_retries:
                    break
                time.sleep(self._retry_delay(attempt, response.headers.get("Retry-After")))
                continue

            if response.status_code != 200:
                raise DeribitApiError(f"Deribit HTTP {response.status_code} for {url}: {response.text[:400]}")

            try:
                payload = response.json()
            except ValueError as exc:
                last_error = f"invalid JSON: {exc}"
                if attempt == self.max_retries:
                    break
                time.sleep(self._retry_delay(attempt))
                continue

            if isinstance(payload, dict) and payload.get("error"):
                err = payload["error"]
                code = err.get("code") if isinstance(err, dict) else None
                last_error = f"RPC error {err!r}"
                if code in TRANSIENT_RPC_CODES and attempt < self.max_retries:
                    time.sleep(self._retry_delay(attempt))
                    continue
                raise DeribitApiError(f"Deribit RPC error for {url}: {err!r}")

            if not isinstance(payload, dict):
                raise DeribitApiError(f"Unexpected Deribit payload type: {type(payload).__name__}")
            return payload

        raise DeribitApiError(f"Exhausted {self.max_retries} attempts for {url}: {last_error}")


def _fsync_dir(directory: Path) -> None:
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def grant_read_ancestors(target: Path, *, stop_at: Path = PHYSICAL_STORAGE) -> None:
    """Grant primus-hmd-reader (GID 996) read/execute ACL on target and new subdirs under stop_at."""
    target = Path(target)
    stop_at = Path(stop_at)
    nodes: list[Path] = []
    cur = target
    while True:
        nodes.append(cur)
        if cur == stop_at or cur.parent == cur:
            break
        cur = cur.parent
    # Only touch nodes strictly below stop_at (plus target itself), never stop_at or above.
    for node in reversed(nodes):
        if node == stop_at:
            continue
        if node.exists() and not node.is_symlink():
            if node.stat().st_uid == os.getuid() == 1000:
                n03_acl.grant_read(node, guard=lambda: None)


def atomic_write_parquet(
    table: pa.Table,
    path: Path,
    *,
    compression: str = "zstd",
    compression_level: int = 6,
    row_group_size: int = 65_536,
    acl_stop_at: Path | None = None,
) -> int:
    """Write Parquet atomically with 0640 mode, fsync, and primus-hmd-reader ACLs."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        pq.write_table(
            table,
            tmp,
            compression=compression,
            compression_level=compression_level,
            row_group_size=row_group_size,
            use_dictionary=True,
        )
        os.chmod(tmp, 0o640)
        with tmp.open("rb") as handle:
            os.fsync(handle.fileno())
        size_bytes = int(tmp.stat().st_size)
        os.replace(tmp, path)
        _fsync_dir(path.parent)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise

    stop_root = acl_stop_at if acl_stop_at is not None else PHYSICAL_STORAGE
    try:
        if path.is_relative_to(stop_root):
            grant_read_ancestors(path, stop_at=stop_root)
    except ValueError:
        pass
    return size_bytes


def atomic_write_json(path: Path, payload: dict[str, Any], *, acl_stop_at: Path | None = None) -> None:
    """Write JSON atomically with 0640 mode, fsync, and primus-hmd-reader ACLs."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with tmp.open("w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, sort_keys=True, default=str)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp, 0o640)
        os.replace(tmp, path)
        _fsync_dir(path.parent)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise

    stop_root = acl_stop_at if acl_stop_at is not None else PHYSICAL_STORAGE
    try:
        if path.is_relative_to(stop_root):
            grant_read_ancestors(path, stop_at=stop_root)
    except ValueError:
        pass


def _normal_cdf(value: float) -> float:
    return 0.5 * (1.0 + math.erf(value / math.sqrt(2.0)))


def _normal_pdf(value: float) -> float:
    return math.exp(-0.5 * value * value) / math.sqrt(2.0 * math.pi)


def _finite_positive(value: float | int | None) -> bool:
    if value is None:
        return False
    fval = float(value)
    return math.isfinite(fval) and fval > 0.0


def black76_greeks(
    *,
    forward: float | None,
    strike: float | None,
    ttm_years: float | None,
    iv_pct: float | None,
    option_type: int,
) -> tuple[float | None, float | None, float | None, float | None]:
    """Return undiscounted Black-76 (delta, gamma, vega_per_1pct, theta_per_day) in USD terms."""
    if not (
        _finite_positive(forward)
        and _finite_positive(strike)
        and _finite_positive(ttm_years)
        and _finite_positive(iv_pct)
        and int(option_type) in (-1, 1)
    ):
        return (None, None, None, None)

    fwd = float(forward)  # type: ignore[arg-type]
    k = float(strike)  # type: ignore[arg-type]
    t = float(ttm_years)  # type: ignore[arg-type]
    sigma = float(iv_pct) / 100.0  # type: ignore[arg-type]
    sqrt_t = math.sqrt(t)
    denom = sigma * sqrt_t
    if not _finite_positive(denom):
        return (None, None, None, None)

    d1 = (math.log(fwd / k) + 0.5 * sigma * sigma * t) / denom
    nd1 = _normal_cdf(d1)
    pdf_d1 = _normal_pdf(d1)
    delta = nd1 if int(option_type) == 1 else nd1 - 1.0
    gamma = pdf_d1 / (fwd * denom)
    vega = fwd * pdf_d1 * sqrt_t / 100.0
    theta = -(fwd * pdf_d1 * sigma) / (2.0 * sqrt_t) / 365.0

    results = (delta, gamma, vega, theta)
    if not all(math.isfinite(x) for x in results):
        return (None, None, None, None)
    return results


def utc_iso_from_ms(timestamp_ms: int, *, include_microseconds: bool = False) -> str:
    dt = datetime.fromtimestamp(int(timestamp_ms) / 1000.0, tz=timezone.utc)
    if include_microseconds:
        return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
