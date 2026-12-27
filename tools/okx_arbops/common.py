"""Shared constants, checkpoint helpers, CDN templates, and REST candle pagination for okx_arbops_v1."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from tools.deribit_options_live.common import PHYSICAL_STORAGE, atomic_write_json, atomic_write_parquet
from tools.macro_onchain_live.common import check_disk_floor
from tools.okx_extended_history.common import (
    DAY_MS,
    HOUR_MS,
    MIN_MS,
    OKX_BASE_URL,
    OkxHttpSession,
    finite_float,
    int_or_none,
    overlap_merge_parquet,
    utc_iso_from_ms,
)

ARBOPS_ROOT = PHYSICAL_STORAGE / "crypto/okx_arbops_v1"
ARBOPS_META_ROOT = ARBOPS_ROOT / "_metadata"
OHLCV_ROOT = ARBOPS_ROOT / "ohlcv"
FUNDING_ROOT = ARBOPS_ROOT / "funding_full"
STAKING_ROOT = ARBOPS_ROOT / "staking_apy"
MARK_INDEX_ROOT = ARBOPS_ROOT / "mark_index"
PIT_META_ROOT = ARBOPS_ROOT / "pit_metadata"
OPTION_TRADES_ROOT = ARBOPS_ROOT / "option_trades"
SPREAD_BOOK_ROOT = ARBOPS_ROOT / "spread_book"

STATE_ROOT = Path("/mnt/primus_market_data_01/primus/historical-market-data/state/okx_arbops/v1")
CHECKPOINT_PATH = STATE_ROOT / "checkpoint.sqlite"

# Verified OKX static CDN templates
CDN_CANDLES_MONTHLY = (
    "https://static.okx.com/cdn/okex/traderecords/candlesticks/monthly/{ymc}/{inst_id}-candlesticks-{ym}.zip?v=1001"
)
CDN_CANDLES_DAILY = (
    "https://static.okx.com/cdn/okex/traderecords/candlesticks/daily/{ymd_c}/{inst_id}-candlesticks-{ymd}.zip?v=1001"
)
# Verified: module=3 lives under /swaprates/, NOT /fundingrates/.
CDN_FUNDING_MONTHLY = (
    "https://static.okx.com/cdn/okex/traderecords/swaprates/monthly/{ymc}/{inst_id}-fundingrates-{ym}.zip?v=1001"
)
CDN_FUNDING_DAILY = (
    "https://static.okx.com/cdn/okex/traderecords/swaprates/daily/{ymd_c}/{inst_id}-fundingrates-{ymd}.zip?v=1001"
)
CDN_OPTION_TRADES_MONTHLY = (
    "https://static.okx.com/cdn/okex/traderecords/trades/monthly/{ymc}/{fam}-optionchain-trades-{ym}.zip?v=1001"
)
CDN_OPTION_TRADES_DAILY = (
    "https://static.okx.com/cdn/okex/traderecords/trades/daily/{ymd_c}/{fam}-optionchain-trades-{ymd}.zip?v=1001"
)


def init_checkpoint(path: Path = CHECKPOINT_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path, timeout=30.0)) as db:
        db.execute("PRAGMA journal_mode=WAL;")
        db.execute("PRAGMA busy_timeout=30000;")
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS done_units (
                lane TEXT NOT NULL,
                key TEXT NOT NULL,
                ym_or_cursor TEXT NOT NULL,
                rows INTEGER NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (lane, key, ym_or_cursor)
            )
            """
        )
        db.commit()


def is_unit_done(lane: str, key: str, ym_or_cursor: str, ckpt_path: Path = CHECKPOINT_PATH) -> bool:
    with closing(sqlite3.connect(ckpt_path, timeout=30.0)) as db:
        return (
            db.execute(
                "SELECT 1 FROM done_units WHERE lane=? AND key=? AND ym_or_cursor=?",
                (lane, key, ym_or_cursor),
            ).fetchone()
            is not None
        )


def mark_unit_done(
    lane: str,
    key: str,
    ym_or_cursor: str,
    rows: int,
    ckpt_path: Path = CHECKPOINT_PATH,
) -> None:
    with closing(sqlite3.connect(ckpt_path, timeout=30.0)) as db:
        db.execute(
            "INSERT INTO done_units (lane, key, ym_or_cursor, rows, updated_at) VALUES (?, ?, ?, ?, ?) "
            "ON CONFLICT(lane, key, ym_or_cursor) DO UPDATE SET rows=excluded.rows, updated_at=excluded.updated_at",
            (lane, key, ym_or_cursor, int(rows), datetime.now(timezone.utc).isoformat()),
        )
        db.commit()


def iter_year_months(start_ym: str, end_ym: str) -> list[str]:
    sy, sm = (int(x) for x in start_ym.split("-"))
    ey, em = (int(x) for x in end_ym.split("-"))
    out: list[str] = []
    y, m = sy, sm
    while (y, m) <= (ey, em):
        out.append(f"{y:04d}-{m:02d}")
        m += 1
        if m == 13:
            y += 1
            m = 1
    return out


def iter_recent_days(n: int = 10, *, today: date | None = None) -> list[str]:
    t = today or datetime.now(timezone.utc).date()
    return [(t - timedelta(days=i)).strftime("%Y-%m-%d") for i in range(n, 0, -1)]


def iter_month_days_until_yesterday(ym: str, *, today: date | None = None) -> list[str]:
    t = today or datetime.now(timezone.utc).date()
    y, m = (int(x) for x in ym.split("-"))
    cur = date(y, m, 1)
    out: list[str] = []
    while cur.month == m and cur < t:
        out.append(cur.strftime("%Y-%m-%d"))
        cur += timedelta(days=1)
    return out


def month_bounds_ms(ym: str) -> tuple[int, int]:
    y, m = (int(x) for x in ym.split("-"))
    start = datetime(y, m, 1, tzinfo=timezone.utc)
    if m == 12:
        end = datetime(y + 1, 1, 1, tzinfo=timezone.utc)
    else:
        end = datetime(y, m + 1, 1, tzinfo=timezone.utc)
    return int(start.timestamp() * 1000), int(end.timestamp() * 1000)


def current_ym() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m")


def prev_ym(ym: str | None = None) -> str:
    ref = ym or current_ym()
    y, m = (int(x) for x in ref.split("-"))
    m -= 1
    if m == 0:
        y -= 1
        m = 12
    return f"{y:04d}-{m:02d}"


def check_floor_safe() -> None:
    """Abort cleanly before writing if /mnt/primus_market_data_01 nears the 105 GiB safety floor."""
    check_disk_floor()


def make_rest_session(rps: float = 2.5) -> OkxHttpSession:
    return OkxHttpSession(requests_per_second=rps, user_agent="primus-hmd-okx-arbops-rest/1.0")


def make_cdn_session(rps: float = 4.0) -> OkxHttpSession:
    return OkxHttpSession(requests_per_second=rps, user_agent="primus-hmd-okx-arbops-cdn/1.0")


def utc_ms_now() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def bar_ms_for(bar: str) -> int:
    if bar == "1m":
        return MIN_MS
    if bar == "1H":
        return HOUR_MS
    if bar == "1D":
        return DAY_MS
    raise ValueError(f"unsupported bar={bar!r}")


def group_rows_by_ym(rows: list[dict[str, Any]], ts_col: str) -> dict[str, list[dict[str, Any]]]:
    groups: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        ym = datetime.fromtimestamp(int(r[ts_col]) / 1000.0, tz=timezone.utc).strftime("%Y-%m")
        groups.setdefault(ym, []).append(r)
    return groups


def group_rows_by_year(rows: list[dict[str, Any]], ts_col: str) -> dict[str, list[dict[str, Any]]]:
    groups: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        yr = datetime.fromtimestamp(int(r[ts_col]) / 1000.0, tz=timezone.utc).strftime("%Y")
        groups.setdefault(yr, []).append(r)
    return groups


__all__ = [
    "PHYSICAL_STORAGE",
    "DAY_MS",
    "HOUR_MS",
    "MIN_MS",
    "OKX_BASE_URL",
    "ARBOPS_ROOT",
    "ARBOPS_META_ROOT",
    "OHLCV_ROOT",
    "FUNDING_ROOT",
    "STAKING_ROOT",
    "MARK_INDEX_ROOT",
    "PIT_META_ROOT",
    "OPTION_TRADES_ROOT",
    "SPREAD_BOOK_ROOT",
    "STATE_ROOT",
    "CHECKPOINT_PATH",
    "CDN_CANDLES_MONTHLY",
    "CDN_CANDLES_DAILY",
    "CDN_FUNDING_MONTHLY",
    "CDN_FUNDING_DAILY",
    "CDN_OPTION_TRADES_MONTHLY",
    "CDN_OPTION_TRADES_DAILY",
    "OkxHttpSession",
    "atomic_write_json",
    "atomic_write_parquet",
    "bar_ms_for",
    "check_disk_floor",
    "check_floor_safe",
    "current_ym",
    "finite_float",
    "group_rows_by_year",
    "group_rows_by_ym",
    "init_checkpoint",
    "int_or_none",
    "is_unit_done",
    "iter_month_days_until_yesterday",
    "iter_recent_days",
    "iter_year_months",
    "make_cdn_session",
    "make_rest_session",
    "mark_unit_done",
    "month_bounds_ms",
    "overlap_merge_parquet",
    "prev_ym",
    "utc_iso_from_ms",
    "utc_ms_now",
]
