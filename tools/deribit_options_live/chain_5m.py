"""Cấp 2: Live/forward 5-minute full option chain snapshot collector (BTC + ETH).

Fetches ``get_book_summary_by_currency`` from free public ``www.deribit.com``
(2 HTTP GETs per 5m tick), derives Black-76 Greeks, and atomically updates
daily Hive-partitioned Parquet under ``options/deribit/chain_snapshot_5m/``.
"""

from __future__ import annotations

import argparse
import gc
import json
import logging
import math
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from collectors.deribit.instruments import OptionType, parse_instrument_name, stable_instrument_id
from tools.deribit_options_live.common import (
    DeribitPublicSession,
    LIVE_BASE_URL,
    PHYSICAL_STORAGE,
    STATE_ROOT,
    atomic_write_json,
    atomic_write_parquet,
    black76_greeks,
    utc_iso_from_ms,
)
from tools.okx_f5_backfill.state import exclusive_lock

LOGGER = logging.getLogger("deribit_options_live.chain_5m")

INTERVAL_MS = 5 * 60 * 1000
DAY_MS = 24 * 60 * 60 * 1000


def chain_snapshot_5m_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("snapshot_ts_ms", pa.int64(), nullable=False),
            pa.field("captured_at_ms", pa.int64(), nullable=False),
            pa.field("creation_timestamp_ms", pa.int64(), nullable=True),
            pa.field("currency", pa.string(), nullable=False),
            pa.field("instrument_id", pa.uint32(), nullable=False),
            pa.field("instrument_name", pa.string(), nullable=False),
            pa.field("expiry_timestamp_ms", pa.int64(), nullable=False),
            pa.field("strike_usd", pa.float64(), nullable=False),
            pa.field("option_type", pa.int8(), nullable=False),
            pa.field("dte_days", pa.float32(), nullable=True),
            pa.field("bid_price", pa.float64(), nullable=True),
            pa.field("ask_price", pa.float64(), nullable=True),
            pa.field("mid_price", pa.float64(), nullable=True),
            pa.field("mark_price", pa.float64(), nullable=True),
            pa.field("last_price", pa.float64(), nullable=True),
            pa.field("mark_iv", pa.float32(), nullable=True),
            pa.field("underlying_price", pa.float64(), nullable=True),
            pa.field("underlying_index", pa.string(), nullable=True),
            pa.field("estimated_delivery_price", pa.float64(), nullable=True),
            pa.field("interest_rate", pa.float32(), nullable=True),
            pa.field("open_interest", pa.float64(), nullable=True),
            pa.field("volume_24h", pa.float64(), nullable=True),
            pa.field("volume_usd_24h", pa.float64(), nullable=True),
            pa.field("high_24h", pa.float64(), nullable=True),
            pa.field("low_24h", pa.float64(), nullable=True),
            pa.field("price_change_24h", pa.float32(), nullable=True),
            pa.field("delta", pa.float32(), nullable=True),
            pa.field("gamma", pa.float32(), nullable=True),
            pa.field("vega", pa.float32(), nullable=True),
            pa.field("theta", pa.float32(), nullable=True),
        ]
    )


def _float_or_none(value: Any) -> float | None:
    if value is None:
        return None
    try:
        res = float(value)
    except (TypeError, ValueError):
        return None
    return res if math.isfinite(res) else None


def _int_or_none(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _str_or_none(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value)
    return text if text else None


def normalize_book_summary_rows(
    raw_items: list[dict[str, Any]],
    *,
    currency: str,
    snapshot_ts_ms: int,
    captured_at_ms: int,
) -> tuple[list[dict[str, Any]], int]:
    ccy = str(currency).upper()
    rows: list[dict[str, Any]] = []
    skipped = 0
    for item in raw_items:
        if not isinstance(item, dict):
            skipped += 1
            continue
        name = str(item.get("instrument_name") or "").upper()
        parsed = parse_instrument_name(name)
        if (
            not parsed.ok
            or parsed.currency != ccy
            or parsed.expiry_timestamp_ms is None
            or parsed.strike_usd is None
            or parsed.option_type not in (OptionType.CALL, OptionType.PUT)
        ):
            skipped += 1
            continue

        expiry_ms = int(parsed.expiry_timestamp_ms)
        strike = float(parsed.strike_usd)
        opt_type = int(parsed.option_type)
        dte_days = max(0.0, (expiry_ms - int(snapshot_ts_ms)) / float(DAY_MS))
        underlying_price = _float_or_none(item.get("underlying_price"))
        est_delivery = _float_or_none(item.get("estimated_delivery_price"))
        mark_iv = _float_or_none(item.get("mark_iv"))

        forward = underlying_price if (underlying_price is not None and underlying_price > 0) else est_delivery
        delta, gamma, vega, theta = black76_greeks(
            forward=forward,
            strike=strike,
            ttm_years=dte_days / 365.0,
            iv_pct=mark_iv,
            option_type=opt_type,
        )

        rows.append(
            {
                "snapshot_ts_ms": int(snapshot_ts_ms),
                "captured_at_ms": int(captured_at_ms),
                "creation_timestamp_ms": _int_or_none(item.get("creation_timestamp")),
                "currency": ccy,
                "instrument_id": int(stable_instrument_id(name)),
                "instrument_name": name,
                "expiry_timestamp_ms": expiry_ms,
                "strike_usd": strike,
                "option_type": opt_type,
                "dte_days": dte_days,
                "bid_price": _float_or_none(item.get("bid_price")),
                "ask_price": _float_or_none(item.get("ask_price")),
                "mid_price": _float_or_none(item.get("mid_price")),
                "mark_price": _float_or_none(item.get("mark_price")),
                "last_price": _float_or_none(item.get("last")),
                "mark_iv": mark_iv,
                "underlying_price": underlying_price,
                "underlying_index": _str_or_none(item.get("underlying_index")),
                "estimated_delivery_price": est_delivery,
                "interest_rate": _float_or_none(item.get("interest_rate")),
                "open_interest": _float_or_none(item.get("open_interest")),
                "volume_24h": _float_or_none(item.get("volume")),
                "volume_usd_24h": _float_or_none(item.get("volume_usd")),
                "high_24h": _float_or_none(item.get("high")),
                "low_24h": _float_or_none(item.get("low")),
                "price_change_24h": _float_or_none(item.get("price_change")),
                "delta": delta,
                "gamma": gamma,
                "vega": vega,
                "theta": theta,
            }
        )
    return rows, skipped


def capture_chain_snapshot(
    storage: Path,
    currencies: tuple[str, ...] = ("BTC", "ETH"),
    session: DeribitPublicSession | None = None,
    *,
    now_ms: int | None = None,
    lock_path: Path | None = None,
) -> dict[str, Any]:
    client = session or DeribitPublicSession(requests_per_second=4.0, timeout=(10.0, 30.0))
    captured_at_ms = int(now_ms if now_ms is not None else time.time() * 1000)
    snapshot_ts_ms = (captured_at_ms // INTERVAL_MS) * INTERVAL_MS
    day = datetime.fromtimestamp(snapshot_ts_ms / 1000.0, tz=timezone.utc).date()
    schema = chain_snapshot_5m_schema()
    field_names = [f.name for f in schema]

    lock_file = lock_path if lock_path is not None else (STATE_ROOT / "chain_5m.lock")
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    summary: dict[str, Any] = {
        "snapshot_ts_ms": snapshot_ts_ms,
        "snapshot_ts_utc": utc_iso_from_ms(snapshot_ts_ms),
        "captured_at_ms": captured_at_ms,
        "day": day.isoformat(),
        "currencies": {},
    }

    with exclusive_lock(lock_file, blocking=True):
        for raw_ccy in currencies:
            ccy = str(raw_ccy).upper()
            payload = client.get_json(
                f"{LIVE_BASE_URL}/get_book_summary_by_currency",
                {"currency": ccy, "kind": "option"},
            )
            items = payload.get("result") or []
            new_rows, skipped = normalize_book_summary_rows(
                items,
                currency=ccy,
                snapshot_ts_ms=snapshot_ts_ms,
                captured_at_ms=captured_at_ms,
            )
            target = (
                Path(storage)
                / "options"
                / "deribit"
                / "chain_snapshot_5m"
                / "version=v1"
                / f"currency={ccy}"
                / f"year={day.year:04d}"
                / f"month={day.month:02d}"
                / f"day={day.day:02d}"
                / "part-00000.parquet"
            )
            new_by_key: dict[tuple[int, int], dict[str, Any]] = {}
            for row in new_rows:
                rec = {k: row.get(k) for k in field_names}
                new_by_key[(int(rec["snapshot_ts_ms"]), int(rec["instrument_id"]))] = rec
            sorted_new = [new_by_key[k] for k in sorted(new_by_key)]
            new_table = pa.Table.from_pylist(sorted_new, schema=schema)

            if target.is_file():
                with pq.ParquetFile(target) as pf:
                    old_table = pf.read()
                if old_table.schema != schema:
                    old_table = old_table.select(field_names).cast(schema)
                kept = old_table.filter(
                    pc.not_equal(old_table["snapshot_ts_ms"], pa.scalar(snapshot_ts_ms, pa.int64()))
                )
                if kept.num_rows > 0:
                    table = pa.concat_tables([kept, new_table]).sort_by(
                        [("snapshot_ts_ms", "ascending"), ("instrument_id", "ascending")]
                    )
                else:
                    table = new_table
                del old_table, kept
            else:
                table = new_table

            sorted_rows_count = table.num_rows
            size_bytes = atomic_write_parquet(
                table,
                target,
                compression="zstd",
                compression_level=6,
                acl_stop_at=Path(storage),
            )
            del table, new_table, new_by_key, sorted_new
            gc.collect()
            pa.default_memory_pool().release_unused()
            summary["currencies"][ccy] = {
                "active_contracts": len(new_rows),
                "skipped_non_option": skipped,
                "daily_total_rows": sorted_rows_count,
                "daily_file_bytes": size_bytes,
                "path": str(target),
                "non_null_bid": sum(1 for r in new_rows if r["bid_price"] is not None),
                "non_null_ask": sum(1 for r in new_rows if r["ask_price"] is not None),
                "non_null_mark_iv": sum(1 for r in new_rows if r["mark_iv"] is not None),
                "non_null_oi": sum(1 for r in new_rows if r["open_interest"] is not None),
                "non_null_delta": sum(1 for r in new_rows if r["delta"] is not None),
            }
            LOGGER.info(
                "deribit_chain_5m_captured currency=%s ts=%s active=%d daily_rows=%d bytes=%d skipped=%d",
                ccy,
                summary["snapshot_ts_utc"],
                len(new_rows),
                sorted_rows_count,
                size_bytes,
                skipped,
            )

        meta_path = Path(storage) / "options" / "deribit" / "_metadata" / "chain_5m_latest.json"
        atomic_write_json(meta_path, summary, acl_stop_at=Path(storage))

    return summary


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)sZ %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    parser = argparse.ArgumentParser(description="Deribit Cấp 2 live 5m full option chain snapshot")
    parser.add_argument("--currencies", default="BTC,ETH", help="Comma-separated currencies (default: BTC,ETH)")
    parser.add_argument("--storage", default=str(PHYSICAL_STORAGE), help="Physical storage root")
    args = parser.parse_args(argv)
    currencies = tuple(item.strip().upper() for item in args.currencies.split(",") if item.strip())
    result = capture_chain_snapshot(Path(args.storage), currencies=currencies)
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
