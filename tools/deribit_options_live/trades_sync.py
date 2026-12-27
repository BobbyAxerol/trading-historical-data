"""Cấp 1: Incremental & full-history Deribit options sync (BTC + ETH).

* Instruments: preserves existing BTC ``instruments.parquet`` rows & IDs monotonically;
  writes ETH to sibling ``instruments_ETH.parquet`` so BTC loaders stay pure.
* Trades: chronological pagination via ``get_last_trades_by_currency_and_time`` with
  exact same-ms overlap deduplication on ``(instrument_id, trade_seq)``.
* Snapshot 5m: reuses ``DeribitSnapshot5mBuilder`` logic verbatim with exact
  ``snapshot_5m_schema()`` and schema metadata.
* Release manifest: updates BTC coverage under ``F4_RUN_LOCK_PATH`` -> ``MANIFEST_LOCK``.
"""

from __future__ import annotations

import argparse
import gc
import json
import logging
import math
import os
import sys
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from collectors.deribit.config import DeribitConfig, load_deribit_config
from collectors.deribit.instruments import (
    InstrumentQualityFlag,
    MetadataSource,
    OptionType,
    ParseStatus,
    normalize_instrument,
    parse_instrument_name,
    stable_instrument_id,
)
from collectors.deribit.normalize import _direction_code, _hash_trade_id
from collectors.deribit.schema import (
    DATASET_VERSION,
    PRICING_VERSION,
    SNAPSHOT_VERSION,
    UNIVERSE_VERSION,
    TradeFlags,
    canonical_trade_schema,
    instrument_schema,
    snapshot_5m_schema,
)
from collectors.deribit.snapshot_5m import (
    DAY_MS,
    DeribitSnapshot5mBuilder,
    INTERVAL_MS,
    Instrument,
    RAW_TRADE_DATASET_ID,
    SnapshotBuildError,
    SnapshotQualityFlags,
    _SnapshotState,
    _ceil_bucket,
    _day_start_ms,
    _parse_partition_day,
    _utc_date_from_ms,
)
from storage_manifest import (
    read_release_manifest,
    validate_accepted_release_manifest,
    write_release_manifest,
)
from tools.deribit_options_live.common import (
    BTC_EXISTING_LAST_DAY,
    DERIBIT_CONFIG_PATH,
    DeribitPublicSession,
    ETH_HISTORY_FLOOR_DAY,
    HISTORY_BASE_URL,
    PHYSICAL_STORAGE,
    STATE_ROOT,
    atomic_write_json,
    atomic_write_parquet,
    grant_read_ancestors,
    utc_iso_from_ms,
)
from tools.okx_f4_clean.state import RUN_LOCK_PATH as F4_RUN_LOCK_PATH
from tools.okx_f5_backfill.state import MANIFEST_LOCK, exclusive_lock

LOGGER = logging.getLogger("deribit_options_live.trades_sync")

BTC_TRADE_DATASET_ID = "deribit_btc_options_v1_compact_liquid"
BTC_SNAPSHOT_DATASET_ID = "deribit_btc_options_v1_snapshot_5m"
PAGE_COUNT = 10_000


def _int_or_none(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _float_or_none(value: Any) -> float | None:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _date_range(start_day: date, end_day: date) -> list[date]:
    if end_day < start_day:
        return []
    days: list[date] = []
    cur = start_day
    while cur <= end_day:
        days.append(cur)
        cur += timedelta(days=1)
    return days


def instrument_path_for_currency(storage: Path, currency: str) -> Path:
    ccy = str(currency).upper()
    base = Path(storage) / "options" / "deribit" / "instruments" / "version=v1"
    if ccy == "BTC":
        return base / "instruments.parquet"
    return base / f"instruments_{ccy}.parquet"


def trades_dir_for_currency(storage: Path, currency: str) -> Path:
    return Path(storage) / "options" / "deribit" / "trades" / "version=v1" / f"currency={str(currency).upper()}"


def snapshot_dir_for_currency(storage: Path, currency: str) -> Path:
    return Path(storage) / "options" / "deribit" / "snapshot_5m" / "version=v1" / f"currency={str(currency).upper()}"


def partition_file(root: Path, day: date) -> Path:
    return root / f"year={day.year:04d}" / f"month={day.month:02d}" / f"day={day.day:02d}" / "part-00000.parquet"


def latest_partition_day(root: Path) -> date | None:
    if not root.exists():
        return None
    days: list[date] = []
    for path in root.rglob("*.parquet"):
        if path.name.endswith(".tmp"):
            continue
        day = _parse_partition_day(path)
        if day is not None:
            days.append(day)
    return max(days) if days else None


def load_instrument_rows(path: Path) -> dict[str, dict[str, Any]]:
    if not path.is_file():
        return {}
    table = pq.ParquetFile(path).read()
    out: dict[str, dict[str, Any]] = {}
    for row in table.to_pylist():
        # Strip hive partition column `version` if present on legacy file.
        row.pop("version", None)
        name = str(row["instrument_name"]).upper()
        row["instrument_name"] = name
        out[name] = row
    return out


def _assert_unique_instrument_ids(by_name: dict[str, dict[str, Any]]) -> None:
    seen: dict[int, str] = {}
    for name, row in by_name.items():
        inst_id = int(row["instrument_id"])
        prev = seen.get(inst_id)
        if prev is not None and prev != name:
            raise ValueError(f"instrument_id collision: {inst_id} for {prev} and {name}")
        seen[inst_id] = name


def write_instruments_table(by_name: dict[str, dict[str, Any]], path: Path) -> int:
    _assert_unique_instrument_ids(by_name)
    rows = [by_name[name] for name in sorted(by_name)]
    schema = instrument_schema()
    field_names = [f.name for f in schema]
    cleaned = [{k: row.get(k) for k in field_names} for row in rows]
    table = pa.Table.from_pylist(cleaned, schema=schema)
    return atomic_write_parquet(table, path, compression="zstd", compression_level=6)


def sync_instruments(storage: Path, currency: str, session: DeribitPublicSession) -> dict[str, dict[str, Any]]:
    """Sync active + expired option instruments, preserving existing IDs and activation metadata."""
    ccy = str(currency).upper()
    path = instrument_path_for_currency(storage, ccy)
    existing = load_instrument_rows(path)

    active_payload = session.get_json(
        f"{HISTORY_BASE_URL}/get_instruments",
        {"currency": ccy, "kind": "option", "expired": "false"},
    )
    expired_payload = session.get_json(
        f"{HISTORY_BASE_URL}/get_instruments",
        {"currency": ccy, "kind": "option", "expired": "true"},
    )
    active_list = active_payload.get("result") or []
    expired_list = expired_payload.get("result") or []

    shim_cfg = SimpleNamespace(currency=ccy)
    fresh_by_name: dict[str, tuple[dict[str, Any], bool]] = {}
    for raw in expired_list:
        if isinstance(raw, dict):
            name = str(raw.get("instrument_name") or "").upper()
            if name:
                fresh_by_name[name] = (raw, True)
    for raw in active_list:
        if isinstance(raw, dict):
            name = str(raw.get("instrument_name") or "").upper()
            if name:
                fresh_by_name[name] = (raw, False)

    merged: dict[str, dict[str, Any]] = dict(existing)
    added = 0
    updated_expired = 0
    for name, (raw, is_expired) in sorted(fresh_by_name.items()):
        normalized = normalize_instrument(raw, is_expired=is_expired, config=shim_cfg)  # type: ignore[arg-type]
        if name in merged:
            prev = dict(merged[name])
            # Preserve existing instrument_id and activation state immutably.
            new_exp = bool(normalized["is_expired"])
            if bool(prev.get("is_expired")) != new_exp:
                prev["is_expired"] = new_exp
                updated_expired += 1
            merged[name] = prev
        else:
            merged[name] = normalized
            added += 1

    size_bytes = write_instruments_table(merged, path)
    LOGGER.info(
        "deribit_instruments_synced currency=%s total=%d added=%d updated_expired=%d bytes=%d path=%s",
        ccy,
        len(merged),
        added,
        updated_expired,
        size_bytes,
        path,
    )
    return merged


def ensure_instrument_from_trade(
    instruments_by_name: dict[str, dict[str, Any]],
    instrument_name: str,
    currency: str,
) -> tuple[dict[str, Any] | None, bool]:
    """Synthesize a dimension row from instrument name if absent from API metadata."""
    name = str(instrument_name or "").upper()
    if name in instruments_by_name:
        return instruments_by_name[name], False
    ccy = str(currency).upper()
    parsed = parse_instrument_name(name)
    if (
        not parsed.ok
        or parsed.currency != ccy
        or parsed.expiry_timestamp_ms is None
        or parsed.strike_usd is None
        or parsed.strike_usd <= 0
        or parsed.option_type not in (OptionType.CALL, OptionType.PUT)
    ):
        return None, False
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    flags = (
        InstrumentQualityFlag.USED_NAME_EXPIRY
        | InstrumentQualityFlag.USED_NAME_STRIKE
        | InstrumentQualityFlag.USED_NAME_OPTION_TYPE
    )
    row = {
        "instrument_id": stable_instrument_id(name),
        "instrument_name": name,
        "currency": ccy,
        "expiry_timestamp_ms": int(parsed.expiry_timestamp_ms),
        "strike_usd": float(parsed.strike_usd),
        "option_type": int(parsed.option_type),
        "creation_timestamp_ms": None,
        "contract_size": 1.0,
        "tick_size": None,
        "min_trade_amount": None,
        "settlement_currency": ccy,
        "is_expired": bool(int(parsed.expiry_timestamp_ms) <= now_ms),
        "activated_at_ms": None,
        "activation_seq": None,
        "metadata_source": int(MetadataSource.NAME_FALLBACK),
        "parse_status": int(ParseStatus.OK),
        "quality_flags": int(flags),
        "dataset_version_id": 1,
    }
    instruments_by_name[name] = row
    return row, True


def fetch_trades_for_utc_day(session: DeribitPublicSession, currency: str, day: date) -> list[dict[str, Any]]:
    """Fetch all option trades in [day 00:00:00.000, day 23:59:59.999] UTC without dropping same-ms trades."""
    ccy = str(currency).upper()
    day_start_ms = _day_start_ms(day)
    day_end_ms = day_start_ms + DAY_MS - 1
    cursor_ms = day_start_ms
    by_key: dict[tuple[str, int], dict[str, Any]] = {}
    pages = 0

    while cursor_ms <= day_end_ms:
        payload = session.get_json(
            f"{HISTORY_BASE_URL}/get_last_trades_by_currency_and_time",
            {
                "currency": ccy,
                "kind": "option",
                "start_timestamp": cursor_ms,
                "end_timestamp": day_end_ms,
                "count": PAGE_COUNT,
                "sorting": "asc",
                "include_old": "true",
            },
        )
        pages += 1
        result = payload.get("result") or {}
        trades = result.get("trades") or []
        has_more = bool(result.get("has_more"))
        if not trades:
            break

        max_ts = cursor_ms
        for raw in trades:
            if not isinstance(raw, dict):
                continue
            ts = _int_or_none(raw.get("timestamp"))
            seq = _int_or_none(raw.get("trade_seq"))
            name = str(raw.get("instrument_name") or "").upper()
            if ts is None or seq is None or not name:
                continue
            if ts > max_ts:
                max_ts = ts
            if day_start_ms <= ts <= day_end_ms:
                by_key[(name, int(seq))] = raw

        if not has_more:
            break
        if max_ts > cursor_ms:
            cursor_ms = max_ts
        else:
            # All trades in this full batch shared one millisecond; advance 1ms to guarantee progress.
            cursor_ms = max_ts + 1

    LOGGER.debug("deribit_trades_fetched currency=%s day=%s pages=%d unique=%d", ccy, day.isoformat(), pages, len(by_key))
    return list(by_key.values())


def normalize_raw_trade(raw: dict[str, Any], instrument: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize a raw Deribit trade dict to canonical_trade_schema(), compatible with reader validators."""
    timestamp_ms = _int_or_none(raw.get("timestamp"))
    trade_seq = _int_or_none(raw.get("trade_seq"))
    price = _float_or_none(raw.get("price"))
    amount = _float_or_none(raw.get("amount"))
    instrument_id = _int_or_none(instrument.get("instrument_id"))
    expiry_ms = _int_or_none(instrument.get("expiry_timestamp_ms"))

    if (
        timestamp_ms is None
        or timestamp_ms <= 0
        or trade_seq is None
        or trade_seq <= 0
        or instrument_id is None
        or instrument_id <= 0
        or price is None
        or price <= 0
        or amount is None
        or amount <= 0
    ):
        return None
    if expiry_ms is not None and timestamp_ms >= expiry_ms:
        return None

    flags = TradeFlags.IS_REGULAR
    mark_price = _float_or_none(raw.get("mark_price"))
    if mark_price is None:
        flags |= TradeFlags.MISSING_MARK_PRICE
    elif mark_price < 0:
        mark_price = None
        flags |= TradeFlags.MISSING_MARK_PRICE

    index_price = _float_or_none(raw.get("index_price"))
    if index_price is None:
        flags |= TradeFlags.MISSING_INDEX_PRICE
    elif index_price <= 0:
        index_price = None
        flags |= TradeFlags.INVALID_INDEX

    iv = _float_or_none(raw.get("iv"))
    if iv is None:
        flags |= TradeFlags.MISSING_IV
    elif iv <= 0:
        iv = None
        flags |= TradeFlags.INVALID_IV

    contract_size = _float_or_none(instrument.get("contract_size"))
    contracts = _float_or_none(raw.get("contracts"))
    if contracts is None:
        flags |= TradeFlags.MISSING_CONTRACTS
        if contract_size is not None and contract_size > 0:
            computed = amount / contract_size
            if math.isfinite(computed) and computed > 0:
                contracts = computed
    elif contracts <= 0:
        contracts = None
        flags |= TradeFlags.MISSING_CONTRACTS

    if raw.get("block_trade_id") is not None or raw.get("block_rfq_id") is not None:
        flags |= TradeFlags.IS_BLOCK
    if raw.get("combo_id") is not None:
        flags |= TradeFlags.IS_COMBO
    if bool(raw.get("liquidation")):
        flags |= TradeFlags.IS_LIQUIDATION

    tick_dir = _int_or_none(raw.get("tick_direction"))
    if tick_dir is not None and not (-128 <= tick_dir <= 127):
        tick_dir = None

    return {
        "timestamp_ms": int(timestamp_ms),
        "instrument_id": int(instrument_id),
        "trade_seq": int(trade_seq),
        "trade_id_hash": _hash_trade_id(raw.get("trade_id")),
        "price_btc": float(price),
        "mark_price_btc": mark_price,
        "iv_pct": iv,
        "index_price_usd": index_price,
        "amount_base": float(amount),
        "contracts": contracts,
        "direction": _direction_code(raw.get("direction")),
        "tick_direction": tick_dir,
        "flags": int(flags),
        "dataset_version_id": 1,
    }


def merge_and_write_trade_day(
    storage: Path,
    currency: str,
    day: date,
    new_rows: list[dict[str, Any]],
    *,
    merge_existing: bool,
) -> dict[str, Any]:
    """Deduplicate, sort, and atomically write one UTC day of canonical trades."""
    ccy = str(currency).upper()
    target = partition_file(trades_dir_for_currency(storage, ccy), day)
    schema = canonical_trade_schema()
    field_names = [f.name for f in schema]
    by_key: dict[tuple[int, int], dict[str, Any]] = {}

    existing_count = 0
    if merge_existing and target.is_file():
        old_table = pq.ParquetFile(target).read()
        for row in old_table.to_pylist():
            rec = {k: row.get(k) for k in field_names}
            key = (int(rec["instrument_id"]), int(rec["trade_seq"]))
            by_key[key] = rec
            existing_count += 1

    for row in new_rows:
        rec = {k: row.get(k) for k in field_names}
        key = (int(rec["instrument_id"]), int(rec["trade_seq"]))
        by_key[key] = rec

    if not by_key:
        return {"day": day.isoformat(), "written": False, "rows": 0, "existing_rows": existing_count, "bytes": 0}

    sorted_rows = sorted(
        by_key.values(),
        key=lambda r: (int(r["timestamp_ms"]), int(r["instrument_id"]), int(r["trade_seq"])),
    )
    table = pa.Table.from_pylist(sorted_rows, schema=schema)
    size_bytes = atomic_write_parquet(table, target, compression="zstd", compression_level=6)
    return {
        "day": day.isoformat(),
        "written": True,
        "rows": len(sorted_rows),
        "existing_rows": existing_count,
        "new_rows": len(new_rows),
        "bytes": size_bytes,
        "min_ts_ms": int(sorted_rows[0]["timestamp_ms"]),
        "max_ts_ms": int(sorted_rows[-1]["timestamp_ms"]),
    }


def _load_instruments_for_snapshot(path: Path) -> dict[int, Instrument]:
    rows = pq.ParquetFile(path).read(
        columns=["instrument_id", "expiry_timestamp_ms", "strike_usd", "option_type"]
    ).to_pylist()
    instruments: dict[int, Instrument] = {}
    for row in rows:
        inst = Instrument(
            instrument_id=int(row["instrument_id"]),
            expiry_timestamp_ms=int(row["expiry_timestamp_ms"]),
            strike_usd=float(row["strike_usd"]),
            option_type=int(row["option_type"]),
        )
        if inst.option_type not in (-1, 1) or inst.strike_usd <= 0:
            continue
        instruments[inst.instrument_id] = inst
    return instruments


def _snapshot_metadata(config: DeribitConfig, currency: str) -> dict[bytes, bytes]:
    ccy = str(currency).upper()
    dataset_version = DATASET_VERSION if ccy == "BTC" else f"deribit_{ccy.lower()}_options_v1"
    source_dataset_id = RAW_TRADE_DATASET_ID if ccy == "BTC" else f"deribit_{ccy.lower()}_options_v1_compact_liquid"
    meta = {
        "dataset_version": dataset_version,
        "snapshot_version": SNAPSHOT_VERSION,
        "universe_version": UNIVERSE_VERSION,
        "pricing_version": PRICING_VERSION,
        "source_dataset_id": source_dataset_id,
        "config_hash": config.config_hash,
        "timestamp_window": "(t-5m,t] UTC",
        "premium_currency": ccy,
        "index_and_strike_currency": "USD",
        "iv_unit": "percent",
        "model_delta_convention": "signed_black_selection_delta_index_proxy_v1",
        "quality_flags": json.dumps({flag.name: int(flag) for flag in SnapshotQualityFlags}, sort_keys=True),
    }
    return {k.encode("utf-8"): v.encode("utf-8") for k, v in meta.items()}


def rebuild_snapshot_5m_days(
    storage: Path,
    currency: str,
    start_day: date,
    end_day: date,
    *,
    overwrite_days: set[date] | None = None,
    config_path: Path = DERIBIT_CONFIG_PATH,
) -> dict[str, Any]:
    """Rebuild compact 5m snapshot partitions reusing DeribitSnapshot5mBuilder logic verbatim."""
    ccy = str(currency).upper()
    overwrite = set(overwrite_days or set())
    config = load_deribit_config(config_path)
    builder = DeribitSnapshot5mBuilder(config)

    trades_root = trades_dir_for_currency(storage, ccy)
    snap_root = snapshot_dir_for_currency(storage, ccy)
    inst_path = instrument_path_for_currency(storage, ccy)
    if not inst_path.is_file():
        raise SnapshotBuildError(f"missing instrument dimension: {inst_path}")

    files_by_day: dict[date, list[Path]] = defaultdict(list)
    for p in sorted(trades_root.rglob("*.parquet")):
        if not p.is_file() or p.name.endswith(".tmp"):
            continue
        day = _parse_partition_day(p)
        if day is not None:
            files_by_day[day].append(p)

    if not files_by_day:
        return {"currency": ccy, "days_written": 0, "rows_written": 0, "bytes_written": 0}

    instruments = _load_instruments_for_snapshot(inst_path)
    state = _SnapshotState(expiry_by_instrument={k: v.expiry_timestamp_ms for k, v in instruments.items()})
    replay_start = start_day - timedelta(days=3)

    # Determine raw max timestamp from the latest available trade partition up to end_day.
    relevant_days = [d for d in sorted(files_by_day) if d <= end_day]
    if not relevant_days:
        return {"currency": ccy, "days_written": 0, "rows_written": 0, "bytes_written": 0}
    last_trade_day = relevant_days[-1]
    last_ts_values: list[int] = []
    for p in files_by_day[last_trade_day]:
        col = pq.ParquetFile(p).read(columns=["timestamp_ms"])["timestamp_ms"].to_pylist()
        if col:
            last_ts_values.append(max(int(x) for x in col))
    raw_max_ms = max(last_ts_values) if last_ts_values else (_day_start_ms(last_trade_day) + DAY_MS - 1)
    raw_max_day = _utc_date_from_ms(raw_max_ms)

    meta = _snapshot_metadata(config, ccy)
    schema = snapshot_5m_schema()
    days_written = 0
    rows_written = 0
    bytes_written = 0
    con: duckdb.DuckDBPyConnection | None = None
    tmp_dir = Path(storage) / "_tmp" / "duckdb" / "deribit_options_live"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    # Keep _tmp accessible only to bobby; never break storage ACLs.

    try:
        for idx, current_day in enumerate(_date_range(replay_start, end_day), start=1):
            if con is None or (idx - 1) % 31 == 0:
                if con is not None:
                    con.close()
                    gc.collect()
                con = duckdb.connect(database=":memory:")
                con.execute("SET threads = 2")
                con.execute("SET memory_limit = '768MB'")
                con.execute("SET preserve_insertion_order = false")
                con.execute("SET TimeZone = 'UTC'")
                con.execute("SET temp_directory = ?", [str(tmp_dir)])

            target = partition_file(snap_root, current_day)
            is_requested = current_day >= start_day
            should_emit = is_requested and (current_day in overwrite or not target.exists())
            day_end_ms = _day_start_ms(current_day) + DAY_MS - INTERVAL_MS
            if current_day == raw_max_day:
                day_end_ms = min(day_end_ms, _ceil_bucket(raw_max_ms))
            elif current_day > raw_max_day:
                # No trades exist beyond raw_max_day; stop emitting past the final observed day.
                continue

            rows, expiries_by_timestamp = builder._process_day(
                con,
                current_day=current_day,
                day_end_ms=day_end_ms,
                state=state,
                instruments=instruments,
                files_by_day=files_by_day,
                emit=should_emit,
            )
            if should_emit and rows:
                builder._validate_day_rows(rows, expiries_by_timestamp, instruments)
                table = pa.Table.from_pylist(rows, schema=schema).replace_schema_metadata(meta)
                written_bytes = atomic_write_parquet(
                    table,
                    target,
                    compression="zstd",
                    compression_level=6,
                )
                days_written += 1
                rows_written += len(rows)
                bytes_written += written_bytes
                if days_written == 1 or days_written % 50 == 0:
                    LOGGER.info(
                        "deribit_snapshot_5m_progress currency=%s day=%s days_written=%d rows_written=%d bytes_written=%d",
                        ccy,
                        current_day.isoformat(),
                        days_written,
                        rows_written,
                        bytes_written,
                    )
            if idx % 15 == 0:
                gc.collect()
                try:
                    pa.default_memory_pool().release_unused()
                except Exception:
                    pass
    finally:
        if con is not None:
            con.close()
        gc.collect()
        try:
            pa.default_memory_pool().release_unused()
        except Exception:
            pass

    return {
        "currency": ccy,
        "start_day": start_day.isoformat(),
        "end_day": end_day.isoformat(),
        "days_written": days_written,
        "rows_written": rows_written,
        "bytes_written": bytes_written,
    }


def _scan_latest_bounds(root: Path) -> tuple[date, int, int]:
    files = sorted(p for p in root.rglob("*.parquet") if p.is_file() and not p.name.endswith(".tmp"))
    if not files:
        raise RuntimeError(f"no parquet files found under {root}")
    last_file = files[-1]
    last_day = _parse_partition_day(last_file)
    if last_day is None:
        raise RuntimeError(f"invalid hive date path: {last_file}")
    col = pq.ParquetFile(last_file).read(columns=["timestamp_ms"])["timestamp_ms"].to_pylist()
    if not col:
        raise RuntimeError(f"empty final partition: {last_file}")
    return last_day, min(int(x) for x in col), max(int(x) for x in col)


def update_btc_release_manifest_coverage(storage: Path) -> dict[str, Any]:
    """Update BTC Deribit coverage fields in release_manifest.json under F4_RUN_LOCK_PATH -> MANIFEST_LOCK."""
    trades_root = trades_dir_for_currency(storage, "BTC")
    snap_root = snapshot_dir_for_currency(storage, "BTC")
    trade_day, _, trade_max_ms = _scan_latest_bounds(trades_root)
    _, _, snap_max_ms = _scan_latest_bounds(snap_root)

    trade_max_iso = utc_iso_from_ms(trade_max_ms, include_microseconds=True)
    snap_max_iso = utc_iso_from_ms(snap_max_ms, include_microseconds=False)

    with exclusive_lock(F4_RUN_LOCK_PATH, blocking=True):
        with exclusive_lock(MANIFEST_LOCK, blocking=True):
            manifest = validate_accepted_release_manifest(read_release_manifest(storage))
            updated: list[str] = []
            for entry in manifest["datasets"]:
                ds_id = entry.get("dataset_id")
                if ds_id == BTC_TRADE_DATASET_ID:
                    entry["coverage"]["max_partition_date"] = trade_day.isoformat()
                    entry["coverage"]["max_timestamp_utc"] = trade_max_iso
                    updated.append(ds_id)
                elif ds_id == BTC_SNAPSHOT_DATASET_ID:
                    entry["coverage"]["max_timestamp_utc"] = snap_max_iso
                    updated.append(ds_id)
            if set(updated) != {BTC_TRADE_DATASET_ID, BTC_SNAPSHOT_DATASET_ID}:
                raise RuntimeError(f"missing expected BTC Deribit dataset entries in manifest: {updated}")
            validate_accepted_release_manifest(manifest)
            write_release_manifest(storage, manifest)
            meta_dir = Path(storage) / "_primus_metadata"
            grant_read_ancestors(meta_dir / "release_manifest.json", stop_at=Path(storage))

    LOGGER.info(
        "deribit_btc_manifest_updated trade_max_day=%s trade_max_utc=%s snap_max_utc=%s",
        trade_day.isoformat(),
        trade_max_iso,
        snap_max_iso,
    )
    return {
        "trade_max_partition_date": trade_day.isoformat(),
        "trade_max_timestamp_utc": trade_max_iso,
        "snapshot_max_timestamp_utc": snap_max_iso,
        "datasets_updated": sorted(updated),
    }


def _collect_currency_summary(storage: Path, currency: str) -> dict[str, Any]:
    ccy = str(currency).upper()
    t_root = trades_dir_for_currency(storage, ccy)
    s_root = snapshot_dir_for_currency(storage, ccy)
    i_path = instrument_path_for_currency(storage, ccy)

    def _stat_tree(root: Path) -> dict[str, Any]:
        files = sorted(p for p in root.rglob("*.parquet") if p.is_file() and not p.name.endswith(".tmp"))
        if not files:
            return {"files": 0, "rows": 0, "bytes": 0, "first_day": None, "last_day": None}
        total_rows = 0
        total_bytes = 0
        for p in files:
            pf = pq.ParquetFile(p)
            total_rows += int(pf.metadata.num_rows)
            total_bytes += int(p.stat().st_size)
        first_day = _parse_partition_day(files[0])
        last_day = _parse_partition_day(files[-1])
        return {
            "files": len(files),
            "rows": total_rows,
            "bytes": total_bytes,
            "first_day": first_day.isoformat() if first_day else None,
            "last_day": last_day.isoformat() if last_day else None,
        }

    inst_rows = int(pq.ParquetFile(i_path).metadata.num_rows) if i_path.is_file() else 0
    inst_bytes = int(i_path.stat().st_size) if i_path.is_file() else 0
    return {
        "currency": ccy,
        "instruments": {"path": str(i_path), "rows": inst_rows, "bytes": inst_bytes},
        "trades": _stat_tree(t_root),
        "snapshot_5m": _stat_tree(s_root),
    }


def sync_currency(
    storage: Path,
    currency: str,
    *,
    start_day: date | None,
    end_day: date,
    merge_existing_start: bool,
    session: DeribitPublicSession,
    skip_existing_trades: bool = False,
) -> dict[str, Any]:
    ccy = str(currency).upper()
    t_root = trades_dir_for_currency(storage, ccy)
    if start_day is None:
        latest = latest_partition_day(t_root)
        if latest is not None:
            start_day = latest
            merge_existing_start = True
        elif ccy == "BTC":
            start_day = BTC_EXISTING_LAST_DAY
            merge_existing_start = True
        else:
            start_day = ETH_HISTORY_FLOOR_DAY

    instruments = sync_instruments(storage, ccy, session)
    inst_dirty = False
    days_fetched = 0
    trades_written = 0
    rows_written = 0
    bytes_written = 0
    dropped_trades = 0
    synthesized_instruments = 0
    overwrite_snap_days: set[date] = set()

    for idx, day in enumerate(_date_range(start_day, end_day), start=1):
        target = partition_file(t_root, day)
        merge_this_day = (day == start_day and merge_existing_start) or (day == end_day) or (day == end_day - timedelta(days=1) and merge_existing_start)
        if skip_existing_trades and target.is_file() and not merge_this_day:
            overwrite_snap_days.add(day) if not partition_file(snapshot_dir_for_currency(storage, ccy), day).is_file() else None
            continue

        raw_trades = fetch_trades_for_utc_day(session, ccy, day)
        days_fetched += 1
        norm_rows: list[dict[str, Any]] = []
        for raw in raw_trades:
            inst_name = str(raw.get("instrument_name") or "").upper()
            inst = instruments.get(inst_name)
            if inst is None:
                inst, created = ensure_instrument_from_trade(instruments, inst_name, ccy)
                if created:
                    inst_dirty = True
                    synthesized_instruments += 1
            if inst is None:
                dropped_trades += 1
                continue
            row = normalize_raw_trade(raw, inst)
            if row is None:
                dropped_trades += 1
                continue
            norm_rows.append(row)

        res = merge_and_write_trade_day(storage, ccy, day, norm_rows, merge_existing=merge_this_day)
        if res["written"]:
            trades_written += 1
            rows_written += int(res["rows"])
            bytes_written += int(res["bytes"])
            overwrite_snap_days.add(day)

        if idx == 1 or idx % 25 == 0 or day == end_day:
            LOGGER.info(
                "deribit_trades_sync_progress currency=%s day=%s fetched=%d/%d day_rows=%d total_rows=%d dropped=%d synthesized_inst=%d reqs=%d",
                ccy,
                day.isoformat(),
                idx,
                (end_day - start_day).days + 1,
                int(res["rows"]),
                rows_written,
                dropped_trades,
                synthesized_instruments,
                session.request_count,
            )

    if inst_dirty:
        write_instruments_table(instruments, instrument_path_for_currency(storage, ccy))
        LOGGER.info("deribit_instruments_persisted_synthesized currency=%s count=%d", ccy, synthesized_instruments)

    snap_result = rebuild_snapshot_5m_days(
        storage,
        ccy,
        start_day,
        end_day,
        overwrite_days=overwrite_snap_days,
    )
    return {
        "currency": ccy,
        "start_day": start_day.isoformat(),
        "end_day": end_day.isoformat(),
        "days_fetched": days_fetched,
        "trade_days_written": trades_written,
        "trade_rows_written": rows_written,
        "trade_bytes_written": bytes_written,
        "dropped_trades": dropped_trades,
        "synthesized_instruments": synthesized_instruments,
        "snapshot_5m": snap_result,
        "summary": _collect_currency_summary(storage, ccy),
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Deribit options Cấp 1 historical trades + 5m snapshot sync")
    parser.add_argument("--currencies", default="BTC,ETH", help="Comma-separated currencies (default: BTC,ETH)")
    parser.add_argument("--start-day", default=None, help="UTC start day YYYY-MM-DD (optional)")
    parser.add_argument("--end-day", default=None, help="UTC end day YYYY-MM-DD (default: today UTC)")
    parser.add_argument("--merge-existing-start", action="store_true", help="Merge start-day with existing parquet")
    parser.add_argument("--skip-existing-trades", action="store_true", help="Resume by skipping already-written non-boundary days")
    parser.add_argument("--daily", action="store_true", help="Refresh yesterday..today UTC incrementally")
    parser.add_argument("--rps", type=float, default=8.0, help="Max requests per second (default: 8.0)")
    parser.add_argument("--no-update-manifest", action="store_true", help="Skip updating BTC release_manifest.json coverage")
    parser.add_argument("--storage", default=str(PHYSICAL_STORAGE), help="Physical storage root")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)sZ %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    args = _parse_args(argv)
    storage = Path(args.storage)
    today_utc = datetime.now(timezone.utc).date()
    end_day = date.fromisoformat(args.end_day) if args.end_day else today_utc
    currencies = [item.strip().upper() for item in args.currencies.split(",") if item.strip()]

    if args.daily:
        start_day = today_utc - timedelta(days=1)
        merge_existing_start = True
    else:
        start_day = date.fromisoformat(args.start_day) if args.start_day else None
        merge_existing_start = bool(args.merge_existing_start)

    STATE_ROOT.mkdir(parents=True, exist_ok=True)
    lock_path = STATE_ROOT / "trades_sync.lock"
    session = DeribitPublicSession(requests_per_second=float(args.rps))
    results: dict[str, Any] = {}

    with exclusive_lock(lock_path, blocking=True):
        for ccy in currencies:
            results[ccy] = sync_currency(
                storage,
                ccy,
                start_day=start_day,
                end_day=end_day,
                merge_existing_start=merge_existing_start,
                session=session,
                skip_existing_trades=bool(args.skip_existing_trades),
            )

        manifest_update: dict[str, Any] | None = None
        if "BTC" in currencies and not args.no_update_manifest:
            manifest_update = update_btc_release_manifest_coverage(storage)

        status_path = storage / "options" / "deribit" / "_metadata" / "deribit_options_live_status.json"
        prior_status: dict[str, Any] = {}
        if status_path.is_file():
            try:
                prior_status = json.loads(status_path.read_text(encoding="utf-8"))
            except Exception:
                prior_status = {}
        currencies_status = dict(prior_status.get("currencies") or {})
        for ccy, info in results.items():
            currencies_status[ccy] = info["summary"]
        status_payload = {
            "updated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "api_retention_floor_utc": "2024-11-21T00:00:00Z",
            "api_retention_note": "Free public history.deribit.com returns 0 trades for <= 2024-11-20; BTC preserves archived 2016-12-01..2026-09-01 history.",
            "currencies": currencies_status,
            "last_run": {
                "end_day": end_day.isoformat(),
                "daily": bool(args.daily),
                "total_http_requests": session.request_count,
                "manifest_update": manifest_update,
                "results": {k: {rk: rv for rk, rv in v.items() if rk != "summary"} for k, v in results.items()},
            },
        }
        atomic_write_json(status_path, status_payload, acl_stop_at=storage)

    print(json.dumps(status_payload, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
