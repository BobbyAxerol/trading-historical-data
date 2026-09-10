"""Phase 9 bounded, disposable 1m near-ATM Deribit snapshot cache.

This module consumes only the accepted frozen BTC/V1 canonical trade tape.  It
does not call Deribit, update a checkpoint, rewrite canonical data, publish a
reader-manifest dataset, or create a full-history 1m store.  Each explicit
request is capped to a small experiment window and lands only below the
configured ``storage/_cache`` subtree, where the Phase 9 TTL/LRU lifecycle
owns it.
"""

from __future__ import annotations

import contextlib
import gc
import hashlib
import json
import math
import os
import shutil
import tempfile
from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from collectors.common.env import data_root, state_root
from collectors.common.locks import FileLock
from collectors.common.manifest import utc_now_iso
from collectors.deribit.cleanup import DeribitSnapshot1mCacheLifecycle
from collectors.deribit.config import DeribitConfig
from collectors.deribit.instruments import instrument_dimension_path
from collectors.deribit.parquet_parts import publish_existing_file_atomic
from collectors.deribit.pricing import AnchoredIvPricingAdapter, YEAR_SECONDS, anchored_relative_reprice
from collectors.deribit.schema import DATASET_VERSION, SNAPSHOT_1M_COLUMNS, TradeFlags, snapshot_1m_schema
from collectors.deribit.snapshot_5m import MARK_SOURCE_MASK, SnapshotQualityFlags
from storage_manifest import assert_loader_compatible, read_release_manifest, release_manifest_path


RAW_TRADE_DATASET_ID = "deribit_btc_options_v1_compact_liquid"
LOADER_CONTRACT_VERSION = "hmd-loader-v1"
CACHE_PROFILE_VERSION = "near_atm_1m_v1"
CACHE_SCHEMA_VERSION = "near_atm_1m_cache_schema_v1"
INTERVAL_MS = 60 * 1000
DAY_MS = 24 * 60 * 60 * 1000
HARD_MAX_REQUEST_DAYS = 7
DEFAULT_DUCKDB_MEMORY_MB = 3072
DEFAULT_DUCKDB_THREADS = 6
DEFAULT_MIN_FREE_GIB = 32


class Snapshot1mCacheError(RuntimeError):
    """A Phase 9 cache request cannot safely proceed."""


@dataclass(frozen=True)
class Snapshot1mCacheOptions:
    """Explicitly bounded request settings for a disposable experiment."""

    start_day: date | None = None
    end_day: date | None = None
    duckdb_memory_limit_mb: int = DEFAULT_DUCKDB_MEMORY_MB
    duckdb_threads: int = DEFAULT_DUCKDB_THREADS
    minimum_free_gib: int = DEFAULT_MIN_FREE_GIB


@dataclass(frozen=True)
class _Instrument:
    instrument_id: int
    expiry_timestamp_ms: int
    strike_usd: float
    option_type: int


@dataclass(frozen=True)
class _Anchor:
    timestamp_ms: int
    mark_price_btc: float
    index_price_usd: float
    iv_pct: float


@dataclass(frozen=True)
class _Candidate:
    instrument: _Instrument
    mark_price_btc: float
    index_price_usd: float
    iv_pct: float
    model_delta: float
    anchor_age_seconds: int
    quality_flags: int
    bar: dict[str, Any]


@dataclass
class _MinuteState:
    anchors: dict[int, _Anchor]
    global_index_price: float | None = None
    global_index_timestamp_ms: int | None = None


def _day_start_ms(value: date) -> int:
    return int(datetime(value.year, value.month, value.day, tzinfo=timezone.utc).timestamp() * 1000)


def _date_range(start_day: date, end_day: date) -> list[date]:
    values: list[date] = []
    current = start_day
    while current <= end_day:
        values.append(current)
        current += timedelta(days=1)
    return values


def _parse_partition_day(path: Path) -> date | None:
    values: dict[str, int] = {}
    for parent in path.parents:
        if "=" not in parent.name:
            continue
        key, raw = parent.name.split("=", 1)
        if key not in {"year", "month", "day"}:
            continue
        try:
            values[key] = int(raw)
        except ValueError:
            return None
        if len(values) == 3:
            try:
                return date(values["year"], values["month"], values["day"])
            except ValueError:
                return None
    return None


def _schema_types(schema: pa.Schema) -> list[tuple[str, str]]:
    return [(field.name, str(field.type)) for field in schema]


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, sort_keys=True, default=str)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


class DeribitSnapshot1mCacheBuilder:
    """Build a small near-ATM 1m cache from a bounded raw partition window."""

    def __init__(self, config: DeribitConfig, *, options: Snapshot1mCacheOptions | None = None):
        self.config = config
        self.options = options or Snapshot1mCacheOptions()
        self.profile = dict(config.raw["snapshot_1m"])
        self.pricing = dict(config.raw["pricing"])
        self._validate_profile()
        self.pricer = AnchoredIvPricingAdapter()
        self._manifest_sha256: str | None = None

    @property
    def start_day(self) -> date:
        if self.options.start_day is None:
            raise Snapshot1mCacheError("Phase 9 requires an explicit --start YYYY-MM-DD")
        return self.options.start_day

    @property
    def end_day(self) -> date:
        if self.options.end_day is None:
            raise Snapshot1mCacheError("Phase 9 requires an explicit --end YYYY-MM-DD")
        return self.options.end_day

    @property
    def days(self) -> list[date]:
        values = _date_range(self.start_day, self.end_day)
        if len(values) > HARD_MAX_REQUEST_DAYS:
            raise Snapshot1mCacheError(
                f"Phase 9 request exceeds its hard {HARD_MAX_REQUEST_DAYS}-day experiment cap; split the request"
            )
        return values

    @property
    def request_id(self) -> str:
        payload = {
            "cache_profile": CACHE_PROFILE_VERSION,
            "cache_schema": CACHE_SCHEMA_VERSION,
            "config_hash": self.config.config_hash,
            "currency": self.config.currency,
            "end_day": self.end_day.isoformat(),
            "raw_dataset_id": RAW_TRADE_DATASET_ID,
            "start_day": self.start_day.isoformat(),
            "version": self.config.version,
        }
        return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()[:20]

    @property
    def request_root(self) -> Path:
        return (
            self.config.snapshot_1m_root
            / f"version={self.config.version}"
            / f"currency={self.config.currency}"
            / f"profile={CACHE_PROFILE_VERSION}"
            / f"request={self.request_id}"
        )

    @property
    def evidence_path(self) -> Path:
        return (
            state_root()
            / "deribit_options"
            / f"version={self.config.version}"
            / "phase_9_snapshot_1m"
            / f"request-{self.request_id}.json"
        )

    @property
    def anchor_ttl_ms(self) -> int:
        return int(self.profile["anchor_ttl_minutes"]) * 60 * 1000

    def preflight(self) -> dict[str, Any]:
        """Read-only request gate; it cannot publish or populate a cache."""

        if self.end_day < self.start_day:
            raise Snapshot1mCacheError("Phase 9 --end must not precede --start")
        request_days = self.days
        cache_root = self._assert_cache_root()
        storage = data_root()
        raw_contract = assert_loader_compatible(
            storage,
            dataset_id=RAW_TRADE_DATASET_ID,
            loader_contract_version=LOADER_CONTRACT_VERSION,
        )
        manifest = read_release_manifest(storage)
        if manifest.get("status") != "pass":
            raise Snapshot1mCacheError(f"Phase 9 requires accepted raw release manifest, found {manifest.get('status')!r}")
        manifest_path = release_manifest_path(storage)
        self._manifest_sha256 = self._sha256(manifest_path)
        dimension = instrument_dimension_path(self.config)
        if not dimension.is_file():
            raise Snapshot1mCacheError(f"missing accepted Deribit instrument dimension: {dimension}")
        usage = shutil.disk_usage(storage)
        minimum = max(1, int(self.options.minimum_free_gib)) * 1024**3
        if usage.free < minimum:
            raise Snapshot1mCacheError(
                f"Phase 9 requires at least {self.options.minimum_free_gib} GiB free; found {usage.free / (1024**3):.2f} GiB"
            )
        source_inventory = {
            item.isoformat(): len(self._source_files_for_day(item))
            for item in request_days
        }
        lifecycle = DeribitSnapshot1mCacheLifecycle(self.config).run(confirm=False)
        return {
            "status": "ok",
            "phase": "Phase 9",
            "raw_dataset_id": RAW_TRADE_DATASET_ID,
            "raw_contract": raw_contract,
            "raw_manifest_sha256": self._manifest_sha256,
            "config_hash": self.config.config_hash,
            "cache_profile": CACHE_PROFILE_VERSION,
            "cache_schema": CACHE_SCHEMA_VERSION,
            "cache_root": self.config.to_storage_reference(cache_root),
            "request_root": self.config.to_storage_reference(self.request_root),
            "request_id": self.request_id,
            "start_day": self.start_day.isoformat(),
            "end_day": self.end_day.isoformat(),
            "days": len(request_days),
            "source_files_by_day": source_inventory,
            "instrument_dimension": self.config.to_storage_reference(dimension),
            "free_bytes": int(usage.free),
            "cache_lifecycle_before": lifecycle,
            "non_goals": [
                "No Deribit API call",
                "No canonical or Phase 7 snapshot rewrite",
                "No release-manifest change",
                "No shared reader endpoint",
                "No persistent full-history 1m dataset",
            ],
        }

    def run(self) -> dict[str, Any]:
        """Populate exactly one bounded experimental request and validate it."""

        preflight: dict[str, Any] | None = None
        day_reports: list[dict[str, Any]] = []
        try:
            preflight = self.preflight()
            instruments = self._load_instruments()
            with FileLock("deribit_phase_9_snapshot_1m_cache"):
                for current_day in self.days:
                    target = self._part_path(current_day)
                    if target.exists():
                        rows = self._validate_existing_part(target, current_day, instruments)
                        day_reports.append(
                            {
                                "day": current_day.isoformat(),
                                "status": "already_cached",
                                "rows": rows,
                                "bytes": int(target.stat().st_size),
                                "relative_path": self.config.to_storage_reference(target),
                            }
                        )
                        continue
                    rows = self._build_day(current_day, instruments)
                    self._validate_rows(rows, current_day, instruments)
                    output = self._write_day(current_day, rows)
                    day_reports.append(
                        {
                            "day": current_day.isoformat(),
                            "status": "built",
                            "rows": len(rows),
                            "bytes": int(output["bytes"]),
                            "checksum": output["checksum"],
                            "relative_path": self.config.to_storage_reference(Path(output["path"])),
                        }
                    )
                    self._release_memory()

                validation = self.validate(instruments=instruments)
                if validation["status"] != "ok":
                    raise Snapshot1mCacheError("Phase 9 validation failed; cache is not accepted for experiment use")
                lifecycle = DeribitSnapshot1mCacheLifecycle(self.config).run(confirm=True)
                missing = [str(self._part_path(item)) for item in self.days if not self._part_path(item).is_file()]
                if missing:
                    raise Snapshot1mCacheError(
                        "Phase 9 LRU budget evicted the request being built; narrow the experiment before retrying: " + ", ".join(missing)
                    )
        except BaseException as exc:
            blocked = {
                "status": "blocked",
                "phase": "Phase 9",
                "request_id": self.request_id,
                "start_day": self.start_day.isoformat(),
                "end_day": self.end_day.isoformat(),
                "error_type": type(exc).__name__,
                "error": str(exc),
            }
            if preflight is not None:
                blocked["preflight"] = preflight
            try:
                self._write_evidence(blocked)
            except Exception:
                # Preserve the original gate/build exception; a state-root
                # failure must not disguise the causal failure in the CLI.
                pass
            self._release_memory()
            raise

        result = {
            "status": "ok",
            "phase": "Phase 9",
            "request_id": self.request_id,
            "cache_profile": CACHE_PROFILE_VERSION,
            "cache_schema": CACHE_SCHEMA_VERSION,
            "start_day": self.start_day.isoformat(),
            "end_day": self.end_day.isoformat(),
            "request_root": self.config.to_storage_reference(self.request_root),
            "evidence_path": str(self.evidence_path),
            "preflight": preflight,
            "days": day_reports,
            "validation": validation,
            "cache_lifecycle_after": lifecycle,
            "non_goals": preflight["non_goals"],
        }
        self._write_evidence(result)
        self._release_memory()
        return result

    def validate(self, *, instruments: dict[int, _Instrument] | None = None) -> dict[str, Any]:
        """Validate only this bounded cache request, never the whole cache root."""

        instruments = instruments or self._load_instruments()
        expected = _schema_types(snapshot_1m_schema())
        rows_total = 0
        bytes_total = 0
        rows_per_timestamp = 0
        expiries_per_timestamp = 0
        min_timestamp: int | None = None
        max_timestamp: int | None = None
        errors: list[str] = []
        files: list[Path] = []
        for current_day in self.days:
            path = self._part_path(current_day)
            if not path.is_file():
                errors.append(f"missing cache part: {path}")
                continue
            files.append(path)
            try:
                parquet = pq.ParquetFile(path)
                if _schema_types(parquet.schema_arrow) != expected:
                    raise Snapshot1mCacheError(f"cache schema mismatch: {path}")
                self._validate_metadata(parquet.schema_arrow, path)
                rows = parquet.read().to_pylist()
                summary = self._validate_rows(rows, current_day, instruments)
                rows_total += len(rows)
                bytes_total += int(path.stat().st_size)
                rows_per_timestamp = max(rows_per_timestamp, int(summary["max_rows_per_timestamp"]))
                expiries_per_timestamp = max(expiries_per_timestamp, int(summary["max_expiries_per_timestamp"]))
                if summary["min_timestamp_ms"] is not None:
                    min_timestamp = summary["min_timestamp_ms"] if min_timestamp is None else min(min_timestamp, summary["min_timestamp_ms"])
                    max_timestamp = summary["max_timestamp_ms"] if max_timestamp is None else max(max_timestamp or 0, summary["max_timestamp_ms"])
            except (OSError, Snapshot1mCacheError, ValueError) as exc:
                errors.append(str(exc))
        return {
            "status": "ok" if not errors else "blocked",
            "phase": "Phase 9",
            "request_id": self.request_id,
            "files": len(files),
            "rows": rows_total,
            "bytes": bytes_total,
            "min_timestamp_ms": min_timestamp,
            "max_timestamp_ms": max_timestamp,
            "max_rows_per_timestamp": rows_per_timestamp,
            "max_expiries_per_timestamp": expiries_per_timestamp,
            "errors": errors,
        }

    def _validate_profile(self) -> None:
        if self.profile.get("persistent_full_history") is not False or self.profile.get("build_on_demand") is not True:
            raise Snapshot1mCacheError("Phase 9 requires persistent_full_history=false and build_on_demand=true")
        if not 1 <= int(self.profile["max_dte_days"]) <= 2:
            raise Snapshot1mCacheError("Phase 9 max_dte_days must be in [1, 2]")
        if not 0.0 <= float(self.profile["min_abs_delta"]) <= float(self.profile["max_abs_delta"]) <= 1.0:
            raise Snapshot1mCacheError("Phase 9 delta bounds are invalid")
        if not 0 <= int(self.profile["atm_strikes_each_side"]) <= 2:
            raise Snapshot1mCacheError("Phase 9 atm_strikes_each_side must be in [0, 2]")
        if not 1 <= int(self.profile["max_expiries"]) <= 2:
            raise Snapshot1mCacheError("Phase 9 max_expiries must be in [1, 2]")
        if not 1 <= int(self.profile["max_rows_per_timestamp"]) <= 20:
            raise Snapshot1mCacheError("Phase 9 max_rows_per_timestamp must be in [1, 20]")
        if not 1 <= int(self.profile["anchor_ttl_minutes"]) <= 30:
            raise Snapshot1mCacheError("Phase 9 anchor_ttl_minutes must be in [1, 30]")

    def _assert_cache_root(self) -> Path:
        root = self.config.snapshot_1m_root.resolve()
        allowed = (data_root() / "_cache" / "deribit_options" / "snapshot_1m").resolve()
        try:
            root.relative_to(allowed)
        except ValueError as exc:
            raise Snapshot1mCacheError(f"Phase 9 cache root escapes storage/_cache: {root}") from exc
        return root

    def _source_files_for_day(self, current_day: date) -> list[Path]:
        files: list[Path] = []
        for source_day in (current_day - timedelta(days=1), current_day):
            directory = (
                self.config.canonical_trades_root
                / f"currency={self.config.currency}"
                / f"year={source_day.year:04d}"
                / f"month={source_day.month:02d}"
                / f"day={source_day.day:02d}"
            )
            files.extend(sorted(path for path in directory.glob("*.parquet") if path.is_file() and not path.name.endswith(".tmp")))
        return sorted(set(files))

    def _load_instruments(self) -> dict[int, _Instrument]:
        path = instrument_dimension_path(self.config)
        if not path.is_file():
            raise Snapshot1mCacheError(f"missing accepted Deribit instrument dimension: {path}")
        rows = pq.ParquetFile(path).read(
            columns=["instrument_id", "expiry_timestamp_ms", "strike_usd", "option_type"]
        ).to_pylist()
        instruments: dict[int, _Instrument] = {}
        for row in rows:
            try:
                item = _Instrument(
                    instrument_id=int(row["instrument_id"]),
                    expiry_timestamp_ms=int(row["expiry_timestamp_ms"]),
                    strike_usd=float(row["strike_usd"]),
                    option_type=int(row["option_type"]),
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise Snapshot1mCacheError(f"invalid instrument dimension row: {row!r}") from exc
            if item.instrument_id in instruments or item.option_type not in {-1, 1} or item.strike_usd <= 0.0:
                raise Snapshot1mCacheError(f"invalid or duplicate instrument dimension entry: {item.instrument_id}")
            instruments[item.instrument_id] = item
        if not instruments:
            raise Snapshot1mCacheError("accepted Deribit instrument dimension is empty")
        return instruments

    def _build_day(self, current_day: date, instruments: dict[int, _Instrument]) -> list[dict[str, Any]]:
        day_start = _day_start_ms(current_day)
        day_end = day_start + DAY_MS - INTERVAL_MS
        warm_start = day_start - self.anchor_ttl_ms
        source_files = self._source_files_for_day(current_day)
        if not source_files:
            return []
        with self._duckdb_connection() as con:
            aggregates = self._read_minute_rows(
                con,
                files=source_files,
                start_ms=warm_start,
                end_ms=day_end,
            )
        by_bucket: dict[int, list[dict[str, Any]]] = defaultdict(list)
        for row in aggregates:
            by_bucket[int(row["bucket_ms"])].append(row)

        state = _MinuteState(anchors={})
        rows: list[dict[str, Any]] = []
        for bucket_ms in range(warm_start, day_end + INTERVAL_MS, INTERVAL_MS):
            bar_metrics = self._apply_bucket(state, by_bucket.get(bucket_ms, []), instruments)
            self._prune_anchors(state, bucket_ms)
            if bucket_ms < day_start:
                continue
            rows.extend(self._select_rows(state, bucket_ms, instruments, bar_metrics))
        return rows

    def _read_minute_rows(
        self,
        con: duckdb.DuckDBPyConnection,
        *,
        files: list[Path],
        start_ms: int,
        end_ms: int,
    ) -> list[dict[str, Any]]:
        if not files:
            return []
        regular = (
            f"((flags & {int(TradeFlags.IS_REGULAR)}) = {int(TradeFlags.IS_REGULAR)} "
            f"AND (flags & {int(TradeFlags.IS_BLOCK | TradeFlags.IS_COMBO | TradeFlags.IS_LIQUIDATION)}) = 0)"
        )
        query = f"""
            WITH source AS (
                SELECT timestamp_ms, instrument_id, trade_seq, price_btc,
                       mark_price_btc, iv_pct, index_price_usd, amount_base,
                       direction, flags,
                       CAST(ceil(timestamp_ms / {INTERVAL_MS}.0) AS BIGINT) * {INTERVAL_MS} AS bucket_ms
                FROM read_parquet(?, union_by_name=true)
                WHERE timestamp_ms >= ? AND timestamp_ms <= ?
            ),
            per_instrument AS (
                SELECT bucket_ms, instrument_id,
                       COALESCE(SUM(CASE WHEN {regular} THEN amount_base ELSE 0.0 END), 0.0) AS volume_1m,
                       CAST(COUNT(*) FILTER (WHERE {regular}) AS BIGINT) AS regular_trade_count,
                       COALESCE(SUM(CASE WHEN {regular} AND direction = 1 THEN amount_base ELSE 0.0 END), 0.0) AS buy_volume_1m,
                       COALESCE(SUM(CASE WHEN {regular} AND direction = -1 THEN amount_base ELSE 0.0 END), 0.0) AS sell_volume_1m
                FROM source
                GROUP BY bucket_ms, instrument_id
            ),
            latest_trade AS (
                SELECT bucket_ms, instrument_id, price_btc AS last_trade_price_btc
                FROM source
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY bucket_ms, instrument_id ORDER BY timestamp_ms DESC, trade_seq DESC
                ) = 1
            ),
            latest_anchor AS (
                SELECT bucket_ms, instrument_id, timestamp_ms AS anchor_timestamp_ms,
                       mark_price_btc AS anchor_mark_price_btc,
                       index_price_usd AS anchor_index_price_usd, iv_pct AS anchor_iv_pct
                FROM source
                WHERE {regular}
                  AND mark_price_btc IS NOT NULL AND mark_price_btc > 0
                  AND index_price_usd IS NOT NULL AND index_price_usd > 0
                  AND iv_pct IS NOT NULL AND iv_pct > 0
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY bucket_ms, instrument_id ORDER BY timestamp_ms DESC, trade_seq DESC
                ) = 1
            ),
            index_timestamp AS (
                SELECT bucket_ms, MAX(timestamp_ms) AS global_index_timestamp_ms
                FROM source
                WHERE index_price_usd IS NOT NULL AND index_price_usd > 0
                GROUP BY bucket_ms
            ),
            global_index AS (
                SELECT source.bucket_ms, median(source.index_price_usd) AS global_index_price_usd
                FROM source
                INNER JOIN index_timestamp
                  ON source.bucket_ms = index_timestamp.bucket_ms
                 AND source.timestamp_ms = index_timestamp.global_index_timestamp_ms
                GROUP BY source.bucket_ms
            )
            SELECT per_instrument.bucket_ms, per_instrument.instrument_id,
                   per_instrument.volume_1m, per_instrument.regular_trade_count,
                   per_instrument.buy_volume_1m, per_instrument.sell_volume_1m,
                   latest_trade.last_trade_price_btc,
                   latest_anchor.anchor_timestamp_ms, latest_anchor.anchor_mark_price_btc,
                   latest_anchor.anchor_index_price_usd, latest_anchor.anchor_iv_pct,
                   global_index.global_index_price_usd, index_timestamp.global_index_timestamp_ms
            FROM per_instrument
            LEFT JOIN latest_trade USING (bucket_ms, instrument_id)
            LEFT JOIN latest_anchor USING (bucket_ms, instrument_id)
            LEFT JOIN global_index USING (bucket_ms)
            LEFT JOIN index_timestamp USING (bucket_ms)
            WHERE per_instrument.bucket_ms >= ? AND per_instrument.bucket_ms <= ?
            ORDER BY per_instrument.bucket_ms, per_instrument.instrument_id
        """
        table = con.execute(
            query,
            [[str(path) for path in files], int(start_ms), int(end_ms), int(start_ms), int(end_ms)],
        ).to_arrow_table()
        return table.to_pylist()

    def _apply_bucket(
        self,
        state: _MinuteState,
        aggregates: list[dict[str, Any]],
        instruments: dict[int, _Instrument],
    ) -> dict[int, dict[str, Any]]:
        metrics: dict[int, dict[str, Any]] = {}
        for aggregate in aggregates:
            instrument_id = int(aggregate["instrument_id"])
            if instrument_id not in instruments:
                raise Snapshot1mCacheError(f"canonical trade lacks accepted dimension instrument_id={instrument_id}")
            index_price = aggregate.get("global_index_price_usd")
            index_timestamp = aggregate.get("global_index_timestamp_ms")
            if index_price is not None and index_timestamp is not None:
                state.global_index_price = float(index_price)
                state.global_index_timestamp_ms = int(index_timestamp)
            if aggregate.get("anchor_timestamp_ms") is not None:
                state.anchors[instrument_id] = _Anchor(
                    timestamp_ms=int(aggregate["anchor_timestamp_ms"]),
                    mark_price_btc=float(aggregate["anchor_mark_price_btc"]),
                    index_price_usd=float(aggregate["anchor_index_price_usd"]),
                    iv_pct=float(aggregate["anchor_iv_pct"]),
                )
            metrics[instrument_id] = {
                "volume_1m": float(aggregate.get("volume_1m") or 0.0),
                "trade_count_1m": int(aggregate.get("regular_trade_count") or 0),
                "buy_volume_1m": float(aggregate.get("buy_volume_1m") or 0.0),
                "sell_volume_1m": float(aggregate.get("sell_volume_1m") or 0.0),
                "last_trade_price_btc": self._float_or_none(aggregate.get("last_trade_price_btc")),
            }
        return metrics

    def _prune_anchors(self, state: _MinuteState, bucket_ms: int) -> None:
        stale = [instrument_id for instrument_id, anchor in state.anchors.items() if bucket_ms - anchor.timestamp_ms > self.anchor_ttl_ms]
        for instrument_id in stale:
            state.anchors.pop(instrument_id, None)

    def _fresh_index(self, state: _MinuteState, bucket_ms: int) -> float | None:
        if state.global_index_price is None or state.global_index_timestamp_ms is None:
            return None
        max_age_ms = min(self.anchor_ttl_ms, int(float(self.pricing["index_max_age_minutes"]) * 60 * 1000))
        if bucket_ms - state.global_index_timestamp_ms > max_age_ms:
            return None
        return float(state.global_index_price)

    def _select_rows(
        self,
        state: _MinuteState,
        bucket_ms: int,
        instruments: dict[int, _Instrument],
        bar_metrics: dict[int, dict[str, Any]],
    ) -> list[dict[str, Any]]:
        index_price = self._fresh_index(state, bucket_ms)
        if index_price is None:
            return []
        by_expiry: dict[int, list[_Candidate]] = defaultdict(list)
        for instrument_id, anchor in sorted(state.anchors.items()):
            instrument = instruments.get(instrument_id)
            if instrument is None or instrument.expiry_timestamp_ms <= bucket_ms:
                continue
            dte_days = (instrument.expiry_timestamp_ms - bucket_ms) / DAY_MS
            if dte_days <= 0.0 or dte_days > float(self.profile["max_dte_days"]):
                continue
            result = anchored_relative_reprice(
                self.pricer,
                anchor_mark_price_btc=anchor.mark_price_btc,
                anchor_index_price=anchor.index_price_usd,
                current_index_price=index_price,
                strike=instrument.strike_usd,
                anchor_ttm_years=(instrument.expiry_timestamp_ms - anchor.timestamp_ms) / 1000.0 / YEAR_SECONDS,
                current_ttm_years=(instrument.expiry_timestamp_ms - bucket_ms) / 1000.0 / YEAR_SECONDS,
                iv_pct=anchor.iv_pct,
                option_type=instrument.option_type,
                observed_at_anchor=anchor.timestamp_ms == bucket_ms,
            )
            if result.mark_price_btc is None or result.model_delta is None:
                continue
            abs_delta = abs(float(result.model_delta))
            if not float(self.profile["min_abs_delta"]) <= abs_delta <= float(self.profile["max_abs_delta"]):
                continue
            source_flag = (
                SnapshotQualityFlags.MARK_EXCHANGE_OBSERVED
                if result.source == "exchange_mark_at_trade"
                else SnapshotQualityFlags.MARK_ANCHORED_IV_RECONSTRUCTED
            )
            candidate = _Candidate(
                instrument=instrument,
                mark_price_btc=float(result.mark_price_btc),
                index_price_usd=float(index_price),
                iv_pct=float(anchor.iv_pct),
                model_delta=float(result.model_delta),
                anchor_age_seconds=max(0, int((bucket_ms - anchor.timestamp_ms) // 1000)),
                quality_flags=int(source_flag | SnapshotQualityFlags.REGULAR_ACTIVITY),
                bar=bar_metrics.get(instrument_id, {}),
            )
            by_expiry[instrument.expiry_timestamp_ms].append(candidate)

        selected: list[_Candidate] = []
        expiries = sorted(by_expiry, key=lambda expiry: ((expiry - bucket_ms) / DAY_MS, expiry))[: int(self.profile["max_expiries"])]
        for expiry in expiries:
            selected.extend(self._select_expiry_cluster(by_expiry[expiry], index_price))
        selected = sorted(
            selected,
            key=lambda candidate: (
                candidate.instrument.expiry_timestamp_ms,
                abs(math.log(candidate.instrument.strike_usd / index_price)),
                0 if candidate.instrument.option_type == 1 else 1,
                candidate.instrument.instrument_id,
            ),
        )[: int(self.profile["max_rows_per_timestamp"])]
        return [self._candidate_row(candidate, bucket_ms) for candidate in selected]

    def _select_expiry_cluster(self, candidates: list[_Candidate], index_price: float) -> list[_Candidate]:
        by_strike: dict[float, list[_Candidate]] = defaultdict(list)
        for candidate in candidates:
            by_strike[candidate.instrument.strike_usd].append(candidate)
        strikes = sorted(by_strike)
        if not strikes:
            return []
        atm_index = min(range(len(strikes)), key=lambda value: (abs(math.log(strikes[value] / index_price)), strikes[value]))
        indexes = [atm_index]
        for offset in range(1, int(self.profile["atm_strikes_each_side"]) + 1):
            if atm_index - offset >= 0:
                indexes.append(atm_index - offset)
            if atm_index + offset < len(strikes):
                indexes.append(atm_index + offset)
        selected: list[_Candidate] = []
        for index in indexes:
            selected.extend(
                sorted(
                    by_strike[strikes[index]],
                    key=lambda candidate: (0 if candidate.instrument.option_type == 1 else 1, candidate.instrument.instrument_id),
                )
            )
        return selected

    def _candidate_row(self, candidate: _Candidate, bucket_ms: int) -> dict[str, Any]:
        bar = candidate.bar
        return {
            "timestamp_ms": int(bucket_ms),
            "instrument_id": int(candidate.instrument.instrument_id),
            "mark_price_btc": float(candidate.mark_price_btc),
            "last_trade_price_btc": self._float_or_none(bar.get("last_trade_price_btc")),
            "index_price_usd": float(candidate.index_price_usd),
            "iv_pct": float(candidate.iv_pct),
            "model_delta": float(candidate.model_delta),
            "volume_1m": float(bar.get("volume_1m") or 0.0),
            "trade_count_1m": min(65535, max(0, int(bar.get("trade_count_1m") or 0))),
            "buy_volume_1m": float(bar.get("buy_volume_1m") or 0.0),
            "sell_volume_1m": float(bar.get("sell_volume_1m") or 0.0),
            "anchor_age_seconds": int(candidate.anchor_age_seconds),
            "quality_flags": int(candidate.quality_flags),
            "entry_eligible": True,
        }

    def _validate_rows(
        self,
        rows: list[dict[str, Any]],
        current_day: date,
        instruments: dict[int, _Instrument],
    ) -> dict[str, int | None]:
        start_ms = _day_start_ms(current_day)
        end_ms = start_ms + DAY_MS - INTERVAL_MS
        seen: dict[int, set[int]] = defaultdict(set)
        expiries: dict[int, set[int]] = defaultdict(set)
        for row in rows:
            timestamp = int(row["timestamp_ms"])
            instrument_id = int(row["instrument_id"])
            if timestamp < start_ms or timestamp > end_ms or timestamp % INTERVAL_MS:
                raise Snapshot1mCacheError(f"cache row is outside the requested 1m UTC grid: {timestamp}")
            if instrument_id in seen[timestamp]:
                raise Snapshot1mCacheError(f"duplicate Phase 9 cache key: ({timestamp}, {instrument_id})")
            seen[timestamp].add(instrument_id)
            instrument = instruments.get(instrument_id)
            if instrument is None:
                raise Snapshot1mCacheError(f"cache row lacks an instrument dimension: {instrument_id}")
            dte_days = (instrument.expiry_timestamp_ms - timestamp) / DAY_MS
            if not 0.0 < dte_days <= float(self.profile["max_dte_days"]):
                raise Snapshot1mCacheError(f"cache row violates max_dte_days: instrument_id={instrument_id}")
            for column in ("mark_price_btc", "index_price_usd", "iv_pct", "model_delta"):
                value = row.get(column)
                if value is None or not math.isfinite(float(value)):
                    raise Snapshot1mCacheError(f"cache row has missing/non-finite {column}: instrument_id={instrument_id}")
            if float(row["mark_price_btc"]) < 0.0 or float(row["index_price_usd"]) <= 0.0 or float(row["iv_pct"]) <= 0.0:
                raise Snapshot1mCacheError(f"cache row has invalid pricing values: instrument_id={instrument_id}")
            if not float(self.profile["min_abs_delta"]) <= abs(float(row["model_delta"])) <= float(self.profile["max_abs_delta"]):
                raise Snapshot1mCacheError(f"cache row violates delta profile: instrument_id={instrument_id}")
            anchor_age_value = row.get("anchor_age_seconds")
            if anchor_age_value is None:
                raise Snapshot1mCacheError(f"cache row lacks anchor age: instrument_id={instrument_id}")
            anchor_age_seconds = int(anchor_age_value)
            if anchor_age_seconds < 0 or anchor_age_seconds > self.anchor_ttl_ms // 1000:
                raise Snapshot1mCacheError(f"cache row violates anchor TTL: instrument_id={instrument_id}")
            source = int(row["quality_flags"]) & MARK_SOURCE_MASK
            if source not in {
                int(SnapshotQualityFlags.MARK_EXCHANGE_OBSERVED),
                int(SnapshotQualityFlags.MARK_ANCHORED_IV_RECONSTRUCTED),
            }:
                raise Snapshot1mCacheError(f"cache row has ambiguous/unavailable mark provenance: instrument_id={instrument_id}")
            if int(row["quality_flags"]) & int(SnapshotQualityFlags.MARK_UNAVAILABLE | SnapshotQualityFlags.ANCHOR_STALE):
                raise Snapshot1mCacheError(f"cache row has disallowed stale/unavailable quality flags: instrument_id={instrument_id}")
            if not bool(row["entry_eligible"]):
                raise Snapshot1mCacheError(f"Phase 9 cache must contain only eligible rows: instrument_id={instrument_id}")
            expiries[timestamp].add(instrument.expiry_timestamp_ms)
        if any(len(values) > int(self.profile["max_rows_per_timestamp"]) for values in seen.values()):
            raise Snapshot1mCacheError("Phase 9 cache exceeded max_rows_per_timestamp")
        if any(len(values) > int(self.profile["max_expiries"]) for values in expiries.values()):
            raise Snapshot1mCacheError("Phase 9 cache exceeded max_expiries")
        timestamps = list(seen)
        return {
            "max_rows_per_timestamp": max((len(values) for values in seen.values()), default=0),
            "max_expiries_per_timestamp": max((len(values) for values in expiries.values()), default=0),
            "min_timestamp_ms": min(timestamps) if timestamps else None,
            "max_timestamp_ms": max(timestamps) if timestamps else None,
        }

    def _part_path(self, current_day: date) -> Path:
        return (
            self.request_root
            / f"year={current_day.year:04d}"
            / f"month={current_day.month:02d}"
            / f"day={current_day.day:02d}"
            / "part-00000.parquet"
        )

    def _validate_existing_part(self, path: Path, current_day: date, instruments: dict[int, _Instrument]) -> int:
        parquet = pq.ParquetFile(path)
        if _schema_types(parquet.schema_arrow) != _schema_types(snapshot_1m_schema()):
            raise Snapshot1mCacheError(f"existing Phase 9 cache schema mismatch: {path}")
        self._validate_metadata(parquet.schema_arrow, path)
        rows = parquet.read().to_pylist()
        self._validate_rows(rows, current_day, instruments)
        return len(rows)

    def _validate_metadata(self, schema: pa.Schema, path: Path) -> None:
        metadata = {
            key.decode("utf-8"): value.decode("utf-8")
            for key, value in (schema.metadata or {}).items()
        }
        if metadata.get("cache_schema_version") != CACHE_SCHEMA_VERSION:
            raise Snapshot1mCacheError(f"cache schema metadata mismatch: {path}")
        if metadata.get("cache_request_id") != self.request_id:
            raise Snapshot1mCacheError(f"cache request identity mismatch; refusing reuse: {path}")
        if metadata.get("persistent_full_history") != "false":
            raise Snapshot1mCacheError(f"cache lost persistent_full_history=false invariant: {path}")
        if metadata.get("source_dataset_id") != RAW_TRADE_DATASET_ID:
            raise Snapshot1mCacheError(f"cache has unexpected raw source identity: {path}")

    def _write_day(self, current_day: date, rows: list[dict[str, Any]]) -> dict[str, Any]:
        target = self._part_path(current_day)
        if target.exists():
            raise Snapshot1mCacheError(f"refusing to rewrite existing Phase 9 cache part: {target}")
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
        table = pa.Table.from_pylist(rows, schema=snapshot_1m_schema())
        metadata = {
            "dataset_version": DATASET_VERSION,
            "cache_profile": CACHE_PROFILE_VERSION,
            "cache_schema_version": CACHE_SCHEMA_VERSION,
            "cache_request_id": self.request_id,
            "config_hash": self.config.config_hash,
            "source_dataset_id": RAW_TRADE_DATASET_ID,
            "source_manifest_sha256": self._manifest_sha256 or "unknown",
            "timestamp_window": "(t-1m,t] UTC",
            "persistent_full_history": "false",
            "premium_currency": "BTC",
            "index_and_strike_currency": "USD",
            "iv_unit": "percent",
            "quality_flags": json.dumps({flag.name: int(flag) for flag in SnapshotQualityFlags}, sort_keys=True),
        }
        table = table.replace_schema_metadata({key.encode("utf-8"): value.encode("utf-8") for key, value in metadata.items()})
        try:
            pq.write_table(
                table,
                temporary,
                compression="zstd",
                compression_level=6,
                row_group_size=65_536,
                use_dictionary=True,
            )
            with temporary.open("rb") as handle:
                os.fsync(handle.fileno())
            return publish_existing_file_atomic(temporary, target)
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise

    @contextlib.contextmanager
    def _duckdb_connection(self) -> Iterator[duckdb.DuckDBPyConnection]:
        root = data_root() / "_tmp" / "duckdb" / "phase_9_snapshot_1m"
        root.mkdir(parents=True, exist_ok=True)
        try:
            with tempfile.TemporaryDirectory(prefix=f"{self.request_id}-", dir=root) as spill:
                con = duckdb.connect(database=":memory:")
                try:
                    con.execute(f"SET threads = {max(1, min(int(self.options.duckdb_threads), os.cpu_count() or 1))}")
                    con.execute(f"SET memory_limit = '{max(256, int(self.options.duckdb_memory_limit_mb))}MB'")
                    con.execute("SET preserve_insertion_order = false")
                    con.execute("SET TimeZone = 'UTC'")
                    con.execute("SET temp_directory = ?", [spill])
                    yield con
                finally:
                    con.close()
        finally:
            try:
                root.rmdir()
            except OSError:
                # Another bounded request may own a child, or an interrupted
                # DuckDB process may still be cleaning up. Never remove a
                # non-empty shared temp root.
                pass

    def _write_evidence(self, payload: dict[str, Any]) -> None:
        _atomic_json(self.evidence_path, payload)

    @staticmethod
    def _float_or_none(value: Any) -> float | None:
        if value is None:
            return None
        try:
            numeric = float(value)
        except (TypeError, ValueError):
            return None
        return numeric if math.isfinite(numeric) else None

    @staticmethod
    def _sha256(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    @staticmethod
    def _release_memory() -> None:
        gc.collect()
        try:
            pa.default_memory_pool().release_unused()
        except Exception:  # pragma: no cover - allocator support differs by host
            pass


__all__ = [
    "CACHE_PROFILE_VERSION",
    "CACHE_SCHEMA_VERSION",
    "DeribitSnapshot1mCacheBuilder",
    "HARD_MAX_REQUEST_DAYS",
    "Snapshot1mCacheError",
    "Snapshot1mCacheOptions",
]
