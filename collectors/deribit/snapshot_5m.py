"""Phase 7 builder and validator for the compact-liquidity Deribit 5m tape.

The implementation is deliberately offline and partition-first:

* it reads only the already accepted canonical-trade release;
* it reads at most the current and preceding UTC day of raw Parquet at once;
* it writes one atomic, schema-checked daily Parquet part at a time; and
* it can resume after an interruption without a serialized, unbounded in-RAM
  chain state.  A three-day replay reconstructs the longest (72 hour)
  activity window before the first missing day.

No Deribit API request, canonical-trade rewrite, consumer-manifest promotion,
or live scheduler is part of this module.
"""

from __future__ import annotations

import gc
import json
import logging
import math
import os
import shutil
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from enum import IntFlag
from pathlib import Path
from typing import Any, Iterable

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from collectors.common.env import data_root, state_root
from collectors.common.locks import FileLock
from collectors.common.manifest import utc_now_iso
from collectors.deribit.config import DeribitConfig
from collectors.deribit.instruments import instrument_dimension_path
from collectors.deribit.metrics import SnapshotMetrics, bytes_under, disk_usage_payload
from collectors.deribit.parquet_parts import publish_existing_file_atomic
from collectors.deribit.pricing import AnchoredIvPricingAdapter, YEAR_SECONDS, anchored_relative_reprice
from collectors.deribit.schema import (
    DATASET_VERSION,
    PRICING_VERSION,
    SNAPSHOT_VERSION,
    UNIVERSE_VERSION,
    TradeFlags,
    snapshot_5m_schema,
)
from storage_manifest import assert_loader_compatible, read_release_manifest


LOGGER = logging.getLogger(__name__)

RAW_TRADE_DATASET_ID = "deribit_btc_options_v1_compact_liquid"
SNAPSHOT_DATASET_ID = "deribit_btc_options_v1_snapshot_5m"
LOADER_CONTRACT_VERSION = "hmd-loader-v1"
INTERVAL_MS = 5 * 60 * 1000
DAY_MS = 24 * 60 * 60 * 1000
MAX_ACTIVITY_WINDOW_MS = 72 * 60 * 60 * 1000
DEFAULT_DUCKDB_MEMORY_MB = 2048
DEFAULT_DUCKDB_THREADS = 4
DEFAULT_MIN_FREE_GIB = 32
DEFAULT_RESTART_INTERVAL_DAYS = 31


class SnapshotBuildError(RuntimeError):
    """The derived tape cannot be safely built from the frozen raw release."""


class SnapshotQualityFlags(IntFlag):
    """Persisted provenance/quality bits for the narrow Phase 7 fact schema."""

    MARK_EXCHANGE_OBSERVED = 1 << 0
    MARK_ANCHORED_IV_RECONSTRUCTED = 1 << 1
    MARK_UNAVAILABLE = 1 << 2
    INDEX_STALE = 1 << 3
    ANCHOR_STALE = 1 << 4
    ACTIVITY_INSUFFICIENT = 1 << 5
    REGULAR_ACTIVITY = 1 << 6


MARK_SOURCE_MASK = int(
    SnapshotQualityFlags.MARK_EXCHANGE_OBSERVED
    | SnapshotQualityFlags.MARK_ANCHORED_IV_RECONSTRUCTED
    | SnapshotQualityFlags.MARK_UNAVAILABLE
)


@dataclass(frozen=True)
class SnapshotBuildOptions:
    """Bounded implementation options; the production runner owns defaults."""

    start_day: date | None = None
    end_day: date | None = None
    progress_every: int = 25
    duckdb_memory_limit_mb: int = DEFAULT_DUCKDB_MEMORY_MB
    duckdb_threads: int = DEFAULT_DUCKDB_THREADS
    minimum_free_gib: int = DEFAULT_MIN_FREE_GIB
    connection_restart_days: int = DEFAULT_RESTART_INTERVAL_DAYS


@dataclass(frozen=True)
class Instrument:
    instrument_id: int
    expiry_timestamp_ms: int
    strike_usd: float
    option_type: int


@dataclass(frozen=True)
class Anchor:
    timestamp_ms: int
    mark_price_btc: float
    index_price_usd: float
    iv_pct: float


@dataclass(frozen=True)
class ActivityStat:
    trade_count: int
    volume_btc: float
    last_timestamp_ms: int


@dataclass
class _SnapshotState:
    """Only current/recent state; never a full-history trade materialization."""

    expiry_by_instrument: dict[int, int]
    activity_by_instrument: dict[int, deque[tuple[int, int, float]]] = field(default_factory=lambda: defaultdict(deque))
    activity_events: deque[tuple[int, int, int, float]] = field(default_factory=deque)
    activity_totals: dict[int, int] = field(default_factory=dict)
    active_by_expiry: dict[int, set[int]] = field(default_factory=lambda: defaultdict(set))
    anchors: dict[int, Anchor] = field(default_factory=dict)
    global_index_price: float | None = None
    global_index_timestamp_ms: int | None = None
    selected_expiries: tuple[int, ...] = ()
    selection_day: date | None = None

    def prune_activity(self, timestamp_ms: int) -> None:
        cutoff = int(timestamp_ms) - MAX_ACTIVITY_WINDOW_MS
        while self.activity_events and self.activity_events[0][0] < cutoff:
            event_timestamp, instrument_id, count, _volume = self.activity_events.popleft()
            events = self.activity_by_instrument.get(instrument_id)
            if events:
                queue_timestamp, queue_count, _queue_volume = events.popleft()
                if queue_timestamp != event_timestamp or queue_count != count:
                    raise SnapshotBuildError("Phase 7 activity state ordering invariant failed")
                if not events:
                    self.activity_by_instrument.pop(instrument_id, None)
            remaining = int(self.activity_totals.get(instrument_id, 0)) - int(count)
            if remaining <= 0:
                self.activity_totals.pop(instrument_id, None)
                expiry = self.expiry_by_instrument.get(instrument_id)
                if expiry is not None:
                    members = self.active_by_expiry.get(expiry)
                    if members is not None:
                        members.discard(instrument_id)
                        if not members:
                            self.active_by_expiry.pop(expiry, None)
            else:
                self.activity_totals[instrument_id] = remaining

    def add_activity(self, *, timestamp_ms: int, instrument_id: int, count: int, volume_btc: float) -> None:
        if count <= 0:
            return
        event = (int(timestamp_ms), int(instrument_id), int(count), float(volume_btc))
        self.activity_events.append(event)
        self.activity_by_instrument[int(instrument_id)].append((int(timestamp_ms), int(count), float(volume_btc)))
        prior = int(self.activity_totals.get(int(instrument_id), 0))
        self.activity_totals[int(instrument_id)] = prior + int(count)
        if prior == 0:
            expiry = self.expiry_by_instrument.get(int(instrument_id))
            if expiry is not None:
                self.active_by_expiry[int(expiry)].add(int(instrument_id))

    def activity(self, instrument_id: int, *, cutoff_ms: int) -> ActivityStat | None:
        events = self.activity_by_instrument.get(int(instrument_id))
        if not events:
            return None
        count = 0
        volume = 0.0
        last_timestamp: int | None = None
        for timestamp_ms, event_count, event_volume in reversed(events):
            if timestamp_ms < cutoff_ms:
                break
            count += int(event_count)
            volume += float(event_volume)
            if last_timestamp is None:
                last_timestamp = int(timestamp_ms)
        if count <= 0 or last_timestamp is None:
            return None
        return ActivityStat(count, float(volume), last_timestamp)


@dataclass
class Candidate:
    instrument: Instrument
    expiry_rank: int
    dte_days: float
    tier: dict[str, Any]
    activity: ActivityStat
    mark_price_btc: float | None
    last_trade_price_btc: float | None
    index_price_usd: float | None
    iv_pct: float | None
    model_delta: float | None
    anchor_age_seconds: int | None
    quality_flags: int
    entry_eligible: bool
    liquidity_score: float
    priority: int = 99

    @property
    def abs_delta(self) -> float | None:
        return abs(float(self.model_delta)) if self.model_delta is not None else None


def _utc_date_from_ms(value: int) -> date:
    return datetime.fromtimestamp(int(value) / 1000.0, tz=timezone.utc).date()


def _day_start_ms(value: date) -> int:
    return int(datetime(value.year, value.month, value.day, tzinfo=timezone.utc).timestamp() * 1000)


def _ceil_bucket(timestamp_ms: int) -> int:
    return int(math.ceil(int(timestamp_ms) / INTERVAL_MS) * INTERVAL_MS)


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


def _sql_path_list(paths: Iterable[Path]) -> str:
    return "[" + ", ".join("'" + str(path).replace("'", "''") + "'" for path in paths) + "]"


def _schema_types(schema: pa.Schema) -> list[tuple[str, str]]:
    return [(field.name, str(field.type)) for field in schema]


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with temporary.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, sort_keys=True, default=str)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
    try:
        descriptor = os.open(path.parent, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


class DeribitSnapshot5mBuilder:
    """Build daily candidate-tape parts from frozen canonical trades."""

    def __init__(self, config: DeribitConfig, *, options: SnapshotBuildOptions | None = None):
        self.config = config
        self.options = options or SnapshotBuildOptions()
        self.snapshot_cfg = dict(config.raw["snapshot_5m"])
        self.pricing_cfg = dict(config.raw["pricing"])
        self.max_rows = int(self.snapshot_cfg["max_rows_per_timestamp"])
        self.max_expiries = int(self.snapshot_cfg["max_total_expiries"])
        self.pricer = AnchoredIvPricingAdapter()
        self._permanent_bytes = 0

    @property
    def state_dir(self) -> Path:
        return state_root() / "deribit_options" / f"version={self.config.version}" / "phase_7_snapshot"

    @property
    def checkpoint_path(self) -> Path:
        return self.state_dir / "checkpoint.json"

    @property
    def validation_path(self) -> Path:
        return self.state_dir / "validation.json"

    def preflight(self) -> dict[str, Any]:
        """Read-only checks that prevent a mixed/unreleased input build."""

        storage = data_root()
        raw_contract = assert_loader_compatible(
            storage,
            dataset_id=RAW_TRADE_DATASET_ID,
            loader_contract_version=LOADER_CONTRACT_VERSION,
        )
        manifest = read_release_manifest(storage)
        if any(item.get("dataset_id") == SNAPSHOT_DATASET_ID for item in manifest.get("datasets", [])):
            raise SnapshotBuildError(
                "snapshot dataset is already consumer-published in the release manifest; "
                "Phase 7 build refuses to overwrite a separately released contract"
            )
        dimension = instrument_dimension_path(self.config)
        if not dimension.exists():
            raise SnapshotBuildError(f"missing Deribit instrument dimension: {dimension}")
        files = self._canonical_files()
        if not files:
            raise SnapshotBuildError(f"no accepted canonical trades under {self.config.canonical_trades_root}")

        usage = shutil.disk_usage(storage)
        required = int(self.options.minimum_free_gib) * 1024**3
        if usage.free < required:
            raise SnapshotBuildError(
                f"Phase 7 requires at least {self.options.minimum_free_gib} GiB free; "
                f"found {usage.free / (1024**3):.2f} GiB"
            )
        permanent = self._permanent_deribit_bytes()
        hard_limit = int(float(self.config.raw["disk_budget"]["post_cleanup_filesystem_limit_gib"]) * 1024**3)
        if permanent > hard_limit:
            raise SnapshotBuildError(
                f"existing Deribit permanent storage {permanent} exceeds the V1 {hard_limit} byte budget"
            )
        self._permanent_bytes = permanent
        return {
            "status": "ok",
            "raw_dataset_id": RAW_TRADE_DATASET_ID,
            "raw_dataset_contract": raw_contract,
            "raw_files": len(files),
            "instrument_dimension": str(dimension),
            "disk": disk_usage_payload(storage),
            "permanent_deribit_bytes_before_snapshot": permanent,
            "permanent_deribit_hard_limit_bytes": hard_limit,
            "config_hash": self.config.config_hash,
            "snapshot_version": SNAPSHOT_VERSION,
            "pricing_version": PRICING_VERSION,
            "universe_version": UNIVERSE_VERSION,
        }

    def _permanent_deribit_bytes(self) -> int:
        """Measure only immutable raw input plus this phase's derived tape.

        The value is intentionally recomputed after an atomic day-part write;
        retaining the preflight value would make the evidence packet report a
        false post-build disk total.
        """

        return bytes_under(self.config.canonical_trades_root) + bytes_under(self.config.snapshot_5m_root)

    def run(self) -> dict[str, Any]:
        preflight = self.preflight()
        instruments = self._load_instruments()
        files_by_day = self._files_by_day()
        raw_min_ms, raw_max_ms = self._raw_bounds(files_by_day)
        start_day = self.options.start_day or _utc_date_from_ms(raw_min_ms)
        end_day = self.options.end_day or _utc_date_from_ms(raw_max_ms)
        if end_day < start_day:
            raise SnapshotBuildError("snapshot end_day must not precede start_day")

        requested_days = _date_range(start_day, end_day)
        self._validate_existing_parts(requested_days)
        missing_days = [item for item in requested_days if not self._snapshot_path(item).exists()]
        if not missing_days:
            report = {
                "status": "ok",
                "phase": "Phase 7",
                "result": "already_complete",
                "preflight": preflight,
                "requested_start_day": start_day.isoformat(),
                "requested_end_day": end_day.isoformat(),
                "days_processed": 0,
                "days_skipped": len(requested_days),
                "checkpoint": str(self.checkpoint_path),
                "permanent_deribit_bytes_after_snapshot": self._permanent_bytes,
            }
            _atomic_json(self.checkpoint_path, report)
            return report

        first_missing = min(missing_days)
        replay_start = max(start_day, first_missing - timedelta(days=3))
        metrics = SnapshotMetrics(days_skipped=len(requested_days) - len(missing_days))
        state = _SnapshotState(expiry_by_instrument={key: value.expiry_timestamp_ms for key, value in instruments.items()})
        self._write_checkpoint(
            status="in_progress",
            start_day=start_day,
            end_day=end_day,
            last_completed_day=None,
            preflight=preflight,
            metrics=metrics,
            replay_start=replay_start,
        )

        con: duckdb.DuckDBPyConnection | None = None
        try:
            for index, current_day in enumerate(_date_range(replay_start, end_day), start=1):
                if con is None or (index - 1) % max(1, int(self.options.connection_restart_days)) == 0:
                    if con is not None:
                        con.close()
                        gc.collect()
                    con = self._open_duckdb()
                is_requested = current_day >= start_day
                should_emit = is_requested and not self._snapshot_path(current_day).exists()
                day_end_ms = _day_start_ms(current_day) + DAY_MS - INTERVAL_MS
                if current_day == _utc_date_from_ms(raw_max_ms):
                    day_end_ms = min(day_end_ms, _ceil_bucket(raw_max_ms))
                rows, expiries_by_timestamp = self._process_day(
                    con,
                    current_day=current_day,
                    day_end_ms=day_end_ms,
                    state=state,
                    instruments=instruments,
                    files_by_day=files_by_day,
                    emit=should_emit,
                )
                if should_emit:
                    self._validate_day_rows(rows, expiries_by_timestamp, instruments)
                    output = self._write_snapshot_day(current_day, rows)
                    metrics.record_day(rows, expiries_by_timestamp=expiries_by_timestamp)
                    if metrics.days_processed == 1 or metrics.days_processed % max(1, int(self.options.progress_every)) == 0:
                        LOGGER.info(
                            "deribit_phase7_snapshot_progress day=%s processed=%s rows=%s output_bytes=%s peak_rss_mb=%.2f",
                            current_day.isoformat(),
                            metrics.days_processed,
                            metrics.output_rows,
                            output["bytes"],
                            metrics.peak_rss_mb,
                        )
                    self._write_checkpoint(
                        status="in_progress",
                        start_day=start_day,
                        end_day=end_day,
                        last_completed_day=current_day,
                        preflight=preflight,
                        metrics=metrics,
                        replay_start=replay_start,
                    )
                gc.collect()
                try:
                    pa.default_memory_pool().release_unused()
                except Exception:  # pragma: no cover - best-effort allocator cleanup
                    pass
        finally:
            if con is not None:
                con.close()
            gc.collect()
            try:
                pa.default_memory_pool().release_unused()
            except Exception:  # pragma: no cover
                pass

        permanent_after = self._permanent_deribit_bytes()
        permanent_limit = int(float(self.config.raw["disk_budget"]["post_cleanup_filesystem_limit_gib"]) * 1024**3)
        if permanent_after > permanent_limit:
            raise SnapshotBuildError(
                f"Phase 7 permanent Deribit storage {permanent_after} exceeds the V1 {permanent_limit} byte budget"
            )
        result = {
            "status": "ok",
            "phase": "Phase 7",
            "result": "built",
            "preflight": preflight,
            "requested_start_day": start_day.isoformat(),
            "requested_end_day": end_day.isoformat(),
            "replay_start_day": replay_start.isoformat(),
            "snapshot_root": str(self.config.snapshot_5m_root),
            "checkpoint": str(self.checkpoint_path),
            "metrics": metrics.as_payload(),
            "permanent_deribit_bytes_after_snapshot": permanent_after,
            "disk_after": disk_usage_payload(data_root()),
        }
        self._write_checkpoint(
            status="build_complete",
            start_day=start_day,
            end_day=end_day,
            last_completed_day=end_day,
            preflight=preflight,
            metrics=metrics,
            replay_start=replay_start,
        )
        return result

    def validate(self) -> dict[str, Any]:
        validator = DeribitSnapshot5mValidator(self.config, options=self.options)
        report = validator.run()
        _atomic_json(self.validation_path, report)
        return report

    def _canonical_files(self) -> list[Path]:
        return sorted(
            path
            for path in self.config.canonical_trades_root.rglob("*.parquet")
            if path.is_file() and not path.name.endswith(".tmp")
        )

    def _files_by_day(self) -> dict[date, list[Path]]:
        values: dict[date, list[Path]] = defaultdict(list)
        for path in self._canonical_files():
            day = _parse_partition_day(path)
            if day is None:
                raise SnapshotBuildError(f"canonical input has an invalid Hive date path: {path}")
            values[day].append(path)
        return {key: sorted(items) for key, items in values.items()}

    def _raw_bounds(self, files_by_day: dict[date, list[Path]]) -> tuple[int, int]:
        files = [path for day in sorted(files_by_day) for path in files_by_day[day]]
        con = self._open_duckdb()
        try:
            row = con.execute(
                "SELECT min(timestamp_ms), max(timestamp_ms) FROM read_parquet(?, union_by_name=true)",
                [[str(path) for path in files]],
            ).fetchone()
        finally:
            con.close()
        if row is None or row[0] is None or row[1] is None:
            raise SnapshotBuildError("canonical trades have no timestamps")
        return int(row[0]), int(row[1])

    def _load_instruments(self) -> dict[int, Instrument]:
        path = instrument_dimension_path(self.config)
        rows = pq.ParquetFile(path).read(
            columns=["instrument_id", "expiry_timestamp_ms", "strike_usd", "option_type"]
        ).to_pylist()
        instruments: dict[int, Instrument] = {}
        for row in rows:
            try:
                instrument = Instrument(
                    instrument_id=int(row["instrument_id"]),
                    expiry_timestamp_ms=int(row["expiry_timestamp_ms"]),
                    strike_usd=float(row["strike_usd"]),
                    option_type=int(row["option_type"]),
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise SnapshotBuildError(f"invalid instrument dimension row: {row!r}") from exc
            if instrument.option_type not in {-1, 1} or instrument.strike_usd <= 0:
                raise SnapshotBuildError(f"invalid option static fields for instrument_id={instrument.instrument_id}")
            if instrument.instrument_id in instruments:
                raise SnapshotBuildError(f"duplicate instrument_id in dimension: {instrument.instrument_id}")
            instruments[instrument.instrument_id] = instrument
        if not instruments:
            raise SnapshotBuildError("instrument dimension is empty")
        return instruments

    def _open_duckdb(self) -> duckdb.DuckDBPyConnection:
        temp_dir = data_root() / "_tmp" / "duckdb" / "phase_7_snapshot"
        temp_dir.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(database=":memory:")
        con.execute(f"SET threads = {max(1, int(self.options.duckdb_threads))}")
        con.execute(f"SET memory_limit = '{max(128, int(self.options.duckdb_memory_limit_mb))}MB'")
        con.execute("SET preserve_insertion_order = false")
        con.execute("SET TimeZone = 'UTC'")
        con.execute("SET temp_directory = ?", [str(temp_dir)])
        return con

    def _process_day(
        self,
        con: duckdb.DuckDBPyConnection,
        *,
        current_day: date,
        day_end_ms: int,
        state: _SnapshotState,
        instruments: dict[int, Instrument],
        files_by_day: dict[date, list[Path]],
        emit: bool,
    ) -> tuple[list[dict[str, Any]], dict[int, set[int]]]:
        day_start_ms = _day_start_ms(current_day)
        source_files = [
            *files_by_day.get(current_day - timedelta(days=1), []),
            *files_by_day.get(current_day, []),
        ]
        bucket_rows = self._read_bucket_rows(
            con,
            files=source_files,
            start_ms=day_start_ms,
            end_ms=day_end_ms,
        )
        by_bucket: dict[int, list[dict[str, Any]]] = defaultdict(list)
        for row in bucket_rows:
            by_bucket[int(row["bucket_ms"])].append(row)

        rows: list[dict[str, Any]] = []
        expiries_by_timestamp: dict[int, set[int]] = defaultdict(set)
        for bucket_ms in range(day_start_ms, day_end_ms + 1, INTERVAL_MS):
            state.prune_activity(bucket_ms)
            bar_metrics: dict[int, dict[str, Any]] = {}
            for aggregate in by_bucket.get(bucket_ms, []):
                instrument_id = int(aggregate["instrument_id"])
                if instrument_id not in instruments:
                    raise SnapshotBuildError(f"canonical trade lacks instrument dimension in Phase 7: {instrument_id}")
                index_price = aggregate.get("global_index_price_usd")
                index_timestamp = aggregate.get("global_index_timestamp_ms")
                if index_price is not None and index_timestamp is not None:
                    state.global_index_price = float(index_price)
                    state.global_index_timestamp_ms = int(index_timestamp)
                regular_count = int(aggregate.get("regular_trade_count") or 0)
                regular_volume = float(aggregate.get("volume_5m") or 0.0)
                state.add_activity(
                    timestamp_ms=bucket_ms,
                    instrument_id=instrument_id,
                    count=regular_count,
                    volume_btc=regular_volume,
                )
                if aggregate.get("anchor_timestamp_ms") is not None:
                    state.anchors[instrument_id] = Anchor(
                        timestamp_ms=int(aggregate["anchor_timestamp_ms"]),
                        mark_price_btc=float(aggregate["anchor_mark_price_btc"]),
                        index_price_usd=float(aggregate["anchor_index_price_usd"]),
                        iv_pct=float(aggregate["anchor_iv_pct"]),
                    )
                bar_metrics[instrument_id] = {
                    "volume_5m": regular_volume,
                    "trade_count_5m": regular_count,
                    "buy_volume_5m": float(aggregate.get("buy_volume_5m") or 0.0),
                    "sell_volume_5m": float(aggregate.get("sell_volume_5m") or 0.0),
                    "last_trade_price_btc": _float_or_none(aggregate.get("last_trade_price_btc")),
                }

            self._maybe_rebalance_expiries(state, bucket_ms)
            if not emit:
                continue
            selected = self._select_candidates(
                state=state,
                bucket_ms=bucket_ms,
                instruments=instruments,
                bar_metrics=bar_metrics,
            )
            for candidate in selected:
                record = self._candidate_row(candidate, bucket_ms, bar_metrics.get(candidate.instrument.instrument_id))
                rows.append(record)
                expiries_by_timestamp[bucket_ms].add(candidate.instrument.expiry_timestamp_ms)
        return rows, expiries_by_timestamp

    def _read_bucket_rows(
        self,
        con: duckdb.DuckDBPyConnection,
        *,
        files: list[Path],
        start_ms: int,
        end_ms: int,
    ) -> list[dict[str, Any]]:
        if not files:
            return []
        # A regular trade is explicitly free of block/combo/liquidation flags.
        # The raw normalizer always starts flags at IS_REGULAR, but retaining
        # that bit check keeps legacy/unknown flag rows out of the activity
        # model rather than treating them as liquidity evidence.
        regular = (
            f"((flags & {int(TradeFlags.IS_REGULAR)}) = {int(TradeFlags.IS_REGULAR)} "
            f"AND (flags & {int(TradeFlags.IS_BLOCK | TradeFlags.IS_COMBO | TradeFlags.IS_LIQUIDATION)}) = 0)"
        )
        query = f"""
            WITH source AS (
                SELECT
                    timestamp_ms,
                    instrument_id,
                    trade_seq,
                    price_btc,
                    mark_price_btc,
                    iv_pct,
                    index_price_usd,
                    amount_base,
                    direction,
                    flags,
                    CAST(ceil(timestamp_ms / {INTERVAL_MS}.0) AS BIGINT) * {INTERVAL_MS} AS bucket_ms
                FROM read_parquet(?, union_by_name=true)
                WHERE timestamp_ms > ? AND timestamp_ms <= ?
            ),
            per_instrument AS (
                SELECT
                    bucket_ms,
                    instrument_id,
                    COALESCE(SUM(CASE WHEN {regular} THEN amount_base ELSE 0.0 END), 0.0) AS volume_5m,
                    CAST(COUNT(*) FILTER (WHERE {regular}) AS BIGINT) AS regular_trade_count,
                    COALESCE(SUM(CASE WHEN {regular} AND direction = 1 THEN amount_base ELSE 0.0 END), 0.0) AS buy_volume_5m,
                    COALESCE(SUM(CASE WHEN {regular} AND direction = -1 THEN amount_base ELSE 0.0 END), 0.0) AS sell_volume_5m
                FROM source
                GROUP BY bucket_ms, instrument_id
            ),
            latest_trade AS (
                SELECT bucket_ms, instrument_id, price_btc AS last_trade_price_btc
                FROM source
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY bucket_ms, instrument_id
                    ORDER BY timestamp_ms DESC, trade_seq DESC
                ) = 1
            ),
            latest_anchor AS (
                SELECT
                    bucket_ms,
                    instrument_id,
                    timestamp_ms AS anchor_timestamp_ms,
                    mark_price_btc AS anchor_mark_price_btc,
                    index_price_usd AS anchor_index_price_usd,
                    iv_pct AS anchor_iv_pct
                FROM source
                WHERE {regular}
                  AND mark_price_btc IS NOT NULL AND mark_price_btc > 0
                  AND index_price_usd IS NOT NULL AND index_price_usd > 0
                  AND iv_pct IS NOT NULL AND iv_pct > 0
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY bucket_ms, instrument_id
                    ORDER BY timestamp_ms DESC, trade_seq DESC
                ) = 1
            ),
            index_timestamp AS (
                SELECT bucket_ms, MAX(timestamp_ms) AS global_index_timestamp_ms
                FROM source
                WHERE index_price_usd IS NOT NULL AND index_price_usd > 0
                GROUP BY bucket_ms
            ),
            global_index AS (
                SELECT
                    source.bucket_ms,
                    median(source.index_price_usd) AS global_index_price_usd
                FROM source
                INNER JOIN index_timestamp
                  ON source.bucket_ms = index_timestamp.bucket_ms
                 AND source.timestamp_ms = index_timestamp.global_index_timestamp_ms
                GROUP BY source.bucket_ms
            )
            SELECT
                per_instrument.bucket_ms,
                per_instrument.instrument_id,
                per_instrument.volume_5m,
                per_instrument.regular_trade_count,
                per_instrument.buy_volume_5m,
                per_instrument.sell_volume_5m,
                latest_trade.last_trade_price_btc,
                latest_anchor.anchor_timestamp_ms,
                latest_anchor.anchor_mark_price_btc,
                latest_anchor.anchor_index_price_usd,
                latest_anchor.anchor_iv_pct,
                global_index.global_index_price_usd,
                index_timestamp.global_index_timestamp_ms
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
            [[str(path) for path in files], int(start_ms - INTERVAL_MS), int(end_ms), int(start_ms), int(end_ms)],
        ).to_arrow_table()
        return table.to_pylist()

    def _maybe_rebalance_expiries(self, state: _SnapshotState, bucket_ms: int) -> None:
        current_day = _utc_date_from_ms(bucket_ms)
        expired = any(expiry <= bucket_ms for expiry in state.selected_expiries)
        if state.selection_day != current_day or expired:
            state.selected_expiries = self._select_expiries(state, bucket_ms)
            state.selection_day = current_day

    def _select_expiries(self, state: _SnapshotState, bucket_ms: int) -> tuple[int, ...]:
        core_maximum = int(max(self.snapshot_cfg.get("target_dte_days") or [90]))
        far = self.snapshot_cfg.get("far_calendar") or {}
        maximum = max(core_maximum, int(far.get("target_dte", core_maximum)) if bool(far.get("enabled")) else core_maximum)
        active = sorted(
            expiry
            for expiry, members in state.active_by_expiry.items()
            if members and expiry > bucket_ms and (expiry - bucket_ms) <= maximum * DAY_MS
        )
        selected: list[int] = []
        for target in self.snapshot_cfg.get("target_dte_days") or []:
            if not active:
                break
            closest = min(active, key=lambda expiry: (abs((expiry - bucket_ms) / DAY_MS - float(target)), expiry))
            if closest not in selected:
                selected.append(closest)
            if len(selected) >= int(self.snapshot_cfg.get("max_core_expiries", 6)):
                break

        if bool(far.get("enabled")) and len(selected) < self.max_expiries:
            lower = 91 * DAY_MS
            upper = int(far.get("target_dte", 120)) * DAY_MS
            far_candidates = [expiry for expiry in active if lower <= expiry - bucket_ms <= upper and expiry not in selected]
            for _ in range(min(int(far.get("max_expiries", 1)), self.max_expiries - len(selected))):
                if not far_candidates:
                    break
                target = float(far.get("target_dte", 120))
                closest = min(far_candidates, key=lambda expiry: (abs((expiry - bucket_ms) / DAY_MS - target), expiry))
                selected.append(closest)
                far_candidates.remove(closest)
        return tuple(selected[: self.max_expiries])

    def _select_candidates(
        self,
        *,
        state: _SnapshotState,
        bucket_ms: int,
        instruments: dict[int, Instrument],
        bar_metrics: dict[int, dict[str, Any]],
    ) -> list[Candidate]:
        per_expiry: list[Candidate] = []
        for expiry_rank, expiry in enumerate(state.selected_expiries):
            if expiry <= bucket_ms:
                continue
            tier = self._tier_for_dte((expiry - bucket_ms) / DAY_MS)
            if tier is None:
                continue
            candidates = [
                candidate
                for instrument_id in sorted(state.active_by_expiry.get(expiry, set()))
                if (instrument := instruments.get(instrument_id)) is not None
                if (candidate := self._candidate_for_instrument(
                    state=state,
                    bucket_ms=bucket_ms,
                    instrument=instrument,
                    expiry_rank=expiry_rank,
                    tier=tier,
                    bar_metrics=bar_metrics.get(instrument_id),
                )) is not None
            ]
            per_expiry.extend(self._select_expiry_contracts(candidates, tier))
        return self._enforce_global_cap(per_expiry)

    def _candidate_for_instrument(
        self,
        *,
        state: _SnapshotState,
        bucket_ms: int,
        instrument: Instrument,
        expiry_rank: int,
        tier: dict[str, Any],
        bar_metrics: dict[str, Any] | None,
    ) -> Candidate | None:
        if instrument.expiry_timestamp_ms <= bucket_ms:
            return None
        window_ms = int(float(tier["activity_window_hours"]) * 60 * 60 * 1000)
        activity = state.activity(instrument.instrument_id, cutoff_ms=bucket_ms - window_ms)
        if activity is None:
            # A block/combo/liquidation-only instrument never enters the
            # activity state, so it cannot become a candidate by itself.
            return None

        anchor = state.anchors.get(instrument.instrument_id)
        current_index = self._fresh_global_index(state, bucket_ms)
        quality = int(SnapshotQualityFlags.REGULAR_ACTIVITY)
        mark: float | None = None
        model_delta: float | None = None
        iv_pct: float | None = None
        anchor_age: int | None = None
        if anchor is None:
            quality |= int(SnapshotQualityFlags.MARK_UNAVAILABLE)
        else:
            iv_pct = anchor.iv_pct
            anchor_age = max(0, int((bucket_ms - anchor.timestamp_ms) // 1000))
            if current_index is None:
                quality |= int(SnapshotQualityFlags.MARK_UNAVAILABLE | SnapshotQualityFlags.INDEX_STALE)
            else:
                result = anchored_relative_reprice(
                    self.pricer,
                    anchor_mark_price_btc=anchor.mark_price_btc,
                    anchor_index_price=anchor.index_price_usd,
                    current_index_price=current_index,
                    strike=instrument.strike_usd,
                    anchor_ttm_years=(instrument.expiry_timestamp_ms - anchor.timestamp_ms) / 1000.0 / YEAR_SECONDS,
                    current_ttm_years=(instrument.expiry_timestamp_ms - bucket_ms) / 1000.0 / YEAR_SECONDS,
                    iv_pct=anchor.iv_pct,
                    option_type=instrument.option_type,
                    observed_at_anchor=anchor.timestamp_ms == bucket_ms,
                )
                mark = result.mark_price_btc
                model_delta = result.model_delta
                if result.source == "exchange_mark_at_trade":
                    quality |= int(SnapshotQualityFlags.MARK_EXCHANGE_OBSERVED)
                elif result.source == "anchored_iv_reconstruction":
                    quality |= int(SnapshotQualityFlags.MARK_ANCHORED_IV_RECONSTRUCTED)
                else:
                    quality |= int(SnapshotQualityFlags.MARK_UNAVAILABLE)

        activity_ok = self._activity_eligible(activity, tier)
        ttl_seconds = int(float(tier["anchor_ttl_hours"]) * 60 * 60)
        anchor_fresh = anchor_age is not None and anchor_age <= ttl_seconds
        if not anchor_fresh:
            quality |= int(SnapshotQualityFlags.ANCHOR_STALE)
        if not activity_ok:
            quality |= int(SnapshotQualityFlags.ACTIVITY_INSUFFICIENT)
        delta = abs(float(model_delta)) if model_delta is not None else None
        delta_ok = delta is not None and float(tier["min_abs_delta"]) <= delta <= float(tier["max_abs_delta"])
        entry_eligible = bool(activity_ok and anchor_fresh and mark is not None and delta_ok)

        recency_seconds = max(0, (bucket_ms - activity.last_timestamp_ms) / 1000.0)
        activity_seconds = max(1.0, float(tier["activity_window_hours"]) * 3600.0)
        recency_score = max(0.0, 1.0 - recency_seconds / activity_seconds)
        trade_score = min(1.0, activity.trade_count / max(2.0, float(tier["min_regular_trades"])))
        minimum_volume = float(tier.get("min_volume_btc") or 1.0)
        volume_score = min(1.0, activity.volume_btc / max(1e-12, minimum_volume))
        liquidity_score = 0.35 * recency_score + 0.25 * trade_score + 0.20 * volume_score + 0.20 * (1.0 if delta_ok else 0.0)
        return Candidate(
            instrument=instrument,
            expiry_rank=expiry_rank,
            dte_days=(instrument.expiry_timestamp_ms - bucket_ms) / DAY_MS,
            tier=tier,
            activity=activity,
            mark_price_btc=mark,
            last_trade_price_btc=_float_or_none((bar_metrics or {}).get("last_trade_price_btc")),
            index_price_usd=current_index,
            iv_pct=iv_pct,
            model_delta=model_delta,
            anchor_age_seconds=anchor_age,
            quality_flags=quality,
            entry_eligible=entry_eligible,
            liquidity_score=float(liquidity_score),
        )

    def _fresh_global_index(self, state: _SnapshotState, bucket_ms: int) -> float | None:
        if state.global_index_price is None or state.global_index_timestamp_ms is None:
            return None
        maximum_age = int(float(self.pricing_cfg["index_max_age_minutes"]) * 60 * 1000)
        if bucket_ms - state.global_index_timestamp_ms > maximum_age:
            return None
        return float(state.global_index_price)

    @staticmethod
    def _activity_eligible(activity: ActivityStat, tier: dict[str, Any]) -> bool:
        count_ok = activity.trade_count >= int(tier["min_regular_trades"])
        volume_threshold = tier.get("min_volume_btc")
        if volume_threshold is None:
            return bool(count_ok)
        return bool(count_ok or activity.volume_btc >= float(volume_threshold))

    def _tier_for_dte(self, dte_days: float) -> dict[str, Any] | None:
        for tier in self.snapshot_cfg.get("tiers") or []:
            if float(tier["dte_min"]) <= dte_days <= float(tier["dte_max"]):
                return dict(tier)
        return None

    def _select_expiry_contracts(self, candidates: list[Candidate], tier: dict[str, Any]) -> list[Candidate]:
        if not candidates:
            return []
        reference_index = next((item.index_price_usd for item in candidates if item.index_price_usd is not None), None)
        if reference_index is None:
            reference_index = next((item.instrument.strike_usd for item in candidates), None)
        if reference_index is None or reference_index <= 0:
            return []

        within_delta = [
            item
            for item in candidates
            if item.abs_delta is not None
            and float(tier["min_abs_delta"]) <= float(item.abs_delta) <= float(tier["max_abs_delta"])
        ]
        selection_pool = within_delta or list(candidates)
        by_strike: dict[float, list[Candidate]] = defaultdict(list)
        for item in selection_pool:
            by_strike[float(item.instrument.strike_usd)].append(item)
        strikes = sorted(by_strike)
        atm_index = min(range(len(strikes)), key=lambda index: (abs(math.log(strikes[index] / float(reference_index))), strikes[index]))

        selected: list[Candidate] = []
        seen: set[int] = set()

        def add(item: Candidate, priority: int) -> None:
            if item.instrument.instrument_id in seen:
                return
            seen.add(item.instrument.instrument_id)
            item.priority = priority
            selected.append(item)

        # Preserve an ordered strike cluster before isolated target-delta legs.
        sides = int(tier["atm_strikes_each_side"])
        strike_indexes = [atm_index]
        for offset in range(1, sides + 1):
            if atm_index - offset >= 0:
                strike_indexes.append(atm_index - offset)
            if atm_index + offset < len(strikes):
                strike_indexes.append(atm_index + offset)
        for ordinal, strike_index in enumerate(strike_indexes):
            for item in sorted(
                by_strike[strikes[strike_index]],
                key=lambda value: (0 if value.instrument.option_type == 1 else 1, -value.liquidity_score, value.instrument.instrument_id),
            ):
                add(item, 0 if ordinal == 0 else 1)

        target_deltas: list[tuple[float, int]] = []
        if bool(tier.get("include_25_delta_if_active")):
            target_deltas.append((0.25, 2))
        if bool(tier.get("include_15_delta_if_active")):
            target_deltas.append((0.15, 3))
        for target_delta, priority in target_deltas:
            for option_type in (1, -1):
                eligible = [
                    item
                    for item in within_delta
                    if item.entry_eligible and item.instrument.option_type == option_type and item.abs_delta is not None
                ]
                if eligible:
                    add(
                        min(
                            eligible,
                            key=lambda value: (
                                abs(float(value.abs_delta) - target_delta),
                                -value.liquidity_score,
                                value.instrument.instrument_id,
                            ),
                        ),
                        priority,
                    )

        for item in sorted(
            selection_pool,
            key=lambda value: (
                0 if value.entry_eligible else 1,
                -value.liquidity_score,
                abs(math.log(value.instrument.strike_usd / float(reference_index))),
                value.instrument.instrument_id,
            ),
        ):
            add(item, 4)
            if len(selected) >= int(tier["max_contracts_per_expiry"]):
                break
        return selected[: int(tier["max_contracts_per_expiry"])]

    def _enforce_global_cap(self, candidates: list[Candidate]) -> list[Candidate]:
        selected: list[Candidate] = []
        seen: set[int] = set()
        # Reserve the ATM call/put pair(s) first for each of the daily selected
        # expiries, then rank the remainder by package priority and liquidity.
        ordered = sorted(
            candidates,
            key=lambda item: (
                0 if item.priority == 0 else 1,
                item.priority,
                item.expiry_rank,
                -item.liquidity_score,
                item.instrument.instrument_id,
            ),
        )
        for item in ordered:
            if item.instrument.instrument_id in seen:
                continue
            selected.append(item)
            seen.add(item.instrument.instrument_id)
            if len(selected) >= self.max_rows:
                break
        return sorted(selected, key=lambda item: item.instrument.instrument_id)

    def _candidate_row(self, candidate: Candidate, bucket_ms: int, bar: dict[str, Any] | None) -> dict[str, Any]:
        values = bar or {}
        return {
            "timestamp_ms": int(bucket_ms),
            "instrument_id": int(candidate.instrument.instrument_id),
            "mark_price_btc": candidate.mark_price_btc,
            "last_trade_price_btc": candidate.last_trade_price_btc,
            "index_price_usd": candidate.index_price_usd,
            "iv_pct": candidate.iv_pct,
            "model_delta": candidate.model_delta,
            "volume_5m": float(values.get("volume_5m") or 0.0),
            "trade_count_5m": min(65535, max(0, int(values.get("trade_count_5m") or 0))),
            "buy_volume_5m": float(values.get("buy_volume_5m") or 0.0),
            "sell_volume_5m": float(values.get("sell_volume_5m") or 0.0),
            "anchor_age_seconds": candidate.anchor_age_seconds,
            "quality_flags": int(candidate.quality_flags),
            "entry_eligible": bool(candidate.entry_eligible),
        }

    def _validate_day_rows(
        self,
        rows: list[dict[str, Any]],
        expiries_by_timestamp: dict[int, set[int]],
        instruments: dict[int, Instrument],
    ) -> None:
        by_timestamp: dict[int, set[int]] = defaultdict(set)
        for row in rows:
            timestamp = int(row["timestamp_ms"])
            instrument_id = int(row["instrument_id"])
            if timestamp % INTERVAL_MS:
                raise SnapshotBuildError(f"snapshot timestamp is not on the 5m UTC grid: {timestamp}")
            if instrument_id in by_timestamp[timestamp]:
                raise SnapshotBuildError(f"duplicate snapshot key: ({timestamp}, {instrument_id})")
            by_timestamp[timestamp].add(instrument_id)
            instrument = instruments[instrument_id]
            if instrument.expiry_timestamp_ms <= timestamp:
                raise SnapshotBuildError(f"post-expiry snapshot row for instrument_id={instrument_id}")
            source = int(row["quality_flags"]) & MARK_SOURCE_MASK
            if source not in {
                int(SnapshotQualityFlags.MARK_EXCHANGE_OBSERVED),
                int(SnapshotQualityFlags.MARK_ANCHORED_IV_RECONSTRUCTED),
                int(SnapshotQualityFlags.MARK_UNAVAILABLE),
            }:
                raise SnapshotBuildError(f"snapshot row has ambiguous mark provenance: {source}")
            if bool(row["entry_eligible"]) and (
                source == int(SnapshotQualityFlags.MARK_UNAVAILABLE)
                or int(row["quality_flags"]) & int(SnapshotQualityFlags.ANCHOR_STALE | SnapshotQualityFlags.ACTIVITY_INSUFFICIENT)
            ):
                raise SnapshotBuildError("entry_eligible snapshot row lacks a fresh eligible mark")
        if any(len(values) > self.max_rows for values in by_timestamp.values()):
            raise SnapshotBuildError("snapshot hard cap exceeded")
        if any(len(values) > self.max_expiries for values in expiries_by_timestamp.values()):
            raise SnapshotBuildError("snapshot expiry cap exceeded")

    def _snapshot_path(self, value: date) -> Path:
        return (
            self.config.snapshot_5m_root
            / f"currency={self.config.currency}"
            / f"year={value.year:04d}"
            / f"month={value.month:02d}"
            / f"day={value.day:02d}"
            / "part-00000.parquet"
        )

    def _validate_existing_parts(self, days: list[date]) -> None:
        expected = _schema_types(snapshot_5m_schema())
        for current_day in days:
            path = self._snapshot_path(current_day)
            if not path.exists():
                continue
            schema = pq.ParquetFile(path).schema_arrow
            if _schema_types(schema) != expected:
                raise SnapshotBuildError(f"existing snapshot schema mismatch: {path}")
            metadata = {str(key, "utf-8"): str(value, "utf-8") for key, value in (schema.metadata or {}).items()}
            if metadata.get("config_hash") != self.config.config_hash:
                raise SnapshotBuildError(
                    f"existing snapshot config_hash differs from this frozen Phase 7 config: {path}"
                )
            if metadata.get("source_dataset_id") != RAW_TRADE_DATASET_ID:
                raise SnapshotBuildError(f"existing snapshot has unexpected raw source identity: {path}")

    def _write_snapshot_day(self, current_day: date, rows: list[dict[str, Any]]) -> dict[str, Any]:
        target = self._snapshot_path(current_day)
        if target.exists():
            raise SnapshotBuildError(f"refusing to rewrite existing Phase 7 snapshot partition: {target}")
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
        table = pa.Table.from_pylist(rows, schema=snapshot_5m_schema())
        metadata = {
            "dataset_version": DATASET_VERSION,
            "snapshot_version": SNAPSHOT_VERSION,
            "universe_version": UNIVERSE_VERSION,
            "pricing_version": PRICING_VERSION,
            "source_dataset_id": RAW_TRADE_DATASET_ID,
            "config_hash": self.config.config_hash,
            "timestamp_window": "(t-5m,t] UTC",
            "premium_currency": "BTC",
            "index_and_strike_currency": "USD",
            "iv_unit": "percent",
            "model_delta_convention": "signed_black_selection_delta_index_proxy_v1",
            "quality_flags": json.dumps({flag.name: int(flag) for flag in SnapshotQualityFlags}, sort_keys=True),
        }
        table = table.replace_schema_metadata({key.encode("utf-8"): value.encode("utf-8") for key, value in metadata.items()})
        try:
            pq.write_table(
                table,
                temporary,
                compression="zstd",
                compression_level=int(self.config.raw["canonical_trades"].get("compression_level", 6)),
                row_group_size=65_536,
                use_dictionary=True,
            )
            with temporary.open("rb") as handle:
                os.fsync(handle.fileno())
            projected = self._permanent_bytes + temporary.stat().st_size
            hard_limit = int(float(self.config.raw["disk_budget"]["post_cleanup_filesystem_limit_gib"]) * 1024**3)
            if projected > hard_limit:
                raise SnapshotBuildError(
                    f"Phase 7 output would exceed the permanent V1 disk budget: {projected} > {hard_limit}"
                )
            result = publish_existing_file_atomic(temporary, target)
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise
        self._permanent_bytes += int(result["bytes"])
        return {key: str(value) if isinstance(value, Path) else value for key, value in result.items()}

    def _write_checkpoint(
        self,
        *,
        status: str,
        start_day: date,
        end_day: date,
        last_completed_day: date | None,
        preflight: dict[str, Any],
        metrics: SnapshotMetrics,
        replay_start: date,
    ) -> None:
        _atomic_json(
            self.checkpoint_path,
            {
                "phase": "Phase 7",
                "status": status,
                "updated_at": utc_now_iso(),
                "config_hash": self.config.config_hash,
                "source_dataset_id": RAW_TRADE_DATASET_ID,
                "snapshot_root": self.config.to_storage_reference(self.config.snapshot_5m_root),
                "start_day": start_day.isoformat(),
                "end_day": end_day.isoformat(),
                "replay_start_day": replay_start.isoformat(),
                "last_completed_day": last_completed_day.isoformat() if last_completed_day else None,
                "preflight": preflight,
                "metrics": metrics.as_payload(),
            },
        )


class DeribitSnapshot5mValidator:
    """External-memory validation of completed Phase 7 output."""

    def __init__(self, config: DeribitConfig, *, options: SnapshotBuildOptions | None = None):
        self.config = config
        self.options = options or SnapshotBuildOptions()

    def run(self) -> dict[str, Any]:
        files = sorted(
            path
            for path in self.config.snapshot_5m_root.rglob("*.parquet")
            if path.is_file() and not path.name.endswith(".tmp")
        )
        errors: list[str] = []
        expected = _schema_types(snapshot_5m_schema())
        for path in files:
            schema = pq.ParquetFile(path).schema_arrow
            if _schema_types(schema) != expected:
                errors.append(f"schema mismatch: {path}")
                continue
            metadata = {str(key, "utf-8"): str(value, "utf-8") for key, value in (schema.metadata or {}).items()}
            if metadata.get("config_hash") != self.config.config_hash:
                errors.append(f"config hash mismatch: {path}")
            if metadata.get("source_dataset_id") != RAW_TRADE_DATASET_ID:
                errors.append(f"source dataset mismatch: {path}")
        if not files:
            errors.append("snapshot storage is empty")
            return self._payload(files, {}, errors)

        con = self._open_validation_duckdb()
        try:
            file_values = [str(path) for path in files]
            dimension = str(instrument_dimension_path(self.config))
            stats_row = con.execute(
                """
                WITH snapshot AS (
                    SELECT * FROM read_parquet(?, hive_partitioning=true)
                ),
                with_dimension AS (
                    SELECT snapshot.*, dimension.expiry_timestamp_ms
                    FROM snapshot
                    LEFT JOIN read_parquet(?) AS dimension USING (instrument_id)
                ),
                row_counts AS (
                    SELECT timestamp_ms, COUNT(*) AS n
                    FROM snapshot
                    GROUP BY timestamp_ms
                ),
                expiry_counts AS (
                    SELECT timestamp_ms, COUNT(DISTINCT expiry_timestamp_ms) AS n
                    FROM with_dimension
                    GROUP BY timestamp_ms
                )
                SELECT
                    (SELECT COUNT(*) FROM snapshot),
                    (SELECT MIN(timestamp_ms) FROM snapshot),
                    (SELECT MAX(timestamp_ms) FROM snapshot),
                    (SELECT COALESCE(MAX(n), 0) FROM row_counts),
                    (SELECT COALESCE(MAX(n), 0) FROM expiry_counts),
                    (SELECT COUNT(*) FROM (SELECT timestamp_ms, instrument_id, COUNT(*) AS n FROM snapshot GROUP BY timestamp_ms, instrument_id HAVING n > 1)),
                    (SELECT COUNT(*) FROM with_dimension WHERE expiry_timestamp_ms IS NULL),
                    (SELECT COUNT(*) FROM with_dimension WHERE expiry_timestamp_ms <= timestamp_ms),
                    (SELECT COUNT(*) FROM snapshot WHERE timestamp_ms % ? != 0),
                    (SELECT COUNT(*) FROM snapshot WHERE (quality_flags & ?) NOT IN (?, ?, ?)),
                    (SELECT COUNT(*) FROM snapshot WHERE entry_eligible AND ((quality_flags & ?) = ? OR (quality_flags & ?) != 0)),
                    (SELECT COUNT(*) FROM snapshot WHERE volume_5m < 0 OR trade_count_5m < 0 OR buy_volume_5m < 0 OR sell_volume_5m < 0),
                    (SELECT COUNT(*) FROM snapshot WHERE mark_price_btc IS NOT NULL AND mark_price_btc < 0),
                    (SELECT COUNT(*) FROM snapshot WHERE iv_pct IS NOT NULL AND iv_pct <= 0)
                """,
                [
                    file_values,
                    dimension,
                    INTERVAL_MS,
                    MARK_SOURCE_MASK,
                    int(SnapshotQualityFlags.MARK_EXCHANGE_OBSERVED),
                    int(SnapshotQualityFlags.MARK_ANCHORED_IV_RECONSTRUCTED),
                    int(SnapshotQualityFlags.MARK_UNAVAILABLE),
                    MARK_SOURCE_MASK,
                    int(SnapshotQualityFlags.MARK_UNAVAILABLE),
                    int(SnapshotQualityFlags.ANCHOR_STALE | SnapshotQualityFlags.ACTIVITY_INSUFFICIENT),
                ],
            ).fetchone()
        finally:
            con.close()

        labels = (
            "rows",
            "min_timestamp_ms",
            "max_timestamp_ms",
            "max_rows_per_timestamp",
            "max_expiries_per_timestamp",
            "duplicate_keys",
            "missing_dimension_rows",
            "post_expiry_rows",
            "off_grid_rows",
            "ambiguous_mark_source_rows",
            "invalid_entry_eligible_rows",
            "negative_activity_rows",
            "negative_mark_rows",
            "invalid_iv_rows",
        )
        stats = {label: (int(value) if value is not None else 0) for label, value in zip(labels, stats_row or ())}
        if stats.get("rows", 0) <= 0:
            errors.append("snapshot has no rows")
        if stats.get("max_rows_per_timestamp", 0) > int(self.config.raw["snapshot_5m"]["max_rows_per_timestamp"]):
            errors.append("snapshot hard row cap exceeded")
        if stats.get("max_expiries_per_timestamp", 0) > int(self.config.raw["snapshot_5m"]["max_total_expiries"]):
            errors.append("snapshot expiry cap exceeded")
        for key in (
            "duplicate_keys",
            "missing_dimension_rows",
            "post_expiry_rows",
            "off_grid_rows",
            "ambiguous_mark_source_rows",
            "invalid_entry_eligible_rows",
            "negative_activity_rows",
            "negative_mark_rows",
            "invalid_iv_rows",
        ):
            if stats.get(key, 0):
                errors.append(f"{key}={stats[key]}")
        return self._payload(files, stats, errors)

    def _open_validation_duckdb(self) -> duckdb.DuckDBPyConnection:
        """Open a bounded validator connection with an explicit writable spill root.

        The collector image has no writable checkout directory.  DuckDB may
        create its default ``.tmp`` directory only after a large validator
        query starts spilling, so configure the project runtime root up front
        rather than relying on the process working directory.
        """

        temp_dir = data_root() / "_tmp" / "duckdb" / "phase_7_validation"
        temp_dir.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(database=":memory:")
        con.execute(f"SET threads = {max(1, int(self.options.duckdb_threads))}")
        con.execute(f"SET memory_limit = '{max(128, int(self.options.duckdb_memory_limit_mb))}MB'")
        con.execute("SET preserve_insertion_order = false")
        con.execute("SET TimeZone = 'UTC'")
        con.execute("SET temp_directory = ?", [str(temp_dir)])
        return con

    def _payload(self, files: list[Path], stats: dict[str, Any], errors: list[str]) -> dict[str, Any]:
        return {
            "phase": "Phase 7",
            "status": "ok" if not errors else "blocked",
            "validated_at": utc_now_iso(),
            "snapshot_root": str(self.config.snapshot_5m_root),
            "snapshot_files": len(files),
            "snapshot_bytes": bytes_under(self.config.snapshot_5m_root),
            "config_hash": self.config.config_hash,
            "source_dataset_id": RAW_TRADE_DATASET_ID,
            "stats": stats,
            "errors": errors,
            "duckdb": {
                "threads": max(1, int(self.options.duckdb_threads)),
                "memory_limit_mb": max(128, int(self.options.duckdb_memory_limit_mb)),
                "preserve_insertion_order": False,
            },
        }


def _date_range(start: date, end: date) -> list[date]:
    values: list[date] = []
    current = start
    while current <= end:
        values.append(current)
        current += timedelta(days=1)
    return values


def _float_or_none(value: Any) -> float | None:
    if value is None:
        return None
    parsed = float(value)
    return parsed if math.isfinite(parsed) else None


__all__ = [
    "DEFAULT_DUCKDB_MEMORY_MB",
    "DEFAULT_DUCKDB_THREADS",
    "DEFAULT_MIN_FREE_GIB",
    "DeribitSnapshot5mBuilder",
    "DeribitSnapshot5mValidator",
    "INTERVAL_MS",
    "MARK_SOURCE_MASK",
    "RAW_TRADE_DATASET_ID",
    "SNAPSHOT_DATASET_ID",
    "SnapshotBuildError",
    "SnapshotBuildOptions",
    "SnapshotQualityFlags",
]
