from __future__ import annotations

import contextlib
import gc
import math
import os
import re
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa

from loaders.deribit_columns import CANONICAL_TRADE_COLUMNS, SNAPSHOT_5M_COLUMNS
from loaders.deribit_execution_proxy import (
    DAY_MS,
    EXECUTION_PROXY_VERSION,
    PROXY_COLUMNS,
    DeribitExecutionProxy,
    ExecutionProxyConfig,
)
from loaders.deribit_overlay import OverlayCacheManager
from storage_manifest import assert_loader_compatible

BASE_DIR = Path(__file__).resolve().parents[1]
LOADER_CONTRACT_VERSION = "hmd-loader-v1"
TRADE_RELEASE_DATASET_ID = "deribit_btc_options_v1_compact_liquid"
SNAPSHOT_RELEASE_DATASET_ID = "deribit_btc_options_v1_snapshot_5m"
OVERLAY_RELEASE_DATASET_ID = "deribit_btc_options_v1_overlay_5m"
EXECUTION_PROXY_RELEASE_DATASET_ID = "deribit_btc_options_v1_execution_proxy_5m"
INSTRUMENT_DIMENSION_RELATIVE = Path("options/deribit/instruments")
INTERVAL_MS = 5 * 60 * 1000
OVERLAY_MAX_ANCHOR_AGE_MS = 24 * 60 * 60 * 1000
OVERLAY_INDEX_MAX_AGE_MS = 30 * 60 * 1000
MAX_OVERLAY_INSTRUMENTS = 32

# The Phase 6.5 release is a frozen BTC/V1 tape.  A bounded default prevents
# a research notebook from accidentally materialising its full 22M+ event
# history into Pandas, while still allowing a whole month of normal research.
DEFAULT_MAX_QUERY_DAYS = 31
HARD_MAX_QUERY_DAYS = 366
DEFAULT_DUCKDB_MEMORY_LIMIT = "2GB"
_MEMORY_LIMIT_RE = re.compile(r"^[1-9][0-9]*(?:\.[0-9]+)?(?:KB|MB|GB|TB|KiB|MiB|GiB|TiB)$", re.IGNORECASE)

INSTRUMENT_DIMENSION_COLUMNS = [
    "instrument_name",
    "currency",
    "expiry_timestamp_ms",
    "strike_usd",
    "option_type",
    "contract_size",
    "tick_size",
    "min_trade_amount",
    "settlement_currency",
]
SNAPSHOT_DERIVED_COLUMNS = ["dte_days", "mark_source", "forward_source"]
SNAPSHOT_FULL_COLUMNS = list(SNAPSHOT_5M_COLUMNS) + INSTRUMENT_DIMENSION_COLUMNS + SNAPSHOT_DERIVED_COLUMNS
OVERLAY_EXTRA_COLUMNS = ["overlay_pinned", "overlay_source"]
OVERLAY_FULL_COLUMNS = list(SNAPSHOT_FULL_COLUMNS) + OVERLAY_EXTRA_COLUMNS
QUANTBT_CHAIN_COLUMNS = [
    "timestamp_ns",
    "instrument_id",
    "venue",
    "underlying_id",
    "expiry_ns",
    "strike",
    "option_kind",
    "bid_price",
    "bid_size",
    "ask_price",
    "ask_size",
    "mark_price",
    "last_price",
    "index_price",
    "forward_price",
    "mark_iv",
    "bid_iv",
    "ask_iv",
    "delta",
    "gamma",
    "vega",
    "theta",
    "open_interest",
    "volume",
    "quote_currency",
    "settlement_currency",
    "sequence_id",
    "source_latency_ns",
]


def _storage_root() -> Path:
    return Path(
        os.getenv(
            "HISTORICAL_MARKET_DATA_ROOT",
            os.getenv("DATA_ROOT", str(BASE_DIR / "storage")),
        )
    ).resolve()


def _release_manifest_enforced() -> bool:
    explicit = os.getenv("HISTORICAL_MARKET_DATA_ROOT")
    forced = os.getenv("HISTORICAL_MARKET_DATA_REQUIRE_RELEASE_MANIFEST", "").strip().lower()
    return bool(explicit) or forced in {"1", "true", "yes", "on"}


def _assert_reader_compatible(dataset_id: str) -> None:
    if _release_manifest_enforced():
        assert_loader_compatible(
            _storage_root(),
            dataset_id=dataset_id,
            loader_contract_version=LOADER_CONTRACT_VERSION,
        )


def _path_list(paths: list[Path]) -> str:
    quoted = [f"'{str(path).replace(chr(39), chr(39) + chr(39))}'" for path in paths]
    return "[" + ", ".join(quoted) + "]"


def _resolve_columns(
    columns: str | list[str] | tuple[str, ...] | None,
    default: list[str],
) -> list[str] | None:
    if columns == "full":
        return None
    if columns is None:
        return list(default)
    if isinstance(columns, str):
        return [columns]
    seen: set[str] = set()
    resolved: list[str] = []
    for col in columns:
        value = str(col)
        if value not in seen:
            seen.add(value)
            resolved.append(value)
    unknown = sorted(set(resolved) - set(default))
    if unknown:
        raise ValueError(f"unsupported Deribit column projection: {unknown!r}; allowed={default!r}")
    return resolved


def _parse_utc_timestamp(value: str | None, *, parameter: str) -> pd.Timestamp | None:
    if value is None:
        return None
    try:
        parsed = pd.Timestamp(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{parameter} must be a parseable UTC datetime, got {value!r}") from exc
    if pd.isna(parsed):
        raise ValueError(f"{parameter} must not be NaT")
    if parsed.tzinfo is not None:
        parsed = parsed.tz_convert("UTC").tz_localize(None)
    return parsed


def _max_query_days() -> int:
    raw = os.getenv("HMD_DERIBIT_MAX_QUERY_DAYS", str(DEFAULT_MAX_QUERY_DAYS)).strip()
    try:
        configured = int(raw)
    except ValueError:
        configured = DEFAULT_MAX_QUERY_DAYS
    return max(1, min(configured, HARD_MAX_QUERY_DAYS))


def _duckdb_settings() -> tuple[int, str]:
    default_threads = min(8, max(1, os.cpu_count() or 1))
    try:
        configured_threads = int(os.getenv("HMD_DERIBIT_DUCKDB_THREADS", str(default_threads)))
    except ValueError:
        configured_threads = default_threads
    threads = max(1, min(configured_threads, 8))

    memory_limit = os.getenv("HMD_DERIBIT_DUCKDB_MEMORY_LIMIT", DEFAULT_DUCKDB_MEMORY_LIMIT).strip()
    if not _MEMORY_LIMIT_RE.fullmatch(memory_limit):
        memory_limit = DEFAULT_DUCKDB_MEMORY_LIMIT
    return threads, memory_limit


@contextlib.contextmanager
def _duckdb_connection():
    """Open a bounded DuckDB connection with a disposable spill directory.

    A read-only consumer must never use the source checkout as DuckDB's
    fallback working directory.  Keeping spills in a process-private system
    temporary directory also makes cleanup explicit after a large projection.
    """

    import duckdb

    spill = Path(tempfile.mkdtemp(prefix="hmd-deribit-duckdb-"))
    con = duckdb.connect(database=":memory:")
    try:
        threads, memory_limit = _duckdb_settings()
        con.execute(f"SET threads = {threads}")
        con.execute(f"SET memory_limit = '{memory_limit}'")
        con.execute("SET preserve_insertion_order = false")
        con.execute("SET TimeZone = 'UTC'")
        con.execute("SET temp_directory = ?", [str(spill)])
        yield con
    finally:
        try:
            con.close()
        finally:
            shutil.rmtree(spill, ignore_errors=True)


def _require_btc_v1(*, currency: str, version: str, endpoint: str) -> None:
    if str(version) != "v1":
        raise ValueError(f"{endpoint} accepts only Deribit version='v1'")
    if str(currency).upper() != "BTC":
        raise ValueError(f"{endpoint} accepts only Deribit currency='BTC'")


def _require_bounded_dates(
    *,
    start_date: str | None,
    end_date: str | None,
    endpoint: str,
) -> tuple[pd.Timestamp, pd.Timestamp]:
    start_ts = _parse_utc_timestamp(start_date, parameter="start_date")
    end_ts = _parse_utc_timestamp(end_date, parameter="end_date")
    if start_ts is None or end_ts is None:
        raise ValueError(
            f"{endpoint} requires explicit start_date and end_date; use a bounded window "
            f"(default maximum {_max_query_days()} days)"
        )
    if end_ts < start_ts:
        raise ValueError("end_date must be greater than or equal to start_date")
    maximum_ns = _max_query_days() * 24 * 60 * 60 * 1_000_000_000
    if int(end_ts.value) - int(start_ts.value) > maximum_ns:
        raise ValueError(
            f"{endpoint} date window exceeds {_max_query_days()} days; split the request into bounded windows"
        )
    return start_ts, end_ts


def _normalise_instruments(instruments: list[int] | int | None, *, required: bool = False) -> list[int]:
    if instruments is None:
        if required:
            raise ValueError("instrument_ids is required")
        return []
    values = [instruments] if isinstance(instruments, int) else list(instruments)
    normalised = sorted({int(value) for value in values})
    if required and not normalised:
        raise ValueError("instrument_ids must contain at least one numeric instrument ID")
    return normalised


def _normalise_option_type(value: str | int | None) -> int | None:
    if value is None:
        return None
    if isinstance(value, int) and value in {-1, 1}:
        return int(value)
    rendered = str(value).strip().upper()
    mapping = {"C": 1, "CALL": 1, "1": 1, "P": -1, "PUT": -1, "-1": -1}
    if rendered not in mapping:
        raise ValueError("option_type must be one of C/call/1 or P/put/-1")
    return mapping[rendered]


def _normalise_dte(dte_min: float | int | None, dte_max: float | int | None) -> tuple[float | None, float | None]:
    lower = None if dte_min is None else float(dte_min)
    upper = None if dte_max is None else float(dte_max)
    if lower is not None and (not math.isfinite(lower) or lower < 0.0):
        raise ValueError("dte_min must be a finite value >= 0")
    if upper is not None and (not math.isfinite(upper) or upper < 0.0):
        raise ValueError("dte_max must be a finite value >= 0")
    if lower is not None and upper is not None and upper < lower:
        raise ValueError("dte_max must be greater than or equal to dte_min")
    return lower, upper


def _dimension_path(version: str) -> Path:
    return _storage_root() / INSTRUMENT_DIMENSION_RELATIVE / f"version={version}" / "instruments.parquet"


def _dimension_frame(version: str, *, instruments: list[int] | None = None) -> pd.DataFrame:
    path = _dimension_path(version)
    if not path.is_file():
        raise FileNotFoundError(f"missing accepted Deribit instrument dimension: {path}")
    columns = ["instrument_id", *INSTRUMENT_DIMENSION_COLUMNS]
    frame = pd.read_parquet(path, columns=columns, engine="pyarrow")
    if instruments:
        frame = frame[frame["instrument_id"].isin(instruments)].copy()
    if frame.empty and instruments:
        raise ValueError(f"Deribit instrument IDs are absent from the released dimension: {instruments!r}")
    if frame.duplicated("instrument_id").any():
        raise ValueError("Deribit instrument dimension contains duplicate instrument_id values")
    return frame


def _mark_source(flags: Any) -> str:
    try:
        source = int(flags) & 0b111
    except (TypeError, ValueError):
        return "unavailable"
    if source == 0b001:
        return "exchange_mark_at_trade"
    if source == 0b010:
        return "anchored_iv_reconstruction"
    return "unavailable"


def _release_unused_memory() -> dict[str, int]:
    """Best-effort cleanup after bounded reader-side materialization."""

    collected = int(gc.collect())
    try:
        pa.default_memory_pool().release_unused()
    except Exception:  # pragma: no cover - allocator support differs by platform
        pass
    try:
        allocated = int(pa.total_allocated_bytes())
    except Exception:  # pragma: no cover
        allocated = -1
    return {"gc_collected_objects": collected, "pyarrow_allocated_bytes_after_release": allocated}


def _validate_trade_frame(frame: pd.DataFrame) -> None:
    """Validate only the columns requested by this bounded reader query.

    The canonical full-store checks belong to the Phase 6 evidence.  This
    lightweight read-time validation verifies the selected projected values and
    key uniqueness without re-scanning fields that the caller intentionally
    did not load.
    """

    if frame.empty:
        return

    required_positive = ("timestamp_ms", "instrument_id", "trade_seq", "price_btc", "amount_base")
    for column in required_positive:
        if column not in frame.columns:
            continue
        values = frame[column]
        if values.isna().any() or (values <= 0).any():
            raise ValueError(f"Deribit trade query failed validation for {column}: expected non-null positive values")

    for column in ("contracts", "iv_pct", "index_price_usd"):
        if column in frame.columns:
            values = frame[column].dropna()
            if (values <= 0).any():
                raise ValueError(f"Deribit trade query failed validation for {column}: expected positive present values")

    if "direction" in frame.columns:
        values = frame["direction"]
        if values.isna().any() or not values.isin((-1, 1)).all():
            raise ValueError("Deribit trade query failed validation for direction")
    if "tick_direction" in frame.columns:
        values = frame["tick_direction"].dropna()
        if not values.isin((0, 1, 2, 3)).all():
            raise ValueError("Deribit trade query failed validation for tick_direction")

    key_columns = ["instrument_id", "trade_seq"]
    if all(column in frame.columns for column in key_columns) and frame.duplicated(key_columns).any():
        raise ValueError("Deribit trade query returned duplicate (instrument_id, trade_seq) keys")


class _DeribitParquetLoaderBase:
    dataset_name: str = ""
    release_dataset_id: str = ""
    path_parts: tuple[str, ...] = ()
    default_columns: list[str] = []
    timestamp_col: str = "timestamp_ms"
    order_columns: tuple[str, ...] = ("timestamp_ms", "instrument_id")

    def _root(self, version: str, currency: str) -> Path:
        return _storage_root().joinpath(*self.path_parts, f"version={version}", f"currency={currency.upper()}")

    def _files(self, *, version: str, currency: str, start_ts: pd.Timestamp | None, end_ts: pd.Timestamp | None) -> list[Path]:
        root = self._root(version, currency)
        if not root.exists():
            return []
        paths: list[Path] = []
        for year_dir in root.glob("year=*"):
            try:
                year = int(year_dir.name.split("=", 1)[1])
            except (IndexError, ValueError):
                continue
            if start_ts is not None and year < start_ts.year:
                continue
            if end_ts is not None and year > end_ts.year:
                continue
            for month_dir in year_dir.glob("month=*"):
                try:
                    month = int(month_dir.name.split("=", 1)[1])
                except (IndexError, ValueError):
                    continue
                if start_ts is not None and (year, month) < (start_ts.year, start_ts.month):
                    continue
                if end_ts is not None and (year, month) > (end_ts.year, end_ts.month):
                    continue
                for day_dir in month_dir.glob("day=*"):
                    try:
                        day = int(day_dir.name.split("=", 1)[1])
                    except (IndexError, ValueError):
                        continue
                    day_ts = pd.Timestamp(year=year, month=month, day=day)
                    if start_ts is not None and day_ts.normalize() < start_ts.normalize():
                        continue
                    if end_ts is not None and day_ts.normalize() > end_ts.normalize():
                        continue
                    paths.extend(sorted(day_dir.glob("*.parquet")))
        return sorted(path for path in paths if path.is_file())

    def _empty(self, columns: list[str] | None) -> pd.DataFrame:
        return pd.DataFrame(columns=columns or self.default_columns)

    def _query(
        self,
        *,
        version: str,
        currency: str,
        start_date: str | None,
        end_date: str | None,
        columns: str | list[str] | tuple[str, ...] | None,
        where: list[str] | None = None,
        params: list[Any] | None = None,
        limit: int | None = None,
    ) -> pd.DataFrame:
        if not self.release_dataset_id:
            raise RuntimeError(f"{self.dataset_name} is missing a release dataset identity")
        _assert_reader_compatible(self.release_dataset_id)
        start_ts = _parse_utc_timestamp(start_date, parameter="start_date")
        end_ts = _parse_utc_timestamp(end_date, parameter="end_date")
        if start_ts is not None and end_ts is not None and end_ts < start_ts:
            raise ValueError("end_date must be greater than or equal to start_date")
        read_columns = _resolve_columns(columns, self.default_columns)
        if limit is not None:
            limit = int(limit)
            if limit < 0:
                raise ValueError("limit must be greater than or equal to zero")
            if limit == 0:
                return self._empty(read_columns)
        files = self._files(version=version, currency=currency, start_ts=start_ts, end_ts=end_ts)
        if not files:
            return self._empty(read_columns)

        selected = "*" if read_columns is None else ", ".join(read_columns)
        filters = [f"{self.timestamp_col} IS NOT NULL"]
        query_params: list[Any] = []
        if start_ts is not None:
            filters.append(f"{self.timestamp_col} >= ?")
            query_params.append(int(start_ts.timestamp() * 1000))
        if end_ts is not None:
            filters.append(f"{self.timestamp_col} <= ?")
            query_params.append(int(end_ts.timestamp() * 1000))
        if where:
            filters.extend(where)
            query_params.extend(params or [])

        limit_sql = f" LIMIT {limit}" if limit is not None else ""
        query = f"""
            SELECT {selected}
            FROM read_parquet({_path_list(files)}, hive_partitioning=true)
            WHERE {" AND ".join(filters)}
            ORDER BY {", ".join(self.order_columns)}
            {limit_sql}
        """
        with _duckdb_connection() as con:
            return con.execute(query, query_params).fetchdf()


class DeribitOptionTradesLoader(_DeribitParquetLoaderBase):
    dataset_name = "deribit_option_trades"
    release_dataset_id = TRADE_RELEASE_DATASET_ID
    path_parts = ("options", "deribit", "trades")
    default_columns = list(CANONICAL_TRADE_COLUMNS)
    order_columns = ("timestamp_ms", "instrument_id", "trade_seq")

    def load(
        self,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        currency: str = "BTC",
        instruments: list[int] | int | None = None,
        option_type: str | None = None,
        dte_min: int | None = None,
        dte_max: int | None = None,
        columns: str | list[str] | tuple[str, ...] | None = None,
        version: str = "v1",
        limit: int | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        if option_type is not None or dte_min is not None or dte_max is not None:
            raise NotImplementedError(
                "option_type/dte_min/dte_max require an accepted, versioned Deribit instrument-dimension release; "
                "Phase 6.5 publishes raw trade events only"
            )
        if str(version) != "v1":
            raise ValueError("Phase 6.5 accepts only Deribit version='v1'")
        if str(currency).upper() != "BTC":
            raise ValueError("Phase 6.5 accepts only Deribit currency='BTC'")
        start_ts = _parse_utc_timestamp(start_date, parameter="start_date")
        end_ts = _parse_utc_timestamp(end_date, parameter="end_date")
        if start_ts is None or end_ts is None:
            raise ValueError(
                "Deribit raw-trade reads require explicit start_date and end_date; "
                "use a bounded window (default maximum 31 days)"
            )
        if end_ts < start_ts:
            raise ValueError("end_date must be greater than or equal to start_date")
        max_query_days = _max_query_days()
        max_window_ns = max_query_days * 24 * 60 * 60 * 1_000_000_000
        if int(end_ts.value) - int(start_ts.value) > max_window_ns:
            raise ValueError(
                f"Deribit raw-trade date window exceeds {max_query_days} days; "
                "split the request into bounded windows or configure a lower safe limit"
            )
        where: list[str] = []
        params: list[Any] = []
        if instruments is not None:
            values = [instruments] if isinstance(instruments, int) else list(instruments)
            if not values:
                where.append("1 = 0")
            else:
                placeholders = ", ".join("?" for _ in values)
                where.append(f"instrument_id IN ({placeholders})")
                params.extend(int(value) for value in values)
        frame = self._query(
            version=version,
            currency=currency.upper(),
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            where=where,
            params=params,
            limit=limit,
        )
        if check_val:
            _validate_trade_frame(frame)
        return frame


def _resolve_snapshot_columns(
    columns: str | list[str] | tuple[str, ...] | None,
    *,
    overlay: bool = False,
) -> list[str]:
    allowed = OVERLAY_FULL_COLUMNS if overlay else SNAPSHOT_FULL_COLUMNS
    default = OVERLAY_FULL_COLUMNS if overlay else list(SNAPSHOT_5M_COLUMNS)
    if columns == "full":
        return list(allowed)
    if columns is None:
        return list(default)
    raw = [columns] if isinstance(columns, str) else list(columns)
    selected: list[str] = []
    for value in raw:
        column = str(value)
        if column not in selected:
            selected.append(column)
    unknown = sorted(set(selected).difference(allowed))
    if unknown:
        raise ValueError(f"unsupported Deribit snapshot projection: {unknown!r}; allowed={allowed!r}")
    return selected


def _validate_limit(limit: int | None) -> int | None:
    if limit is None:
        return None
    rendered = int(limit)
    if rendered < 0:
        raise ValueError("limit must be greater than or equal to zero")
    return rendered


def _validate_snapshot_frame(frame: pd.DataFrame) -> None:
    """Validate only loaded values; full-store validation remains Phase 7 evidence."""

    if frame.empty:
        return
    if "timestamp_ms" in frame:
        timestamps = pd.to_numeric(frame["timestamp_ms"], errors="coerce")
        if timestamps.isna().any() or (timestamps.astype("int64") % INTERVAL_MS != 0).any():
            raise ValueError("Deribit snapshot query has invalid non-5m timestamp_ms values")
    if {"timestamp_ms", "instrument_id"}.issubset(frame.columns) and frame.duplicated(["timestamp_ms", "instrument_id"]).any():
        raise ValueError("Deribit snapshot query returned duplicate (timestamp_ms, instrument_id) keys")
    for column in ("mark_price_btc", "last_trade_price_btc", "index_price_usd", "iv_pct", "volume_5m", "buy_volume_5m", "sell_volume_5m"):
        if column not in frame:
            continue
        values = pd.to_numeric(frame[column], errors="coerce")
        present = values.dropna()
        if (present < 0.0).any():
            raise ValueError(f"Deribit snapshot query failed validation for {column}: expected non-negative present values")
    if "iv_pct" in frame and (pd.to_numeric(frame["iv_pct"], errors="coerce").dropna() <= 0.0).any():
        raise ValueError("Deribit snapshot query failed validation for iv_pct: expected positive present values")
    if {"expiry_timestamp_ms", "timestamp_ms"}.issubset(frame.columns):
        expiry = pd.to_numeric(frame["expiry_timestamp_ms"], errors="coerce")
        timestamp = pd.to_numeric(frame["timestamp_ms"], errors="coerce")
        if expiry.isna().any() or (expiry <= timestamp).any():
            raise ValueError("Deribit snapshot query contains missing-dimension or post-expiry rows")
    if {"entry_eligible", "quality_flags"}.issubset(frame.columns):
        flags = pd.to_numeric(frame["quality_flags"], errors="coerce").fillna(-1).astype("int64")
        unavailable = (flags & 0b111) == 0b100
        stale = (flags & ((1 << 3) | (1 << 4) | (1 << 5))) != 0
        if (frame["entry_eligible"].astype(bool) & (unavailable | stale)).any():
            raise ValueError("Deribit snapshot query has entry_eligible rows with unavailable/stale state")


class DeribitOptionSnapshots5mLoader(_DeribitParquetLoaderBase):
    """Date-pruned Phase 8 reader for the accepted 5m long/ragged tape."""

    dataset_name = "deribit_option_snapshots_5m"
    release_dataset_id = SNAPSHOT_RELEASE_DATASET_ID
    path_parts = ("options", "deribit", "snapshot_5m")
    default_columns = list(SNAPSHOT_5M_COLUMNS)

    def load(
        self,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        currency: str = "BTC",
        instruments: list[int] | int | None = None,
        option_type: str | int | None = None,
        dte_min: float | int | None = None,
        dte_max: float | int | None = None,
        entry_eligible_only: bool = False,
        columns: str | list[str] | tuple[str, ...] | None = None,
        version: str = "v1",
        limit: int | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        return self._load(
            start_date=start_date,
            end_date=end_date,
            currency=currency,
            instruments=instruments,
            option_type=option_type,
            dte_min=dte_min,
            dte_max=dte_max,
            entry_eligible_only=entry_eligible_only,
            columns=columns,
            version=version,
            limit=limit,
            check_val=check_val,
        )

    def _load(
        self,
        *,
        start_date: str | None,
        end_date: str | None,
        currency: str,
        instruments: list[int] | int | None,
        option_type: str | int | None,
        dte_min: float | int | None,
        dte_max: float | int | None,
        entry_eligible_only: bool,
        columns: str | list[str] | tuple[str, ...] | None,
        version: str,
        limit: int | None,
        check_val: bool,
    ) -> pd.DataFrame:
        _require_btc_v1(currency=currency, version=version, endpoint="Deribit 5m snapshots")
        _assert_reader_compatible(self.release_dataset_id)
        requested = _resolve_snapshot_columns(columns)
        # Preserve the pre-release empty-schema contract used by callers that
        # probe an uninitialised local checkout with ``check_val=False``.  A
        # released storage root still reaches the bounded-date gate below;
        # this branch cannot turn an unbounded production query into a scan.
        if end_date is None and not check_val and not self._root(version, "BTC").exists():
            return pd.DataFrame(columns=requested)
        start_ts, end_ts = _require_bounded_dates(
            start_date=start_date,
            end_date=end_date,
            endpoint="Deribit 5m snapshots",
        )
        requested_limit = _validate_limit(limit)
        if requested_limit == 0:
            return pd.DataFrame(columns=requested)
        instrument_ids = _normalise_instruments(instruments)
        normalised_option_type = _normalise_option_type(option_type)
        lower_dte, upper_dte = _normalise_dte(dte_min, dte_max)
        files = self._files(version=version, currency="BTC", start_ts=start_ts, end_ts=end_ts)
        if not files:
            return pd.DataFrame(columns=requested)

        dimension_required = bool(
            normalised_option_type is not None
            or lower_dte is not None
            or upper_dte is not None
            or set(requested).intersection(INSTRUMENT_DIMENSION_COLUMNS + ["dte_days"])
        )
        dimension = _dimension_path(version)
        if dimension_required and not dimension.is_file():
            raise FileNotFoundError(f"missing accepted Deribit instrument dimension: {dimension}")

        fact_requested = [column for column in requested if column in SNAPSHOT_5M_COLUMNS]
        static_requested = [column for column in requested if column in INSTRUMENT_DIMENSION_COLUMNS]
        derived_requested = [column for column in requested if column in SNAPSHOT_DERIVED_COLUMNS]
        select_items = [f"s.{column} AS {column}" for column in fact_requested]
        if dimension_required:
            select_items.extend(f"d.{column} AS {column}" for column in static_requested)
            if "dte_days" in derived_requested:
                select_items.append(f"(d.expiry_timestamp_ms - s.timestamp_ms) / {float(DAY_MS)} AS dte_days")
        if "mark_source" in derived_requested:
            select_items.append(
                "CASE (s.quality_flags & 7) "
                "WHEN 1 THEN 'exchange_mark_at_trade' "
                "WHEN 2 THEN 'anchored_iv_reconstruction' "
                "ELSE 'unavailable' END AS mark_source"
            )
        if "forward_source" in derived_requested:
            select_items.append("'option_trade_index_proxy_v1' AS forward_source")
        if not select_items:
            # A strict projection cannot be empty, but this defensive branch
            # keeps the SQL valid if the public allowed set evolves.
            select_items.append("s.timestamp_ms AS timestamp_ms")

        filters = ["s.timestamp_ms >= ?", "s.timestamp_ms <= ?"]
        params: list[Any] = [
            [str(path) for path in files],
        ]
        if dimension_required:
            params.append(str(dimension))
        params.extend([int(start_ts.timestamp() * 1000), int(end_ts.timestamp() * 1000)])
        if entry_eligible_only:
            filters.append("s.entry_eligible = true")
        if instrument_ids:
            placeholders = ", ".join("?" for _ in instrument_ids)
            filters.append(f"s.instrument_id IN ({placeholders})")
            params.extend(instrument_ids)
        if normalised_option_type is not None:
            filters.append("d.option_type = ?")
            params.append(normalised_option_type)
        if lower_dte is not None:
            filters.append(f"(d.expiry_timestamp_ms - s.timestamp_ms) / {float(DAY_MS)} >= ?")
            params.append(lower_dte)
        if upper_dte is not None:
            filters.append(f"(d.expiry_timestamp_ms - s.timestamp_ms) / {float(DAY_MS)} <= ?")
            params.append(upper_dte)
        source = "read_parquet(?, hive_partitioning=true) AS s"
        if dimension_required:
            source += " LEFT JOIN read_parquet(?) AS d USING (instrument_id)"
        limit_sql = f" LIMIT {requested_limit}" if requested_limit is not None else ""
        query = f"""
            SELECT {", ".join(select_items)}
            FROM {source}
            WHERE {" AND ".join(filters)}
            ORDER BY s.timestamp_ms, s.instrument_id
            {limit_sql}
        """
        with _duckdb_connection() as con:
            frame = con.execute(query, params).fetchdf()
        if not frame.empty and list(frame.columns) != requested:
            frame = frame.reindex(columns=requested)
        if check_val:
            # When projection intentionally excludes the dimension, the phase
            # evidence already proves the FK.  Requesting a dimension-derived
            # filter/column validates that join at read time.
            _validate_snapshot_frame(frame)
        return frame


@dataclass(frozen=True)
class _OverlayAnchor:
    timestamp_ms: int
    mark_price_btc: float
    index_price_usd: float
    iv_pct: float


def _ceil_bucket(timestamp_ms: int) -> int:
    return int(math.ceil(int(timestamp_ms) / INTERVAL_MS) * INTERVAL_MS)


def _floor_bucket(timestamp_ms: int) -> int:
    return int(math.floor(int(timestamp_ms) / INTERVAL_MS) * INTERVAL_MS)


def _finite_positive(value: Any) -> float | None:
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return None
    return numeric if math.isfinite(numeric) and numeric > 0.0 else None


def _series_or_default(frame: pd.DataFrame, column: str, default: Any) -> pd.Series:
    if column in frame.columns:
        return frame[column]
    return pd.Series(default, index=frame.index)


def _normal_cdf(value: float) -> float:
    return 0.5 * (1.0 + math.erf(value / math.sqrt(2.0)))


def _anchored_mark(
    anchor: _OverlayAnchor,
    *,
    current_timestamp_ms: int,
    current_index_price_usd: float,
    strike_usd: float,
    expiry_timestamp_ms: int,
    option_type: int,
) -> tuple[float | None, float | None, str]:
    """Pure reader copy of the frozen Phase 7 anchored-IV semantics."""

    current_years = (int(expiry_timestamp_ms) - int(current_timestamp_ms)) / (365.0 * DAY_MS)
    anchor_years = (int(expiry_timestamp_ms) - int(anchor.timestamp_ms)) / (365.0 * DAY_MS)
    if current_years <= 0.0 or anchor_years <= 0.0:
        return None, None, "unavailable"
    current = _model_premium_delta(
        index_price=current_index_price_usd,
        strike=strike_usd,
        years=current_years,
        iv_pct=anchor.iv_pct,
        option_type=option_type,
    )
    if current is None:
        return None, None, "unavailable"
    if int(anchor.timestamp_ms) == int(current_timestamp_ms):
        return float(anchor.mark_price_btc), current[1], "exchange_mark_at_trade"
    anchor_model = _model_premium_delta(
        index_price=anchor.index_price_usd,
        strike=strike_usd,
        years=anchor_years,
        iv_pct=anchor.iv_pct,
        option_type=option_type,
    )
    if anchor_model is None or anchor_model[0] <= 0.0:
        return None, None, "unavailable"
    mark = float(anchor.mark_price_btc) * current[0] / anchor_model[0]
    if not math.isfinite(mark) or mark < 0.0:
        return None, None, "unavailable"
    return float(mark), current[1], "anchored_iv_reconstruction"


def _model_premium_delta(
    *,
    index_price: float,
    strike: float,
    years: float,
    iv_pct: float,
    option_type: int,
) -> tuple[float, float] | None:
    if any(not math.isfinite(float(value)) or float(value) <= 0.0 for value in (index_price, strike, years, iv_pct)):
        return None
    if option_type not in {-1, 1}:
        return None
    volatility = float(iv_pct) / 100.0
    denominator = volatility * math.sqrt(float(years))
    if denominator <= 0.0 or not math.isfinite(denominator):
        return None
    d1 = (math.log(float(index_price) / float(strike)) + 0.5 * volatility * volatility * float(years)) / denominator
    d2 = d1 - denominator
    ratio = float(strike) / float(index_price)
    if option_type == 1:
        premium = _normal_cdf(d1) - ratio * _normal_cdf(d2)
        delta = _normal_cdf(d1)
    else:
        premium = ratio * _normal_cdf(-d2) - _normal_cdf(-d1)
        delta = _normal_cdf(d1) - 1.0
    if not math.isfinite(premium) or not math.isfinite(delta) or premium < 0.0:
        return None
    return float(premium), float(delta)


class DeribitOptionOverlayLoader:
    """On-demand held-instrument state, never a canonical persistent tape."""

    dataset_name = "deribit_option_overlay"
    release_dataset_id = OVERLAY_RELEASE_DATASET_ID

    def load(
        self,
        *,
        instrument_ids: list[int] | int,
        start_date: str | None = None,
        end_date: str | None = None,
        currency: str = "BTC",
        resolution: str = "5m",
        columns: str | list[str] | tuple[str, ...] | None = None,
        version: str = "v1",
        check_val: bool = True,
    ) -> pd.DataFrame:
        _require_btc_v1(currency=currency, version=version, endpoint="Deribit held overlay")
        if str(resolution) != "5m":
            raise ValueError("Deribit held overlay supports only resolution='5m'")
        _assert_reader_compatible(self.release_dataset_id)
        _assert_reader_compatible(TRADE_RELEASE_DATASET_ID)
        start_ts, end_ts = _require_bounded_dates(
            start_date=start_date,
            end_date=end_date,
            endpoint="Deribit held overlay",
        )
        ids = _normalise_instruments(instrument_ids, required=True)
        if len(ids) > MAX_OVERLAY_INSTRUMENTS:
            raise ValueError(f"Deribit held overlay accepts at most {MAX_OVERLAY_INSTRUMENTS} pinned instruments per request")
        requested = _resolve_snapshot_columns(columns, overlay=True)
        payload = {
            "currency": "BTC",
            "version": version,
            "resolution": "5m",
            "instrument_ids": ids,
            "start_ms": int(start_ts.timestamp() * 1000),
            "end_ms": int(end_ts.timestamp() * 1000),
            "pricing_version": "anchored_iv_v1",
        }
        cache = self._cache_manager()
        cached = cache.read(payload)
        if cached is None:
            frame = self._build_overlay(
                ids=ids,
                start_ms=payload["start_ms"],
                end_ms=payload["end_ms"],
                version=version,
            )
            cache.write(payload, frame)
        else:
            frame = cached
        if check_val:
            _validate_snapshot_frame(frame)
        return frame.reindex(columns=requested)

    def _cache_manager(self) -> OverlayCacheManager:
        configured = os.getenv("HMD_DERIBIT_OVERLAY_CACHE_ROOT")
        root = Path(configured) if configured else _storage_root() / "_cache" / "deribit_options" / "held_overlay"
        return OverlayCacheManager(root, max_mib=512, ttl_days=30)

    def _build_overlay(self, *, ids: list[int], start_ms: int, end_ms: int, version: str) -> pd.DataFrame:
        dimension = _dimension_frame(version, instruments=ids)
        dimensions = {int(row.instrument_id): row for row in dimension.itertuples(index=False)}
        if set(ids).difference(dimensions):
            raise ValueError("Deribit held overlay cannot resolve every pinned instrument in the released dimension")
        history_start_ms = int(start_ms) - OVERLAY_MAX_ANCHOR_AGE_MS - OVERLAY_INDEX_MAX_AGE_MS
        raw_loader = DeribitOptionTradesLoader()
        files = raw_loader._files(
            version=version,
            currency="BTC",
            start_ts=pd.Timestamp(history_start_ms, unit="ms"),
            end_ts=pd.Timestamp(end_ms, unit="ms"),
        )
        if not files:
            return pd.DataFrame(columns=OVERLAY_FULL_COLUMNS)
        per_instrument, global_index = self._overlay_inputs(
            files=files,
            ids=ids,
            lower_ms=history_start_ms,
            upper_ms=end_ms,
        )
        start_bucket = _ceil_bucket(start_ms)
        end_bucket = _floor_bucket(end_ms)
        replay_bucket = _ceil_bucket(history_start_ms)
        if end_bucket < start_bucket:
            return pd.DataFrame(columns=OVERLAY_FULL_COLUMNS)

        anchors: dict[int, _OverlayAnchor] = {}
        latest_index_price: float | None = None
        latest_index_timestamp: int | None = None
        rows: list[dict[str, Any]] = []
        for bucket_ms in range(replay_bucket, end_bucket + INTERVAL_MS, INTERVAL_MS):
            index_state = global_index.get(bucket_ms)
            if index_state is not None:
                latest_index_price, latest_index_timestamp = index_state
            fresh_index = (
                latest_index_price
                if latest_index_timestamp is not None and bucket_ms - latest_index_timestamp <= OVERLAY_INDEX_MAX_AGE_MS
                else None
            )
            for instrument_id in ids:
                bar = per_instrument.get((bucket_ms, instrument_id), {})
                anchor_values = bar.get("anchor")
                if anchor_values is not None:
                    anchors[instrument_id] = _OverlayAnchor(*anchor_values)
                if bucket_ms < start_bucket:
                    continue
                dimension_row = dimensions[instrument_id]
                expiry = int(dimension_row.expiry_timestamp_ms)
                if expiry <= bucket_ms:
                    continue
                anchor = anchors.get(instrument_id)
                quality_flags = 0
                mark: float | None = None
                delta: float | None = None
                iv_pct: float | None = None
                anchor_age: int | None = None
                if anchor is None:
                    quality_flags |= 1 << 2
                else:
                    iv_pct = float(anchor.iv_pct)
                    anchor_age = max(0, (bucket_ms - anchor.timestamp_ms) // 1000)
                    if anchor_age > OVERLAY_MAX_ANCHOR_AGE_MS // 1000:
                        quality_flags |= (1 << 2) | (1 << 4)
                    elif fresh_index is None:
                        quality_flags |= (1 << 2) | (1 << 3)
                    else:
                        mark, delta, source = _anchored_mark(
                            anchor,
                            current_timestamp_ms=bucket_ms,
                            current_index_price_usd=float(fresh_index),
                            strike_usd=float(dimension_row.strike_usd),
                            expiry_timestamp_ms=expiry,
                            option_type=int(dimension_row.option_type),
                        )
                        quality_flags |= 1 if source == "exchange_mark_at_trade" else 2 if source == "anchored_iv_reconstruction" else 4
                row = {
                    "timestamp_ms": int(bucket_ms),
                    "instrument_id": int(instrument_id),
                    "mark_price_btc": mark,
                    "last_trade_price_btc": bar.get("last_trade_price_btc"),
                    "index_price_usd": fresh_index,
                    "iv_pct": iv_pct,
                    "model_delta": delta,
                    "volume_5m": float(bar.get("volume_5m") or 0.0),
                    "trade_count_5m": int(bar.get("trade_count_5m") or 0),
                    "buy_volume_5m": float(bar.get("buy_volume_5m") or 0.0),
                    "sell_volume_5m": float(bar.get("sell_volume_5m") or 0.0),
                    "anchor_age_seconds": anchor_age,
                    "quality_flags": int(quality_flags),
                    # An overlay is valuation state for an already-held leg;
                    # it can never become an entry-discovery candidate.
                    "entry_eligible": False,
                    "instrument_name": str(dimension_row.instrument_name),
                    "currency": str(dimension_row.currency),
                    "expiry_timestamp_ms": expiry,
                    "strike_usd": float(dimension_row.strike_usd),
                    "option_type": int(dimension_row.option_type),
                    "contract_size": _finite_positive(dimension_row.contract_size),
                    "tick_size": _finite_positive(dimension_row.tick_size),
                    "min_trade_amount": _finite_positive(dimension_row.min_trade_amount),
                    "settlement_currency": dimension_row.settlement_currency,
                    "dte_days": (expiry - bucket_ms) / float(DAY_MS),
                    "mark_source": _mark_source(quality_flags),
                    "forward_source": "option_trade_index_proxy_v1",
                    "overlay_pinned": True,
                    "overlay_source": "canonical_raw_trades_anchored_iv_v1",
                }
                rows.append(row)
        return pd.DataFrame(rows, columns=OVERLAY_FULL_COLUMNS)

    def _overlay_inputs(
        self,
        *,
        files: list[Path],
        ids: list[int],
        lower_ms: int,
        upper_ms: int,
    ) -> tuple[dict[tuple[int, int], dict[str, Any]], dict[int, tuple[float, int]]]:
        regular = "((flags & 1) = 1 AND (flags & 14) = 0)"
        placeholders = ", ".join("?" for _ in ids)
        per_query = f"""
            WITH source AS (
                SELECT timestamp_ms, instrument_id, trade_seq, price_btc, mark_price_btc,
                       iv_pct, index_price_usd, amount_base, direction, flags,
                       CAST(ceil(timestamp_ms / {float(INTERVAL_MS)}) AS BIGINT) * {INTERVAL_MS} AS bucket_ms
                FROM read_parquet(?, hive_partitioning=true)
                WHERE timestamp_ms > ? AND timestamp_ms <= ?
                  AND instrument_id IN ({placeholders})
            ),
            metrics AS (
                SELECT bucket_ms, instrument_id,
                       COALESCE(SUM(CASE WHEN {regular} THEN amount_base ELSE 0.0 END), 0.0) AS volume_5m,
                       CAST(COUNT(*) FILTER (WHERE {regular}) AS BIGINT) AS trade_count_5m,
                       COALESCE(SUM(CASE WHEN {regular} AND direction = 1 THEN amount_base ELSE 0.0 END), 0.0) AS buy_volume_5m,
                       COALESCE(SUM(CASE WHEN {regular} AND direction = -1 THEN amount_base ELSE 0.0 END), 0.0) AS sell_volume_5m
                FROM source GROUP BY bucket_ms, instrument_id
            ),
            latest_trade AS (
                SELECT bucket_ms, instrument_id, price_btc AS last_trade_price_btc
                FROM source QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY bucket_ms, instrument_id ORDER BY timestamp_ms DESC, trade_seq DESC
                ) = 1
            ),
            latest_anchor AS (
                SELECT bucket_ms, instrument_id, timestamp_ms AS anchor_timestamp_ms,
                       mark_price_btc AS anchor_mark_price_btc, index_price_usd AS anchor_index_price_usd,
                       iv_pct AS anchor_iv_pct
                FROM source
                WHERE {regular} AND mark_price_btc > 0 AND index_price_usd > 0 AND iv_pct > 0
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY bucket_ms, instrument_id ORDER BY timestamp_ms DESC, trade_seq DESC
                ) = 1
            )
            SELECT metrics.*, latest_trade.last_trade_price_btc,
                   latest_anchor.anchor_timestamp_ms, latest_anchor.anchor_mark_price_btc,
                   latest_anchor.anchor_index_price_usd, latest_anchor.anchor_iv_pct
            FROM metrics
            LEFT JOIN latest_trade USING (bucket_ms, instrument_id)
            LEFT JOIN latest_anchor USING (bucket_ms, instrument_id)
            ORDER BY bucket_ms, instrument_id
        """
        global_query = f"""
            WITH source AS (
                SELECT timestamp_ms, index_price_usd,
                       CAST(ceil(timestamp_ms / {float(INTERVAL_MS)}) AS BIGINT) * {INTERVAL_MS} AS bucket_ms
                FROM read_parquet(?, hive_partitioning=true)
                WHERE timestamp_ms > ? AND timestamp_ms <= ? AND index_price_usd > 0
            ), latest AS (
                SELECT bucket_ms, MAX(timestamp_ms) AS index_timestamp_ms FROM source GROUP BY bucket_ms
            )
            SELECT source.bucket_ms, median(source.index_price_usd) AS index_price_usd,
                   latest.index_timestamp_ms
            FROM source INNER JOIN latest
              ON source.bucket_ms = latest.bucket_ms AND source.timestamp_ms = latest.index_timestamp_ms
            GROUP BY source.bucket_ms, latest.index_timestamp_ms
            ORDER BY source.bucket_ms
        """
        parameters = [[str(path) for path in files], int(lower_ms - INTERVAL_MS), int(upper_ms), *ids]
        with _duckdb_connection() as con:
            per_rows = con.execute(per_query, parameters).fetchdf().to_dict("records")
            index_rows = con.execute(
                global_query,
                [[str(path) for path in files], int(lower_ms - INTERVAL_MS), int(upper_ms)],
            ).fetchdf().to_dict("records")
        by_instrument: dict[tuple[int, int], dict[str, Any]] = {}
        for row in per_rows:
            anchor = None
            if row.get("anchor_timestamp_ms") is not None:
                anchor = (
                    int(row["anchor_timestamp_ms"]),
                    float(row["anchor_mark_price_btc"]),
                    float(row["anchor_index_price_usd"]),
                    float(row["anchor_iv_pct"]),
                )
            by_instrument[(int(row["bucket_ms"]), int(row["instrument_id"]))] = {
                "volume_5m": float(row.get("volume_5m") or 0.0),
                "trade_count_5m": int(row.get("trade_count_5m") or 0),
                "buy_volume_5m": float(row.get("buy_volume_5m") or 0.0),
                "sell_volume_5m": float(row.get("sell_volume_5m") or 0.0),
                "last_trade_price_btc": row.get("last_trade_price_btc"),
                "anchor": anchor,
            }
        by_index = {
            int(row["bucket_ms"]): (float(row["index_price_usd"]), int(row["index_timestamp_ms"]))
            for row in index_rows
            if row.get("index_price_usd") is not None and row.get("index_timestamp_ms") is not None
        }
        return by_instrument, by_index


class DeribitOptionExecutionProxyLoader:
    """Apply the historical, daily-fit execution proxy to accepted 5m rows."""

    dataset_name = "deribit_option_execution_proxy"
    release_dataset_id = EXECUTION_PROXY_RELEASE_DATASET_ID

    def __init__(self):
        self._snapshots = DeribitOptionSnapshots5mLoader()

    def load(
        self,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        currency: str = "BTC",
        instruments: list[int] | int | None = None,
        option_type: str | int | None = None,
        dte_min: float | int | None = None,
        dte_max: float | int | None = None,
        entry_eligible_only: bool = False,
        columns: str | list[str] | tuple[str, ...] | None = None,
        version: str = "v1",
        limit: int | None = None,
        quantile: float = 0.75,
        check_val: bool = True,
    ) -> pd.DataFrame:
        _require_btc_v1(currency=currency, version=version, endpoint="Deribit execution proxy")
        _assert_reader_compatible(self.release_dataset_id)
        _assert_reader_compatible(SNAPSHOT_RELEASE_DATASET_ID)
        _assert_reader_compatible(TRADE_RELEASE_DATASET_ID)
        requested = self._resolve_columns(columns)
        full = self._snapshots._load(
            start_date=start_date,
            end_date=end_date,
            currency=currency,
            instruments=instruments,
            option_type=option_type,
            dte_min=dte_min,
            dte_max=dte_max,
            entry_eligible_only=entry_eligible_only,
            columns="full",
            version=version,
            limit=limit,
            check_val=check_val,
        )
        enriched = self.enrich(full, currency=currency, version=version, quantile=quantile)
        if check_val:
            self._validate_proxy_frame(enriched)
        return enriched.reindex(columns=requested)

    def enrich(self, frame: pd.DataFrame, *, currency: str = "BTC", version: str = "v1", quantile: float = 0.75) -> pd.DataFrame:
        """Enrich an already-loaded full snapshot/overlay frame in-memory."""

        _require_btc_v1(currency=currency, version=version, endpoint="Deribit execution proxy")
        if frame.empty:
            result = frame.copy()
            for column in PROXY_COLUMNS:
                result[column] = pd.Series(dtype="object")
            return result
        required = {"timestamp_ms", "instrument_id", "mark_price_btc", "expiry_timestamp_ms", "strike_usd", "option_type"}
        missing = sorted(required.difference(frame.columns))
        if missing:
            raise ValueError(f"execution proxy requires full snapshot/overlay fields: {missing!r}")
        dates = pd.to_datetime(pd.to_numeric(frame["timestamp_ms"], errors="raise"), unit="ms", utc=True).dt.normalize()
        as_of_by_row = (dates.astype("int64") // 1_000_000).astype("int64")
        earliest = int(as_of_by_row.min()) - 90 * DAY_MS
        latest = int(as_of_by_row.max())
        calibration = self._calibration_trades(start_ms=earliest, end_ms=latest, version=version)
        config = ExecutionProxyConfig(quantile=float(quantile))
        pieces: list[pd.DataFrame] = []
        working = frame.copy()
        working["_proxy_as_of_ms"] = as_of_by_row.to_numpy()
        for as_of_ms, group in working.groupby("_proxy_as_of_ms", sort=True):
            fit = DeribitExecutionProxy(config).fit(calibration, as_of_ms=int(as_of_ms))
            quotes = pd.DataFrame([fit.quote(row) for _, row in group.iterrows()], index=group.index)
            pieces.append(quotes)
        proxy_frame = pd.concat(pieces).sort_index()
        result = working.drop(columns=["_proxy_as_of_ms"]).join(proxy_frame)
        return result

    def _resolve_columns(self, columns: str | list[str] | tuple[str, ...] | None) -> list[str]:
        allowed = SNAPSHOT_FULL_COLUMNS + PROXY_COLUMNS
        if columns == "full":
            return list(allowed)
        if columns is None:
            return list(SNAPSHOT_FULL_COLUMNS + PROXY_COLUMNS)
        raw = [columns] if isinstance(columns, str) else list(columns)
        requested = list(dict.fromkeys(str(value) for value in raw))
        unknown = sorted(set(requested).difference(allowed))
        if unknown:
            raise ValueError(f"unsupported Deribit execution-proxy projection: {unknown!r}; allowed={allowed!r}")
        return requested

    def _calibration_trades(self, *, start_ms: int, end_ms: int, version: str) -> pd.DataFrame:
        raw = DeribitOptionTradesLoader()
        files = raw._files(
            version=version,
            currency="BTC",
            start_ts=pd.Timestamp(start_ms, unit="ms"),
            end_ts=pd.Timestamp(end_ms, unit="ms"),
        )
        required = [
            "timestamp_ms",
            "instrument_id",
            "price_btc",
            "mark_price_btc",
            "iv_pct",
            "index_price_usd",
            "amount_base",
            "direction",
            "flags",
            "expiry_timestamp_ms",
            "strike_usd",
            "option_type",
        ]
        if not files:
            return pd.DataFrame(columns=required)
        dimension = _dimension_path(version)
        if not dimension.is_file():
            raise FileNotFoundError(f"missing accepted Deribit instrument dimension: {dimension}")
        query = """
            SELECT r.timestamp_ms, r.instrument_id, r.price_btc, r.mark_price_btc,
                   r.iv_pct, r.index_price_usd, r.amount_base, r.direction, r.flags,
                   d.expiry_timestamp_ms, d.strike_usd, d.option_type
            FROM read_parquet(?, hive_partitioning=true) AS r
            INNER JOIN read_parquet(?) AS d USING (instrument_id)
            WHERE r.timestamp_ms >= ? AND r.timestamp_ms < ?
            ORDER BY r.timestamp_ms, r.instrument_id
        """
        with _duckdb_connection() as con:
            return con.execute(
                query,
                [[str(path) for path in files], str(dimension), int(start_ms), int(end_ms)],
            ).fetchdf()

    @staticmethod
    def _validate_proxy_frame(frame: pd.DataFrame) -> None:
        if frame.empty:
            return
        observed = frame.get("proxy_bid_is_observed")
        if observed is not None and observed.astype(bool).any():
            raise ValueError("Deribit proxy incorrectly labels synthetic bids as observed")
        observed = frame.get("proxy_ask_is_observed")
        if observed is not None and observed.astype(bool).any():
            raise ValueError("Deribit proxy incorrectly labels synthetic asks as observed")
        fit_end = pd.to_numeric(frame.get("proxy_fit_end_ms"), errors="coerce")
        timestamps = pd.to_numeric(frame.get("timestamp_ms"), errors="coerce")
        present = fit_end.notna() & timestamps.notna()
        if present.any() and (fit_end[present] >= timestamps[present]).any():
            raise ValueError("Deribit execution proxy contains same-timestamp or future calibration")


class DeribitQuantBTAdapter:
    """Convert accepted Deribit long rows into QuantBT's long/CSR-ready chain."""

    def to_chain(self, frame: pd.DataFrame, *, executable_only: bool = True) -> pd.DataFrame:
        if not executable_only:
            raise ValueError("QuantBT adapter exposes executable_only=True only; inspect the proxy endpoint for unavailable rows")
        required = {
            "timestamp_ms",
            "instrument_id",
            "instrument_name",
            "expiry_timestamp_ms",
            "strike_usd",
            "option_type",
            "mark_price_btc",
            "index_price_usd",
            "iv_pct",
            "model_delta",
            "volume_5m",
            "last_trade_price_btc",
            "bid_price_btc",
            "bid_size_btc",
            "ask_price_btc",
            "ask_size_btc",
            "execution_source",
            "execution_quality",
            "proxy_bid_is_observed",
            "proxy_ask_is_observed",
            "proxy_fit_end_ms",
        }
        missing = sorted(required.difference(frame.columns))
        if missing:
            raise ValueError(f"QuantBT adapter requires proxy-enriched full rows: {missing!r}")
        if frame.empty:
            empty = pd.DataFrame(columns=QUANTBT_CHAIN_COLUMNS)
            empty.attrs["deribit_quantbt_adapter"] = self._metadata(input_rows=0, executable_rows=0, rejected_rows=0)
            return empty
        working = frame.copy()
        numeric = (
            "timestamp_ms",
            "expiry_timestamp_ms",
            "strike_usd",
            "mark_price_btc",
            "index_price_usd",
            "iv_pct",
            "bid_price_btc",
            "bid_size_btc",
            "ask_price_btc",
            "ask_size_btc",
        )
        for column in numeric:
            working[column] = pd.to_numeric(working[column], errors="coerce")
        valid = (
            (working["timestamp_ms"] > 0)
            & (working["expiry_timestamp_ms"] > working["timestamp_ms"])
            & (working["strike_usd"] > 0.0)
            & (working["mark_price_btc"] >= 0.0)
            & (working["index_price_usd"] > 0.0)
            & (working["bid_price_btc"] > 0.0)
            & (working["ask_price_btc"] > 0.0)
            & (working["bid_price_btc"] <= working["ask_price_btc"])
            & (~working["proxy_bid_is_observed"].astype(bool))
            & (~working["proxy_ask_is_observed"].astype(bool))
            & (pd.to_numeric(working["proxy_fit_end_ms"], errors="coerce") < working["timestamp_ms"])
            & working["option_type"].isin((-1, 1))
        )
        rejected = int((~valid).sum())
        working = working.loc[valid].copy().reset_index(drop=True)
        if working.empty:
            empty = pd.DataFrame(columns=QUANTBT_CHAIN_COLUMNS)
            empty.attrs["deribit_quantbt_adapter"] = self._metadata(
                input_rows=len(frame), executable_rows=0, rejected_rows=rejected
            )
            return empty

        greeks = [self._greeks(row) for _, row in working.iterrows()]
        working["_gamma"] = [value[0] for value in greeks]
        working["_vega"] = [value[1] for value in greeks]
        working["_theta"] = [value[2] for value in greeks]
        fallback_delta = [value[3] for value in greeks]
        working["_delta"] = [
            existing if pd.notna(existing) else fallback
            for existing, fallback in zip(working["model_delta"], fallback_delta, strict=True)
        ]
        option_kind = working["option_type"].map({1: "call", -1: "put"})
        output = pd.DataFrame(
            {
                "timestamp_ns": (working["timestamp_ms"].astype("int64") * 1_000_000),
                "instrument_id": working["instrument_name"].astype(str),
                "venue": "deribit",
                "underlying_id": "BTC",
                "expiry_ns": working["expiry_timestamp_ms"].astype("int64") * 1_000_000,
                "strike": working["strike_usd"].astype(float),
                "option_kind": option_kind,
                "bid_price": working["bid_price_btc"].astype(float),
                "bid_size": working["bid_size_btc"].astype(float),
                "ask_price": working["ask_price_btc"].astype(float),
                "ask_size": working["ask_size_btc"].astype(float),
                "mark_price": working["mark_price_btc"].astype(float),
                "last_price": pd.to_numeric(working["last_trade_price_btc"], errors="coerce"),
                "index_price": working["index_price_usd"].astype(float),
                "forward_price": working["index_price_usd"].astype(float),
                "mark_iv": pd.to_numeric(working["iv_pct"], errors="coerce") / 100.0,
                # The proxy has no observed bid/ask IV surface.
                "bid_iv": float("nan"),
                "ask_iv": float("nan"),
                "delta": working["_delta"],
                "gamma": working["_gamma"],
                "vega": working["_vega"],
                "theta": working["_theta"],
                "open_interest": 0.0,
                "volume": pd.to_numeric(working["volume_5m"], errors="coerce").fillna(0.0),
                "quote_currency": "USD",
                "settlement_currency": "BTC",
                "sequence_id": 0,
                "source_latency_ns": 0,
            }
        )
        output["source_instrument_id"] = working["instrument_id"].astype("int64").to_numpy()
        output["mark_source"] = _series_or_default(working, "mark_source", "unavailable").astype(str).to_numpy()
        output["execution_source"] = working["execution_source"].astype(str).to_numpy()
        output["execution_quality"] = working["execution_quality"].astype(str).to_numpy()
        output["proxy_bid_is_observed"] = False
        output["proxy_ask_is_observed"] = False
        output["proxy_fit_end_ms"] = pd.to_numeric(working["proxy_fit_end_ms"], errors="coerce").astype("int64").to_numpy()
        output["forward_source"] = _series_or_default(working, "forward_source", "option_trade_index_proxy_v1").astype(str).to_numpy()
        output["quality_flags"] = pd.to_numeric(_series_or_default(working, "quality_flags", 0), errors="coerce").fillna(0).astype("int64").to_numpy()
        output["entry_eligible"] = _series_or_default(working, "entry_eligible", False).astype(bool).to_numpy()
        output["overlay_pinned"] = _series_or_default(working, "overlay_pinned", False).astype(bool).to_numpy()
        output["contract_size"] = pd.to_numeric(_series_or_default(working, "contract_size", 1.0), errors="coerce").fillna(1.0).to_numpy()
        output["tick_size"] = pd.to_numeric(_series_or_default(working, "tick_size", 0.0), errors="coerce").fillna(0.0).to_numpy()
        output["min_trade_amount"] = pd.to_numeric(_series_or_default(working, "min_trade_amount", 0.0), errors="coerce").fillna(0.0).to_numpy()
        output = output.sort_values(["timestamp_ns", "instrument_id"], kind="stable").reset_index(drop=True)
        output.attrs["deribit_quantbt_adapter"] = self._metadata(
            input_rows=len(frame), executable_rows=len(output), rejected_rows=rejected
        )
        return output

    def prepare_tape(self, chain: pd.DataFrame):
        """Compile a chain to QuantBT's CSR tape when ``quantbt`` is installed.

        The reader wheel does not depend on QuantBT; this explicit optional
        method keeps import compatibility for non-backtest services.
        """

        try:
            from quantbt import OptionInstrumentRegistry, OptionInstrumentSpec, prepare_option_tape
        except ImportError as exc:  # pragma: no cover - exercised in consumer env
            raise ImportError(
                "QuantBT is optional for the historical-data reader; install quantbt-engine to prepare a CSR option tape"
            ) from exc
        if chain.empty:
            raise ValueError("cannot prepare an empty QuantBT option tape")
        specs = []
        for row in chain.drop_duplicates("instrument_id", keep="first").itertuples(index=False):
            contract_size = _finite_positive(getattr(row, "contract_size", None)) or 1.0
            tick_size = _finite_positive(getattr(row, "tick_size", None)) or 0.0
            minimum = _finite_positive(getattr(row, "min_trade_amount", None)) or 0.0
            specs.append(
                OptionInstrumentSpec(
                    symbol=str(row.instrument_id),
                    venue="deribit",
                    underlying_id="BTC",
                    underlying_index_id="BTC_USD",
                    option_kind=str(row.option_kind),
                    exercise_style="european",
                    premium_convention="inverse_base",
                    settlement_style="cash",
                    strike=float(row.strike),
                    expiry_ns=int(row.expiry_ns),
                    settlement_currency="BTC",
                    premium_currency="BTC",
                    quote_currency="USD",
                    contract_size=contract_size,
                    multiplier=contract_size,
                    tick_size=tick_size,
                    lot_size=minimum,
                    qty_step=minimum,
                    min_qty=minimum,
                    metadata={
                        "source": "deribit_phase8",
                        "execution_source": "proxy_trade_mark_v1",
                        "same_timestamp_fill_allowed": False,
                    },
                )
            )
        registry = OptionInstrumentRegistry.from_iterable(specs)
        return prepare_option_tape(chain, registry)

    @staticmethod
    def _metadata(*, input_rows: int, executable_rows: int, rejected_rows: int) -> dict[str, Any]:
        return {
            "adapter": "deribit_phase8_quantbt_v1",
            "representation": "long_ragged",
            "dense_pivot_created": False,
            "input_rows": int(input_rows),
            "executable_rows": int(executable_rows),
            "rejected_unexecutable_rows": int(rejected_rows),
            "execution_proxy_version": EXECUTION_PROXY_VERSION,
            "proxy_quotes_observed": False,
            "same_timestamp_fill_allowed": False,
            "earliest_fill_policy": "next_snapshot",
            "forward_source": "option_trade_index_proxy_v1",
            "iv_input_unit": "percent",
            "vega_unit": "per_1_vol_point",
            "theta_unit": "per_day",
        }

    @staticmethod
    def _greeks(row: pd.Series) -> tuple[float, float, float, float]:
        index = _finite_positive(row.get("index_price_usd"))
        strike = _finite_positive(row.get("strike_usd"))
        iv_pct = _finite_positive(row.get("iv_pct"))
        timestamp = row.get("timestamp_ms")
        expiry = row.get("expiry_timestamp_ms")
        option_type = row.get("option_type")
        if index is None or strike is None or iv_pct is None:
            return float("nan"), float("nan"), float("nan"), float("nan")
        try:
            years = (int(expiry) - int(timestamp)) / (365.0 * DAY_MS)
            kind = int(option_type)
        except (TypeError, ValueError):
            return float("nan"), float("nan"), float("nan"), float("nan")
        model = _model_premium_delta(index_price=index, strike=strike, years=years, iv_pct=iv_pct, option_type=kind)
        if model is None:
            return float("nan"), float("nan"), float("nan"), float("nan")
        volatility = iv_pct / 100.0
        denominator = volatility * math.sqrt(years)
        if denominator <= 0.0:
            return float("nan"), float("nan"), float("nan"), model[1]
        d1 = (math.log(index / strike) + 0.5 * volatility * volatility * years) / denominator
        pdf = math.exp(-0.5 * d1 * d1) / math.sqrt(2.0 * math.pi)
        gamma = pdf / (index * denominator)
        vega_per_point = index * pdf * math.sqrt(years) / 100.0
        theta_per_day = -0.5 * index * pdf * volatility / math.sqrt(years) / 365.0
        return float(gamma), float(vega_per_point), float(theta_per_day), float(model[1])


__all__ = [
    "EXECUTION_PROXY_RELEASE_DATASET_ID",
    "OVERLAY_RELEASE_DATASET_ID",
    "SNAPSHOT_RELEASE_DATASET_ID",
    "TRADE_RELEASE_DATASET_ID",
    "DeribitOptionExecutionProxyLoader",
    "DeribitOptionOverlayLoader",
    "DeribitOptionSnapshots5mLoader",
    "DeribitOptionTradesLoader",
    "DeribitQuantBTAdapter",
]
