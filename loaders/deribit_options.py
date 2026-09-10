from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

import pandas as pd

from loaders.deribit_columns import CANONICAL_TRADE_COLUMNS, SNAPSHOT_5M_COLUMNS
from storage_manifest import assert_loader_compatible

BASE_DIR = Path(__file__).resolve().parents[1]
LOADER_CONTRACT_VERSION = "hmd-loader-v1"
TRADE_RELEASE_DATASET_ID = "deribit_btc_options_v1_compact_liquid"
SNAPSHOT_RELEASE_DATASET_ID = "deribit_btc_options_v1_snapshot_5m"
OVERLAY_RELEASE_DATASET_ID = "deribit_btc_options_v1_overlay_5m"

# The Phase 6.5 release is a frozen BTC/V1 tape.  A bounded default prevents
# a research notebook from accidentally materialising its full 22M+ event
# history into Pandas, while still allowing a whole month of normal research.
DEFAULT_MAX_QUERY_DAYS = 31
HARD_MAX_QUERY_DAYS = 366
DEFAULT_DUCKDB_MEMORY_LIMIT = "2GB"
_MEMORY_LIMIT_RE = re.compile(r"^[1-9][0-9]*(?:\.[0-9]+)?(?:KB|MB|GB|TB|KiB|MiB|GiB|TiB)$", re.IGNORECASE)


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

        import duckdb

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
        con = duckdb.connect(database=":memory:")
        try:
            threads, memory_limit = _duckdb_settings()
            con.execute(f"SET threads = {threads}")
            con.execute(f"SET memory_limit = '{memory_limit}'")
            con.execute("SET preserve_insertion_order = false")
            return con.execute(query, query_params).fetchdf()
        finally:
            con.close()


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


class DeribitOptionSnapshots5mLoader(_DeribitParquetLoaderBase):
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
        entry_eligible_only: bool = False,
        columns: str | list[str] | tuple[str, ...] | None = None,
        version: str = "v1",
        limit: int | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        del check_val
        where = ["entry_eligible = true"] if entry_eligible_only else []
        return self._query(
            version=version,
            currency=currency,
            start_date=start_date,
            end_date=end_date,
            columns=columns,
            where=where,
            limit=limit,
        )


class DeribitOptionOverlayLoader:
    dataset_name = "deribit_option_overlay"
    release_dataset_id = OVERLAY_RELEASE_DATASET_ID

    def load(
        self,
        *,
        instrument_ids: list[int],
        start_date: str | None = None,
        end_date: str | None = None,
        currency: str = "BTC",
        resolution: str = "5m",
        version: str = "v1",
    ) -> pd.DataFrame:
        del instrument_ids, start_date, end_date, currency, resolution, version
        _assert_reader_compatible(self.release_dataset_id)
        raise NotImplementedError(
            "DeribitOptionOverlay is unavailable until the separately approved Phase 8 overlay release"
        )
