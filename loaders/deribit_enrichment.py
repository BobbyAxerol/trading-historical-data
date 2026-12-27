"""Additive read-only SDK loaders (0.1.0rc14) for Deribit ETH, Cấp 2 chain, Upgrades 1-4, and audit status.

All existing ``loaders/deribit_options.py`` BTC v1 contracts remain untouched.
These loaders never write to storage and clean up disposable DuckDB temp dirs
immediately after every query.
"""

from __future__ import annotations

import contextlib
import gc
import json
import os
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from storage_manifest import read_release_manifest, validate_accepted_release_manifest

BASE_DIR = Path(__file__).resolve().parents[1]
VALID_CURRENCIES = frozenset({"BTC", "ETH"})
DEFAULT_MAX_QUERY_DAYS = 31
HARD_MAX_QUERY_DAYS = 366


def _resolve_storage_root(storage_root: str | Path | None = None) -> Path:
    if storage_root is not None:
        return Path(storage_root).resolve()
    return Path(
        os.getenv(
            "HISTORICAL_MARKET_DATA_ROOT",
            os.getenv("DATA_ROOT", str(BASE_DIR / "storage")),
        )
    ).resolve()


def _maybe_check_manifest(root: Path) -> None:
    explicit = os.getenv("HISTORICAL_MARKET_DATA_ROOT")
    forced = os.getenv("HISTORICAL_MARKET_DATA_REQUIRE_RELEASE_MANIFEST", "").strip().lower()
    if explicit or forced in {"1", "true", "yes", "on"}:
        validate_accepted_release_manifest(read_release_manifest(root))


def _check_currency(currency: str) -> str:
    ccy = str(currency).strip().upper()
    if ccy not in VALID_CURRENCIES:
        raise ValueError(f"unsupported Deribit currency: {currency!r}; expected one of {sorted(VALID_CURRENCIES)}")
    return ccy


def _parse_utc_ms(value: str | None, *, end_of_day: bool = False) -> int | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    ts = pd.Timestamp(text)
    if pd.isna(ts):
        raise ValueError(f"unparseable UTC timestamp: {value!r}")
    if ts.tzinfo is None:
        ts = ts.tz_localize("UTC")
    else:
        ts = ts.tz_convert("UTC")
    if end_of_day and len(text) == 10 and text[4] == "-" and text[7] == "-":
        ts = ts + pd.Timedelta(hours=23, minutes=59, seconds=59, milliseconds=999)
    return int(ts.value // 1_000_000)


def _max_query_days() -> int:
    try:
        val = int(os.getenv("HMD_DERIBIT_MAX_QUERY_DAYS", str(DEFAULT_MAX_QUERY_DAYS)).strip())
    except ValueError:
        val = DEFAULT_MAX_QUERY_DAYS
    return max(1, min(val, HARD_MAX_QUERY_DAYS))


def _require_bounded_ms(start_date: str | None, end_date: str | None, *, endpoint: str) -> tuple[int, int]:
    start_ms = _parse_utc_ms(start_date, end_of_day=False)
    end_ms = _parse_utc_ms(end_date, end_of_day=True)
    if start_ms is None or end_ms is None:
        raise ValueError(f"{endpoint} requires explicit start_date and end_date (max {_max_query_days()} days)")
    if end_ms < start_ms:
        raise ValueError("end_date must be >= start_date")
    max_ms = _max_query_days() * 86_400_000 + 86_400_000
    if (end_ms - start_ms) > max_ms:
        raise ValueError(f"{endpoint} date window exceeds {_max_query_days()} days; split query into bounded windows")
    return start_ms, end_ms


def _utc_iso(ms: int | None) -> str | None:
    if ms is None:
        return None
    return datetime.fromtimestamp(int(ms) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _list_files(root: Path) -> list[Path]:
    if root.is_file():
        return [root]
    if not root.exists():
        return []
    return sorted(p for p in root.rglob("*.parquet") if p.is_file() and not p.name.endswith(".tmp"))


def _normalise_opt_type(value: str | int | None) -> int | None:
    if value is None:
        return None
    if isinstance(value, int) and value in (-1, 1):
        return value
    s = str(value).strip().upper()
    mapping = {"C": 1, "CALL": 1, "1": 1, "P": -1, "PUT": -1, "-1": -1}
    if s not in mapping:
        raise ValueError(f"option_type must be C/call/1 or P/put/-1, got {value!r}")
    return mapping[s]


def _release_memory() -> None:
    gc.collect()
    try:
        pa.default_memory_pool().release_unused()
    except Exception:
        pass


@contextlib.contextmanager
def _duckdb_con():
    spill = Path(tempfile.mkdtemp(prefix="hmd-deribit-enrich-"))
    con = duckdb.connect(database=":memory:")
    try:
        con.execute("SET threads = 2")
        con.execute("SET memory_limit = '1GB'")
        con.execute("SET preserve_insertion_order = false")
        con.execute("SET TimeZone = 'UTC'")
        con.execute("SET temp_directory = ?", [str(spill)])
        yield con
    finally:
        try:
            con.close()
        finally:
            shutil.rmtree(spill, ignore_errors=True)
            _release_memory()


class _DeribitEnrichmentBase:
    """Shared read-only storage resolution and coverage helpers."""

    dataset_subdir: str = ""
    ts_col: str = "timestamp_ms"
    default_currency: str = "BTC"

    def __init__(self, storage_root: str | Path | None = None) -> None:
        self._explicit_root = Path(storage_root).resolve() if storage_root is not None else None

    @property
    def storage_root(self) -> Path:
        return _resolve_storage_root(self._explicit_root)

    def _base_dir(self, currency: str) -> Path:
        ccy = _check_currency(currency)
        return self.storage_root / "options" / "deribit" / self.dataset_subdir / "version=v1" / f"currency={ccy}"

    def _coverage_for(self, currency: str | None = None) -> dict[str, Any]:
        root = self.storage_root
        _maybe_check_manifest(root)
        ccy = _check_currency(currency or self.default_currency)
        files = _list_files(self._base_dir(ccy))
        if not files:
            return {"currency": ccy, "files": 0, "rows": 0, "first_utc": None, "last_utc": None}
        with _duckdb_con() as con:
            mn, mx, cnt = con.execute(
                f"SELECT MIN({self.ts_col}), MAX({self.ts_col}), COUNT(*) FROM read_parquet(?, union_by_name=true)",
                [[str(p) for p in files]],
            ).fetchone()
        return {
            "currency": ccy,
            "files": len(files),
            "rows": int(cnt or 0),
            "first_ms": int(mn) if mn is not None else None,
            "last_ms": int(mx) if mx is not None else None,
            "first_utc": _utc_iso(mn),
            "last_utc": _utc_iso(mx),
        }

    def coverage(self, currency: str | None = None) -> dict[str, Any]:
        return self._coverage_for(currency)

    def _load_simple(
        self,
        *,
        currency: str,
        start_date: str | None,
        end_date: str | None,
        limit: int | None,
        order_by: str | None = None,
        extra_clauses: list[str] | None = None,
        extra_params: list[Any] | None = None,
    ) -> pd.DataFrame:
        root = self.storage_root
        _maybe_check_manifest(root)
        ccy = _check_currency(currency)
        files = _list_files(self._base_dir(ccy))
        if not files:
            return pd.DataFrame()
        clauses: list[str] = list(extra_clauses or [])
        params: list[Any] = [[str(p) for p in files], *(extra_params or [])]
        start_ms = _parse_utc_ms(start_date, end_of_day=False)
        end_ms = _parse_utc_ms(end_date, end_of_day=True)
        if start_ms is not None:
            clauses.append(f"{self.ts_col} >= ?")
            params.append(start_ms)
        if end_ms is not None:
            clauses.append(f"{self.ts_col} <= ?")
            params.append(end_ms)
        where_sql = ("WHERE " + " AND ".join(clauses)) if clauses else ""
        order_sql = f"ORDER BY {order_by or self.ts_col}"
        limit_sql = f"LIMIT {int(limit)}" if (limit is not None and int(limit) > 0) else ""
        query = f"SELECT * FROM read_parquet(?, union_by_name=true) {where_sql} {order_sql} {limit_sql}"
        with _duckdb_con() as con:
            tbl = con.execute(query, params).to_arrow_table()
        df = tbl.to_pandas()
        return df


class DeribitEthOptionTrades(_DeribitEnrichmentBase):
    """Read-only loader for Deribit ETH historical option trades (2024-11-21 .. latest)."""

    dataset_subdir = "trades"
    default_currency = "ETH"

    def instruments(self) -> pd.DataFrame:
        root = self.storage_root
        _maybe_check_manifest(root)
        path = root / "options" / "deribit" / "instruments" / "version=v1" / "instruments_ETH.parquet"
        if not path.is_file():
            raise FileNotFoundError(f"missing ETH instrument dimension: {path}")
        return pq.ParquetFile(path).read().to_pandas()

    def coverage(self, currency: str = "ETH") -> dict[str, Any]:
        if _check_currency(currency) != "ETH":
            raise ValueError("DeribitEthOptionTrades supports only currency='ETH'")
        return self._coverage_for("ETH")

    def load(
        self,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        instruments: list[int] | int | None = None,
        columns: list[str] | str | None = None,
        limit: int | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        root = self.storage_root
        _maybe_check_manifest(root)
        start_ms, end_ms = _require_bounded_ms(start_date, end_date, endpoint="DeribitEthOptionTrades.load")
        files = _list_files(self._base_dir("ETH"))
        if not files:
            return pd.DataFrame()
        # Exclude Hive partition columns from projection if caller didn't request them.
        base_cols = [
            "timestamp_ms", "instrument_id", "trade_seq", "trade_id_hash",
            "price_btc", "mark_price_btc", "iv_pct", "index_price_usd",
            "amount_base", "contracts", "direction", "tick_direction",
            "flags", "dataset_version_id",
        ]
        if columns is None:
            proj = base_cols
        elif columns == "full":
            proj = base_cols
        elif isinstance(columns, str):
            proj = [columns]
        else:
            proj = [str(c) for c in columns]

        clauses = ["timestamp_ms >= ?", "timestamp_ms <= ?"]
        params: list[Any] = [[str(p) for p in files], start_ms, end_ms]
        if instruments is not None:
            ids = [int(instruments)] if isinstance(instruments, int) else sorted({int(x) for x in instruments})
            if ids:
                ph = ", ".join("?" for _ in ids)
                clauses.append(f"instrument_id IN ({ph})")
                params.extend(ids)
        limit_sql = f"LIMIT {int(limit)}" if (limit is not None and int(limit) > 0) else ""
        sql = f"SELECT {', '.join(proj)} FROM read_parquet(?, union_by_name=true) WHERE {' AND '.join(clauses)} ORDER BY timestamp_ms, instrument_id, trade_seq {limit_sql}"
        with _duckdb_con() as con:
            df = con.execute(sql, params).to_arrow_table().to_pandas()
        if check_val and not df.empty:
            for col in ("timestamp_ms", "instrument_id", "trade_seq", "price_btc", "amount_base"):
                if col in df.columns and (df[col].isna().any() or (df[col] <= 0).any()):
                    raise ValueError(f"DeribitEthOptionTrades validation failed for {col}")
            if {"instrument_id", "trade_seq"}.issubset(df.columns) and df.duplicated(["instrument_id", "trade_seq"]).any():
                raise ValueError("DeribitEthOptionTrades contains duplicate (instrument_id, trade_seq)")
        return df


class DeribitEthOptionSnapshots5m(_DeribitEnrichmentBase):
    """Read-only loader for Deribit ETH compact 5m option snapshots joined with ETH instruments."""

    dataset_subdir = "snapshot_5m"
    default_currency = "ETH"

    def instruments(self) -> pd.DataFrame:
        root = self.storage_root
        _maybe_check_manifest(root)
        path = root / "options" / "deribit" / "instruments" / "version=v1" / "instruments_ETH.parquet"
        if not path.is_file():
            raise FileNotFoundError(f"missing ETH instrument dimension: {path}")
        return pq.ParquetFile(path).read().to_pandas()

    def coverage(self, currency: str = "ETH") -> dict[str, Any]:
        if _check_currency(currency) != "ETH":
            raise ValueError("DeribitEthOptionSnapshots5m supports only currency='ETH'")
        return self._coverage_for("ETH")

    def load(
        self,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        instruments: list[int] | int | None = None,
        option_type: str | int | None = None,
        dte_min: float | None = None,
        dte_max: float | None = None,
        entry_eligible_only: bool = False,
        columns: list[str] | str | None = None,
        limit: int | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        root = self.storage_root
        _maybe_check_manifest(root)
        start_ms, end_ms = _require_bounded_ms(start_date, end_date, endpoint="DeribitEthOptionSnapshots5m.load")
        files = _list_files(self._base_dir("ETH"))
        inst_path = root / "options" / "deribit" / "instruments" / "version=v1" / "instruments_ETH.parquet"
        if not files:
            return pd.DataFrame()
        if not inst_path.is_file():
            raise FileNotFoundError(f"missing ETH instrument dimension: {inst_path}")

        clauses = ["s.timestamp_ms >= ?", "s.timestamp_ms <= ?"]
        params: list[Any] = [[str(p) for p in files], str(inst_path), start_ms, end_ms]
        if instruments is not None:
            ids = [int(instruments)] if isinstance(instruments, int) else sorted({int(x) for x in instruments})
            if ids:
                ph = ", ".join("?" for _ in ids)
                clauses.append(f"s.instrument_id IN ({ph})")
                params.extend(ids)
        opt_code = _normalise_opt_type(option_type)
        if opt_code is not None:
            clauses.append("i.option_type = ?")
            params.append(opt_code)
        if entry_eligible_only:
            clauses.append("s.entry_eligible = true")
        if dte_min is not None:
            clauses.append("((i.expiry_timestamp_ms - s.timestamp_ms) / 86400000.0) >= ?")
            params.append(float(dte_min))
        if dte_max is not None:
            clauses.append("((i.expiry_timestamp_ms - s.timestamp_ms) / 86400000.0) <= ?")
            params.append(float(dte_max))

        limit_sql = f"LIMIT {int(limit)}" if (limit is not None and int(limit) > 0) else ""
        sql = f"""
            SELECT
                s.timestamp_ms, s.instrument_id, s.mark_price_btc, s.last_trade_price_btc,
                s.index_price_usd, s.iv_pct, s.model_delta, s.volume_5m, s.trade_count_5m,
                s.buy_volume_5m, s.sell_volume_5m, s.anchor_age_seconds, s.quality_flags,
                s.entry_eligible,
                i.instrument_name, i.currency, i.expiry_timestamp_ms, i.strike_usd,
                i.option_type, i.contract_size, i.tick_size, i.min_trade_amount,
                i.settlement_currency,
                ((i.expiry_timestamp_ms - s.timestamp_ms) / 86400000.0) AS dte_days
            FROM read_parquet(?, union_by_name=true) AS s
            INNER JOIN read_parquet(?) AS i ON s.instrument_id = i.instrument_id
            WHERE {' AND '.join(clauses)}
            ORDER BY s.timestamp_ms, s.instrument_id
            {limit_sql}
        """
        with _duckdb_con() as con:
            df = con.execute(sql, params).to_arrow_table().to_pandas()
        if columns is not None and columns != "full" and not df.empty:
            cols = [columns] if isinstance(columns, str) else [str(c) for c in columns]
            df = df[cols].copy()
        if check_val and not df.empty and "timestamp_ms" in df.columns:
            if (df["timestamp_ms"] % 300_000 != 0).any():
                raise ValueError("DeribitEthOptionSnapshots5m timestamp not aligned to 5m grid")
        return df


class DeribitOptionChain5m(_DeribitEnrichmentBase):
    """Read-only loader for Cấp 2 live full option chain snapshots (bid/ask/OI/mark_iv/Greeks)."""

    dataset_subdir = "chain_snapshot_5m"
    ts_col = "snapshot_ts_ms"
    default_currency = "BTC"

    def load(
        self,
        *,
        currency: str = "BTC",
        start_date: str | None = None,
        end_date: str | None = None,
        instrument_names: list[str] | str | None = None,
        option_type: str | int | None = None,
        dte_min: float | None = None,
        dte_max: float | None = None,
        columns: list[str] | str | None = None,
        limit: int | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        clauses: list[str] = []
        params: list[Any] = []
        if instrument_names is not None:
            names = [instrument_names.upper()] if isinstance(instrument_names, str) else sorted({str(x).upper() for x in instrument_names})
            if names:
                ph = ", ".join("?" for _ in names)
                clauses.append(f"instrument_name IN ({ph})")
                params.extend(names)
        opt_code = _normalise_opt_type(option_type)
        if opt_code is not None:
            clauses.append("option_type = ?")
            params.append(opt_code)
        if dte_min is not None:
            clauses.append("dte_days >= ?")
            params.append(float(dte_min))
        if dte_max is not None:
            clauses.append("dte_days <= ?")
            params.append(float(dte_max))

        df = self._load_simple(
            currency=currency,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
            order_by="snapshot_ts_ms, instrument_id",
            extra_clauses=clauses,
            extra_params=params,
        )
        if columns is not None and columns != "full" and not df.empty:
            cols = [columns] if isinstance(columns, str) else [str(c) for c in columns]
            df = df[cols].copy()
        if check_val and not df.empty and "snapshot_ts_ms" in df.columns:
            if (df["snapshot_ts_ms"] % 300_000 != 0).any():
                raise ValueError("DeribitOptionChain5m snapshot_ts_ms not aligned to 5m grid")
        return df


class DeribitDvol1h(_DeribitEnrichmentBase):
    """Read-only loader for Deribit DVOL hourly volatility index (BTC/ETH)."""

    dataset_subdir = "dvol_1h"

    def load(
        self,
        *,
        currency: str = "BTC",
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        df = self._load_simple(currency=currency, start_date=start_date, end_date=end_date, limit=limit)
        if check_val and not df.empty:
            if (df["high"] < df["low"]).any():
                raise ValueError("DeribitDvol1h OHLC invariant failed: high < low")
        return df


class DeribitDeliveryPrices(_DeribitEnrichmentBase):
    """Read-only loader for official Deribit daily 08:00 UTC settlement prices (BTC/ETH)."""

    dataset_subdir = "delivery_prices"
    ts_col = "settlement_ts_ms"

    def load(
        self,
        *,
        currency: str = "BTC",
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        df = self._load_simple(currency=currency, start_date=start_date, end_date=end_date, limit=limit)
        if check_val and not df.empty:
            if (df["delivery_price"] <= 0).any():
                raise ValueError("DeribitDeliveryPrices validation failed: non-positive delivery_price")
        return df


class DeribitPerpFunding1h(_DeribitEnrichmentBase):
    """Read-only loader for Deribit perpetual hourly funding rates (BTC/ETH)."""

    dataset_subdir = "perp_funding_1h"

    def load(
        self,
        *,
        currency: str = "BTC",
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        df = self._load_simple(currency=currency, start_date=start_date, end_date=end_date, limit=limit)
        if check_val and not df.empty and df["timestamp_ms"].duplicated().any():
            raise ValueError("DeribitPerpFunding1h contains duplicate timestamp_ms")
        return df


class DeribitPerpOhlcv5m(_DeribitEnrichmentBase):
    """Read-only loader for Deribit perpetual 5m OHLCV bars (BTC/ETH)."""

    dataset_subdir = "perp_ohlcv_5m"

    def load(
        self,
        *,
        currency: str = "BTC",
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        df = self._load_simple(currency=currency, start_date=start_date, end_date=end_date, limit=limit)
        if check_val and not df.empty and (df["high"] < df["low"]).any():
            raise ValueError("DeribitPerpOhlcv5m OHLC invariant failed: high < low")
        return df


class DeribitFuturesOhlcv1h(_DeribitEnrichmentBase):
    """Read-only loader for Deribit dated futures 1h OHLCV & forward-curve metadata (BTC/ETH)."""

    dataset_subdir = "futures_ohlcv_1h"

    def instruments(self, currency: str = "BTC") -> pd.DataFrame:
        root = self.storage_root
        _maybe_check_manifest(root)
        ccy = _check_currency(currency)
        path = root / "options" / "deribit" / "futures_instruments" / "version=v1" / f"currency={ccy}" / "instruments.parquet"
        if not path.is_file():
            raise FileNotFoundError(f"missing futures instruments dimension: {path}")
        return pq.ParquetFile(path).read().to_pandas()

    def load(
        self,
        *,
        currency: str = "BTC",
        start_date: str | None = None,
        end_date: str | None = None,
        instruments: list[str] | str | None = None,
        limit: int | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        clauses: list[str] = []
        params: list[Any] = []
        if instruments is not None:
            names = [instruments.upper()] if isinstance(instruments, str) else sorted({str(x).upper() for x in instruments})
            if names:
                ph = ", ".join("?" for _ in names)
                clauses.append(f"instrument_name IN ({ph})")
                params.extend(names)
        df = self._load_simple(
            currency=currency,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
            order_by="timestamp_ms, expiry_timestamp_ms, instrument_name",
            extra_clauses=clauses,
            extra_params=params,
        )
        if check_val and not df.empty and (df["high"] < df["low"]).any():
            raise ValueError("DeribitFuturesOhlcv1h OHLC invariant failed: high < low")
        return df


class DeribitOptionGreeks5m(_DeribitEnrichmentBase):
    """Read-only loader for offline Black-76 Greeks keyed by (timestamp_ms, instrument_id)."""

    dataset_subdir = "greeks_5m"

    def load(
        self,
        *,
        currency: str = "BTC",
        start_date: str | None = None,
        end_date: str | None = None,
        instruments: list[int] | int | None = None,
        forward_source: str | None = None,
        limit: int | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        start_ms, end_ms = _require_bounded_ms(start_date, end_date, endpoint="DeribitOptionGreeks5m.load")
        clauses: list[str] = []
        params: list[Any] = []
        if instruments is not None:
            ids = [int(instruments)] if isinstance(instruments, int) else sorted({int(x) for x in instruments})
            if ids:
                ph = ", ".join("?" for _ in ids)
                clauses.append(f"instrument_id IN ({ph})")
                params.extend(ids)
        if forward_source is not None:
            clauses.append("forward_source = ?")
            params.append(str(forward_source))
        clauses.append("timestamp_ms >= ?")
        params.append(start_ms)
        clauses.append("timestamp_ms <= ?")
        params.append(end_ms)
        df = self._load_simple(
            currency=currency,
            start_date=None,
            end_date=None,
            limit=limit,
            order_by="timestamp_ms, instrument_id",
            extra_clauses=clauses,
            extra_params=params,
        )
        if check_val and not df.empty:
            non_null_d = df["delta"].dropna()
            if not non_null_d.empty and ((non_null_d < -1.0001) | (non_null_d > 1.0001)).any():
                raise ValueError("DeribitOptionGreeks5m validation failed: delta outside [-1, 1]")
        return df


class DeribitIvSurface5m(_DeribitEnrichmentBase):
    """Read-only loader for 5m IV surface, skew, butterfly, term slope, DVOL, basis, and funding."""

    dataset_subdir = "iv_surface_5m"

    def load(
        self,
        *,
        currency: str = "BTC",
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        df = self._load_simple(currency=currency, start_date=start_date, end_date=end_date, limit=limit)
        if check_val and not df.empty and df["timestamp_ms"].duplicated().any():
            raise ValueError("DeribitIvSurface5m contains duplicate timestamp_ms")
        return df


class DeribitAuditStatus:
    """Read-only accessor for Deribit audit & pipeline status JSON artifacts."""

    def __init__(self, storage_root: str | Path | None = None) -> None:
        self._explicit_root = Path(storage_root).resolve() if storage_root is not None else None

    @property
    def metadata_dir(self) -> Path:
        return _resolve_storage_root(self._explicit_root) / "options" / "deribit" / "_metadata"

    def _read_json(self, filename: str) -> dict[str, Any]:
        path = self.metadata_dir / filename
        if not path.is_file():
            raise FileNotFoundError(f"missing Deribit metadata artifact: {path}")
        return json.loads(path.read_text(encoding="utf-8"))

    def audit_report(self) -> dict[str, Any]:
        return self._read_json("deribit_options_audit_report.json")

    def live_status(self) -> dict[str, Any]:
        return self._read_json("deribit_options_live_status.json")

    def enrichment_status(self) -> dict[str, Any]:
        return self._read_json("deribit_options_enrichment_status.json")

    def chain_5m_latest(self) -> dict[str, Any]:
        return self._read_json("chain_5m_latest.json")


class DeribitUsdcOptions:
    """Read-only loader (0.1.0rc15) for Deribit USDC linear options (instruments, trades, snapshot_5m, chain_5m)."""

    def __init__(self, storage_root: str | Path | None = None) -> None:
        self._explicit_root = Path(storage_root).resolve() if storage_root is not None else None

    @property
    def root(self) -> Path:
        r = _resolve_storage_root(self._explicit_root)
        _maybe_check_manifest(r)
        return r

    def instruments(self) -> pd.DataFrame:
        fp = self.root / "options/deribit/instruments/version=v1/instruments_USDC.parquet"
        if not fp.is_file():
            return pd.DataFrame()
        with pq.ParquetFile(fp) as pf:
            return pf.read().to_pandas()

    def load(
        self,
        kind: str = "snapshot_5m",
        *,
        base_currency: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        from loaders.binance_vision import _read_partitioned_range, _years_between

        kind_map = {
            "trades": ("options/deribit/trades/version=v1/currency=USDC", "timestamp_ms"),
            "snapshot_5m": ("options/deribit/snapshot_5m/version=v1/currency=USDC", "bucket_ts_ms"),
            "chain_snapshot_5m": ("options/deribit/chain_snapshot_5m/version=v1/currency=USDC", "snapshot_ts_ms"),
        }
        if kind not in kind_map:
            raise ValueError(f"kind must be one of {sorted(kind_map)}")
        rel, ts_col = kind_map[kind]
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        df = _read_partitioned_range(
            self.root / rel,
            ts_col=ts_col,
            start_ms=s_ms,
            end_ms=e_ms,
            year_filter=_years_between(s_ms, e_ms),
        )
        if base_currency is not None and not df.empty and "base_currency" in df.columns:
            df = df[df["base_currency"] == str(base_currency).upper()].reset_index(drop=True)
        if check_val and not df.empty and kind == "trades":
            assert not df.duplicated(subset=["instrument_name", "trade_seq"]).any()
        return df


class DeribitHv1h:
    """Read-only loader (0.1.0rc15) for forward-accumulated Deribit 1h historical volatility (BTC/ETH)."""

    def __init__(self, storage_root: str | Path | None = None) -> None:
        self._explicit_root = Path(storage_root).resolve() if storage_root is not None else None

    def load(
        self,
        currency: str = "BTC",
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        ccy = _check_currency(currency)
        root = _resolve_storage_root(self._explicit_root)
        _maybe_check_manifest(root)
        fp = root / f"options/deribit/hv_1h/currency={ccy}/part-00000.parquet"
        if not fp.is_file():
            return pd.DataFrame()
        with pq.ParquetFile(fp) as pf:
            df = pf.read().to_pandas()
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        if s_ms is not None:
            df = df[df["timestamp_ms"] >= s_ms]
        if e_ms is not None:
            df = df[df["timestamp_ms"] <= e_ms]
        df = df.sort_values("timestamp_ms").reset_index(drop=True)
        if check_val and not df.empty:
            assert df["timestamp_ms"].is_unique and (df["hv_pct"] >= 0).all()
        return df


class DeribitFuturesFlow:
    """Read-only loader (0.1.0rc15) for Deribit futures/perp block trades & 1m trade-flow bars."""

    def __init__(self, storage_root: str | Path | None = None) -> None:
        self._explicit_root = Path(storage_root).resolve() if storage_root is not None else None

    def load(
        self,
        currency: str = "BTC",
        *,
        kind: str = "flow_1m",
        start_date: str | None = None,
        end_date: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        from loaders.binance_vision import _read_partitioned_range, _years_between

        ccy = _check_currency(currency)
        root = _resolve_storage_root(self._explicit_root)
        _maybe_check_manifest(root)
        if kind == "block_trades":
            sub, ts_col, dup_keys = f"options/deribit/futures_block_trades/currency={ccy}", "timestamp_ms", ["instrument_name", "trade_seq"]
        elif kind == "flow_1m":
            sub, ts_col, dup_keys = f"options/deribit/futures_flow_1m/currency={ccy}", "open_time_ms", ["open_time_ms", "instrument_name"]
        else:
            raise ValueError("kind must be 'block_trades' or 'flow_1m'")
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        df = _read_partitioned_range(
            root / sub,
            ts_col=ts_col,
            start_ms=s_ms,
            end_ms=e_ms,
            year_filter=_years_between(s_ms, e_ms),
        )
        if check_val and not df.empty:
            assert not df.duplicated(subset=dup_keys).any()
        return df


__all__ = [
    "DeribitAuditStatus",
    "DeribitDeliveryPrices",
    "DeribitDvol1h",
    "DeribitEthOptionSnapshots5m",
    "DeribitEthOptionTrades",
    "DeribitFuturesFlow",
    "DeribitFuturesOhlcv1h",
    "DeribitHv1h",
    "DeribitIvSurface5m",
    "DeribitOptionChain5m",
    "DeribitOptionGreeks5m",
    "DeribitPerpFunding1h",
    "DeribitPerpOhlcv5m",
    "DeribitUsdcOptions",
]
