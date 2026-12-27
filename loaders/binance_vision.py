"""Read-only SDK loaders (0.1.0rc15) for Binance Vision S3 bulk archive datasets.

Covers:
  * ``BinanceVisionMetrics5m`` (`crypto/binance_vision/um_metrics_5m`)
  * ``BinanceVisionBasis1m`` (`crypto/binance_vision/um_basis_1m`: mark/index/premium)
  * ``BinanceVisionFunding`` (`crypto/binance_vision/funding_rates`: UM + CM)
  * ``BinanceVisionCoinM`` (`crypto/binance_vision/cm_futures`: klines_1m + metrics_5m)
  * ``BinanceVisionOrderflow1m`` (`crypto/binance_vision/um_orderflow_1m`: aggTrades 1m features)
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from loaders.deribit_enrichment import _maybe_check_manifest, _parse_utc_ms, _resolve_storage_root, _utc_iso


def _read_partitioned_range(
    base: Path,
    *,
    ts_col: str,
    start_ms: int | None,
    end_ms: int | None,
    as_of_ms: int | None = None,
    columns: list[str] | None = None,
    inject: dict[str, Any] | None = None,
    year_filter: set[int] | None = None,
) -> pd.DataFrame:
    if not base.exists():
        return pd.DataFrame()
    files = sorted(p for p in base.rglob("*.parquet") if p.is_file() and not p.name.endswith(".tmp"))
    if year_filter:
        filtered = []
        for fp in files:
            y_parts = [part for part in fp.parts if part.startswith("year=")]
            if y_parts:
                try:
                    yr = int(y_parts[0].split("=", 1)[1])
                    if yr not in year_filter:
                        continue
                except ValueError:
                    pass
            filtered.append(fp)
        files = filtered
    frames: list[pa.Table] = []
    req_cols = None
    if columns is not None:
        req_cols = list(dict.fromkeys([ts_col] + (["known_from_ms"] if as_of_ms is not None else []) + list(columns)))
    for fp in files:
        with pq.ParquetFile(fp) as pf:
            avail = set(pf.schema_arrow.names)
            read_cols = [c for c in req_cols if c in avail] if req_cols is not None else None
            tbl = pf.read(columns=read_cols)
        if tbl.num_rows == 0:
            continue
        if inject:
            for k, v in inject.items():
                if k not in tbl.schema.names:
                    tbl = tbl.append_column(k, pa.array([v] * tbl.num_rows))
        frames.append(tbl)
    if not frames:
        return pd.DataFrame()
    df = pa.concat_tables(frames, promote_options="default").to_pandas()
    if start_ms is not None and ts_col in df.columns:
        df = df[df[ts_col] >= start_ms]
    if end_ms is not None and ts_col in df.columns:
        df = df[df[ts_col] <= end_ms]
    if as_of_ms is not None and "known_from_ms" in df.columns:
        df = df[df["known_from_ms"] <= as_of_ms]
    if ts_col in df.columns:
        df = df.sort_values(ts_col).reset_index(drop=True)
    return df


def _years_between(start_ms: int | None, end_ms: int | None) -> set[int] | None:
    if start_ms is None and end_ms is None:
        return None
    y0 = pd.Timestamp(start_ms, unit="ms", tz="UTC").year if start_ms is not None else 2019
    y1 = pd.Timestamp(end_ms, unit="ms", tz="UTC").year if end_ms is not None else 2030
    return set(range(y0, y1 + 1))


def _coverage_from_inst_dir(inst_dir: Path, ts_col: str) -> dict[str, Any]:
    files = sorted(p for p in inst_dir.rglob("*.parquet") if p.is_file() and not p.name.endswith(".tmp"))
    rows = 0
    lo: int | None = None
    hi: int | None = None
    for fp in files:
        with pq.ParquetFile(fp) as pf:
            if pf.metadata.num_rows == 0:
                continue
            rows += int(pf.metadata.num_rows)
            col = pf.read(columns=[ts_col])[ts_col].to_pylist()
            c_min, c_max = min(col), max(col)
            lo = c_min if lo is None else min(lo, c_min)
            hi = c_max if hi is None else max(hi, c_max)
    return {"files": len(files), "rows": rows, "first_ms": lo, "last_ms": hi, "first_utc": _utc_iso(lo), "last_utc": _utc_iso(hi)}


def _list_inst_dirs(root: Path, prefix: str = "inst=") -> list[str]:
    if not root.exists():
        return []
    return sorted(p.name[len(prefix) :] for p in root.iterdir() if p.is_dir() and p.name.startswith(prefix))


class BinanceVisionMetrics5m:
    """Top-30 USDT-M 5m metrics from Binance Vision (includes ``sum_taker_long_short_vol_ratio``)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/binance_vision/um_metrics_5m"

    def symbols(self) -> list[str]:
        return _list_inst_dirs(self.base)

    def coverage(self, symbol: str) -> dict[str, Any]:
        sym = str(symbol).upper()
        return {"symbol": sym, **_coverage_from_inst_dir(self.base / f"inst={sym}", "timestamp_ms")}

    def load(
        self,
        symbol: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        columns: list[str] | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        sym = str(symbol).upper()
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        df = _read_partitioned_range(
            self.base / f"inst={sym}",
            ts_col="timestamp_ms",
            start_ms=s_ms,
            end_ms=e_ms,
            as_of_ms=a_ms,
            columns=columns,
            inject={"symbol": sym},
            year_filter=_years_between(s_ms, e_ms),
        )
        if check_val and not df.empty:
            assert df["timestamp_ms"].is_unique, f"duplicate timestamp_ms for {sym}"
        return df


class BinanceVisionBasis1m:
    """Top-20 USDT-M 1m ``mark_price_1m``, ``index_price_1m``, and ``premium_index_1m``."""

    VALID_LANES = ("mark_price_1m", "index_price_1m", "premium_index_1m")

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/binance_vision/um_basis_1m"

    def symbols(self, lane: str = "mark_price_1m") -> list[str]:
        if lane not in self.VALID_LANES:
            raise ValueError(f"lane must be one of {self.VALID_LANES}")
        return _list_inst_dirs(self.base / lane)

    def coverage(self, symbol: str, lane: str = "mark_price_1m") -> dict[str, Any]:
        if lane not in self.VALID_LANES:
            raise ValueError(f"lane must be one of {self.VALID_LANES}")
        sym = str(symbol).upper()
        return {"symbol": sym, "lane": lane, **_coverage_from_inst_dir(self.base / lane / f"inst={sym}", "open_time_ms")}

    def load(
        self,
        symbol: str,
        *,
        lane: str = "mark_price_1m",
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        columns: list[str] | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        if lane not in self.VALID_LANES:
            raise ValueError(f"lane must be one of {self.VALID_LANES}")
        sym = str(symbol).upper()
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        df = _read_partitioned_range(
            self.base / lane / f"inst={sym}",
            ts_col="open_time_ms",
            start_ms=s_ms,
            end_ms=e_ms,
            as_of_ms=a_ms,
            columns=columns,
            inject={"symbol": sym},
            year_filter=_years_between(s_ms, e_ms),
        )
        if check_val and not df.empty:
            assert df["open_time_ms"].is_unique, f"duplicate open_time_ms for {sym} ({lane})"
            if lane != "premium_index_1m" and "close" in df.columns:
                assert (df["close"] > 0).all(), f"non-positive close for {sym} ({lane})"
        return df


class BinanceVisionFunding:
    """Full-universe Binance Vision funding rates (``market='um'`` or ``'cm'``)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/binance_vision/funding_rates"

    def coverage(self, market: str = "um") -> dict[str, Any]:
        mk = str(market).lower()
        return {"market": mk, **_coverage_from_inst_dir(self.base / f"market={mk}", "calc_time_ms")}

    def load(
        self,
        *,
        market: str = "um",
        symbols: list[str] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        mk = str(market).lower()
        if mk not in ("um", "cm"):
            raise ValueError("market must be 'um' or 'cm'")
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        df = _read_partitioned_range(
            self.base / f"market={mk}",
            ts_col="calc_time_ms",
            start_ms=s_ms,
            end_ms=e_ms,
            as_of_ms=a_ms,
            inject={"market": mk},
            year_filter=_years_between(s_ms, e_ms),
        )
        if symbols is not None and not df.empty:
            wanted = {s.upper() for s in symbols}
            df = df[df["symbol"].isin(wanted)].reset_index(drop=True)
        if check_val and not df.empty:
            assert not df.duplicated(subset=["symbol", "calc_time_ms"]).any(), "duplicate (symbol, calc_time_ms)"
        return df


class BinanceVisionCoinM:
    """COIN-M perpetual & quarterly delivery futures (``klines_1m`` and ``metrics_5m``)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/binance_vision/cm_futures"

    def symbols(self, kind: str = "klines_1m") -> list[str]:
        if kind not in ("klines_1m", "metrics_5m"):
            raise ValueError("kind must be 'klines_1m' or 'metrics_5m'")
        return _list_inst_dirs(self.base / kind)

    def coverage(self, symbol: str, kind: str = "klines_1m") -> dict[str, Any]:
        ts_col = "open_time_ms" if kind == "klines_1m" else "timestamp_ms"
        sym = str(symbol).upper()
        return {"symbol": sym, "kind": kind, **_coverage_from_inst_dir(self.base / kind / f"inst={sym}", ts_col)}

    def load(
        self,
        symbol: str,
        *,
        kind: str = "klines_1m",
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        if kind not in ("klines_1m", "metrics_5m"):
            raise ValueError("kind must be 'klines_1m' or 'metrics_5m'")
        ts_col = "open_time_ms" if kind == "klines_1m" else "timestamp_ms"
        sym = str(symbol).upper()
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        df = _read_partitioned_range(
            self.base / kind / f"inst={sym}",
            ts_col=ts_col,
            start_ms=s_ms,
            end_ms=e_ms,
            as_of_ms=a_ms,
            inject={"symbol": sym},
            year_filter=_years_between(s_ms, e_ms),
        )
        if check_val and not df.empty:
            assert df[ts_col].is_unique, f"duplicate {ts_col} for {sym}"
            if kind == "klines_1m" and "close" in df.columns:
                assert (df["close"] > 0).all(), f"non-positive close for {sym}"
        return df


class BinanceVisionOrderflow1m:
    """Core-9 USDT-M 1m orderflow bars aggregated from Binance Vision ``aggTrades``."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/binance_vision/um_orderflow_1m"

    def symbols(self) -> list[str]:
        return _list_inst_dirs(self.base)

    def coverage(self, symbol: str) -> dict[str, Any]:
        sym = str(symbol).upper()
        return {"symbol": sym, **_coverage_from_inst_dir(self.base / f"inst={sym}", "open_time_ms")}

    def load(
        self,
        symbol: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        columns: list[str] | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        sym = str(symbol).upper()
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        df = _read_partitioned_range(
            self.base / f"inst={sym}",
            ts_col="open_time_ms",
            start_ms=s_ms,
            end_ms=e_ms,
            as_of_ms=a_ms,
            columns=columns,
            inject={"symbol": sym},
            year_filter=_years_between(s_ms, e_ms),
        )
        if check_val and not df.empty:
            assert df["open_time_ms"].is_unique, f"duplicate open_time_ms for {sym}"
            if "vwap" in df.columns:
                assert (df["vwap"] > 0).all(), f"non-positive vwap for {sym}"
        return df


__all__ = [
    "BinanceVisionMetrics5m",
    "BinanceVisionBasis1m",
    "BinanceVisionFunding",
    "BinanceVisionCoinM",
    "BinanceVisionOrderflow1m",
]
