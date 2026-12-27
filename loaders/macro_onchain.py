"""Read-only SDK loaders (0.1.0rc15) for Macro/Cross-Asset & On-Chain historical datasets."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

from loaders.deribit_enrichment import _maybe_check_manifest, _parse_utc_ms, _resolve_storage_root, _utc_iso


def _load_single_parquet(
    path: Path,
    *,
    ts_col: str = "timestamp_ms",
    start_date: str | None = None,
    end_date: str | None = None,
    as_of: str | None = None,
) -> pd.DataFrame:
    if not path.is_file():
        return pd.DataFrame()
    with pq.ParquetFile(path) as pf:
        df = pf.read().to_pandas()
    s_ms = _parse_utc_ms(start_date, end_of_day=False)
    e_ms = _parse_utc_ms(end_date, end_of_day=True)
    a_ms = _parse_utc_ms(as_of, end_of_day=True)
    if s_ms is not None and ts_col in df.columns:
        df = df[df[ts_col] >= s_ms]
    if e_ms is not None and ts_col in df.columns:
        df = df[df[ts_col] <= e_ms]
    if a_ms is not None and "known_from_ms" in df.columns:
        df = df[df["known_from_ms"] <= a_ms]
    return df.reset_index(drop=True)


def _parquet_coverage(path: Path, *, ts_col: str = "timestamp_ms") -> dict[str, Any]:
    if not path.is_file():
        return {"exists": False, "rows": 0, "first_utc": None, "last_utc": None}
    with pq.ParquetFile(path) as pf:
        n = int(pf.metadata.num_rows)
        if n == 0:
            return {"exists": True, "rows": 0, "first_utc": None, "last_utc": None}
        col = pf.read(columns=[ts_col])[ts_col].to_pylist()
    lo, hi = min(col), max(col)
    return {"exists": True, "rows": n, "first_utc": _utc_iso(lo), "last_utc": _utc_iso(hi)}


class CboeVolatilityDaily:
    """CBOE daily volatility indices (``VIX``, ``VVIX``, ``SKEW``, ``VIX3M``, ``VIX9D``, ``VIX6M``)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.path = self.root / "macro/cross_asset/cboe_vol_daily.parquet"

    def symbols(self) -> list[str]:
        if not self.path.is_file():
            return []
        with pq.ParquetFile(self.path) as pf:
            return sorted(set(pf.read(columns=["symbol"])["symbol"].to_pylist()))

    def coverage(self) -> dict[str, Any]:
        return _parquet_coverage(self.path)

    def load(
        self,
        *,
        symbols: list[str] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        df = _load_single_parquet(self.path, start_date=start_date, end_date=end_date, as_of=as_of)
        if symbols is not None and not df.empty:
            wanted = {s.upper() for s in symbols}
            df = df[df["symbol"].isin(wanted)].reset_index(drop=True)
        if check_val and not df.empty:
            assert (df["close"] > 0).all() and not df.duplicated(subset=["symbol", "timestamp_ms"]).any()
        return df


class CboeVxTermStructure:
    """CBOE VIX futures term structure (``vx1/vx2/contango_pct/constant_30d_vx``) and raw contracts."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.term_path = self.root / "macro/cross_asset/cboe_vx_term_structure_daily.parquet"
        self.raw_path = self.root / "macro/cross_asset/cboe_vx_futures_raw.parquet"

    def coverage(self) -> dict[str, Any]:
        return {"term_structure": _parquet_coverage(self.term_path), "raw_contracts": _parquet_coverage(self.raw_path)}

    def load(
        self,
        *,
        raw: bool = False,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        fp = self.raw_path if raw else self.term_path
        df = _load_single_parquet(fp, start_date=start_date, end_date=end_date, as_of=as_of)
        if check_val and not df.empty:
            key = ["trade_date", "expiry_date"] if raw else ["trade_date"]
            assert not df.duplicated(subset=key).any()
        return df


class YahooCrossAssetDaily:
    """True daily Yahoo cross-asset & crypto equity proxies (``SPX, NDX, DXY, GOLD, US10Y, COIN, MSTR, IBIT, FBTC, ETHA``)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.path = self.root / "macro/cross_asset/yahoo_cross_asset_daily.parquet"

    def symbols(self) -> list[str]:
        if not self.path.is_file():
            return []
        with pq.ParquetFile(self.path) as pf:
            return sorted(set(pf.read(columns=["symbol"])["symbol"].to_pylist()))

    def coverage(self) -> dict[str, Any]:
        return _parquet_coverage(self.path)

    def load(
        self,
        *,
        symbols: list[str] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        df = _load_single_parquet(self.path, start_date=start_date, end_date=end_date, as_of=as_of)
        if symbols is not None and not df.empty:
            wanted = {s.upper() for s in symbols}
            df = df[df["symbol"].isin(wanted)].reset_index(drop=True)
        if check_val and not df.empty:
            assert (df["close"] > 0).all() and not df.duplicated(subset=["symbol", "timestamp_ms"]).any()
        return df


class DefiLlamaOnchain:
    """DefiLlama datasets: ``stablecoins``, ``stablecoin_chains``, ``chain_tvl``, ``protocol_fundamentals``, ``yields``."""

    TABLES = {
        "stablecoins": "defillama_stablecoins_daily.parquet",
        "stablecoin_chains": "defillama_stablecoin_chains_daily.parquet",
        "chain_tvl": "defillama_chain_tvl_daily.parquet",
        "protocol_fundamentals": "defillama_protocol_fundamentals_daily.parquet",
        "yields": "defillama_yields_daily.parquet",
    }

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "onchain"

    def coverage(self) -> dict[str, Any]:
        return {k: _parquet_coverage(self.base / fn) for k, fn in self.TABLES.items()}

    def load(
        self,
        table: str = "stablecoins",
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        if table not in self.TABLES:
            raise ValueError(f"table must be one of {sorted(self.TABLES)}")
        df = _load_single_parquet(self.base / self.TABLES[table], start_date=start_date, end_date=end_date, as_of=as_of)
        if check_val and not df.empty:
            assert (df["known_from_ms"] >= df["timestamp_ms"]).all()
        return df


class CoinMetricsOnchain:
    """CoinMetrics Community 1d metrics across 10 major assets (+ optional derived ``CapRealUSD_derived``)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.path = self.root / "onchain/coinmetrics_community_1d.parquet"

    def symbols(self) -> list[str]:
        if not self.path.is_file():
            return []
        with pq.ParquetFile(self.path) as pf:
            return sorted(set(pf.read(columns=["asset"])["asset"].to_pylist()))

    def coverage(self) -> dict[str, Any]:
        return _parquet_coverage(self.path)

    def load(
        self,
        *,
        assets: list[str] | None = None,
        metrics: list[str] | None = None,
        include_derived: bool = True,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        df = _load_single_parquet(self.path, start_date=start_date, end_date=end_date, as_of=as_of)
        if df.empty:
            return df
        if not include_derived:
            df = df[~df["is_derived"]]
        if assets is not None:
            wanted = {a.lower() for a in assets}
            df = df[df["asset"].isin(wanted)]
        if metrics is not None:
            df = df[df["metric"].isin(set(metrics))]
        df = df.reset_index(drop=True)
        if check_val and not df.empty:
            assert not df.duplicated(subset=["asset", "metric", "timestamp_ms"]).any()
        return df


class BtcEthNetwork1d:
    """BTC (Mempool.space + Blockchain.com) and ETH (Ultrasound.money) daily network metrics."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "onchain"

    def coverage(self) -> dict[str, Any]:
        return {
            "btc": _parquet_coverage(self.base / "btc_network_1d.parquet"),
            "eth": _parquet_coverage(self.base / "eth_network_1d.parquet"),
        }

    def load(
        self,
        asset: str = "btc",
        *,
        metrics: list[str] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        a = str(asset).lower()
        if a not in ("btc", "eth"):
            raise ValueError("asset must be 'btc' or 'eth'")
        df = _load_single_parquet(self.base / f"{a}_network_1d.parquet", start_date=start_date, end_date=end_date, as_of=as_of)
        if metrics is not None and not df.empty:
            df = df[df["metric"].isin(set(metrics))].reset_index(drop=True)
        if check_val and not df.empty:
            assert (df["value"] >= 0).all()
        return df


__all__ = [
    "CboeVolatilityDaily",
    "CboeVxTermStructure",
    "YahooCrossAssetDaily",
    "DefiLlamaOnchain",
    "CoinMetricsOnchain",
    "BtcEthNetwork1d",
]
