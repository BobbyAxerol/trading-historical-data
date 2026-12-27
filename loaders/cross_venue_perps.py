"""Read-only SDK loaders (0.1.0rc15) for Hyperliquid, Bybit Perps, Liquidations, and Live Option Chains."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd

from loaders.binance_vision import _coverage_from_inst_dir, _list_inst_dirs, _read_partitioned_range, _years_between
from loaders.deribit_enrichment import _maybe_check_manifest, _parse_utc_ms, _resolve_storage_root


class HyperliquidPerps:
    """Hyperliquid DEX perpetuals (``funding_1h``, ``ohlcv_1d``, ``ohlcv_1h``, ``context_5m``, ``predicted_funding_5m``)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/hyperliquid"

    def coins(self, kind: str = "funding_1h") -> list[str]:
        return _list_inst_dirs(self.base / kind, prefix="coin=")

    def coverage(self, coin: str, kind: str = "funding_1h") -> dict[str, Any]:
        ts_col = "timestamp_ms" if kind == "funding_1h" else "open_time_ms"
        c = str(coin).upper()
        return {"coin": c, "kind": kind, **_coverage_from_inst_dir(self.base / kind / f"coin={c}", ts_col)}

    def load(
        self,
        kind: str = "funding_1h",
        *,
        coin: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        if kind in ("context_5m", "predicted_funding_5m"):
            df = _read_partitioned_range(self.base / kind, ts_col="snapshot_ts_ms", start_ms=s_ms, end_ms=e_ms)
            if coin is not None and not df.empty:
                df = df[df["coin"] == str(coin).upper()].reset_index(drop=True)
            return df
        if kind not in ("funding_1h", "ohlcv_1d", "ohlcv_1h"):
            raise ValueError(f"unsupported Hyperliquid kind: {kind!r}")
        if not coin:
            raise ValueError(f"coin is required for Hyperliquid kind={kind!r}")
        c = str(coin).upper()
        ts_col = "timestamp_ms" if kind == "funding_1h" else "open_time_ms"
        df = _read_partitioned_range(
            self.base / kind / f"coin={c}",
            ts_col=ts_col,
            start_ms=s_ms,
            end_ms=e_ms,
            as_of_ms=a_ms,
            inject={"coin": c},
            year_filter=_years_between(s_ms, e_ms) if kind != "ohlcv_1d" else None,
        )
        if check_val and not df.empty:
            assert df[ts_col].is_unique, f"duplicate {ts_col} for HL {c}"
        return df


class BybitPerps:
    """Bybit V5 linear perpetuals (``funding``, ``open_interest_5m``, ``klines_1h``, ``premium_index_1h``, ``tickers_5m``)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/bybit_perps"

    def symbols(self, kind: str = "funding") -> list[str]:
        return _list_inst_dirs(self.base / kind, prefix="inst=")

    def coverage(self, symbol: str, kind: str = "funding") -> dict[str, Any]:
        ts_col = {"funding": "funding_time_ms", "open_interest_5m": "timestamp_ms"}.get(kind, "open_time_ms")
        sym = str(symbol).upper()
        return {"symbol": sym, "kind": kind, **_coverage_from_inst_dir(self.base / kind / f"inst={sym}", ts_col)}

    def load(
        self,
        kind: str = "funding",
        *,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        if kind == "tickers_5m":
            df = _read_partitioned_range(self.base / "tickers_5m", ts_col="snapshot_ts_ms", start_ms=s_ms, end_ms=e_ms)
            if symbol is not None and not df.empty:
                df = df[df["symbol"] == str(symbol).upper()].reset_index(drop=True)
            return df
        ts_map = {
            "funding": "funding_time_ms",
            "open_interest_5m": "timestamp_ms",
            "klines_1h": "open_time_ms",
            "premium_index_1h": "open_time_ms",
        }
        if kind not in ts_map:
            raise ValueError(f"unsupported Bybit kind: {kind!r}")
        if not symbol:
            raise ValueError(f"symbol is required for Bybit kind={kind!r}")
        sym = str(symbol).upper()
        ts_col = ts_map[kind]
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
            assert df[ts_col].is_unique, f"duplicate {ts_col} for Bybit {sym}"
        return df


class CrossExchangeLiquidations:
    """Forced liquidations collected forward from OKX (REST), Binance (WS), and Bybit (WS)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/liquidations"

    def coverage(self) -> dict[str, Any]:
        return {v: _coverage_from_inst_dir(self.base / v, "event_ts_ms") for v in ("okx", "binance", "bybit")}

    def load(
        self,
        venue: str = "okx",
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        v = str(venue).lower()
        if v not in ("okx", "binance", "bybit"):
            raise ValueError("venue must be 'okx', 'binance', or 'bybit'")
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        df = _read_partitioned_range(self.base / v, ts_col="event_ts_ms", start_ms=s_ms, end_ms=e_ms, as_of_ms=a_ms)
        if check_val and not df.empty:
            assert (df["price"] > 0).all()
        return df


class LiveOptionChains5m:
    """Forward 5m full option-chain snapshots for OKX (``BTC-USD``, ``ETH-USD``) and Bybit (``BTC``, ``ETH``, ``SOL``)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "options/live_chains"

    def coverage(self) -> dict[str, Any]:
        return {
            "okx": {u: _coverage_from_inst_dir(self.base / f"okx_option_chain_5m/underlying={u}", "snapshot_ts_ms") for u in ("BTC-USD", "ETH-USD")},
            "bybit": {b: _coverage_from_inst_dir(self.base / f"bybit_option_chain_5m/base={b}", "snapshot_ts_ms") for b in ("BTC", "ETH", "SOL")},
        }

    def load(
        self,
        venue: str,
        asset: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        v = str(venue).lower()
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        if v == "okx":
            u = str(asset).upper()
            target = self.base / f"okx_option_chain_5m/underlying={u}"
            inject = {"underlying": u}
        elif v == "bybit":
            b = str(asset).upper()
            target = self.base / f"bybit_option_chain_5m/base={b}"
            inject = {"base": b}
        else:
            raise ValueError("venue must be 'okx' or 'bybit'")
        df = _read_partitioned_range(target, ts_col="snapshot_ts_ms", start_ms=s_ms, end_ms=e_ms, inject=inject)
        if check_val and not df.empty:
            assert not df.duplicated(subset=["snapshot_ts_ms", "instrument_name"]).any()
        return df


__all__ = [
    "HyperliquidPerps",
    "BybitPerps",
    "CrossExchangeLiquidations",
    "LiveOptionChains5m",
]
