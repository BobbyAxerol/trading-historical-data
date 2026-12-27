"""Read-only SDK loaders (0.1.0rc17) for OKX Arbops Extended datasets (`crypto/okx_arbops_v1`).

Covers:
  * ``OkxArbopsOhlcv1m`` (`ohlcv`) — Spot (`BETH-ETH`, `BETH-USDT`, `USDC-USDT`, `STETH-ETH`),
    COIN-M SWAP (`BTC/ETH/SOL-USD-SWAP`), and +5 Alt USDT-SWAP (`SUI, APT, NEAR, OP, ARB-USDT-SWAP`).
  * ``OkxFundingRatesFull`` (`funding_full`) — 3 COIN-M + Top-60 USDT-SWAP (2022-01+) with `funding_interval_hours`.
  * ``OkxStakingApyDaily`` (`staking_apy`) — OKX native `BETH` & `BNSOL` daily staking APY.
  * ``OkxMarkIndex1m`` (`mark_index`) — Mark & Index price candles (`1H` from 2020-01, `1m` from 2023-01).
  * ``OkxPitMetadataRisk`` (`pit_metadata`) — Daily append-only `instruments`, `discount_tiers`,
    `position_tiers`, and `loan_quota`.
  * ``OkxOptionTradesHistory`` (`option_trades`) — OKX `BTC-USD` & `ETH-USD` option trades (CDN module=1).
  * ``OkxSpreadBookHistory`` (`spread_book`) — Spread Book (Nitro) candles (`1H`/`1m`) and 5m L5 snapshots.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

from loaders.binance_vision import (
    _coverage_from_inst_dir,
    _list_inst_dirs,
    _read_partitioned_range,
    _years_between,
)
from loaders.deribit_enrichment import _maybe_check_manifest, _parse_utc_ms, _resolve_storage_root

VALID_OHLCV_MARKETS = ("SPOT", "COINM_SWAP", "USDT_SWAP")
VALID_OHLCV_BARS = ("1m", "1H")
VALID_MI_KINDS = ("mark", "index")
VALID_PIT_KINDS = ("instruments", "discount_tiers", "position_tiers", "loan_quota")


class OkxArbopsOhlcv1m:
    """OKX Spot, COIN-M SWAP, and +5 Alt USDT-SWAP confirmed OHLCV bars (`1m` and `1H`)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/okx_arbops_v1/ohlcv"

    def markets(self) -> list[str]:
        return _list_inst_dirs(self.base, prefix="market=")

    def symbols(self, market: str, *, bar: str = "1m") -> list[str]:
        m = str(market).upper()
        if m not in VALID_OHLCV_MARKETS:
            raise ValueError(f"market must be one of {VALID_OHLCV_MARKETS}")
        if bar not in VALID_OHLCV_BARS:
            raise ValueError(f"bar must be one of {VALID_OHLCV_BARS}")
        return _list_inst_dirs(self.base / f"market={m}" / f"bar={bar}", prefix="inst=")

    def coverage(self, symbol: str, market: str, *, bar: str = "1m") -> dict[str, Any]:
        m = str(market).upper()
        sym = str(symbol).upper()
        if m not in VALID_OHLCV_MARKETS:
            raise ValueError(f"market must be one of {VALID_OHLCV_MARKETS}")
        if bar not in VALID_OHLCV_BARS:
            raise ValueError(f"bar must be one of {VALID_OHLCV_BARS}")
        return {
            "market": m,
            "bar": bar,
            "symbol": sym,
            **_coverage_from_inst_dir(self.base / f"market={m}" / f"bar={bar}" / f"inst={sym}", "open_time_ms"),
        }

    def load(
        self,
        symbol: str,
        market: str,
        *,
        bar: str = "1m",
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        columns: list[str] | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        m = str(market).upper()
        sym = str(symbol).upper()
        if m not in VALID_OHLCV_MARKETS:
            raise ValueError(f"market must be one of {VALID_OHLCV_MARKETS}")
        if bar not in VALID_OHLCV_BARS:
            raise ValueError(f"bar must be one of {VALID_OHLCV_BARS}")
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        df = _read_partitioned_range(
            self.base / f"market={m}" / f"bar={bar}" / f"inst={sym}",
            ts_col="open_time_ms",
            start_ms=s_ms,
            end_ms=e_ms,
            as_of_ms=a_ms,
            columns=columns,
            inject={"market": m, "bar": bar, "symbol": sym},
            year_filter=_years_between(s_ms, e_ms),
        )
        if check_val and not df.empty:
            assert df["open_time_ms"].is_unique, f"duplicate open_time_ms for {m}/{bar}/{sym}"
            if "close" in df.columns:
                assert (df["close"] > 0).all(), f"non-positive close for {m}/{bar}/{sym}"
            if "known_from_ms" in df.columns:
                assert (df["known_from_ms"] >= df["open_time_ms"]).all(), "causal violation"
        return df


class OkxFundingRatesFull:
    """OKX settled funding rates (2022-01+) for 3 COIN-M + Top-60 USDT-SWAP with `funding_interval_hours`."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/okx_arbops_v1/funding_full"

    def symbols(self) -> list[str]:
        return _list_inst_dirs(self.base, prefix="inst=")

    def coverage(self, symbol: str) -> dict[str, Any]:
        sym = str(symbol).upper()
        return {"symbol": sym, **_coverage_from_inst_dir(self.base / f"inst={sym}", "funding_time_ms")}

    def load(
        self,
        symbol: str | None = None,
        *,
        symbols: list[str] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        columns: list[str] | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        if symbol is not None and symbols is not None:
            raise ValueError("pass either symbol or symbols, not both")
        if symbol is not None:
            syms = [str(symbol).upper()]
        elif symbols is not None:
            syms = [str(s).upper() for s in symbols]
        else:
            syms = self.symbols()
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        yr_filter = _years_between(s_ms, e_ms)
        frames: list[pd.DataFrame] = []
        for sym in syms:
            df = _read_partitioned_range(
                self.base / f"inst={sym}",
                ts_col="funding_time_ms",
                start_ms=s_ms,
                end_ms=e_ms,
                as_of_ms=a_ms,
                columns=columns,
                inject={"symbol": sym},
                year_filter=yr_filter,
            )
            if not df.empty:
                frames.append(df)
        if not frames:
            return pd.DataFrame()
        out = pd.concat(frames, ignore_index=True).sort_values(["funding_time_ms", "symbol"]).reset_index(drop=True)
        if check_val and not out.empty:
            assert not out.duplicated(subset=["symbol", "funding_time_ms"]).any(), "duplicate (symbol, funding_time_ms)"
            if "funding_interval_hours" in out.columns:
                ivs = out["funding_interval_hours"].dropna()
                assert ((ivs > 0) & (ivs <= 8.0)).all(), "funding_interval_hours out of (0, 8]"
        return out


class OkxStakingApyDaily:
    """OKX public BETH & BNSOL daily staking APY (365d rolling + forward accumulated)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/okx_arbops_v1/staking_apy"

    def assets(self) -> list[str]:
        return _list_inst_dirs(self.base, prefix="asset=")

    def coverage(self, asset: str) -> dict[str, Any]:
        a = str(asset).upper()
        return {"asset": a, **_coverage_from_inst_dir(self.base / f"asset={a}", "timestamp_ms")}

    def load(
        self,
        asset: str | None = None,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        columns: list[str] | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        assets = [str(asset).upper()] if asset is not None else self.assets()
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        yr_filter = _years_between(s_ms, e_ms)
        frames: list[pd.DataFrame] = []
        for a in assets:
            df = _read_partitioned_range(
                self.base / f"asset={a}",
                ts_col="timestamp_ms",
                start_ms=s_ms,
                end_ms=e_ms,
                as_of_ms=a_ms,
                columns=columns,
                inject={"asset": a},
                year_filter=yr_filter,
            )
            if not df.empty:
                frames.append(df)
        if not frames:
            return pd.DataFrame()
        out = pd.concat(frames, ignore_index=True).sort_values(["timestamp_ms", "asset"]).reset_index(drop=True)
        if check_val and not out.empty:
            assert not out.duplicated(subset=["asset", "timestamp_ms"]).any(), "duplicate (asset, timestamp_ms)"
            if "apy_annual" in out.columns:
                assert ((out["apy_annual"] >= 0) & (out["apy_annual"] <= 1.0)).all(), "apy_annual out of [0, 1]"
        return out


class OkxMarkIndex1m:
    """OKX Mark & Index price candles (`1H` from 2020-01, `1m` from 2023-01)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/okx_arbops_v1/mark_index"

    def symbols(self, kind: str, *, bar: str = "1H") -> list[str]:
        k = str(kind).lower()
        if k not in VALID_MI_KINDS:
            raise ValueError(f"kind must be one of {VALID_MI_KINDS}")
        if bar not in VALID_OHLCV_BARS:
            raise ValueError(f"bar must be one of {VALID_OHLCV_BARS}")
        return _list_inst_dirs(self.base / f"kind={k}" / f"bar={bar}", prefix="inst=")

    def coverage(self, symbol: str, kind: str, *, bar: str = "1H") -> dict[str, Any]:
        k = str(kind).lower()
        sym = str(symbol).upper()
        if k not in VALID_MI_KINDS:
            raise ValueError(f"kind must be one of {VALID_MI_KINDS}")
        if bar not in VALID_OHLCV_BARS:
            raise ValueError(f"bar must be one of {VALID_OHLCV_BARS}")
        return {
            "kind": k,
            "bar": bar,
            "symbol": sym,
            **_coverage_from_inst_dir(self.base / f"kind={k}" / f"bar={bar}" / f"inst={sym}", "open_time_ms"),
        }

    def load(
        self,
        symbol: str,
        kind: str,
        *,
        bar: str = "1H",
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        columns: list[str] | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        k = str(kind).lower()
        sym = str(symbol).upper()
        if k not in VALID_MI_KINDS:
            raise ValueError(f"kind must be one of {VALID_MI_KINDS}")
        if bar not in VALID_OHLCV_BARS:
            raise ValueError(f"bar must be one of {VALID_OHLCV_BARS}")
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        df = _read_partitioned_range(
            self.base / f"kind={k}" / f"bar={bar}" / f"inst={sym}",
            ts_col="open_time_ms",
            start_ms=s_ms,
            end_ms=e_ms,
            as_of_ms=a_ms,
            columns=columns,
            inject={"kind": k, "bar": bar, "symbol": sym},
            year_filter=_years_between(s_ms, e_ms),
        )
        if check_val and not df.empty:
            assert df["open_time_ms"].is_unique, f"duplicate open_time_ms for {k}/{bar}/{sym}"
            if "close" in df.columns:
                assert (df["close"] > 0).all(), f"non-positive close for {k}/{bar}/{sym}"
        return df


class OkxPitMetadataRisk:
    """Daily append-only OKX PIT snapshots (`instruments`, `discount_tiers`, `position_tiers`, `loan_quota`)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/okx_arbops_v1/pit_metadata"

    def kinds(self) -> list[str]:
        return _list_inst_dirs(self.base, prefix="kind=")

    def latest_date(self, kind: str) -> str | None:
        k = str(kind).lower()
        if k not in VALID_PIT_KINDS:
            raise ValueError(f"kind must be one of {VALID_PIT_KINDS}")
        kdir = self.base / f"kind={k}"
        if not kdir.exists():
            return None
        latest: str | None = None
        for fp in sorted(kdir.rglob("*.parquet")):
            with pq.ParquetFile(fp) as pf:
                if pf.metadata.num_rows == 0:
                    continue
                vals = pf.read(columns=["snapshot_date"])["snapshot_date"].to_pylist()
                if vals:
                    mx = max(vals)
                    latest = mx if latest is None else max(latest, mx)
        return latest

    def load(
        self,
        kind: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        columns: list[str] | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        k = str(kind).lower()
        if k not in VALID_PIT_KINDS:
            raise ValueError(f"kind must be one of {VALID_PIT_KINDS}")
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        df = _read_partitioned_range(
            self.base / f"kind={k}",
            ts_col="snapshot_ts_ms",
            start_ms=s_ms,
            end_ms=e_ms,
            as_of_ms=a_ms,
            columns=columns,
            inject={"kind": k},
            year_filter=_years_between(s_ms, e_ms),
        )
        if check_val and not df.empty and "snapshot_date" in df.columns:
            assert df["snapshot_date"].notna().all(), "null snapshot_date"
        return df


class OkxOptionTradesHistory:
    """OKX public option trades history (`BTC-USD`, `ETH-USD`, CDN module=1)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/okx_arbops_v1/option_trades"

    def families(self) -> list[str]:
        return _list_inst_dirs(self.base, prefix="inst_family=")

    def coverage(self, inst_family: str) -> dict[str, Any]:
        fam = str(inst_family).upper()
        return {"inst_family": fam, **_coverage_from_inst_dir(self.base / f"inst_family={fam}", "created_time_ms")}

    def load(
        self,
        inst_family: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        columns: list[str] | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        fam = str(inst_family).upper()
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        df = _read_partitioned_range(
            self.base / f"inst_family={fam}",
            ts_col="created_time_ms",
            start_ms=s_ms,
            end_ms=e_ms,
            as_of_ms=a_ms,
            columns=columns,
            inject={"inst_family": fam},
            year_filter=_years_between(s_ms, e_ms),
        )
        if check_val and not df.empty:
            if {"instrument_name", "trade_id", "created_time_ms"}.issubset(df.columns):
                assert not df.duplicated(subset=["instrument_name", "trade_id", "created_time_ms"]).any(), "duplicate option trades"
            if "price" in df.columns:
                assert (df["price"] > 0).all(), "non-positive option price"
        return df


class OkxSpreadBookHistory:
    """OKX Spread Book (Nitro) candles (`1H`/`1m`, negative prices valid) and 5m L5 snapshots."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/okx_arbops_v1/spread_book"

    def spreads(self, *, bar: str = "1H") -> list[str]:
        if bar not in VALID_OHLCV_BARS:
            raise ValueError(f"bar must be one of {VALID_OHLCV_BARS}")
        return _list_inst_dirs(self.base / "kind=candles" / f"bar={bar}", prefix="sprd=")

    def coverage(self, sprd_id: str, *, bar: str = "1H") -> dict[str, Any]:
        if bar not in VALID_OHLCV_BARS:
            raise ValueError(f"bar must be one of {VALID_OHLCV_BARS}")
        return {
            "sprd_id": sprd_id,
            "bar": bar,
            **_coverage_from_inst_dir(self.base / "kind=candles" / f"bar={bar}" / f"sprd={sprd_id}", "open_time_ms"),
        }

    def load_candles(
        self,
        sprd_id: str,
        *,
        bar: str = "1H",
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        columns: list[str] | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        if bar not in VALID_OHLCV_BARS:
            raise ValueError(f"bar must be one of {VALID_OHLCV_BARS}")
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        df = _read_partitioned_range(
            self.base / "kind=candles" / f"bar={bar}" / f"sprd={sprd_id}",
            ts_col="open_time_ms",
            start_ms=s_ms,
            end_ms=e_ms,
            as_of_ms=a_ms,
            columns=columns,
            inject={"sprd_id": sprd_id, "bar": bar},
            year_filter=_years_between(s_ms, e_ms),
        )
        if check_val and not df.empty:
            assert df["open_time_ms"].is_unique, f"duplicate spread candle timestamp for {sprd_id}/{bar}"
        return df

    def load_book_l5(
        self,
        sprd_id: str | None = None,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        columns: list[str] | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        df = _read_partitioned_range(
            self.base / "kind=book_l5",
            ts_col="snapshot_ts_ms",
            start_ms=s_ms,
            end_ms=e_ms,
            as_of_ms=a_ms,
            columns=columns,
            year_filter=_years_between(s_ms, e_ms),
        )
        if sprd_id is not None and not df.empty:
            df = df[df["sprd_id"] == str(sprd_id)].reset_index(drop=True)
        if check_val and not df.empty and {"sprd_id", "snapshot_ts_ms"}.issubset(df.columns):
            assert not df.duplicated(subset=["sprd_id", "snapshot_ts_ms"]).any(), "duplicate spread L5 snapshot"
        return df


__all__ = [
    "OkxArbopsOhlcv1m",
    "OkxFundingRatesFull",
    "OkxStakingApyDaily",
    "OkxMarkIndex1m",
    "OkxPitMetadataRisk",
    "OkxOptionTradesHistory",
    "OkxSpreadBookHistory",
]
