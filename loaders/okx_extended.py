"""Read-only SDK loaders (0.1.0rc16) for OKX Extended History datasets.

Covers:
  * ``OkxDeliveryFutures1m`` (`crypto/okx_extended/delivery_1m`) — strict regime isolation (`USDT`, `USD_UM`, `COIN`).
  * ``OkxRubikMetricsHistory`` (`crypto/okx_extended/rubik_metrics`) — `1D` (~3-4y), `1H` (60d+forward), `5m` (forward).
  * ``OkxBorrowRatesFull1h`` (`crypto/okx_extended/borrow_rates_1h`) — 24 currencies, 2021/2022 -> present.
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

VALID_MARGIN_REGIMES = ("USDT", "USD_UM", "COIN")
VALID_RUBIK_PERIODS = ("1D", "1H", "5m")


def _infer_margin_regime(inst_family: str) -> str:
    fam = str(inst_family).upper()
    if fam.endswith("-USD_UM"):
        return "USD_UM"
    if fam.endswith("-USDT"):
        return "USDT"
    if fam.endswith("-USD"):
        return "COIN"
    raise ValueError(f"cannot infer margin_regime from inst_family={inst_family!r}; pass margin_regime explicitly")


class OkxDeliveryFutures1m:
    """OKX dated delivery futures 1m OHLCV with strict margin-regime separation.

    NEVER mixes `USDT` linear archive (2023-09..2026-06), `USD_UM` unified linear live (2026-05/06+),
    and `COIN` inverse live (2023-09+). `vol_contracts` preserves native contract units (no `ctVal` backdating).
    """

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/okx_extended/delivery_1m"

    def families(self, margin_regime: str | None = None) -> list[tuple[str, str]]:
        if not self.base.exists():
            return []
        regimes = [str(margin_regime).upper()] if margin_regime is not None else list(VALID_MARGIN_REGIMES)
        for rg in regimes:
            if rg not in VALID_MARGIN_REGIMES:
                raise ValueError(f"margin_regime must be one of {VALID_MARGIN_REGIMES}")
        out: list[tuple[str, str]] = []
        for rg in regimes:
            rg_dir = self.base / f"margin_regime={rg}"
            if not rg_dir.exists():
                continue
            for fam in _list_inst_dirs(rg_dir, prefix="inst_family="):
                out.append((rg, fam))
        return out

    def contracts(self, inst_family: str, *, margin_regime: str | None = None) -> list[str]:
        fam = str(inst_family).upper()
        rg = str(margin_regime).upper() if margin_regime is not None else _infer_margin_regime(fam)
        fam_dir = self.base / f"margin_regime={rg}" / f"inst_family={fam}"
        if not fam_dir.exists():
            return []
        found: set[str] = set()
        for fp in sorted(fam_dir.rglob("*.parquet")):
            with pq.ParquetFile(fp) as pf:
                if pf.metadata.num_rows == 0:
                    continue
                found.update(pf.read(columns=["instrument_name"])["instrument_name"].to_pylist())
        return sorted(found)

    def coverage(self, inst_family: str, *, margin_regime: str | None = None) -> dict[str, Any]:
        fam = str(inst_family).upper()
        rg = str(margin_regime).upper() if margin_regime is not None else _infer_margin_regime(fam)
        return {
            "margin_regime": rg,
            "inst_family": fam,
            **_coverage_from_inst_dir(self.base / f"margin_regime={rg}" / f"inst_family={fam}", "open_time_ms"),
        }

    def load(
        self,
        inst_family: str,
        *,
        margin_regime: str | None = None,
        instruments: list[str] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        columns: list[str] | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        fam = str(inst_family).upper()
        rg = str(margin_regime).upper() if margin_regime is not None else _infer_margin_regime(fam)
        if rg not in VALID_MARGIN_REGIMES:
            raise ValueError(f"margin_regime must be one of {VALID_MARGIN_REGIMES}")
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        df = _read_partitioned_range(
            self.base / f"margin_regime={rg}" / f"inst_family={fam}",
            ts_col="open_time_ms",
            start_ms=s_ms,
            end_ms=e_ms,
            as_of_ms=a_ms,
            columns=columns,
            inject={"margin_regime": rg, "inst_family": fam},
            year_filter=_years_between(s_ms, e_ms),
        )
        if instruments is not None and not df.empty:
            wanted = {str(x).upper() for x in instruments}
            df = df[df["instrument_name"].isin(wanted)].reset_index(drop=True)
        if check_val and not df.empty:
            assert not df.duplicated(subset=["instrument_name", "open_time_ms"]).any(), f"duplicate delivery bars for {rg}/{fam}"
            if "close" in df.columns:
                assert (df["close"] > 0).all(), f"non-positive close for {rg}/{fam}"
            if "expiry_ts_ms" in df.columns:
                assert (df["open_time_ms"] < df["expiry_ts_ms"]).all(), f"post-expiry bar in {rg}/{fam}"
        return df


class OkxRubikMetricsHistory:
    """OKX Rubik contract metrics across `1D` (~3-4y), `1H` (60d+forward), and `5m` (5d rolling+forward)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/okx_extended/rubik_metrics"

    def symbols(self, period: str = "1D") -> list[str]:
        if period not in VALID_RUBIK_PERIODS:
            raise ValueError(f"period must be one of {VALID_RUBIK_PERIODS}")
        return _list_inst_dirs(self.base / f"period={period}", prefix="inst=")

    def coverage(self, symbol: str, period: str = "1D") -> dict[str, Any]:
        if period not in VALID_RUBIK_PERIODS:
            raise ValueError(f"period must be one of {VALID_RUBIK_PERIODS}")
        sym = str(symbol).upper()
        return {"symbol": sym, "period": period, **_coverage_from_inst_dir(self.base / f"period={period}" / f"inst={sym}", "timestamp_ms")}

    def load(
        self,
        symbol: str,
        *,
        period: str = "1D",
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        columns: list[str] | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        if period not in VALID_RUBIK_PERIODS:
            raise ValueError(f"period must be one of {VALID_RUBIK_PERIODS}")
        sym = str(symbol).upper()
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        df = _read_partitioned_range(
            self.base / f"period={period}" / f"inst={sym}",
            ts_col="timestamp_ms",
            start_ms=s_ms,
            end_ms=e_ms,
            as_of_ms=a_ms,
            columns=columns,
            inject={"symbol": sym, "period": period},
            year_filter=_years_between(s_ms, e_ms),
        )
        if check_val and not df.empty:
            assert df["timestamp_ms"].is_unique, f"duplicate timestamp_ms for {sym} ({period})"
            if "known_from_ms" in df.columns:
                assert (df["known_from_ms"] >= df["timestamp_ms"]).all(), "causal violation"
        return df


class OkxBorrowRatesFull1h:
    """OKX public savings/borrow 1h annual rate history (24 currencies, 2021/2022 -> present)."""

    def __init__(self, *, storage_root: str | Path | None = None) -> None:
        self.root = _resolve_storage_root(storage_root)
        _maybe_check_manifest(self.root)
        self.base = self.root / "crypto/okx_extended/borrow_rates_1h"

    def currencies(self) -> list[str]:
        return _list_inst_dirs(self.base, prefix="ccy=")

    def coverage(self, currency: str) -> dict[str, Any]:
        ccy = str(currency).upper()
        return {"currency": ccy, **_coverage_from_inst_dir(self.base / f"ccy={ccy}", "timestamp_ms")}

    def load(
        self,
        currency: str | None = None,
        *,
        currencies: list[str] | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
        as_of: str | None = None,
        columns: list[str] | None = None,
        check_val: bool = True,
    ) -> pd.DataFrame:
        if currency is not None and currencies is not None:
            raise ValueError("pass either currency or currencies, not both")
        if currency is not None:
            ccys = [str(currency).upper()]
        elif currencies is not None:
            ccys = [str(c).upper() for c in currencies]
        else:
            ccys = self.currencies()
        s_ms = _parse_utc_ms(start_date, end_of_day=False)
        e_ms = _parse_utc_ms(end_date, end_of_day=True)
        a_ms = _parse_utc_ms(as_of, end_of_day=True)
        yr_filter = _years_between(s_ms, e_ms)
        frames: list[pd.DataFrame] = []
        for ccy in ccys:
            df = _read_partitioned_range(
                self.base / f"ccy={ccy}",
                ts_col="timestamp_ms",
                start_ms=s_ms,
                end_ms=e_ms,
                as_of_ms=a_ms,
                columns=columns,
                inject={"currency": ccy},
                year_filter=yr_filter,
            )
            if not df.empty:
                frames.append(df)
        if not frames:
            return pd.DataFrame()
        out = pd.concat(frames, ignore_index=True).sort_values(["timestamp_ms", "currency"]).reset_index(drop=True)
        if check_val and not out.empty:
            assert not out.duplicated(subset=["currency", "timestamp_ms"]).any(), "duplicate (currency, timestamp_ms)"
            if "borrow_rate_annual" in out.columns:
                non_null = out["borrow_rate_annual"].dropna()
                assert (non_null >= 0).all(), "negative borrow_rate_annual"
        return out


__all__ = [
    "OkxDeliveryFutures1m",
    "OkxRubikMetricsHistory",
    "OkxBorrowRatesFull1h",
]
