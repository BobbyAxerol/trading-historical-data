"""Reader-safe empirical execution proxy for Deribit BTC option snapshots.

Deribit V1 has no historical bid/ask archive.  This module therefore never
labels a value as an observed quote: it fits a bounded residual distribution
from *past* regular trades versus their exchange marks and creates a synthetic
top-of-book only at read time.  It deliberately has no collector dependency so
the read-only wheel can use the same contract as the writer-side module.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Iterable

import pandas as pd


DAY_MS = 24 * 60 * 60 * 1000
YEAR_MS = 365 * DAY_MS
EXECUTION_PROXY_VERSION = "trade_mark_v1"

# Keep these numeric values local to the light reader package.  The canonical
# collector enum has the same frozen V1 bit layout, but importing it here would
# pull writer-only dependencies into the consumer wheel.
_IS_REGULAR = 1 << 0
_IS_BLOCK = 1 << 1
_IS_COMBO = 1 << 2
_IS_LIQUIDATION = 1 << 3
_EXCLUDED_FLAGS = _IS_BLOCK | _IS_COMBO | _IS_LIQUIDATION

PROXY_COLUMNS = [
    "bid_price_btc",
    "bid_size_btc",
    "ask_price_btc",
    "ask_size_btc",
    "execution_source",
    "execution_quality",
    "proxy_bid_is_observed",
    "proxy_ask_is_observed",
    "proxy_fit_start_ms",
    "proxy_fit_end_ms",
    "proxy_buy_sample_count",
    "proxy_sell_sample_count",
]


class ExecutionProxyError(ValueError):
    """The bounded historical execution proxy cannot be safely fitted."""


@dataclass(frozen=True)
class ExecutionProxyConfig:
    """Frozen V1 calibration contract.

    ``max_relative_cost`` and ``max_absolute_cost_btc`` are both hard caps.
    The latter is especially important for tiny inverse-option premiums where
    a harmless absolute residual can otherwise become an implausible ratio.
    """

    quantile: float = 0.75
    min_bucket_samples: int = 100
    lookback_days: int = 90
    max_relative_cost: float = 0.95
    max_absolute_cost_btc: float = 0.05
    capacity_fraction: float = 0.25

    def __post_init__(self) -> None:
        if self.quantile not in {0.50, 0.60, 0.75, 0.90, 0.95}:
            raise ExecutionProxyError("execution proxy quantile must be one of 0.50, 0.60, 0.75, 0.90, 0.95")
        if int(self.min_bucket_samples) < 1:
            raise ExecutionProxyError("min_bucket_samples must be >= 1")
        if int(self.lookback_days) < 1:
            raise ExecutionProxyError("lookback_days must be >= 1")
        if not 0.0 <= float(self.max_relative_cost) < 1.0:
            raise ExecutionProxyError("max_relative_cost must be in [0, 1)")
        if float(self.max_absolute_cost_btc) <= 0.0:
            raise ExecutionProxyError("max_absolute_cost_btc must be > 0")
        if not 0.0 < float(self.capacity_fraction) <= 1.0:
            raise ExecutionProxyError("capacity_fraction must be in (0, 1]")


@dataclass(frozen=True)
class ProxyStatistic:
    sample_count: int
    cost_quantile: float
    median_cost: float
    p25_trade_amount: float
    fit_start_ms: int
    fit_end_ms: int
    level: str


@dataclass(frozen=True)
class ExecutionProxyFit:
    """A daily, strictly-past fit and its deterministic quote application."""

    config: ExecutionProxyConfig
    as_of_ms: int
    exact: dict[tuple[str, ...], ProxyStatistic]
    wider_delta: dict[tuple[str, ...], ProxyStatistic]
    dte_side: dict[tuple[str, ...], ProxyStatistic]
    global_side: dict[tuple[str, ...], ProxyStatistic]

    @property
    def fit_start_ms(self) -> int:
        return int(self.as_of_ms) - int(self.config.lookback_days) * DAY_MS

    @property
    def fit_end_ms(self) -> int:
        # Strictly less than a simulated order timestamp: no same-day or
        # future trade can enter a daily calibration table.
        return int(self.as_of_ms) - 1

    def quote(self, row: dict[str, Any] | pd.Series) -> dict[str, Any]:
        """Return synthetic bid/ask fields for one candidate/overlay row.

        A missing fit stays visibly unavailable rather than falling back to a
        raw trade price, a future observation, or a made-up fixed spread.
        """

        mark = _finite_positive(_value(row, "mark_price_btc"))
        if mark is None:
            return self._unavailable("unavailable_missing_mark")

        common = _row_bucket_values(row)
        buy = self._lookup("buy", common)
        sell = self._lookup("sell", common)
        if buy is None or sell is None:
            return self._unavailable("unavailable_no_past_samples", buy=buy, sell=sell)

        buy_cost = self._bounded_cost(float(buy.cost_quantile), mark)
        sell_cost = self._bounded_cost(float(sell.cost_quantile), mark)
        bid = mark * max(0.0, 1.0 - sell_cost)
        ask = mark * (1.0 + buy_cost)
        if bid <= 0.0 or ask <= 0.0 or bid > ask:
            return self._unavailable("unavailable_invalid_proxy", buy=buy, sell=sell)

        volume = _nonnegative(_value(row, "volume_5m")) or 0.0
        capacity = max(0.0, volume * float(self.config.capacity_fraction))
        size = min(float(buy.p25_trade_amount), float(sell.p25_trade_amount), capacity)
        quality = "exact" if buy.level == "exact" and sell.level == "exact" else "fallback"
        return {
            "bid_price_btc": float(bid),
            "bid_size_btc": float(size),
            "ask_price_btc": float(ask),
            "ask_size_btc": float(size),
            "execution_source": f"proxy_{EXECUTION_PROXY_VERSION}",
            "execution_quality": quality,
            "proxy_bid_is_observed": False,
            "proxy_ask_is_observed": False,
            "proxy_fit_start_ms": int(self.fit_start_ms),
            "proxy_fit_end_ms": int(self.fit_end_ms),
            "proxy_buy_sample_count": int(buy.sample_count),
            "proxy_sell_sample_count": int(sell.sample_count),
        }

    def _bounded_cost(self, value: float, mark_price_btc: float) -> float:
        absolute_ratio_cap = float(self.config.max_absolute_cost_btc) / float(mark_price_btc)
        return max(0.0, min(float(value), float(self.config.max_relative_cost), absolute_ratio_cap))

    def _lookup(self, side: str, values: dict[str, str]) -> ProxyStatistic | None:
        candidates: Iterable[tuple[str, dict[tuple[str, ...], ProxyStatistic], tuple[str, ...]]] = (
            (
                "exact",
                self.exact,
                (side, values["dte"], values["delta"], values["premium"], values["activity"], values["amount"]),
            ),
            (
                "wider_delta",
                self.wider_delta,
                (side, values["dte"], values["premium"], values["activity"], values["amount"]),
            ),
            ("dte_side", self.dte_side, (side, values["dte"])),
            ("global_side", self.global_side, (side,)),
        )
        for _level, table, key in candidates:
            statistic = table.get(key)
            if statistic is not None and statistic.sample_count >= int(self.config.min_bucket_samples):
                return statistic
        return None

    def _unavailable(
        self,
        source: str,
        *,
        buy: ProxyStatistic | None = None,
        sell: ProxyStatistic | None = None,
    ) -> dict[str, Any]:
        return {
            "bid_price_btc": float("nan"),
            "bid_size_btc": 0.0,
            "ask_price_btc": float("nan"),
            "ask_size_btc": 0.0,
            "execution_source": source,
            "execution_quality": "unavailable",
            "proxy_bid_is_observed": False,
            "proxy_ask_is_observed": False,
            "proxy_fit_start_ms": int(self.fit_start_ms),
            "proxy_fit_end_ms": int(self.fit_end_ms),
            "proxy_buy_sample_count": int(buy.sample_count) if buy is not None else 0,
            "proxy_sell_sample_count": int(sell.sample_count) if sell is not None else 0,
        }


class DeribitExecutionProxy:
    """Fit frozen V1 residual buckets from a projected canonical-trade frame."""

    REQUIRED_COLUMNS = {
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
    }

    def __init__(self, config: ExecutionProxyConfig | None = None):
        self.config = config or ExecutionProxyConfig()

    def fit(self, trades: pd.DataFrame, *, as_of_ms: int) -> ExecutionProxyFit:
        """Fit only ``[as_of-lookback, as_of)`` observations.

        The input is expected to be projected by DuckDB and date-pruned by the
        caller.  This method double-checks the temporal bound, making a future
        row harmless even if a caller accidentally supplied one.
        """

        missing = sorted(self.REQUIRED_COLUMNS.difference(trades.columns))
        if missing:
            raise ExecutionProxyError(f"execution proxy trades missing required columns: {missing!r}")
        cutoff = int(as_of_ms)
        start = cutoff - int(self.config.lookback_days) * DAY_MS
        frame = trades.copy()
        numeric = (
            "timestamp_ms",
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
        )
        for column in numeric:
            frame[column] = pd.to_numeric(frame[column], errors="coerce")
        regular = ((frame["flags"].fillna(0).astype("int64") & _IS_REGULAR) == _IS_REGULAR) & (
            (frame["flags"].fillna(0).astype("int64") & _EXCLUDED_FLAGS) == 0
        )
        eligible = (
            (frame["timestamp_ms"] >= start)
            & (frame["timestamp_ms"] < cutoff)
            & regular
            & frame["direction"].isin((-1, 1))
            & (frame["price_btc"] >= 0.0)
            & (frame["mark_price_btc"] > 0.0)
            & (frame["amount_base"] > 0.0)
            & (frame["index_price_usd"] > 0.0)
            & (frame["iv_pct"] > 0.0)
            & (frame["strike_usd"] > 0.0)
            & (frame["expiry_timestamp_ms"] > frame["timestamp_ms"])
            & frame["option_type"].isin((-1, 1))
        )
        frame = frame.loc[eligible].copy()
        if frame.empty:
            return ExecutionProxyFit(self.config, cutoff, {}, {}, {}, {})

        price = frame["price_btc"].astype(float)
        mark = frame["mark_price_btc"].astype(float)
        frame["_side"] = frame["direction"].map({1: "buy", -1: "sell"})
        raw_cost = pd.Series(0.0, index=frame.index, dtype="float64")
        buy_mask = frame["_side"] == "buy"
        raw_cost.loc[buy_mask] = ((price.loc[buy_mask] - mark.loc[buy_mask]) / mark.loc[buy_mask]).clip(lower=0.0)
        raw_cost.loc[~buy_mask] = ((mark.loc[~buy_mask] - price.loc[~buy_mask]) / mark.loc[~buy_mask]).clip(lower=0.0)
        frame["_relative_cost"] = raw_cost
        frame["_dte"] = [
            _dte_bucket((int(expiry) - int(timestamp)) / DAY_MS)
            for expiry, timestamp in zip(frame["expiry_timestamp_ms"], frame["timestamp_ms"], strict=True)
        ]
        frame["_delta"] = [
            _delta_bucket(
                _model_abs_delta(
                    index_price=float(index),
                    strike=float(strike),
                    expiry_ms=int(expiry),
                    timestamp_ms=int(timestamp),
                    iv_pct=float(iv),
                    option_type=int(option_type),
                )
            )
            for index, strike, expiry, timestamp, iv, option_type in zip(
                frame["index_price_usd"],
                frame["strike_usd"],
                frame["expiry_timestamp_ms"],
                frame["timestamp_ms"],
                frame["iv_pct"],
                frame["option_type"],
                strict=True,
            )
        ]
        frame["_premium"] = [_premium_bucket(value) for value in frame["mark_price_btc"]]
        frame["_amount"] = [_amount_bucket(value) for value in frame["amount_base"]]
        frame = frame.sort_values(["instrument_id", "timestamp_ms"], kind="stable").reset_index(drop=True)
        # This monotonically increasing count has no future rows for an
        # observation.  It is a deliberately coarse activity signal; exact
        # matching may fall back to the documented DTE/side hierarchy.
        frame["_activity"] = [_activity_bucket(int(value)) for value in frame.groupby("instrument_id", sort=False).cumcount()]

        exact = _aggregate(frame, ("_side", "_dte", "_delta", "_premium", "_activity", "_amount"), self.config, cutoff, "exact")
        wider_delta = _aggregate(frame, ("_side", "_dte", "_premium", "_activity", "_amount"), self.config, cutoff, "wider_delta")
        dte_side = _aggregate(frame, ("_side", "_dte"), self.config, cutoff, "dte_side")
        global_side = _aggregate(frame, ("_side",), self.config, cutoff, "global_side")
        return ExecutionProxyFit(self.config, cutoff, exact, wider_delta, dte_side, global_side)


def _aggregate(
    frame: pd.DataFrame,
    columns: tuple[str, ...],
    config: ExecutionProxyConfig,
    as_of_ms: int,
    level: str,
) -> dict[tuple[str, ...], ProxyStatistic]:
    values: dict[tuple[str, ...], ProxyStatistic] = {}
    for key, group in frame.groupby(list(columns), sort=True, dropna=False):
        tuple_key = (key,) if isinstance(key, str) else tuple(str(item) for item in key)
        values[tuple_key] = ProxyStatistic(
            sample_count=int(len(group)),
            cost_quantile=float(group["_relative_cost"].quantile(float(config.quantile))),
            median_cost=float(group["_relative_cost"].median()),
            p25_trade_amount=float(group["amount_base"].quantile(0.25)),
            fit_start_ms=int(as_of_ms) - int(config.lookback_days) * DAY_MS,
            fit_end_ms=int(as_of_ms) - 1,
            level=level,
        )
    return values


def _row_bucket_values(row: dict[str, Any] | pd.Series) -> dict[str, str]:
    timestamp = int(_value(row, "timestamp_ms") or 0)
    expiry = int(_value(row, "expiry_timestamp_ms") or 0)
    dte_days = _value(row, "dte_days")
    if dte_days is None:
        dte_days = (expiry - timestamp) / DAY_MS
    delta = _value(row, "model_delta")
    premium = _value(row, "mark_price_btc")
    return {
        "dte": _dte_bucket(float(dte_days)),
        "delta": _delta_bucket(abs(float(delta)) if _finite(delta) else None),
        "premium": _premium_bucket(premium),
        "activity": _activity_bucket(int(_nonnegative(_value(row, "trade_count_5m")) or 0)),
        "amount": _amount_bucket(_nonnegative(_value(row, "volume_5m")) or 0.0),
    }


def _dte_bucket(value: float) -> str:
    if value <= 7.0:
        return "0_7d"
    if value <= 30.0:
        return "8_30d"
    if value <= 90.0:
        return "31_90d"
    if value <= 120.0:
        return "91_120d"
    return "121d_plus"


def _delta_bucket(value: float | None) -> str:
    if value is None or not math.isfinite(float(value)):
        return "unknown"
    if value < 0.25:
        return "0_25"
    if value < 0.50:
        return "25_50"
    if value < 0.75:
        return "50_75"
    return "75_100"


def _premium_bucket(value: Any) -> str:
    premium = _nonnegative(value)
    if premium is None or premium <= 0.0:
        return "unknown"
    if premium < 0.0001:
        return "lt_1e-4"
    if premium < 0.001:
        return "1e-4_1e-3"
    if premium < 0.01:
        return "1e-3_1e-2"
    return "gte_1e-2"


def _amount_bucket(value: Any) -> str:
    amount = _nonnegative(value)
    if amount is None or amount <= 0.0:
        return "unknown"
    if amount < 0.1:
        return "lt_0.1"
    if amount < 1.0:
        return "0.1_1"
    if amount < 10.0:
        return "1_10"
    return "gte_10"


def _activity_bucket(value: int) -> str:
    if value <= 1:
        return "0_1"
    if value <= 4:
        return "2_4"
    return "5_plus"


def _model_abs_delta(
    *,
    index_price: float,
    strike: float,
    expiry_ms: int,
    timestamp_ms: int,
    iv_pct: float,
    option_type: int,
) -> float | None:
    """The frozen signed Black selection delta used by the V1 snapshot tape."""

    if not all(math.isfinite(value) and value > 0.0 for value in (index_price, strike, iv_pct)):
        return None
    if option_type not in {-1, 1} or expiry_ms <= timestamp_ms:
        return None
    years = (expiry_ms - timestamp_ms) / YEAR_MS
    volatility = iv_pct / 100.0
    denominator = volatility * math.sqrt(years)
    if denominator <= 0.0 or not math.isfinite(denominator):
        return None
    d1 = (math.log(index_price / strike) + 0.5 * volatility * volatility * years) / denominator
    delta = _normal_cdf(d1) if option_type == 1 else _normal_cdf(d1) - 1.0
    return abs(delta) if math.isfinite(delta) else None


def _normal_cdf(value: float) -> float:
    return 0.5 * (1.0 + math.erf(value / math.sqrt(2.0)))


def _value(row: dict[str, Any] | pd.Series, key: str) -> Any:
    value = row.get(key) if isinstance(row, dict) else row.get(key)
    if value is None or pd.isna(value):
        return None
    return value


def _finite(value: Any) -> bool:
    try:
        return math.isfinite(float(value))
    except (TypeError, ValueError):
        return False


def _finite_positive(value: Any) -> float | None:
    return float(value) if _finite(value) and float(value) > 0.0 else None


def _nonnegative(value: Any) -> float | None:
    return float(value) if _finite(value) and float(value) >= 0.0 else None


__all__ = [
    "DAY_MS",
    "EXECUTION_PROXY_VERSION",
    "ExecutionProxyConfig",
    "ExecutionProxyError",
    "ExecutionProxyFit",
    "DeribitExecutionProxy",
    "PROXY_COLUMNS",
    "ProxyStatistic",
]
