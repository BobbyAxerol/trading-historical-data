"""Deterministic, offline pricing primitives for Deribit BTC inverse options.

Phase 7 never invents an absolute market price.  The exchange mark carried by
the latest valid regular trade is the anchor; this module only computes the
relative movement between that anchor and a later observed BTC index.  The
forward is deliberately the index proxy (``F = X``), because V1 does not have
a historical dated-futures curve.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Protocol


YEAR_SECONDS = 365.0 * 24.0 * 60.0 * 60.0
PRICING_VERSION = "anchored_iv_v1"


@dataclass(frozen=True)
class PricingResult:
    """A model-only BTC premium and signed delta.

    ``premium_btc`` is suitable only for a ratio against the same model at an
    observed anchor.  It is not an exchange mark and must never be presented
    as one without the snapshot provenance flag.
    """

    premium_btc: float | None
    model_delta: float | None
    reason: str | None = None

    @property
    def available(self) -> bool:
        return self.premium_btc is not None and self.model_delta is not None


@dataclass(frozen=True)
class RepricedMark:
    """Result of anchored relative repricing."""

    mark_price_btc: float | None
    model_delta: float | None
    source: str
    reason: str | None = None


class OptionPricingAdapter(Protocol):
    """Minimal contract used by the snapshot builder and later loaders."""

    version: str

    def price_and_greeks(
        self,
        *,
        index_price: float,
        strike: float,
        ttm_years: float,
        iv_pct: float,
        option_type: int,
    ) -> PricingResult: ...


class AnchoredIvPricingAdapter:
    """Black-style inverse-option model with ``F = X`` for V1.

    Deribit's inverse-option documentation expresses the premium in the base
    currency.  We have no historical forward curve in V1, so the frozen data
    contract explicitly uses the observed option-trade BTC index as its
    forward proxy.  The stored delta is a signed Black-model selection delta
    (call ``N(d1)``, put ``N(d1)-1``), not a historical exchange Greek.
    """

    version = PRICING_VERSION

    def price_and_greeks(
        self,
        *,
        index_price: float,
        strike: float,
        ttm_years: float,
        iv_pct: float,
        option_type: int,
    ) -> PricingResult:
        if not _finite_positive(index_price):
            return PricingResult(None, None, "invalid_index")
        if not _finite_positive(strike):
            return PricingResult(None, None, "invalid_strike")
        if not _finite_positive(ttm_years):
            return PricingResult(None, None, "expired_or_invalid_ttm")
        if not _finite_positive(iv_pct):
            return PricingResult(None, None, "missing_or_invalid_iv")
        if int(option_type) not in {-1, 1}:
            return PricingResult(None, None, "invalid_option_type")

        volatility = float(iv_pct) / 100.0
        sqrt_t = math.sqrt(float(ttm_years))
        denominator = volatility * sqrt_t
        if not _finite_positive(denominator):
            return PricingResult(None, None, "invalid_volatility_term")

        # V1's forward proxy is F=X, so the risk-free carry term is zero.
        d1 = (math.log(float(index_price) / float(strike)) + 0.5 * volatility * volatility * float(ttm_years)) / denominator
        d2 = d1 - denominator
        nd1 = _normal_cdf(d1)
        nd2 = _normal_cdf(d2)
        ratio = float(strike) / float(index_price)

        if int(option_type) == 1:
            premium = nd1 - ratio * nd2
            delta = nd1
        else:
            premium = ratio * _normal_cdf(-d2) - _normal_cdf(-d1)
            delta = nd1 - 1.0

        if not math.isfinite(premium) or not math.isfinite(delta) or premium < 0.0:
            return PricingResult(None, None, "non_finite_model_result")
        return PricingResult(float(premium), float(delta))


def anchored_relative_reprice(
    adapter: OptionPricingAdapter,
    *,
    anchor_mark_price_btc: float,
    anchor_index_price: float,
    current_index_price: float,
    strike: float,
    anchor_ttm_years: float,
    current_ttm_years: float,
    iv_pct: float,
    option_type: int,
    observed_at_anchor: bool = False,
) -> RepricedMark:
    """Keep an exchange mark at the anchor and reprice only its movement.

    If the snapshot is exactly the observed anchor, returning that exchange
    mark verbatim is both more truthful and protects the anchor-equality
    invariant from floating-point drift.  No default IV or fallback model
    price exists in this function.
    """

    if not _finite_positive(anchor_mark_price_btc):
        return RepricedMark(None, None, "unavailable", "invalid_anchor_mark")
    if observed_at_anchor:
        current = adapter.price_and_greeks(
            index_price=current_index_price,
            strike=strike,
            ttm_years=current_ttm_years,
            iv_pct=iv_pct,
            option_type=option_type,
        )
        if current.model_delta is None:
            return RepricedMark(None, None, "unavailable", current.reason)
        return RepricedMark(float(anchor_mark_price_btc), current.model_delta, "exchange_mark_at_trade")

    anchor = adapter.price_and_greeks(
        index_price=anchor_index_price,
        strike=strike,
        ttm_years=anchor_ttm_years,
        iv_pct=iv_pct,
        option_type=option_type,
    )
    current = adapter.price_and_greeks(
        index_price=current_index_price,
        strike=strike,
        ttm_years=current_ttm_years,
        iv_pct=iv_pct,
        option_type=option_type,
    )
    if not anchor.available:
        return RepricedMark(None, None, "unavailable", anchor.reason)
    if not current.available:
        return RepricedMark(None, None, "unavailable", current.reason)
    if anchor.premium_btc is None or anchor.premium_btc <= 0.0:
        return RepricedMark(None, None, "unavailable", "zero_or_invalid_anchor_model_premium")

    value = float(anchor_mark_price_btc) * float(current.premium_btc) / float(anchor.premium_btc)
    if not math.isfinite(value) or value < 0.0:
        return RepricedMark(None, None, "unavailable", "non_finite_repriced_mark")
    return RepricedMark(float(value), current.model_delta, "anchored_iv_reconstruction")


def _normal_cdf(value: float) -> float:
    return 0.5 * (1.0 + math.erf(value / math.sqrt(2.0)))


def _finite_positive(value: float | int | None) -> bool:
    return value is not None and math.isfinite(float(value)) and float(value) > 0.0


__all__ = [
    "AnchoredIvPricingAdapter",
    "OptionPricingAdapter",
    "PRICING_VERSION",
    "PricingResult",
    "RepricedMark",
    "YEAR_SECONDS",
    "anchored_relative_reprice",
]
