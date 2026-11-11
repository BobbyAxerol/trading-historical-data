"""Offline causal option-window planning BEFORE numeric book normalization.

This additive helper is not installed in the frozen derivative30 worker. It
does no I/O, HTTP, publication or pruning. A caller must separately qualify
the reference source, instrument lifecycle, bootstrap and retained intervals.
"""
from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, localcontext
from itertools import islice


class SelectionUnavailable(ValueError):
    pass


def _millis(value):
    if type(value) is not int or value < 0:
        raise SelectionUnavailable('nonnegative integer milliseconds required')
    return value


def _price(value):
    if not isinstance(value, (str, int, Decimal)) or isinstance(value, bool):
        raise SelectionUnavailable('exact positive reference/strike decimal required')
    if len(str(value)) > 80:
        raise SelectionUnavailable('unbounded decimal')
    try:
        number = Decimal(value)
    except InvalidOperation as exc:
        raise SelectionUnavailable('invalid decimal') from exc
    if (not number.is_finite() or number <= 0
            or len(number.as_tuple().digits) > 76
            or not -76 <= number.as_tuple().exponent <= 76):
        raise SelectionUnavailable('invalid/unbounded positive decimal')
    return number


@dataclass(frozen=True)
class IndexReference:
    event_ms: int
    known_ms: int
    price: str
    venue: str = 'OKX'
    instrument: str = 'ETH-USD'
    role: str = 'INDEX'


@dataclass(frozen=True)
class SelectionWindow:
    start_ms: int
    end_ms: int


def confirmed_minute_close(candle, *, publication_lag_ms):
    """Explicit model: confirmed close known at bar-end + configured lag.

    OKX ts is bar-OPEN, never close availability. This is a last-confirmed-1m
    reference model, not tick index history or measured publication vintage.
    Caller must pin this assumption and retain the source response identity.
    """
    _millis(publication_lag_ms)
    if (not isinstance(candle, (tuple, list)) or len(candle) != 6
            or not all(isinstance(v, str) for v in candle)
            or candle[-1] != '1' or not candle[0].isascii() or not candle[0].isdigit()):
        raise SelectionUnavailable('exact confirmed OKX index candle required')
    opening = int(candle[0])
    if opening % 60000:
        raise SelectionUnavailable('minute-aligned bar-open required')
    o, h, low, close = map(_price, candle[1:5])
    if not low <= min(o, close) <= max(o, close) <= h:
        raise SelectionUnavailable('invalid index OHLC')
    return IndexReference(opening + 59999, opening + 60000 + publication_lag_ms, candle[4])


class OptionPrefilter:
    """Plan exact inclusive ±20% intervals; fail rather than skip missing refs.

    Metadata-only decision per reference change, not per level/message. Both
    option rights/all expiries use the same strike rule. No volume/DTE filter.
    Returned intervals are selection eligibility, NOT replay/bootstrap proof.
    """

    def __init__(self, references, *, max_reference_age_ms):
        if type(max_reference_age_ms) is not int or max_reference_age_ms <= 0:
            raise SelectionUnavailable('positive reference freshness bound required')
        self.max_age = max_reference_age_ms
        self.references = tuple(islice(references, 100001))
        if not 1 <= len(self.references) <= 100000:
            raise SelectionUnavailable('bounded nonempty reference timeline required')
        bands, known = [], []
        previous = None
        for ref in self.references:
            if (not isinstance(ref, IndexReference) or ref.venue != 'OKX'
                    or ref.instrument != 'ETH-USD' or ref.role != 'INDEX'):
                raise SelectionUnavailable('native OKX ETH-USD INDEX required')
            _millis(ref.event_ms); _millis(ref.known_ms)
            if ref.event_ms > ref.known_ms or ref.known_ms - ref.event_ms > self.max_age:
                raise SelectionUnavailable('future/already-stale reference')
            if previous and (ref.known_ms <= previous.known_ms or ref.event_ms <= previous.event_ms):
                raise SelectionUnavailable('reference duplicate/conflict/regression; pin one revision')
            with localcontext() as context:
                context.prec = 90
                price = _price(ref.price)
                bands.append((price * Decimal('0.80'), price * Decimal('1.20')))
            known.append(ref.known_ms)
            previous = ref
        self.bands, self.known = tuple(bands), tuple(known)

    def windows(self, strike, *, start_ms, end_ms, listed_ms, expiry_ms):
        """Half-open selected intervals, clipped to proven instrument lifetime.

        Validate reference coverage even when a contract appears outside all
        bands: missing reference is UNKNOWN, never permission to drop data.
        A new reference changes eligibility even without a book message.
        """
        for value in (start_ms, end_ms, listed_ms, expiry_ms):
            _millis(value)
        if start_ms >= end_ms or listed_ms >= expiry_ms:
            raise SelectionUnavailable('invalid request/lifecycle interval')
        strike = _price(strike)
        left, right = max(start_ms, listed_ms), min(end_ms, expiry_ms)
        if left >= right:
            return ()
        index = bisect_right(self.known, left) - 1
        if index < 0:
            raise SelectionUnavailable('missing past reference at interval start')
        result = []
        while left < right:
            ref = self.references[index]
            next_known = self.known[index + 1] if index + 1 < len(self.known) else right
            boundary = min(right, next_known)
            # Integer-ms inclusive freshness becomes an exclusive upper bound.
            if ref.event_ms + self.max_age + 1 < boundary:
                raise SelectionUnavailable('reference coverage gap/stale interval')
            lower, upper = self.bands[index]
            if lower <= strike <= upper:
                if result and result[-1].end_ms == left:
                    result[-1] = SelectionWindow(result[-1].start_ms, boundary)
                else:
                    result.append(SelectionWindow(left, boundary))
            left = boundary
            index += 1
        return tuple(result)
