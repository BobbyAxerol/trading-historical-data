"""Current registry observations and causal policy fixtures; no backdating."""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from decimal import Decimal, localcontext

from .catalog import QualificationError, epoch_ms, exact_decimal

FIXED = {("SPOT", "ETH-USDT"), ("SPOT", "BETH-ETH"),
         ("SWAP", "ETH-USDT-SWAP"), ("SWAP", "ETH-USD-SWAP")}


def normalize_instrument(row: dict, *, observed_at_ms: int, entity: str = "OKX_GLOBAL_PUBLIC") -> dict:
    if not isinstance(row, dict) or not all(isinstance(row.get(k), str) and row[k] for k in ("instId", "instType")):
        raise QualificationError("missing registry identity")
    kind, ident = row["instType"], row["instId"]
    if kind in {"SPOT", "SWAP"}:
        if (kind, ident) not in FIXED:
            raise QualificationError("outside approved fixed universe")
        if kind == "SPOT":
            base, quote = ("ETH", "USDT") if ident == "ETH-USDT" else ("BETH", "ETH")
            if row.get("baseCcy") != base or row.get("quoteCcy") != quote:
                raise QualificationError("spot base/quote mismatch")
        if kind == "SWAP":
            family, settlement = ("ETH-USDT", "USDT") if ident == "ETH-USDT-SWAP" else ("ETH-USD", "ETH")
            if row.get("instFamily") != family or row.get("settleCcy") != settlement:
                raise QualificationError("swap family/settlement mismatch")
    elif kind in {"FUTURES", "OPTION"}:
        if row.get("instFamily") != "ETH-USD" or row.get("settleCcy") != "ETH":
            raise QualificationError("outside approved coin family")
        if not row.get("expTime"):
            raise QualificationError("dated derivative without expiry")
    else:
        raise QualificationError("unsupported registry product")
    for field in ("ctVal", "ctMult", "tickSz", "lotSz", "minSz"):
        if row.get(field) not in (None, ""):
            exact_decimal(row[field], positive=True)
    if kind == "OPTION":
        if row.get("optType") not in {"C", "P"}:
            raise QualificationError("option right not C/P")
        exact_decimal(row.get("stk"), positive=True)
    for field in ("listTime", "expTime"):
        if row.get(field) not in (None, ""):
            epoch_ms(row[field])
    identity = ["OKX", entity, kind, ident]
    return {"instrument_key": hashlib.sha256(json.dumps(identity).encode()).hexdigest(),
            "identity": identity, "observed_at_ms": epoch_ms(observed_at_ms),
            "instrument_revision": hashlib.sha256(json.dumps(row, sort_keys=True, separators=(",", ":"), default=str).encode()).hexdigest(),
            "raw_metadata": dict(row), "quantity_unit": "BASE_COIN" if kind == "SPOT" else "CONTRACTS",
            "conversion_status": "UNQUALIFIED_NO_IMPLICIT_CT_MULT_OR_DEFAULT_ONE",
            "historical_universe_status": "CURRENT_OBSERVATION_NOT_EXPIRED_UNIVERSE_PROOF",
            "historical_known_time_status": "NOT_BACKDATED_FROM_CURRENT_SNAPSHOT"}


@dataclass(frozen=True)
class IndexObservation:
    instrument: str
    price: Decimal
    event_ms: int
    known_ms: int
    known_order: int | None = None
    role: str = "INDEX"
    entity: str = "OKX_GLOBAL_PUBLIC"


def causal_index(observations: list[IndexObservation], *, at_ms: int, max_age_ms: int,
                 at_order: int | None = None) -> IndexObservation:
    """Freshness/order are explicit fixture policy, not source-qualified defaults."""
    if max_age_ms <= 0:
        raise QualificationError("positive reference freshness policy required")
    eligible = []
    for ref in observations:
        if ref.instrument != "ETH-USD" or ref.role != "INDEX" or ref.entity != "OKX_GLOBAL_PUBLIC":
            continue
        exact_decimal(ref.price, positive=True)
        if ref.known_ms < ref.event_ms:
            raise QualificationError("reference known-time precedes event")
        if ref.event_ms > at_ms or ref.known_ms > at_ms or at_ms-ref.event_ms > max_age_ms:
            continue
        if ref.known_ms == at_ms and (at_order is None or ref.known_order is None or ref.known_order > at_order):
            continue
        eligible.append(ref)
    if not eligible:
        raise QualificationError("MISSING_STALE_FUTURE_OR_AMBIGUOUS_INDEX")
    latest = max(eligible, key=lambda x: (x.event_ms, x.known_ms, x.known_order or 0))
    peers = [x for x in eligible if (x.event_ms, x.known_ms, x.known_order) == (latest.event_ms, latest.known_ms, latest.known_order)]
    if len({x.price for x in peers}) > 1:
        raise QualificationError("conflicting index revision requires pinned policy")
    return latest


def in_strike_corridor(strike, index) -> bool:
    k, s = exact_decimal(strike, positive=True), exact_decimal(index, positive=True)
    with localcontext() as ctx:
        ctx.prec = max(len(s.as_tuple().digits), len(k.as_tuple().digits)) + 8
        return Decimal("0.80") * s <= k <= Decimal("1.20") * s


def require_held_coverage(*, inside_corridor: bool, accepted_extended_coverage: bool) -> None:
    if not inside_corridor and not accepted_extended_coverage:
        raise QualificationError("HELD_COVERAGE_NOT_ACCEPTED_NO_FORCED_CLOSE")
