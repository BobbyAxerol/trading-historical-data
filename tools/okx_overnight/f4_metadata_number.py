"""Canonical native timing/cost numbers ONLY, not market-price coercion.

The exact JSON reader intentionally produces Decimal. Native accounting
producers use json.dumps(int/float). Recover that same canonical native value
only if its shortest decimal representation is identical, not rounded. Caller
still supplies its original unit/cap, identity, kernel and terminal gates.
No IO, authority or ledger mutation, and compatible with system Python3.10.
"""
from decimal import Decimal
import math


def native_number(value,*,reason):
    if type(value) is Decimal:
        if not value.is_finite():raise ValueError(reason)
        number=float(value)
        if not math.isfinite(number) or Decimal(str(number))!=value:
            raise ValueError(reason)
        return number
    if type(value) not in (int,float):raise ValueError(reason)
    try:finite=math.isfinite(value)
    except (OverflowError,ValueError):finite=False
    if not finite:raise ValueError(reason)
    return value
