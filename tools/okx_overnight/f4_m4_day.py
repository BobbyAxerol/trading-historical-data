"""M4 split-cycle day checks, NOT a new budget or a carry-credit ledger."""
from collectors.okx.venue_bars import require
from tools.okx_overnight import n04_budget as daily


def cycle_price(full):
    require(all(type(full.get(k)) is int and 0<=full[k] for k in daily.CAPS),
        'F4_M4_EXACT_NONNEGATIVE_FULL_TWO_CYCLE_PRICE')
    # Financial admission STILL retains full and the original 2x margin.
    # Each separate real cycle consumes this independent upper day bound.
    result={k:(full[k]+1)//2 for k in daily.CAPS}
    require(all(result[k]<=daily.CAPS[k] for k in daily.CAPS),
        'F4_M4_SINGLE_TRANSACTION_CANNOT_EXCEED_DAY')
    return result


def fits(cost,remaining,*,now_ms,deadline_ms,delay_ms=0):
    require(type(delay_ms) is int and delay_ms>=0 and type(now_ms) is int,
        'F4_M4_ACTUAL_NONNEGATIVE_DAY_CLOCK')
    end=now_ms+delay_ms+cost['wall_millis']+180000
    return all(cost[k]<=remaining[k] for k in daily.CAPS) and \
        end<=min((now_ms//daily.DAY+1)*daily.DAY,deadline_ms)
