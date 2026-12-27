"""Pure whole-transaction UTC packing forecast, never authority or admission.

PREP is charged to the original finite ledger/build envelope, not fabricated
as an N04 market-work reservation. Actual N04 transactions keep their entire
six-dimensional bounds within ONE UTC day. No future settlement savings,
cross-midnight pending work, provider calls or ledger writes are assumed.
"""
from itertools import permutations
from copy import deepcopy

from tools.okx_overnight.n04_budget import CAPS,DAY

MODES=('venue','eth-rest','eth-archive')
FINITE_MODES=('canary','scheduled')


def checked(value):
    if type(value) is not dict or set(value)!=set(CAPS) or any(
            type(v) is not int or v<0 for v in value.values()):
        raise ValueError('F4_FORECAST_EXACT_SIX_DIMENSION_NONNEGATIVE_INTEGERS')
    return value


def finite_transactions(finite,transactions=None):
    """Named phase bounds, or unchanged legacy halves; never a price discount.

    Financial admission keeps BOTH cycles and the original 2x margin. Round
    an odd unit UP in both leases. This is arithmetic, not native evidence.
    """
    checked(finite)
    if transactions is not None:
        if type(transactions) is not dict or transactions.get('schema')!='HMD_F4_NAMED_TRANSACTION_COSTS_V1' \
                or type(transactions.get('cycles')) is not dict \
                or set(transactions['cycles'])!=set(FINITE_MODES) \
                or {k:transactions.get('full_price',{}).get(k) for k in CAPS}!=finite:
            raise ValueError('F4_FORECAST_EXACT_PHASE_ATTRIBUTED_FINANCIAL_PRICE')
        bounds={mode:checked({k:transactions['cycles'][mode][k] for k in CAPS})
            for mode in FINITE_MODES}
        if any(bound[k]>CAPS[k] for bound in bounds.values() for k in CAPS):
            raise ValueError('F4_FORECAST_SINGLE_ATTRIBUTED_TRANSACTION_EXCEEDS_DAY')
        return {mode:dict(bound) for mode,bound in bounds.items()}
    from tools.okx_overnight.f4_m4_day import cycle_price
    bound=cycle_price(finite)
    return {mode:dict(bound) for mode in FINITE_MODES}


def finite_plan(*,finite,now_ms,deadline_ms,current_day_charged,
                first_mode='canary',dated_caps=None,transactions=None):
    """Forecast complete transactions, retaining today's actual charges.

    Future dates are NOT reservations or new quota grants. Before each Work,
    admission must recheck actual headroom. No lease crosses UTC midnight.
    """
    checked(finite);checked(current_day_charged)
    if first_mode not in FINITE_MODES or any(type(v) is not int or v<0
            for v in (now_ms,deadline_ms)) or not now_ms<deadline_ms<=now_ms+7*DAY:
        raise ValueError('F4_FINITE_PLAN_EXACT_MODE_AND_FIXED_CLOCK')
    dated_caps={} if dated_caps is None else dated_caps
    if type(dated_caps) is not dict or any(not (type(day) is int and day>=0
            or type(day) is str and day.isdecimal() and str(int(day))==day)
            for day in dated_caps):
        raise ValueError('F4_FINITE_PLAN_EXACT_DATED_CAPS')
    normalized={int(day):cap for day,cap in dated_caps.items()}
    if len(normalized)!=len(dated_caps) or any(day!=now_ms//DAY for day in normalized):
        raise ValueError('F4_FINITE_PLAN_NO_FUTURE_OR_DUPLICATE_DATED_GRANT')
    dated_caps=normalized
    for cap in dated_caps.values():checked(cap)
    ceiling=lambda day:dated_caps.get(day,CAPS)
    if any(current_day_charged[k]>ceiling(now_ms//DAY)[k] for k in CAPS):
        raise ValueError('F4_FINITE_PLAN_CURRENT_DAY_OVERRUN')
    bounds=finite_transactions(finite,transactions)
    days={now_ms//DAY:dict(current_day_charged)};steps=[];clock=now_ms
    order=FINITE_MODES[FINITE_MODES.index(first_mode):]
    for index,mode in enumerate(order):
        if mode=='scheduled' and steps:clock+=600000
        bound=bounds[mode]
        while clock<deadline_ms:
            day=clock//DAY;end=clock+bound['wall_millis']
            used=days.get(day,{k:0 for k in CAPS})
            if end+180000>deadline_ms:break
            if end+180000>(day+1)*DAY or any(
                    used[k]+bound[k]>ceiling(day)[k] for k in CAPS):
                clock=(day+1)*DAY;continue
            days[day]={k:used[k]+bound[k] for k in CAPS}
            steps.append(dict(name=mode,day=day,start_ms=clock,end_ms=end,bound=dict(bound)))
            clock=end;break
        if len(steps)!=index+1:break
    return dict(schema='HMD_F4_FINITE_UTC_PLAN_V1',
        status='FORECAST_PACKABLE_NOT_ADMISSION' if len(steps)==len(order)
            else 'FORECAST_NO_COMPLETE_PACKING',
        finite=dict(finite),now_ms=now_ms,deadline_ms=deadline_ms,
        current_day_charged=dict(current_day_charged),first_mode=first_mode,
        dated_caps={str(day):dict(cap) for day,cap in dated_caps.items()},
        transactions=deepcopy(transactions),
        transaction_bounds=bounds,steps=steps,days={str(day):cap for day,cap in days.items()},
        may_start_work=False,old_costs_reset=False)


def next_calendar(mode,clock):
    """Existing N2 UTC calendars; no new wakeup/retry schedule."""
    if mode=='eth-archive':
        proposed=(clock//DAY)*DAY+3*60*60*1000
        return proposed if proposed>=clock else proposed+DAY
    interval={'venue':30,'eth-rest':15}[mode]*60*1000
    return ((clock+interval-1)//interval)*interval


def pack(*,finite,modes,finalization,now_ms,prep_wall_millis,deadline_ms,
         current_day_charged,split_finite=False,caps=None,dated_caps=None,mode_order=None,
         finite_costs=None):
    """Try at most six orders of installed observations after finite release.

    Legacy callers keep the combined one-day envelope. Explicit split callers
    pack whole cycles separately; named phase costs replace opaque halves.
    Installed timer cadence is retained.
    Successful packing is only a forecast with the supplied snapshot; other
    runtime work can consume that headroom, so actual admission must recheck.
    """
    checked(finite);checked(finalization);checked(current_day_charged)
    ceiling=dict(CAPS) if caps is None else checked(caps)
    dated_caps={} if dated_caps is None else dated_caps
    if type(dated_caps) is not dict or any(type(day) is not int for day in dated_caps):
        raise ValueError('F4_FORECAST_EXACT_DATED_CAPS')
    for value in dated_caps.values():checked(value)
    def day_ceiling(day):return dated_caps.get(day,ceiling)
    if type(modes) is not dict or set(modes)!=set(MODES):
        raise ValueError('F4_FORECAST_EXACT_THREE_INSTALLED_MODES')
    for value in modes.values():checked(value)
    if any(type(v) is not int or v<0 for v in (now_ms,prep_wall_millis,deadline_ms)) \
            or not now_ms<deadline_ms<=now_ms+7*DAY:
        raise ValueError('F4_FORECAST_BOUNDED_FIXED_CLOCK')
    if any(current_day_charged[k]>day_ceiling(now_ms//DAY)[k] for k in CAPS):
        raise ValueError('F4_FORECAST_CURRENT_DAY_ALREADY_OVERRUN')
    sequences=[]
    if type(split_finite) is not bool:raise ValueError('F4_FORECAST_EXPLICIT_SPLIT_ONLY')
    if finite_costs is not None and not split_finite:
        raise ValueError('F4_FORECAST_PHASE_CONTRACT_REQUIRES_SEPARATE_TRANSACTIONS')
    tasks=dict(modes,finite=finite,finalization=finalization)
    finite_order=('finite',)
    if split_finite:
        tasks.update(finite_transactions(finite,finite_costs))
        finite_order=FINITE_MODES
    if mode_order is not None and mode_order!=MODES:
        raise ValueError('F4_FORECAST_EXACT_ACTUAL_COMMISSIONING_ORDER')
    for order in (permutations(MODES) if mode_order is None else (mode_order,)):
        clock=now_ms+prep_wall_millis;days={now_ms//DAY:dict(current_day_charged)}
        steps=[];failed=False
        for name in (*finite_order,*order,'finalization'):
            if name=='scheduled':clock+=600000
            cost=tasks[name]
            while clock<deadline_ms:
                start=next_calendar(name,clock) if name in MODES else clock
                day=start//DAY;end=start+cost['wall_millis']
                used=days.get(day,{k:0 for k in CAPS})
                guard=180000 if split_finite and name in FINITE_MODES else 0
                if end+guard>deadline_ms:failed=True;break
                if end+guard>(day+1)*DAY or any(used[k]+cost[k]>day_ceiling(day)[k] for k in CAPS):
                    clock=(day+1)*DAY
                    continue
                days[day]={k:used[k]+cost[k] for k in CAPS}
                steps.append(dict(name=name,day=day,start_ms=start,end_ms=end,bound=cost))
                clock=end
                break
            else:failed=True
            if failed:break
        if not failed and len(steps)==len(finite_order)+4:
            sequences.append(dict(steps=steps,days=days,finish_ms=clock))
    best=min(sequences,key=lambda v:v['finish_ms']) if sequences else None
    return dict(status='FORECAST_PACKABLE_NOT_ADMISSION' if best else 'FORECAST_NO_COMPLETE_PACKING',
        evaluated_at_ms=now_ms,fixed_end_ms=deadline_ms,prep_wall_millis=prep_wall_millis,
        plan=best,source_qualified=False,actual_timer_observations=False,
        may_start_work=False,other_runtime_costs_must_be_rechecked=True)
