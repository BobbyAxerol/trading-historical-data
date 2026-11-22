"""Pure whole-transaction UTC packing forecast, never authority or admission.

PREP is charged to the original finite ledger/build envelope, not fabricated
as an N04 market-work reservation. Actual N04 transactions keep their entire
six-dimensional bounds within ONE UTC day. No future settlement savings,
cross-midnight pending work, provider calls or ledger writes are assumed.
"""
from itertools import permutations

from tools.okx_overnight.n04_budget import CAPS,DAY

MODES=('venue','eth-rest','eth-archive')


def checked(value):
    if type(value) is not dict or set(value)!=set(CAPS) or any(
            type(v) is not int or v<0 for v in value.values()):
        raise ValueError('F4_FORECAST_EXACT_SIX_DIMENSION_NONNEGATIVE_INTEGERS')
    return value


def next_calendar(mode,clock):
    """Existing N2 UTC calendars; no new wakeup/retry schedule."""
    if mode=='eth-archive':
        proposed=(clock//DAY)*DAY+3*60*60*1000
        return proposed if proposed>=clock else proposed+DAY
    interval={'venue':30,'eth-rest':15}[mode]*60*1000
    return ((clock+interval-1)//interval)*interval


def pack(*,finite,modes,finalization,now_ms,prep_wall_millis,deadline_ms,
         current_day_charged,split_finite=False,caps=None,dated_caps=None,mode_order=None):
    """Try at most six orders of installed observations after finite release.

    Both finite cycles are conservatively kept together in one day, matching
    the current original admission model. Installed timer cadence is retained.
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
    tasks=dict(modes,finite=finite,finalization=finalization)
    finite_order=('finite',)
    if split_finite:
        from tools.okx_overnight.f4_m4_day import cycle_price
        half=cycle_price(finite)
        tasks.update(canary=half,scheduled=half)
        finite_order=('canary','scheduled')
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
                if end>deadline_ms:failed=True;break
                if end>(day+1)*DAY or any(used[k]+cost[k]>day_ceiling(day)[k] for k in CAPS):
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
