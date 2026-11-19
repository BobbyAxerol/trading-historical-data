"""Pure F4-R full remaining/day/mode screen; no IO or admission.

The existing REST and venue coordinator currently run the same full-six
pipeline. Therefore an original full-cycle bound cannot be silently truncated
to900seconds just because that is a service profile limit.
"""
from tools.okx_overnight import f4r_authority as r, n04_budget as daily, n2_services
from tools.okx_overnight.f_finish_budget import costs, require

GIB=1024**3
FINAL=costs(cpu_millis=240000,read_bytes=2*GIB,output_bytes=GIB//2)


def screen(priced,*,now_ms):
    require(type(priced) is dict and set(priced)==set(costs())|{'wall_millis','temp_peak_bytes'}
        and all(type(v) is int and v>=0 for v in priced.values())
        and type(now_ms) is int and r.FIRST*1000<=now_ms<r.DEADLINE*1000,
        'F4R_EXACT_FULL_PIPELINE_COST_AND_FIXED_CLOCK')
    one={key:(value+1)//2 for key,value in priced.items()}
    total={key:priced[key]+one[key]+r.PREP[key]+FINAL[key] for key in costs()}
    exceeded=['inclusive.'+key for key in total if total[key]>r.CAPS[key]]
    if priced['temp_peak_bytes']>4*GIB:exceeded.append('scratch.temp_peak_bytes')
    end=(now_ms//daily.DAY+1)*daily.DAY
    if now_ms+priced['wall_millis']+180000>min(end,r.DEADLINE*1000):
        exceeded.append('finite.same_utc_day_or_packet_end')
    modes={}
    for mode in n2_services.MODES:
        # Historical R/RM screen keeps its approved900s REST/venue profiles.
        # FINISH has a separate authenticated price/clock screen; changing
        # N2 source descriptors must not reinterpret closed predecessor fits.
        profile=dict(n2_services.worker_profile(mode),wall_seconds=3600 if mode=='eth-archive' else 900)
        # This is a conservative bound, not a measured per-mode completion.
        # Until a narrower native path is qualified, never omit its full work.
        wall=profile['wall_seconds']*1000
        failed=[]
        if one['wall_millis']>wall:failed.append('worker_wall_millis')
        if one['cpu_millis']>wall*profile['cpu_count']:failed.append('profile_cpu_time_capacity')
        modes[mode]=dict(status='FIT_BOUND_NOT_COMMISSIONING' if not failed else 'STOP_MODE_BOUND_EXCEEDS_PROFILE',
            priced_full_cycle=one,worker_profile=profile,exceeded_fields=failed,
            original_worker_wall_preserved=True)
        exceeded.extend('mode.'+mode+'.'+field for field in failed)
    return dict(schema='HMD_F4R_FULL_REMAINING_AND_MODE_FIT_V1',
        status='FIT_NOT_ADMISSION' if not exceeded else 'STOP_REMAINING_OR_MODE_NOT_FIT',
        inclusive_new_price=total,inclusive_caps=dict(r.CAPS),
        prep_upper_bound=dict(r.PREP),finalization_upper_bound=dict(FINAL),
        two_finite_cycles=priced,installed_observation=one,modes=modes,
        exceeded_fields=exceeded,original_day_caps=dict(daily.CAPS),
        new_market_reservation_allowed=False,updater_commissioned=False)


def require_fit(report):
    require(type(report) is dict and report.get('status')=='FIT_NOT_ADMISSION'
        and report.get('exceeded_fields')==[], 'F4R_COMPLETE_INCLUSIVE_MODE_AND_DAY_FIT_REQUIRED')
