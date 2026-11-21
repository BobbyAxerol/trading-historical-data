"""Full FINISH accounting and independent mode clocks; pure, not admission.

Inputs are priced maximum paths (already with the original 2x margin), NOT
observed durations or a division of the full-six finite pipeline. The caller
must authenticate exact native/measurement receipts and fresh ledgers.
"""
from tools.okx_overnight import f4finish_authority as f,n2_services as n,n04_budget as daily
from tools.okx_overnight.f_finish_budget import costs,require,digest

FIELDS=set(costs())|{'wall_millis','temp_peak_bytes'}


def checked(value):
    require(type(value) is dict and set(value)==FIELDS
        and all(type(v) is int and v>=0 for v in value.values()),'F4FINISH_EXACT_PRICED_PATH')
    return value


def screen(*,finite_cycles,modes,prep,finalization,now_ms,authority=f):
    f=authority
    checked(finite_cycles);checked(finalization)
    require(type(modes) is dict and set(modes)==set(n.MODES)
        and type(prep) is dict and prep==getattr(f,'PRICING_PREP',f.PREP)
        and f.FIRST*1000<=now_ms<f.DEADLINE*1000,'F4FINISH_FULL_MODE_PREP_CLOCK')
    exceeded=[];reports={}
    for mode,record in modes.items():
        require(type(record) is dict and set(record)=={'worker','transaction','evidence_sha256'},
            'F4FINISH_DISTINCT_WORKER_TRANSACTION_COST')
        worker=checked(record['worker']);transaction=checked(record['transaction'])
        digest(record['evidence_sha256']);p=n.worker_profile(mode)
        require(all(worker[k]<=transaction[k] for k in FIELDS),
            'F4FINISH_WORKER_INCLUDED_NOT_SUBTRACTED_FROM_HOST_LEDGER')
        failed=[]
        if worker['wall_millis']>p['wall_seconds']*1000:failed.append('worker.wall_millis')
        if worker['cpu_millis']>p['cpu_count']*p['wall_seconds']*1000:failed.append('worker.cpu_capacity')
        transaction_wall=(3600 if mode=='eth-archive' else f.PROFILES['transaction_wall_seconds'])
        if transaction['wall_millis']>transaction_wall*1000:
            failed.append('transaction.wall_millis')
        for k,cap in daily.CAPS.items():
            if transaction[k]>cap:failed.append('shared_day.'+k)
        reports[mode]=dict(record,status='FIT_BOUND_NOT_COMMISSIONING' if not failed else 'STOP_MODE_NOT_FIT',
            exceeded_fields=failed,worker_profile=p,transaction_wall_seconds=transaction_wall)
        exceeded.extend('mode.'+mode+'.'+key for key in failed)
    total={k:prep[k]+finite_cycles[k]+finalization[k]+sum(v['transaction'][k] for v in modes.values())
        for k in costs()}
    for k,cap in f.NEW.items():
        # Historical cards used NEW as a non-network allocation (their zero
        # network fields were not an approved zero-GET mandate). Preserve
        # those immutable contexts; FINAL explicitly bounds ALL five fields.
        network=k in ('requests','response_bytes')
        if (not network or getattr(f,'ENFORCE_NEW_NETWORK',False)) and total[k]>cap:
            exceeded.append('new_inclusive.'+k)
    retained=getattr(f,'RETAINED',costs(cpu_millis=3160000,
        read_bytes=21*1024**3+64*1024**2,output_bytes=776*1024**2))
    for k in costs():
        if total[k]+retained[k]>f.CAPS[k]:exceeded.append('R_RM_FINISH.'+k)
    wall=finite_cycles['wall_millis']+finalization['wall_millis']+sum(
        v['transaction']['wall_millis'] for v in modes.values())
    # This is the aggregate physical time screen only. Calendar/day packing
    # and fresh original headrooms remain independent mandatory gates.
    if now_ms+wall+180000>f.DEADLINE*1000:exceeded.append('fixed_end.wall_millis')
    peak=max([finite_cycles['temp_peak_bytes'],finalization['temp_peak_bytes']]+
        [v['transaction']['temp_peak_bytes'] for v in modes.values()])
    if peak>4*1024**3:exceeded.append('scratch.temp_peak_bytes')
    return dict(schema='HMD_F4FINISH_FULL_PIPELINE_SEPARATE_CLOCK_FIT_V1',
        status='FIT_NOT_ADMISSION' if not exceeded else 'STOP_FULL_PIPELINE_NOT_FIT',
        finite_cycles=finite_cycles,modes=reports,prep_debit=prep,finalization=finalization,
        inclusive_new_price=total,inclusive_new_caps=f.NEW,cumulative_old_debit=retained,
        aggregate_wall_millis=wall,temp_peak_bytes=peak,exceeded_fields=exceeded,
        unknown_or_unpriced_terms=[],shared_day_packing_still_required=True,
        evaluated_at_ms=now_ms,new_market_reservation_allowed=False,updater_commissioned=False)


def require_fit(report,*,authority=f):
    require(type(report) is dict,'F4FINISH_FULL_PIPELINE_FIT_REQUIRED')
    try:
        actual=screen(finite_cycles=report['finite_cycles'],modes={m:{k:v[k]
            for k in ('worker','transaction','evidence_sha256')} for m,v in report['modes'].items()},
            prep=report['prep_debit'],finalization=report['finalization'],now_ms=report['evaluated_at_ms'],
            authority=authority)
    except (KeyError,TypeError):
        require(False,'F4FINISH_INCOMPLETE_REPORT')
    require(report==actual and actual['status']=='FIT_NOT_ADMISSION',
        'F4FINISH_FULL_PIPELINE_FIT_REQUIRED')
