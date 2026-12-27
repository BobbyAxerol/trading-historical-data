"""Read-only whole forecast and fresh original headrooms; never a start grant."""
import json
import os
import subprocess
import sys

from tools.okx_overnight import f4complete_authority as a,f4finish_preflight as floor
from tools.okx_overnight import f4finish_fit as fit,f4_calendar_forecast as calendar
from tools.okx_overnight import f_finish_budget as finite,n04_budget as daily,f4r_context


def calendar_fit(prices,*,now_ms,charged,prep_wall_millis,policy=a):
    def six(value):return {k:value[k] for k in daily.CAPS}
    report=fit.screen(finite_cycles=prices['finite_price'],modes=prices['modes'],
        prep=prices['prep_debit'],finalization=prices['finalization'],now_ms=now_ms,authority=policy)
    fit.require_fit(report,authority=policy)
    single=policy.__name__.endswith(('.f4single_successor','.f4binding_repair','.f4replacement','.f4utc_authority','.f4cache_authority','.f4cache_prefreeze'))
    packed=calendar.pack(finite=six(prices['finite_price']),
        modes={k:six(v['transaction']) for k,v in prices['modes'].items()},
        finalization=six(prices['finalization']),now_ms=now_ms,
        prep_wall_millis=prep_wall_millis,deadline_ms=policy.DEADLINE*1000,current_day_charged=charged,
        split_finite=single or policy.__name__.endswith(('.f4complete_m4_authority','.f4complete_m5_authority','.f4now_authority','.f4journal_authority','.f4full_authority','.f4receipt_authority','.f4pin_authority','.f4gap_authority','.f4fit_authority','.f4commission_authority','.f4pinjoin_authority','.f4clock_authority','.f4reschedule_authority','.f4prep_closeout','.f4producer_contract','.f4rewindow','.f4bootstrap_night','.f4calendar_window')),
        caps=getattr(policy,'DAY_CAPS',None),
        dated_caps=({policy.DATED_DAY:dict(policy.DAY_CAPS,read_bytes=policy.DATED_READ)}
            if policy.__name__.endswith('.f4fit_authority') else getattr(policy,'DATED_CAPS',None)),
        mode_order=(calendar.MODES if single or policy.__name__.endswith(('.f4commission_authority','.f4pinjoin_authority','.f4clock_authority','.f4reschedule_authority','.f4prep_closeout','.f4producer_contract','.f4rewindow','.f4bootstrap_night','.f4calendar_window')) else None),
        finite_costs=prices.get('transactions'))
    finite.require(packed['status']=='FORECAST_PACKABLE_NOT_ADMISSION','F4COMPLETE_WHOLE_CALENDAR_NOT_FIT')
    return dict(price_fit=report,calendar=packed)


def headrooms(before,whole,*,whole_caps):
    finite.require(before['pending']==0 and before['stop_reason'] is None
        and before['new_worker_starts']['F4']==1,'F4COMPLETE_ORIGINAL_QUIESCENT_FINITE')
    finite.require(all(whole[k]+a.NEW[k]<=v for k,v in whole_caps.items())
        and all(before['charged'][k]+a.NEW[k]<=v for k,v in finite.CAPS.items())
        and all(before['per_stage']['F4'][k]+a.NEW[k]<=v for k,v in zip(
            ('cpu_millis','read_bytes','output_bytes'),a.STAGE_CAP)),
        'F4COMPLETE_FULL_NEW_MAXIMUM_FITS_ORIGINAL_HEADROOMS')
    finite.require(all(a.RETAINED[k]+a.NEW[k]<=a.CAPS[k] for k in a.NEW),
        'F4COMPLETE_OLD_DEBITS_INCLUDED_NO_RESET')


def old_prices():
    """Authenticates actual old profiles/OLD receipts; explicitly NOT new code."""
    from tools.okx_overnight import f4_production18 as packet,f4_production18_costs as old
    from tools.okx_overnight import f4finish_pricing as pricing
    finite.require(os.environ.get(f4r_context.KEY)==f4r_context.RM_NAME,
        'F4COMPLETE_FORECAST_EXACT_OLD_CONTEXT')
    root=packet.ROOT
    cfg=json.loads(packet.read(root/'native-12-2g/config.json'))
    config=dict(manifest_sha256=a.MANIFEST,source_zip_sha256=cfg['source_zip_sha256'],
        native_profiles=dict(finite=str(root/'native-12-2g'),ongoing=str(root/'native-13-1g')))
    costs=old.build(config);proofs=old.Proofs();records,pin,_=old._native(proofs,config)
    from tools.okx_overnight.f4r_authority import OLD_MANIFEST
    density,_=old._old(proofs,OLD_MANIFEST)
    finite.require(costs['status']=='QUALIFIED_COSTS_NOT_ADMISSION','F4COMPLETE_AUTHENTICATED_OLD_COSTS')
    finite_price={k:2*sum(v['cost'][k] for v in costs['terms'].values()) for k in fit.FIELDS}
    return dict(finite_price=finite_price,modes=pricing.mode_prices(records,pin,density),
        prep_debit=a.PREP,finalization=pricing.price(dict(cpu_millis=120000,
            read_bytes=finite.GIB,output_bytes=64*1024**2,wall_millis=600000,temp_peak_bytes=128*1024**2)),
        qualification='AUTHENTICATED_OLD_SOURCE_FORECAST_NOT_CURRENT_QUALIFICATION',
        old_source_zip_sha256=config['source_zip_sha256'],metadata_proof_read_bytes=proofs.used)


def forecast(*,now_ms,shared):
    floor.require_possible(policy=a)
    env=dict(os.environ,**{f4r_context.KEY:f4r_context.RM_NAME,'PYTHONDONTWRITEBYTECODE':'1'})
    raw=subprocess.check_output([sys.executable,'-B','-m',__name__,'old-prices'],env=env,timeout=30)
    finite.require(0<len(raw)<=65536,'F4COMPLETE_BOUNDED_OLD_FORECAST_METADATA')
    prices=json.loads(raw)
    finite.require(shared['pending_reservations']==0 and shared['stop_reason'] is None
        and shared['historical_stop_acknowledged'],'F4COMPLETE_SHARED_QUIESCENT_NO_RESET')
    result=calendar_fit(prices,now_ms=now_ms,charged=shared['charged'],
        prep_wall_millis=max(0,a.PREP_END*1000-now_ms))
    return dict(result,prices=prices,may_start_native=False,may_start_market=False)


if __name__=='__main__':
    finite.require(sys.argv[1:]==['old-prices'],'F4COMPLETE_EXPLICIT_READ_ONLY_FORECAST')
    print(json.dumps(old_prices(),sort_keys=True))
