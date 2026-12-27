"""Authenticated winning-pair/full-measurement -> complete FINISH price.

Retains original finite fourteen terms and 2x margin. Bounded mode source
terms are priced by their actual permitted plan maxima, not a division of
the full-six price, a mean duration or an arbitrary percentage discount.
"""
from decimal import Decimal
import json
import math

from tools.okx_overnight import f4_production18_costs as old,f4_production18 as packet
from tools.okx_overnight import f4finish_authority as authority,f4finish_fit as fit
from tools.okx_overnight import f4_production18_bounds as bounds,f4_production18_phase as phase
from tools.okx_overnight import f_finish_f4_consumer as consumer
from tools.okx_overnight import f_finish_f4_whole_fit as original,n2_services as services
from tools.okx_overnight.f_finish_budget import costs,require
from tools.okx_overnight import f4r_context

MIB,GIB=1024**2,1024**3


def price(*values):
    """Raw source upper bounds -> priced values, fixed margin exactly once."""
    require(values and all(set(v)<=fit.FIELDS and all(type(x) is int and x>=0 for x in v.values())
        for v in values),'F4FINISH_INTEGER_SOURCE_BOUNDS')
    return {k:2*sum(v.get(k,0) for v in values) for k in fit.FIELDS}


def mode_prices(records,proof_pin,density,*,old_scan_bound=None,context_name=None):
    maximum=old._metrics(records,b'F4_MAXIMUM_WINDOW',('minute','open_interest','daily'))
    core=old._metrics(records,b'F4_CORE_DENSITY',('index','funding','borrow','trades'))
    full_old_wall=old.millis(sum(Decimal(str(v['wall_seconds'])) for v in density['payload']['measured']))
    if context_name is not None:require(f4r_context.selected(context_name),'F4UNION_EXPLICIT_PRICE_CONTEXT')
    if context_name in f4r_context.QUALIFIED_OLD_CONTEXTS:
        cpu,read=phase.bounds('worker_old',context_name=context_name)
        require(type(old_scan_bound) is dict and set(old_scan_bound)=={'cpu_millis','read_bytes','wall_millis'}
            and old_scan_bound['cpu_millis']==old.millis(cpu) and old_scan_bound['read_bytes']==read
            and type(old_scan_bound['wall_millis']) is int and old_scan_bound['wall_millis']>=old.millis(cpu),
            'F4UNION_CURRENT_SAME_SOURCE_CUMULATIVE_BOUND_REQUIRED_FOR_PRICING')
        old_scan=dict(old_scan_bound)
    else:
        require(old_scan_bound is None,'F4UNION_NO_RELABEL_OF_LEGACY_PRICE')
        old_scan=dict(cpu_millis=old.millis(original.OLD_CPU),read_bytes=original.OLD_READ,
            wall_millis=max(old.millis(original.OLD_CPU),full_old_wall))
    # Same original enforced host phases and SIX real user units per CAS.
    common=dict(cpu_millis=bounds.CAPS['assembly']['cpu_millis']+bounds.CAPS['placement']['cpu_millis']+6*consumer.CPU*1000,
        wall_millis=bounds.CAPS['assembly']['wall_millis']+bounds.CAPS['placement']['wall_millis']+6*consumer.WALL*1000,
        read_bytes=bounds.CAPS['assembly']['read_bytes']+bounds.CAPS['placement']['read_bytes']+6*consumer.READ,
        output_bytes=bounds.CAPS['assembly']['output_bytes']+bounds.CAPS['placement']['output_bytes']+24*MIB,
        temp_peak_bytes=256*MIB)
    root=dict(cpu_millis=30000,wall_millis=300000,read_bytes=512*MIB,output_bytes=2*MIB,temp_peak_bytes=4*MIB)
    controller=dict(cpu_millis=20000,read_bytes=32*MIB,output_bytes=8*MIB)
    candidate=dict(output_bytes=512*MIB,temp_peak_bytes=128*MIB)
    wire=dict(wall_millis=1200000)
    result={}
    for mode in ('venue','eth-rest'):
        if mode=='venue':
            weights={'minute':5,'open_interest':5,'daily':16}
            source=dict(cpu_millis=old.millis(sum(weights[k]*v['cpu_seconds'] for k,v in maximum.items())),
                wall_millis=old.millis(sum(weights[k]*v['wall_seconds'] for k,v in maximum.items())),
                read_bytes=int(sum(weights[k]*v['rchar_bytes'] for k,v in maximum.items())))
            finalizer=dict(cpu_millis=old.millis(phase.CAPS['daily_finalizer'][0]),
                wall_millis=phase.WALL_CAPS['daily_finalizer']*1000,read_bytes=phase.CAPS['daily_finalizer'][1])
            # 5 minute +20 feature +16 daily native windows, <=3 pages each.
            transport=dict(requests=3*(5+20+16),response_bytes=3*(5+20+16)*(128*1024+1))
            worker=price(old_scan,source,finalizer,wire,transport,candidate)
        else:
            roles=['index']+['funding']*2+['borrow']*2+['trades']*3
            # Any four selected roles, independently taking the largest bound
            # per dimension. The eight-role original scope is unchanged.
            source=dict(cpu_millis=old.millis(sum(sorted((core[k]['cpu_seconds'] for k in roles),reverse=True)[:4])),
                wall_millis=old.millis(sum(sorted((core[k]['wall_seconds'] for k in roles),reverse=True)[:4])),
                read_bytes=sum(sorted((max(56*MIB,int(core[k]['rchar_bytes'])) for k in roles),reverse=True)[:4]))
            liquidity=dict(cpu_millis=120000,wall_millis=120000,
                read_bytes=phase.CAPS['rfq'][1]+phase.CAPS['nitro'][1])
            transport=dict(requests=64+4*3+2*3,
                response_bytes=64*(2*MIB+1)+(4*3+2*3)*(128*1024+1))
            worker=price(old_scan,source,liquidity,wire,transport,candidate)
        # Host frozen OLD, publisher/users, actual root finalization are NOT
        # squeezed into worker CPU capacity or omitted from shared accounting.
        host=price(old_scan,common,root,controller)
        transaction={k:worker[k]+host[k] for k in fit.FIELDS}
        result[mode]=dict(worker=worker,transaction=transaction,evidence_sha256=proof_pin)
    # Guarded-idle archive: no provider, native source normalization or CAS.
    # These are full host/root CPU/read fences, not a fabricated zero-work
    # actual commissioning receipt; real root guards still precede a start.
    idle=price(dict(cpu_millis=20000,wall_millis=60000,read_bytes=512*MIB,
        output_bytes=8*MIB,temp_peak_bytes=128*MIB))
    txn={k:idle[k]+price(root,controller)[k] for k in fit.FIELDS}
    result['eth-archive']=dict(worker=idle,transaction=txn,evidence_sha256=proof_pin)
    return result


def build(config,*,policy=authority):
    if packet.CONTEXT and packet.CONTEXT['name'] in f4r_context.UNIVERSE_CONTEXTS:
        from tools.okx_overnight import f4full_pricing
        return f4full_pricing.build(config,policy=policy)
    authority=policy
    finite_cost=old.build(config);proofs=old.Proofs()
    records,pin,_=old._native(proofs,config)
    from tools.okx_overnight.f4r_authority import OLD_MANIFEST
    density,_=old._old(proofs,OLD_MANIFEST)
    m3=config['native_profiles']['finite'].endswith('/native-26-2g')
    m4=config['native_profiles']['finite'].endswith(('/native-28-2g','/native-30-2g'))
    m5=config['native_profiles']['finite'].endswith(('/native-32-2g','/native-34-2g'))
    journal=config['native_profiles']['finite'].endswith(('/native-40-2g','/native-42-2g'))
    now=journal or config['native_profiles']['finite'].endswith(('/native-36-2g','/native-38-2g'))
    m2=config['native_profiles']['finite'].endswith('/native-24-2g')
    corrected=m2 or config['native_profiles']['finite'].endswith('/native-22-2g')
    folder=packet.ROOT/('whole-mode-measurement-m5' if m5 else 'whole-mode-measurement-m4' if m4 else 'whole-mode-measurement-m2' if m3 else
        'whole-mode-measurement-m1' if corrected else 'whole-mode-measurement')
    if now:
        folder=packet.ROOT/('whole-mode-measurement-now-corrected' if
            config['native_profiles']['finite'].endswith('/native-38-2g') else 'whole-mode-measurement-now')
    if journal:
        folder=packet.ROOT/('whole-mode-measurement-journal-corrected' if
            config['native_profiles']['finite'].endswith('/native-42-2g') else 'whole-mode-measurement-journal')
    terminal,_=proofs.doc(folder/'terminal.json')
    measured,measurement_pin=proofs.doc(folder/'result.json',expected=terminal['result_sha256'])
    require(terminal['status']=='PASS' and measured['status']=='PASS_QUALIFICATION_COST_NOT_COMMISSIONING'
        and measured['failure'] is None and measured['source_zip_sha256']==config['source_zip_sha256']
        and measured['manifest_sha256']==authority.MANIFEST
        and set(measured['phases'])=={'full_old_publication_hash','venue-bounded-plan',
            'eth-rest-bounded-plan','daily-complete-finalizer','archive-idle-source'},
        'F4FINISH_WINNING_SOURCE_ONE_FULL_MEASUREMENT_REQUIRED')
    raw=proofs.read(folder/'actual-unit.txt',65536)
    actual=dict(line.split('=',1) for line in raw.decode().splitlines())
    require(actual==terminal['actual_unit'] and actual['MainPID']=='0' and actual['Result']=='success'
        and actual['ExecMainStatus']==actual['NRestarts']=='0'
        and actual['MemoryMax']==str(2*GIB) and actual['MemorySwapMax']=='0'
        and actual['CPUQuotaPerSecUSec']=='1s' and actual['PrivateNetwork']=='yes',
        'F4FINISH_ACTUAL_MEASUREMENT_MANAGER_TERMINAL')
    if m3 or m4 or m5 or now:
        from tools.okx_overnight import f4_measure_manager as manager
        manager.checked(actual,memory=2*GIB)
        start,_=proofs.doc(folder/'kernel-start.json');end,_=proofs.doc(folder/'kernel-end.json')
        manager.checked_kernel(start,end,actual,memory=2*GIB)
        collected,_=proofs.doc(folder/'manager-collected.json',expected=terminal['manager_collected_sha256'])
        released,_=proofs.doc(folder/'manager-release.json')
        require(collected['invocation']==released['invocation']==actual['InvocationID']
            and collected['cpu_usage_nsec']==int(actual['CPUUsageNSec']),
            'F4_M3_MANAGER_COLLECTED_BEFORE_RELEASE')
    ranking,_=proofs.doc(folder/'daily-complete-finalizer.json')
    require(ranking['modeled_frontier_is_not_provider_acceptance'] is True
        and ranking['original_native_sdk_used'] is True
        and ranking['modeled_prior_frontier']['status']=='F4_PRIVATE_COMPLETE_ROTATED_DAY_NOT_RELEASE',
        'F4FINISH_NATIVE_OLD_RANKING_MODEL_NOT_PROVIDER_ACCEPTANCE')
    # Measurements and conservative financial debits are DISTINCT. Section5
    # of the approved card retains the full PREP before execution. Never
    # turn unused correction starts into a refund to make a price fit.
    native_cpu=sum(math.ceil(v['report']['cpu_seconds']*1000) for v in records)
    manager_cpu=math.ceil(int(actual['CPUUsageNSec'])/1000000)
    measured_prep=costs(cpu_millis=100000+240000+2*60000+native_cpu+manager_cpu,
        read_bytes=128*MIB+GIB+sum(v['report']['read_decode_bytes'] for v in records)+
            measured['measured']['read_decode_bytes'],output_bytes=256*MIB)
    # If a correction pair was used, FULL per-start native+parent ceilings
    # of the failed first pair are retained; no missing-result zero debit.
    first_pair=(('native-40-2g','native-41-1g') if
        config['native_profiles']['finite'].endswith('/native-42-2g') else
        ('native-36-2g','native-37-1g') if
        config['native_profiles']['finite'].endswith('/native-38-2g') else
        ('native-28-2g','native-29-1g') if
        config['native_profiles']['finite'].endswith('/native-30-2g') else
        ('native-18-2g','native-19-1g') if
        config['native_profiles']['finite'].endswith('/native-20-2g') else
        ('native-14-2g','native-15-1g') if
        config['native_profiles']['finite'].endswith('/native-16-2g') else ())
    if first_pair:
        for name in first_pair:
            path=packet.ROOT/name/'native-start-intent.json'
            if path.exists():
                result,_=proofs.doc(path.parent/'result.json')
                require(result['status'] in ('PASS','STOP_RETAINED'),'F4FINISH_NO_UNKNOWN_NATIVE_TERMINAL')
                measured_prep['cpu_millis']+=315000;measured_prep['read_bytes']+=2*GIB
    if corrected or m3:
        from tools.okx_overnight.f4complete_measurement_budget import retained_costs,completed_m_costs,completed_m2_costs
        from tools.okx_overnight.a1_meter import allocation
        prior=(completed_m2_costs if m3 else completed_m_costs if m2 else retained_costs)(packet.ROOT)
        measured_prep['cpu_millis']+=prior['cpu_millis']
        measured_prep['read_bytes']+=prior['read_bytes']
        if m3:
            measured_prep['cpu_millis']+=220000
            measured_prep['read_bytes']+=128*MIB+GIB
            measured_prep['output_bytes']=512*MIB
        require(allocation(packet.ROOT)['output_bytes']+32*MIB<=authority.PREP['output_bytes'],
            'F4COMPLETE_M_ACTUAL_AGGREGATE_OUTPUT_AND_REMAINING_CONTROL')
    if m4:
        from tools.okx_overnight.a1_meter import allocation
        measured_prep['output_bytes']=allocation(packet.ROOT)['output_bytes']+32*MIB
    if now:
        # Source/control fences are inclusive, not an unmetered bonus. Retain
        # a failed first measurement at its FULL worker+parent envelope.
        from tools.okx_overnight.a1_meter import allocation
        measured_prep['cpu_millis']+=max(0,120000+160000-100000-240000)
        if config['native_profiles']['finite'].endswith('/native-38-2g'):
            prior=packet.ROOT/'whole-mode-measurement-now'
            if prior.exists():
                measured_prep['cpu_millis']+=210000
                measured_prep['read_bytes']+=8*GIB
        measured_prep['output_bytes']=allocation(packet.ROOT)['output_bytes']+32*MIB
    if journal:
        # FULL PREP is always charged later. These additional actual/prep
        # fences include source repair already done before activation.
        measured_prep['cpu_millis']+=280000
        measured_prep['read_bytes']+=2*GIB
        if config['native_profiles']['finite'].endswith('/native-42-2g'):
            prior=packet.ROOT/'whole-mode-measurement-journal'
            if prior.exists():
                measured_prep['cpu_millis']+=210000
                measured_prep['read_bytes']+=8*GIB
    require(all(measured_prep[k]<=authority.PREP[k] for k in measured_prep),
        'F4FINISH_ALL_ACTUAL_RETAINED_PREP_INSIDE_ORIGINAL_HOLD')
    prep=dict(authority.PREP)
    require(finite_cost['status']=='QUALIFIED_COSTS_NOT_ADMISSION'
        and all(v['qualified'] and all(type(x) is int and x>=0 for x in v['cost'].values())
            for v in finite_cost['terms'].values()),'F4FINISH_ALL_FINITE_TERMS_QUALIFIED')
    finite_price={k:2*sum(v['cost'][k] for v in finite_cost['terms'].values()) for k in fit.FIELDS}
    modes=mode_prices(records,pin,density)
    finalization=price(dict(cpu_millis=120000,read_bytes=GIB,output_bytes=64*MIB,
        wall_millis=600000,temp_peak_bytes=128*MIB))
    return dict(finite_cost=finite_cost,finite_price=finite_price,modes=modes,prep_debit=prep,
        finalization=finalization,measurement_sha256=measurement_pin,
        actual_manager_cpu_millis=manager_cpu,measured_prep_plus_reserves=measured_prep,
        source_zip_sha256=config['source_zip_sha256'])
