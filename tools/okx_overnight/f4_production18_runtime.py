"""Concrete approved F4 finite host coordinator; never run on import.

The source is frozen with the native qualification ZIP. Admission uses the
original finite DB and ONE original day DB. Each irreversible transition has
an exclusive intent, and failures retain their reservations and checkpoint.
"""
import hashlib
import io
import json
import math
import os
from pathlib import Path
import resource
import sqlite3
import subprocess
import sys
import time
import zipfile

from collectors.okx.venue_journal import encoded
from collectors.okx.venue_bars import require
from tools.okx_overnight.authority import exclusive_bytes, exclusive_json
from tools.okx_overnight import f4_production18 as packet
from tools.okx_overnight import f_finish_activation as activation
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight import f_finish_f4_amendment as amendment
from tools.okx_overnight import f_finish_f4_controller as controller
from tools.okx_overnight import f_finish_f4_cycle as cycle
from tools.okx_overnight import f_finish_f4_meter as dual
from tools.okx_overnight import f_finish_f4_profile as profile
from tools.okx_overnight import f_finish_f4_supervisor as supervisor
from tools.okx_overnight import f_finish_f4_whole_fit as fit
from tools.okx_overnight import f4_production18_bounds as bounds
from tools.okx_overnight import a1_meter as measurement, n04_budget as daily
from tools.okx_overnight.f_finish_f4_pauses import Registry, Series
from tools.okx_overnight.n02_tests import normal_slot
from tools.okx_overnight import f4_production18_protocol as protocol
from tools.okx_overnight import f4_production18_night as night
from tools.okx_overnight import f4r_context

ROOT=packet.ROOT
CONTROL=Path(profile.CONTROL)
STAGE=CONTROL/'f4-stage-1'
SHARED=CONTROL/'f4-shared'
STORAGE=Path(profile.PHYSICAL)/'storage'
MIB,GIB=1024**2,1024**3
PYTHON='/home/bobby/pool_alpha/.venv-hmd-reader/bin/python'
WORKER_TOKEN=hashlib.sha256(b'F4-PRODUCTION-20261118-ONE-ORIGINAL-WORKER').hexdigest()
DEADLINE=night.DEADLINE
CONTEXT=f4r_context.context()
FIRST=amendment.FIRST
ORIGIN=SHARED/'canonical-origin.json'
if CONTEXT:
    STAGE,WORKER_TOKEN,DEADLINE,FIRST,ORIGIN=(CONTEXT[k] for k in
        ('stage','worker_token','deadline','first','origin'))


def sha(raw):return hashlib.sha256(raw).hexdigest()
def read(path,cap=4*MIB):return packet.read(Path(path),cap)
def doc(path,cap=4*MIB):return json.loads(read(path,cap))
def now_ms():return int(time.time()*1000)


def uses_utc_contract(config):
    version=config.get('utc_transaction_contract_version')
    require(version is None or type(version) is int and version==1,
        'F4_PRODUCTION_EXACT_UTC_TRANSACTION_PROTOCOL')
    return version is not None


def cycle_work_limits(config,mode,*,expected=None):
    require(mode in {'canary','scheduled'},'F4_PRODUCTION_EXACT_WORK_MODE')
    value=config.get('finite_cycle_work_limits')
    if not uses_utc_contract(config):
        require(value is None,'F4_PRODUCTION_NO_UNVERSIONED_PHASE_LEASES')
        return config['per_cycle_work_limits']
    require(type(value) is dict and set(value)=={'canary','scheduled'},
        'F4_PRODUCTION_EXACT_ATTRIBUTED_WORK_LEASES')
    limits=daily.costs(**value[mode])
    if expected is not None:
        require(all(limits[k]==expected[k] for k in
            ('cpu_millis','read_bytes','output_bytes','wall_millis'))
            and limits['requests']==limits['response_bytes']==0,
            'F4_PRODUCTION_LEASE_MUST_MATCH_FRESH_PHASE_ATTRIBUTION')
    return limits


def frozen_bootstrap(pin,relative,registration_pin):
    """Only bounded authenticated ZIP bytes become executable worker source."""
    return protocol.frozen_bootstrap(pin,relative,registration_pin)


def container_name(mode):
    require(mode in {'canary','scheduled'},'F4_PRODUCTION_EXPLICIT_CONTAINER_MODE')
    prefix=('primus-hmd-okx-f4-dated-stage10-' if CONTEXT and CONTEXT['name'] in f4r_context.DATED_CONTEXTS else
        'primus-hmd-okx-f4-commission-stage9-' if CONTEXT and CONTEXT['name'] in f4r_context.COMMISSION_CONTEXTS else
        'primus-hmd-okx-f4-fit-final-stage8-' if CONTEXT and CONTEXT['name']==f4r_context.FIT_NAME else
        'primus-hmd-okx-f4-gap-stage8-' if CONTEXT and CONTEXT['name'] in f4r_context.GAP_CONTEXTS else
        'primus-hmd-okx-f4-full-stage7-' if CONTEXT and
        CONTEXT['name'] in f4r_context.UNIVERSE_CONTEXTS else 'primus-hmd-okx-f4-journal-stage6-' if CONTEXT and
        CONTEXT['name'] in f4r_context.JOURNAL_CONTEXTS else 'primus-hmd-okx-f4-now-stage5-' if CONTEXT and
        CONTEXT['name'] in f4r_context.NOW_CONTEXTS else 'primus-hmd-okx-f4-m5-stage4-' if CONTEXT and
        CONTEXT['name'] in f4r_context.M5_CONTEXTS else 'primus-hmd-okx-f4-m4-stage3-' if CONTEXT and
        CONTEXT['name'] in f4r_context.M4_CONTEXTS else
        'primus-hmd-okx-f4-r-stage2-' if CONTEXT else 'primus-hmd-okx-f4-production18-')
    return prefix+mode


def precreate_shape(config,mode):
    """Pure exact producer/validator join BEFORE any financial/work hold.

    Registration SHA does not exist yet; a fixed64hex shape is NOT a receipt,
    source qualification, permission or launch. Actual full argv is validated
    again against its real immutable registration by the supervisor.
    """
    relative=(STAGE/mode).relative_to(CONTROL).as_posix()
    return profile.create_argv(mode=mode,name=container_name(mode),
        source=config['source_path'],command=frozen_bootstrap(
            config['source_zip_sha256'],relative,'0'*64))


def host_bootstrap(source,pin,mode):
    """Frozen host source, existing installed codecs, no checkout-code bind."""
    return [PYTHON,'-I','-B','-c',
        f4r_context.prefix()+'import hashlib,sys;from pathlib import Path;'
        f'p=Path({str(source)!r});r=p.read_bytes();assert hashlib.sha256(r).hexdigest()=={pin!r};'
        'sys.path.insert(0,str(p));'
        'from tools.okx_overnight.f4_production18_runtime import run_cycle;'
        f'run_cycle({mode!r})']


def original_db():
    db=sqlite3.connect((CONTROL/'budget.sqlite').as_uri()+'?mode=rw',
        uri=True,timeout=0,isolation_level=None)
    db.execute('PRAGMA synchronous=FULL')
    return db


def approved_config():
    value=doc(ROOT/'production-config.json')
    receipt=doc(ROOT/'authority.json')
    if CONTEXT and CONTEXT['name'] in f4r_context.SINGLE_CONTEXTS:
        policy=f4r_context.authority_module(CONTEXT['name'])
        with original_db() as db:binding=policy.runtime_binding(db,receipt)
    else:binding=receipt['authority']['binding'] if CONTEXT else receipt['binding']
    require(value['schema']=='HMD_F4_PRODUCTION_CONFIG_20261118_V1'
        and value['deadline_epoch']==DEADLINE
        and value['first_preparation_epoch']==FIRST
        and value['finite_token']==WORKER_TOKEN
        and value['activation_binding']==binding,
        'F4_PRODUCTION_EXACT_FROZEN_CONFIGURATION')
    source=Path(value['source_path'])
    require(source==STAGE/'source.zip' and sha(read(source))==value['source_zip_sha256'],
        'F4_PRODUCTION_EXACT_QUALIFIED_SOURCE')
    return value


class HostMeter:
    """Actual host tree + explicit worker/user/decode cost, not wall-as-CPU.

    All guards reserve finalization. Explicit native/user counters add to host
    counters (conservative even where pipe reads overlap). Allocation dedupes
    all retained stage generations by physical inode and retains high-water.
    """
    def __init__(self,limits,deadline):
        self.limits=daily.costs(**limits);self.deadline=deadline
        self.started=time.time();self.cpu0=self.cpu();self.io0=measurement.process_io()['rchar']
        self.explicit=daily.costs();self.external=daily.costs();self.decode=512*MIB
        self.highwater=0;self.growth=0;self.temp=0
        self.canonical_inodes=set()
        self.baseline=allocation()['output_bytes'];self.last=0;self.latest=None

    @staticmethod
    def cpu():
        own=resource.getrusage(resource.RUSAGE_SELF);children=resource.getrusage(resource.RUSAGE_CHILDREN)
        return own.ru_utime+own.ru_stime+children.ru_utime+children.ru_stime

    def charge(self,field,size):
        require(field in {*self.explicit,'decode_bytes'} and type(size) is int and size>=0,
            'F4_PRODUCTION_EXACT_HOST_COST')
        if field=='decode_bytes':self.decode+=size
        else:self.explicit[field]+=size
        self.guard()

    def charge_external(self,field,size):
        require(field in {'cpu_millis','read_bytes'} and type(size) is int and size>=0,
            'F4_PRODUCTION_EXACT_INDEPENDENT_WORKER_OR_USER_COST')
        self.external[field]+=size;self.guard()

    def install_origin(self,seen):
        """Exclude only initially authenticated canonical inodes, never nlink."""
        require(not self.canonical_inodes and type(seen) is set
            and all(type(row) is tuple and len(row)==2 for row in seen),
            'F4_PRODUCTION_ORIGIN_SET_ONCE_BEFORE_OWN_SHADOW')
        before=allocation()['output_bytes'];after=allocation(seen)['output_bytes']
        self.baseline-=before-after;self.canonical_inodes=set(seen)
        self.guard(force=True)

    def snapshot(self):
        """Unclamped failure receipt; taking it never grants forward work."""
        try:
            clock=time.time();sizes=allocation(self.canonical_inodes)
            used=daily.costs(cpu_millis=math.ceil((self.cpu()-self.cpu0)*1000)
                    +self.explicit['cpu_millis']+self.external['cpu_millis'],
                read_bytes=max(measurement.process_io()['rchar']-self.io0,self.explicit['read_bytes'])
                    +self.decode+self.external['read_bytes'],
                output_bytes=max(0,self.highwater,sizes['output_bytes']-self.baseline,
                    self.explicit['output_bytes']),wall_millis=math.ceil((clock-self.started)*1000))
            return dict(actual_host=used,temp_peak_bytes=max(self.temp,sizes['temp_bytes']),
                explicit_external=self.external,limits=self.limits,measurement_complete=True)
        except BaseException as error:
            return dict(measurement_complete=False,measurement_error_type=type(error).__name__,
                full_original_reservation_retained=True)

    def guard(self,*,force=False):
        clock=time.time()
        require(clock<min(self.deadline,DEADLINE)-60,
            'F4_PRODUCTION_FIXED_INCLUSIVE_DEADLINE')
        require((clock-self.started)*1000<self.limits['wall_millis']-60000,
            'F4_PRODUCTION_HOST_INCLUSIVE_WORK_WALL')
        cpu=math.ceil((self.cpu()-self.cpu0)*1000)+self.explicit['cpu_millis']+self.external['cpu_millis']
        reads=max(measurement.process_io()['rchar']-self.io0,self.explicit['read_bytes'])+self.decode+self.external['read_bytes']
        require(cpu<self.limits['cpu_millis']-30000 and reads<=self.limits['read_bytes'],
            'F4_PRODUCTION_HOST_CPU_READ_RESERVE')
        if force or clock-self.last>5:
            sizes=allocation(self.canonical_inodes);self.highwater=max(self.highwater,
                sizes['output_bytes']-self.baseline,self.explicit['output_bytes'])
            self.temp=max(self.temp,sizes['temp_bytes'])
            self.last=time.time()
        # Logical forward reservations are checked on EVERY call, before the
        # write. Physical traversal is periodic or explicit at terminal gates:
        # rescanning all OLD links per 1MiB hash block would be quadratic IO.
        self.highwater=max(self.highwater,self.explicit['output_bytes'])
        require(self.highwater<self.limits['output_bytes']-MIB and self.temp<=4*GIB,
            'F4_PRODUCTION_HOST_OUTPUT_TEMP_STOP')
        self.latest=daily.costs(cpu_millis=cpu,read_bytes=reads,
            output_bytes=self.highwater,wall_millis=math.ceil((clock-self.started)*1000))
        return self.latest


def allocation(canonical_inodes=()):
    roots=[CONTROL/name for name in (*f4r_context.allocation_stages(),'f4-shared')
        if (CONTROL/name).is_dir()]
    require(roots,'F4_PRODUCTION_EXISTING_OWNED_ROOTS')
    seen=set(canonical_inodes);total=None
    for root in roots:
        facts=measurement.allocation(root,seen=seen)
        total=facts if total is None else {key:total[key]+facts[key] for key in total}
    return total


def shared_open(config):
    require(SHARED.is_dir() and (SHARED/'ledger.sqlite').is_file(),
        'F4_PRODUCTION_EXISTING_SAME_SHARED_LEDGER_ONLY')
    return daily.DailyLedger(SHARED/'ledger.sqlite',
        binding=dual.binding(config['activation_binding'],config['scope_sha256']),
        policy_digest=dual.policy(config['scope_sha256']),now_ms=now_ms())


def lease_guard(config,db,shared):
    """Physical host/source/original lease, never follow-latest manifest."""
    require(os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==activation.REPO
        and os.environ.get('PRIMUS_HMD_FINISH_F_APPROVED')=='approved',
        'F4_PRODUCTION_APPROVED_BOBBY_PHYSICAL_WORKSPACE')
    require(time.time()<DEADLINE-180,'F4_PRODUCTION_PACKET_DEADLINE')
    supervisor.lease(db,activation=config['activation_binding'],token=WORKER_TOKEN,
        source_pin=config['source_zip_sha256'],now_ms=now_ms())
    require(shared.binding==dual.binding(config['activation_binding'],config['scope_sha256'])
        and shared.policy==dual.policy(config['scope_sha256']),
        'F4_PRODUCTION_SAME_ORIGINAL_SHARED_LEDGER')
    require(shared.report(now_ms=now_ms())['stop_reason'] is None,
        'F4_PRODUCTION_SHARED_STOP_RETAINED')


def paid_canary_credit(config,db,shared,registration,*,manifest_pin,clock):
    """Paid same-day predecessor costs, for full-model arithmetic ONLY.

    The two-cycle model stays unchanged. A scheduled successor must not pay
    its authenticated completed canary twice when compared with DAY remaining.
    This does not refund either ledger, extend wall time, or create admission.
    The original pending finite envelope already covers BOTH cycles, so these
    credits must never be added to finite/whole remaining as well.
    """
    zero=daily.costs()
    if registration.get('mode')!='scheduled':return zero
    initial=doc(STAGE/'canary/registration.json',65536)
    public_raw=read(STAGE/'host-canary/cycle-publication.json',MIB)
    result_raw=read(STAGE/'canary/host-cycle-result.json',MIB)
    require(sha(public_raw)==registration['canary_publication_sha256']
        and sha(result_raw)==registration['canary_host_result_sha256'],
        'F4_PRODUCTION_EXACT_PAID_CANARY_RECEIPT_PINS')
    public,result=json.loads(public_raw),json.loads(result_raw)
    require(result.get('status')=='F4_ORIGINAL_CYCLE_USERS_AND_PUBLICATION_COMPLETE_NOT_COMMISSIONED'
        and result.get('mode')=='canary'
        and result.get('registration_sha256')==sha(read(STAGE/'canary/registration.json',65536))
        and result.get('publication_sha256')==sha(public_raw)
        and result.get('completed_ms')==registration['canary_completed_ms']
        and result.get('manifest_sha256')==manifest_pin==public.get('manifest_sha256')
        and public.get('cycle')==initial.get('cycle_sha256')
        and initial.get('mode')=='canary'
        and all(initial.get(key)==registration.get(key)==config.get(key)
            for key in ('activation_binding','scope_sha256','source_zip_sha256'))
        and initial.get('finite_token')==registration.get('finite_token')==WORKER_TOKEN,
        'F4_PRODUCTION_ONLY_OWN_EXACT_PUBLISHED_CANARY_CREDIT')
    controller.predecessors(public,registration,now_ms=clock)
    controller.predecessor_work(shared,initial,registration)
    work=shared.db.execute('SELECT * FROM reservations WHERE id=?',
        (initial['daily_work_token'],)).fetchone()
    require(work['id']==sha(encoded([shared.binding,'work',initial['cycle_sha256'],
            initial['source_zip_sha256'],0])) and work['ordinal']==0
        and work['day']==work['started_ms']//daily.DAY
        and daily.costs(**json.loads(work['reserved']))==initial['work_limits'],
        'F4_PRODUCTION_ORIGINAL_DERIVED_PAID_WORK_NOT_OTHER_RESERVATION')
    actual=daily.costs(**json.loads(work['actual']))
    settlement=doc(STAGE/'canary/inclusive-host-settlement.json',MIB)
    reported=daily.costs(**settlement['actual'])
    require(settlement.get('host_meter_basis')=='ACTUAL_HOST_PLUS_EXPLICIT_WORKER_AND_USER'
        and settlement.get('original_finite_worker_still_pending') is True
        and settlement.get('manifest_sha256')==manifest_pin
        and settlement.get('settlement',{}).get('day')==work['day']
        and settlement['settlement'].get('status')=='SETTLED_ORIGINAL_DAY_NO_CARRY_CREDIT'
        and all(reported[key]==actual[key] for key in zero)
        and reported['wall_millis']<=actual['wall_millis'],
        'F4_PRODUCTION_INCLUSIVE_ACTUAL_CANARY_COST_NOT_RESERVATION_OR_ESTIMATE')
    credit={key:actual[key] for key in zero}
    count=response=0
    rows=shared.db.execute('SELECT * FROM reservations WHERE kind=\'get\' AND cycle=? '
        'ORDER BY started_ms,id',(initial['cycle_sha256'],)).fetchall()
    linked=[]
    for row in rows:
        link=shared.db.execute('SELECT * FROM f4_finite_links WHERE token=?',(row['id'],)).fetchone()
        cost=daily.costs(**json.loads(row['actual'])) if row['actual'] is not None else None
        limits=daily.costs(**json.loads(row['reserved']))
        require(row['state']=='SETTLED' and row['day']==work['day']
            and row['id']==sha(encoded([shared.binding,'get',row['cycle'],row['item'],row['ordinal']]))
            and link is not None and link['finite_token']==WORKER_TOKEN
            and link['state']=='RESPONSE_DEBITED' and cost is not None
            and cost['requests']==1 and cost['response_bytes']==link['response_bytes']
            and all(cost[key]==0 for key in ('cpu_millis','read_bytes','output_bytes','wall_millis'))
            and all(cost[key]<=limits[key] for key in daily.CAPS),
            'F4_PRODUCTION_PAID_CANARY_GET_ORIGINAL_FINITE_RESPONSE_LINK')
        linked.append((link['before_gets'],link['response_before'],cost))
    for before_gets,response_before,cost in sorted(linked,key=lambda value:value[0]):
        require(before_gets==count and response_before==response,
            'F4_PRODUCTION_EXACT_CANARY_FINITE_GET_RESPONSE_PREFIX')
        count+=1;response+=cost['response_bytes']
        for key in credit:credit[key]+=cost[key]
    original=db.execute('SELECT stage,kind,state,source_sha,gets,response FROM reservations '
        'WHERE token=?',(WORKER_TOKEN,)).fetchone()
    from tools.okx_overnight import f4dated_authority as dated
    financial_source=dated.financial_source(db,token=WORKER_TOKEN,executable_sha256=config['source_zip_sha256'])
    require(original is not None and tuple(original[:4])==('F4','WORKER','PENDING',
            financial_source) and original[4]>=count and original[5]>=response,
        'F4_PRODUCTION_PAID_GET_COUNTERS_STILL_CHARGED_IN_ORIGINAL_WORKER')
    # Prior UTC days are not charged to today's report: no carry or credit.
    return credit if work['day']==clock//daily.DAY else zero


def admitted_report(config,db,shared,*,manifest_pin,registration=None):
    """Reprice ALL fourteen terms against refreshed original headrooms."""
    original=doc(CONTROL/'f4-production-completion-20261118-v1/authority.json' if CONTEXT else ROOT/'authority.json')
    current=finite.status(db,binding=config['activation_binding'],now_ms=now_ms())
    reserved=db.execute('SELECT stage,kind,state,source_sha,reserved FROM reservations WHERE token=?',
        (WORKER_TOKEN,)).fetchone()
    from tools.okx_overnight import f4dated_authority as dated
    financial_source=dated.financial_source(db,token=WORKER_TOKEN,executable_sha256=config['source_zip_sha256'])
    require(reserved is None or tuple(reserved[:4])==('F4','WORKER','PENDING',financial_source),
        'F4_PRODUCTION_ONLY_OWN_PENDING_ORIGINAL_ENVELOPE')
    own=finite.costs() if reserved is None else finite.costs(**json.loads(reserved[4]))
    if CONTEXT and CONTEXT['name'] in f4r_context.CPU_CONTEXTS:
        from tools.okx_overnight import f4cpu
        own=f4cpu.worker_limit(db)
    # Own pending WORKER is already charged; do not double-subtract its hold
    # when rechecking that same original envelope. Other holds stay charged.
    stage=current['per_stage']['F4'];cap=current['effective_stage_caps']['F4']
    f4=finite.costs(cpu_millis=cap[0]-stage['cpu_millis']+own['cpu_millis'],
        read_bytes=cap[1]-stage['read_bytes']+own['read_bytes'],
        output_bytes=cap[2]-stage['output_bytes']+own['output_bytes'],
        requests=finite.CAPS['requests']-current['charged']['requests']+own['requests'],
        response_bytes=finite.CAPS['response_bytes']-current['charged']['response_bytes']+own['response_bytes'])
    f4={k:min(v,current['caps'][k]-current['charged'][k]+own[k]) for k,v in f4.items()}
    whole={k:original['whole_amended_before'][k]+current['charged'][k]
        -original['original_ledger_before']['charged'][k] for k in packet.WHOLE_CAPS}
    whole_remaining=finite.costs(**{k:packet.WHOLE_CAPS[k]-whole[k]+own[k] for k in whole})
    clock=now_ms();today=shared.report(now_ms=clock);remaining={k:today['caps'][k]-today['charged'][k]
        for k in daily.costs()}
    if registration is not None:
        from tools.okx_overnight.f_finish_f4_worker import work_lease
        require(registration.get('mode') in {'canary','scheduled'}
            and registration.get('finite_token')==WORKER_TOKEN
            and all(registration.get(key)==config.get(key) for key in
                ('activation_binding','scope_sha256','source_zip_sha256')),
            'F4_PRODUCTION_SAME_REGISTERED_PENDING_WORK_ONLY')
        hold=json.loads(work_lease(shared,registration,now_ms=clock)['reserved'])
        for k in remaining:remaining[k]+=hold[k]
        if not (CONTEXT and CONTEXT['name'] in f4r_context.SPLIT_CONTEXTS):
            paid=paid_canary_credit(config,db,shared,registration,manifest_pin=manifest_pin,clock=clock)
            for k in remaining:remaining[k]+=paid[k]
    terms=doc(ROOT/'qualified-costs.json')
    pins=dict(terms['pins'],source_sha256=config['source_zip_sha256'],manifest_sha256=manifest_pin)
    from tools.okx_overnight.f4_production18_costs import authenticate_pins
    authenticate_pins(config,pins)
    m4=CONTEXT and CONTEXT['name'] in f4r_context.SPLIT_CONTEXTS
    utc=uses_utc_contract(config)
    require(not utc or m4,'F4_PRODUCTION_UTC_REQUIRES_SEPARATE_CYCLE_CONTEXT')
    day_args=(fit.utc_arguments(terms=terms['terms'],pins=pins,
        transactions=terms.get('transactions'),caps=today['caps'],remaining=remaining,
        now_ms=clock,deadline_ms=int(DEADLINE*1000),
        first_mode=registration['mode'] if registration is not None else 'canary') if utc else
        dict(daily_remaining=daily.costs(**today['caps']) if m4 else remaining,
            available_wall_millis=max(0,int((DEADLINE-time.time()-180)*1000))))
    result=fit.screen(terms=terms['terms'],pins=pins,scope=fit.SCOPE,
        f4_remaining=f4,whole_remaining=whole_remaining,
        **day_args,temp_cap_bytes=4*GIB)
    fit.require_fit(result)
    if m4:
        from tools.okx_overnight.f4_m4_day import cycle_price,fits
        mode=registration['mode'] if registration is not None else 'canary'
        bound=(result['utc_day_plan']['transaction_bounds'][mode] if utc else
            cycle_price(result['priced_subset_with_margin']))
        if utc:
            limits=cycle_work_limits(config,mode,expected=bound)
            require(registration is None or registration['work_limits']==limits,
                'F4_PRODUCTION_REGISTERED_LEASE_MATCHES_ATTRIBUTED_CONFIG')
        require(fits(bound,remaining,
            now_ms=clock,deadline_ms=int(DEADLINE*1000)),
            'F4_M4_ACTUAL_SINGLE_CYCLE_DAY_HEADROOM_NO_CANARY_CREDIT')
    return result


def prepare_shared(config):
    """Explicit first creation only; never a fresh day/reset on resumption."""
    if CONTEXT:
        require(SHARED.is_dir() and (SHARED/'baseline.json').is_file() and not STAGE.exists(),
            'F4R_EXISTING_SHARED_LEDGER_BASELINE_NEW_STAGE2_ONLY')
        with shared_open(config) as shared:
            state=shared.report(now_ms=now_ms())
            require(state['pending_reservations']==0 and state['stop_reason'] is None
                and state['historical_stop_acknowledged'],'F4R_BOTH_OLD_CLOSEOUTS_AND_ACK_REQUIRED')
        STAGE.mkdir(mode=0o700)
        return sha(read(SHARED/'baseline.json'))
    require(not SHARED.exists() and not STAGE.exists(),
        'F4_PRODUCTION_NO_OLD_LEDGER_OR_STAGE_ADOPTION')
    SHARED.mkdir(mode=0o700);STAGE.mkdir(mode=0o700)
    with daily.DailyLedger(SHARED/'ledger.sqlite',
            binding=dual.binding(config['activation_binding'],config['scope_sha256']),
            policy_digest=dual.policy(config['scope_sha256']),now_ms=now_ms()) as shared:
        Registry(shared,activation=config['activation_binding'],scope=config['scope_sha256'])
    baseline=dict(schema='HMD_F4_IMMUTABLE_GROWTH_BASELINE_V1',
        activation_binding=config['activation_binding'],scope_sha256=config['scope_sha256'],
        allocation_bytes=allocation()['output_bytes'])
    exclusive_json(SHARED/'baseline.json',baseline)
    return sha(read(SHARED/'baseline.json'))


def carry_scheduled_prep(meter,shared,reg,pin,*,clock):
    """Continue the SAME Work meter after its real scheduled wait.

    CPU/rchar begin at this process, but prep's settled measurements remain
    charged. Wall begins at original Work admission, not at timer execution.
    Lowering the allocation baseline includes disjoint prep + later growth;
    max(prep output, later output) alone would lose one of those allocations.
    """
    from tools.okx_overnight.f_finish_f4_worker import work_lease
    row=work_lease(shared,reg,now_ms=clock)
    receipt=doc(STAGE/'scheduled/pre-trigger-host-cost.json',MIB)
    require(set(receipt)=={'actual','registration_sha256','original_same_work_token','trigger_reference'}
        and receipt['registration_sha256']==pin
        and receipt['original_same_work_token']==reg['daily_work_token']
        and receipt['trigger_reference']==reg['scheduled_trigger_reference'],
        'F4_PRODUCTION_ORIGINAL_SCHEDULED_PREPARATION_RECEIPT')
    actual=daily.costs(**receipt['actual'])
    require(actual['requests']==actual['response_bytes']==0
        and actual['wall_millis']<=clock-row['started_ms']
        and all(actual[key]<=reg['work_limits'][key] for key in daily.CAPS)
        and actual['output_bytes']<=meter.baseline,
        'F4_PRODUCTION_PREPARATION_COST_INSIDE_SAME_ORIGINAL_WORK')
    meter.started=row['started_ms']/1000
    meter.deadline=min(DEADLINE,row['deadline_ms']/1000+60)
    meter.baseline-=actual['output_bytes']
    meter.charge_external('cpu_millis',actual['cpu_millis'])
    meter.charge_external('read_bytes',actual['read_bytes'])
    meter.guard(force=True)


def restore_origin(meter,config,reg):
    """New scheduled host process reuses only its initial registration pin."""
    phases=bounds.HostPhases(guard=meter.guard,charge=meter.charge)
    with phases.phase('canonical_reuse') as phase:
        path=ORIGIN;phase.charge('read_bytes',path.stat().st_size)
        raw=read(path,4*MIB)
        require(sha(raw)==reg['canonical_origin_sha256'],
            'F4_PRODUCTION_SCHEDULED_HOST_ORIGINAL_ORIGIN_PIN')
        seen=bounds.origin_inodes(json.loads(raw),STORAGE,config['manifest_sha256'],guard=phase.guard)
    meter.install_origin(seen)


def run_cycle(mode):
    """Capture final host costs even for a refusal BEFORE host start intent.

    Unknown worker cost retains its full reservation, never an invented zero
    or a retry. The exception and all original evidence remain unchanged.
    """
    progress={}
    if CONTEXT and CONTEXT['name'] in f4r_context.SPLIT_CONTEXTS:
        from tools.okx_overnight.f4_host_profile import enforce
        progress['actual_host_profile']=enforce()
        folder=STAGE/mode
        if folder.is_dir():exclusive_json(folder/'actual-host-profile.json',progress['actual_host_profile'])
    try:return _run_cycle(mode,progress)
    except BaseException as exc:
        folder=STAGE/mode
        if folder.is_dir() and not (folder/'failure-final-cost.json').exists():
            meter=progress.get('meter')
            snapshot=None
            if meter is not None:
                snapshot=meter.snapshot()
            exclusive_json(folder/'failure-final-cost.json',dict(
                schema='HMD_F4_FAILED_HOST_INCLUSIVE_COST_RETAINED_V1',
                observed_ms=now_ms(),error_type=type(exc).__name__,reason=str(exc)[:300],
                host_measured=snapshot,finite_token=WORKER_TOKEN,
                worker_cost_basis='FULL_RESERVATION_RETAINED_UNLESS_AUTHENTICATED_ACTUAL_TERMINAL',
                holds_retained=True,automatic_retry=False))
        raise


def _run_cycle(mode,progress):
    """Actual finite worker -> actual users -> CAS, under ONE WORKER hold."""
    require(mode in {'canary','scheduled'},'F4_PRODUCTION_EXACT_FINITE_CYCLE')
    normal_slot();config=approved_config();db=original_db()
    with shared_open(config) as shared:
        folder=STAGE/mode
        require(not (folder/'host-cycle-intent.json').exists(),
            'F4_PRODUCTION_NO_REPLAY_OR_AUTOMATIC_RETRY')
        if mode=='scheduled':
            reg=doc(folder/'registration.json');pin=sha(read(folder/'registration.json'))
            limits=reg['work_limits']
        else:
            limits=cycle_work_limits(config,mode)
        meter=HostMeter(limits,DEADLINE);progress['meter']=meter;active={}
        def guard():
            meter.guard();lease_guard(config,db,shared)
            if active:
                from tools.okx_overnight.f_finish_f4_worker import work_lease
                work_lease(shared,active['reg'],now_ms=now_ms())
        guard();activation.host()
        if mode=='canary':
            reg,pin=register_cycle(mode,config,db,shared,meter)
            if 'actual_host_profile' in progress:
                exclusive_json(folder/'actual-host-profile.json',progress['actual_host_profile'])
        else:
            from tools.okx_overnight.f_finish_f4_worker import work_lease
            work_lease(shared,reg,now_ms=now_ms())
            restore_origin(meter,config,reg)
            carry_scheduled_prep(meter,shared,reg,pin,clock=now_ms())
        active['reg']=reg
        meter.deadline=min(DEADLINE,reg['work_deadline_ms']/1000+60)
        report=admitted_report(config,db,shared,manifest_pin=reg['manifest_sha256'],registration=reg)
        command=frozen_bootstrap(config['source_zip_sha256'],reg['relative_folder'],pin)
        def admit():
            guard();activation.host()
            require(sha(read(STORAGE/'_primus_metadata/release_manifest.json'))==reg['manifest_sha256'],
                'F4_PRODUCTION_EXACT_OWN_MANIFEST_NO_EXTERNAL_AUTOFOLLOW')
            admitted_report(config,db,shared,manifest_pin=reg['manifest_sha256'],registration=reg)
        try:
            result=controller.execute(folder,source=Path(config['source_path']),command=command,
                registration_pin=pin,db=db,shared=shared,activation=config['activation_binding'],
                token=WORKER_TOKEN,guard=guard,charge=meter.charge,external_charge=meter.charge_external,
                admit=admit,whole_fit=report)
            terminal=doc(folder/'terminal.json',64*MIB)
            progress=doc(folder/'worker-progress.json')
            require(progress['container_id']==terminal['container_id']
                and progress['registration_sha256']==pin
                and progress['source_zip_sha256']==config['source_zip_sha256'],
                'F4_PRODUCTION_ACTUAL_FINAL_WORKER_COST_BINDING')
            measured=progress['measured']
            meter.charge_external('cpu_millis',math.ceil(terminal['cpu_seconds_upper_bound']*1000))
            meter.charge_external('read_bytes',measured['read_decode_bytes']+512*1024)
            actual=meter.guard(force=True)
            # Host freeze, source audit, publication, installed-user units and
            # controller probes are included before the next day-work exists.
            sizes=allocation(meter.canonical_inodes);baseline=doc(SHARED/'baseline.json')['allocation_bytes']
            settled=shared.settle(reg['daily_work_token'],actual=actual,
                growth_bytes=max(0,sizes['output_bytes']-baseline),now_ms=now_ms())
            exclusive_json(folder/'inclusive-host-settlement.json',dict(actual=actual,
                settlement=settled,measured=measured,host_meter_basis='ACTUAL_HOST_PLUS_EXPLICIT_WORKER_AND_USER',
                original_finite_worker_still_pending=True,manifest_sha256=result['manifest_sha256']))
            print(json.dumps(result,sort_keys=True),flush=True)
        except BaseException as exc:
            failure=folder/'production-failure.json'
            if not failure.exists():exclusive_json(failure,dict(status='STOP_RETAINED_NO_RETRY',
                error_type=type(exc).__name__,reason=str(exc)[:300],original_holds_retained=True))
            raise
        finally:db.close()


def registration_deadline(work_deadline_ms):
    """Whole seconds survive BOTH original JSON decoders without Decimal drift.

    Floor, never round up: the finalization allowance remains <=60seconds
    and neither the existing work lease nor the fixed night end is extended.
    Do not weaken worker.registration or the financial precise JSON decoder.
    """
    require(type(work_deadline_ms) is int and 0<work_deadline_ms<=DEADLINE*1000,
        'F4_PRODUCTION_EXACT_EXISTING_WORK_CLOCK')
    return min(DEADLINE,work_deadline_ms//1000+60)


def register_cycle(mode,config,db,shared,meter,*,schedule_reference=None):
    """Reserve original day-work BEFORE old-data freeze and native IO."""
    precreate_shape(config,mode)
    folder=STAGE/mode
    require(not folder.exists(),'F4_PRODUCTION_ONE_NEW_CYCLE_FOLDER')
    folder.mkdir(mode=0o700);(folder/'wire').mkdir(mode=0o700)
    canary=None
    manifest=config['manifest_sha256']
    if mode=='scheduled':
        canary=doc(STAGE/'host-canary/cycle-publication.json')
        manifest=canary['manifest_sha256']
        require(sha(read(STORAGE/'_primus_metadata/release_manifest.json'))==manifest,
            'F4_PRODUCTION_ONLY_OWN_CANARY_MANIFEST_SUCCESSOR')
    cycle_id=sha(encoded([config['source_zip_sha256'],manifest,mode,now_ms(),WORKER_TOKEN]))
    ledger=dual.CommissionLedger(shared,db,activation=config['activation_binding'],token=WORKER_TOKEN,
        scope=config['scope_sha256'],now_ms=now_ms())
    work=ledger.reserve(kind='work',cycle=cycle_id,item=config['source_zip_sha256'],
        limits=cycle_work_limits(config,mode),now_ms=now_ms())
    meter.deadline=min(DEADLINE,work['deadline_ms']/1000+60)
    origins=ORIGIN
    phases=bounds.HostPhases(guard=meter.guard,charge=meter.charge)
    if mode=='canary':
        require(not origins.exists(),'F4_PRODUCTION_INITIAL_ORIGIN_CAPTURE_ONCE')
        with phases.phase('canonical_origin') as phase:
            origin=bounds.canonical_seen(STORAGE,config['manifest_sha256'],guard=phase.guard,charge=phase.charge)
            raw=encoded(origin);require(len(raw)<=4*MIB,'F4_PRODUCTION_BOUNDED_INITIAL_ORIGIN_RECEIPT')
            phase.charge('output_bytes',len(raw));exclusive_bytes(origins,raw)
            # A bridged receipt intentionally keeps OLD nodes inside its
            # unchanged inner evidence, not a relabelled top-level inventory.
            seen=bounds.origin_inodes(origin,STORAGE,config['manifest_sha256'],guard=phase.guard)
    else:
        with phases.phase('canonical_reuse') as phase:
            first=doc(STAGE/'canary/registration.json',65536)
            phase.charge('read_bytes',origins.stat().st_size);raw=read(origins,4*MIB)
            require(sha(raw)==first['canonical_origin_sha256']
                and first['manifest_sha256']==config['manifest_sha256'],
                'F4_PRODUCTION_INITIAL_ORIGIN_PIN_NOT_OWN_CANARY_NEW_DATA')
            seen=bounds.origin_inodes(json.loads(raw),STORAGE,config['manifest_sha256'],guard=phase.guard)
    origin_pin=sha(raw);meter.install_origin(seen)
    observed=now_ms()
    plan,proof,_,_=cycle.freeze(STORAGE,now_ms=observed,guard=meter.guard,
        charge=meter.charge,emit=lambda v:None,manifest_sha256=manifest,
        **(dict(metrics_bootstrap_proof=config['source_gap_probe_proof'])
            if mode=='canary' and CONTEXT and CONTEXT['name'] in f4r_context.GAP_CONTEXTS else {}))
    exclusive_json(folder/'request-plan.json',plan);exclusive_json(folder/'host-input-proof.json',proof)
    baseline=doc(SHARED/'baseline.json')
    stamp=STORAGE.stat()
    reg=dict(schema='HMD_F4_FINITE_CONTAINER_SESSION_V1',mode=mode,
        relative_folder=folder.relative_to(CONTROL).as_posix(),
        source_zip_sha256=config['source_zip_sha256'],manifest_sha256=manifest,
        finite_token=WORKER_TOKEN,activation_binding=config['activation_binding'],
        scope_sha256=config['scope_sha256'],daily_work_token=work['token'],cycle_sha256=cycle_id,
        growth_baseline_sha256=sha(read(SHARED/'baseline.json')),
        growth_baseline_bytes=baseline['allocation_bytes'],
        # Worker never creates the host's borrowed OLD payload shadow. Its
        # existing raw allocator baseline remains in that SAME raw basis.
        allocation_baseline_bytes=allocation()['output_bytes'],
        canonical_origin_sha256=origin_pin,
        request_plan_sha256=sha(read(folder/'request-plan.json')),
        phase_started_epoch=FIRST,
        deadline_epoch=registration_deadline(work['deadline_ms']),
        work_limits=cycle_work_limits(config,mode),work_deadline_ms=work['deadline_ms'],
        boot_id=Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
        storage_identity=[stamp.st_dev,stamp.st_ino],
        host_namespaces={key:os.readlink('/proc/self/ns/'+key) for key in ('net','pid','ipc')},
        plan_clock_ms=observed,
        container_name=container_name(mode))
    if mode=='canary' and CONTEXT and CONTEXT['name'] in f4r_context.GAP_CONTEXTS:
        reg['source_gap_probe_proof']=config['source_gap_probe_proof']
    if mode=='scheduled':
        completed=doc(STAGE/'canary/host-cycle-result.json')
        reg.update(canary_publication_sha256=sha(read(STAGE/'host-canary/cycle-publication.json')),
            canary_host_result_sha256=sha(read(STAGE/'canary/host-cycle-result.json')),
            canary_completed_ms=completed['completed_ms'],
            scheduled_not_before_ms=max(now_ms()+60000,completed['completed_ms']+60000),
            scheduled_trigger_reference=schedule_reference)
    from tools.okx_overnight.f_finish_f4_worker import registration
    registration(reg,relative=reg['relative_folder'],now=time.time())
    exclusive_json(folder/'registration.json',reg)
    return reg,sha(read(folder/'registration.json'))


if __name__=='__main__':
    require(len(sys.argv)==2,'F4_PRODUCTION_EXPLICIT_ONE_MODE')
    run_cycle(sys.argv[1])
