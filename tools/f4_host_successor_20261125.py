"""Separately qualified HOST successor; qualified worker ZIP stays immutable.

One approved renewal, complete admission and unused canary in the SAME PID.
No implicit execution, retry, ledger migration, consumer install or fetch.
"""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import resource
import signal
import time
from types import SimpleNamespace
from tools import f4_host_recovery_20261125 as r

MODULE = 'tools/f4_host_successor_20261125.py'
CONFIG = 'configs/okx_f4_host_prestart_renewal_20261125.json'
MIB, GIB = 1024**2, 1024**3


def now(): return int(time.time()*1000)
def doc(path): return json.loads(r.read(path))


def pending(db):
    from tools.okx_overnight import f_finish_budget as f, f4cache_prefreeze as old
    body, pin = r.authority(db)
    f._meta(db, old.BINDING, now())
    row = db.execute('SELECT kind,state,reserved,source_sha,gets,response FROM reservations WHERE token=?',
                     (r.TOKEN,)).fetchone()
    r.require(row is not None and row[:2] == ('PREP','PENDING')
        and json.loads(row[2]) == r.PREP and row[3] == body['source_sha256']
        and 0 <= row[4] <= 20 and 0 <= row[5] <= r.PREP['response_bytes'],
        'HOST_SUCCESSOR_EXACT_ADDITIVE_PENDING_PREP')
    r.require(db.execute("SELECT token FROM reservations WHERE state='PENDING' ORDER BY token").fetchall()
        == sorted([(r.TOKEN,),(r.WORKER,)]), 'HOST_SUCCESSOR_ONLY_TWO_APPROVED_PENDING_HOLDS')
    return body, pin


class RenewalMeter:
    """Dual debit for HOST PREP, never a new financial WORKER/link generation.

    The existing f4_finite_links table remains exclusively the unchanged
    qualified worker's historical allowlist. These new HOST PREP admissions
    have their own fsynced intent/debit/response journal, checked before
    canary and every subsequent host action; shared GET rows and finite
    counters are NOT omitted, refunded, reset or disguised as WORKER traffic.
    A partial cross-ledger transition stops; this class never retries it.
    """
    def __init__(self,shared,finite,folder):
        from tools.okx_overnight import f4r_stop
        r.require(shared.binding==f4r_stop.SHARED_BINDING and shared.policy==f4r_stop.SHARED_POLICY,
                  'HOST_RENEWAL_SAME_ORIGINAL_SHARED_SCOPE')
        self.shared,self.db,self.finite,self.folder=shared,shared.db,finite,folder

    def _row(self,stamp):
        from tools.okx_overnight import f_finish_budget as f,f4cache_prefreeze as old
        f._meta(self.finite,old.BINDING,stamp)
        row=self.finite.execute('SELECT state,reserved,gets,response FROM reservations WHERE token=?',
                                (r.TOKEN,)).fetchone()
        r.require(row is not None and row[0]=='PENDING' and json.loads(row[1])==r.PREP,
                  'HOST_RENEWAL_LIVE_EXACT_PREP')
        return row

    def reserve(self,*,kind,cycle,item,limits,now_ms):
        from tools.okx_overnight import f_finish_budget as f,f4cache_prefreeze as old
        from tools.okx_overnight.authority import exclusive_json
        row=self._row(now_ms)
        r.require(kind=='get' and limits['requests']==1 and row[2]<20
            and 0<limits['response_bytes']<=r.PREP['response_bytes']-row[3]
            and all(limits[k]==0 for k in ('cpu_millis','read_bytes','output_bytes','wall_millis')),
            'HOST_RENEWAL_EXACT_BOUNDED_GET_BEFORE_TRANSPORT')
        result=self.shared.reserve(kind=kind,cycle=cycle,item=item,limits=limits,now_ms=now_ms)
        token=result['token']
        exclusive_json(self.folder/(token+'-intent.json'),dict(shared=result,finite_token=r.TOKEN,
            before_gets=row[2],before_response=row[3],worker_token_unchanged=r.WORKER))
        f.note_get(self.finite,binding=old.BINDING,token=r.TOKEN,now_ms=now_ms)
        exclusive_json(self.folder/(token+'-admitted.json'),dict(finite_gets=row[2]+1))
        return result

    def defer_get(self,token,**kwargs): return self.shared.defer_get(token,**kwargs)

    def settle(self,token,*,actual,growth_bytes,now_ms):
        from tools.okx_overnight import f_finish_budget as f,f4cache_prefreeze as old
        from tools.okx_overnight.authority import exclusive_json
        row=self._row(now_ms);intent=doc(self.folder/(token+'-intent.json'))
        r.require(intent['finite_token']==r.TOKEN and intent['shared']['token']==token
            and doc(self.folder/(token+'-admitted.json'))['finite_gets']==row[2]
            and row[2]==intent['before_gets']+1 and row[3]==intent['before_response']
            and actual['requests']==1 and 0<=actual['response_bytes']
            <=intent['shared']['limits']['response_bytes']
            and all(actual[k]==0 for k in ('cpu_millis','wall_millis','read_bytes','output_bytes')),
            'HOST_RENEWAL_EXACT_ONE_RESPONSE_NO_REPLAY')
        f.note_response(self.finite,binding=old.BINDING,token=r.TOKEN,
                        size=actual['response_bytes'],now_ms=now_ms)
        result=self.shared.settle(token,actual=actual,growth_bytes=growth_bytes,now_ms=now_ms)
        exclusive_json(self.folder/(token+'-settled.json'),dict(actual=actual,result=result,
            finite_response=row[3]+actual['response_bytes']))
        return result


def candidate_config():
    from tools.okx_overnight import f4fit_renewal as renewal
    from tools.okx_overnight.f4gap_runtime import authenticate_probe
    original=authenticate_probe(now_ms=now(),revalidate_before_capture=True)
    return dict(schema='HMD_F4_HOST_PRESTART_RENEWAL_CONFIG_V1',
        proposal_sha256=r.PROPOSAL,worker_zip_sha256=r.ZIP,finite_prep_token=r.TOKEN,
        original60_proof_sha256=r.sha(r.encoded(original)),requests=renewal.items(),
        first_epoch=r.FIRST,prep_end_epoch=r.PREP_END,deadline_epoch=r.DEADLINE,
        max_gets=20,max_response_bytes=r.PREP['response_bytes'])


def renewal_policy():
    from tools.okx_overnight import f4cache_prefreeze as old
    return SimpleNamespace(PROPOSAL=r.PROPOSAL,TOKEN=r.TOKEN,PREP=r.PREP,
        BINDING=old.BINDING,FIRST=r.FIRST,DEADLINE=r.DEADLINE)


@contextmanager
def proof_policy():
    from tools.okx_overnight import f4fit_renewal as renewal
    before=renewal.a
    renewal.a=renewal_policy()
    try: yield renewal
    finally: renewal.a=before


def authenticate(*,db,shared):
    """Rebuild every private native receipt and BOTH exact debit trails."""
    from collectors.okx.client import decode_envelope
    from tools.okx_overnight import f4gap_probe as probe
    from tools.okx_overnight.f4gap_runtime import authenticate_probe
    folder=r.RECOVERY/'renewal';cfg=doc(folder/'config.json')
    r.require(cfg==candidate_config(), 'HOST_RENEWAL_CONFIG_JOINS_ORIGINAL_SIXTY')
    original=authenticate_probe(now_ms=now(),revalidate_before_capture=True)
    records=[];response=0
    for number,item in enumerate(cfg['requests'],1):
        value=doc(folder/('observation-'+str(number)+'.json'));token=value['wire_token']
        wire=folder/'wire'/token
        request,receipt=doc(wire/'request.json'),doc(wire/'received.json')
        raw=r.read(wire/'response.bin',131072)
        r.require((request['path'],request['params'])==(item['path'],item['params'])
            and receipt['request_sha256']==r.sha(r.encoded(request)) and receipt['http_status']==200
            and receipt['response_sha256']==r.sha(raw) and receipt['bytes']==len(raw),
            'HOST_RENEWAL_FSYNCED_NATIVE_BYTES')
        link=doc(folder/'links'/(token+'-intent.json'))
        admitted=doc(folder/'links'/(token+'-admitted.json'))
        settled=doc(folder/'links'/(token+'-settled.json'))
        row=shared.db.execute('SELECT kind,state,actual,cycle,item FROM reservations WHERE id=?',(token,)).fetchone()
        from tools.okx_overnight.n04_wire import digest
        r.require(row is not None and tuple(row[:2])==('get','SETTLED')
            and json.loads(row['actual'])==settled['actual']
            and settled['actual']['requests']==1 and settled['actual']['response_bytes']==len(raw)
            and row['cycle']==r.sha(r.encoded(cfg)) and row['item']==digest([item['path'],item['params']])
            and link['finite_token']==r.TOKEN and link['shared']['token']==token
            and link['before_gets']==number-1 and link['before_response']==response
            and admitted['finite_gets']==number and settled['finite_response']==response+len(raw),
            'HOST_RENEWAL_SHARED_AND_FINITE_PREFIX_EXACT')
        normalized=probe.inspect(item,dict(rows=decode_envelope(raw),raw=raw,receipt=receipt,token=token))
        r.require(r.encoded(value)==r.encoded(normalized), 'HOST_RENEWAL_RENORMALIZED_NO_GET')
        records.append(value);response+=len(raw)
    row=db.execute('SELECT gets,response FROM reservations WHERE token=?',(r.TOKEN,)).fetchone()
    r.require(row==(20,response), 'HOST_RENEWAL_EXACT_FINITE_COUNTERS')
    value=doc(folder/'source-proof.json')
    with proof_policy() as renewal:
        rebuilt=renewal.proof(records,now_ms=value['observed_ms'],original=original)
    r.require(r.encoded(rebuilt)==r.encoded(value) and value['observed_ms']<=now(),
              'HOST_RENEWAL_EXACT_REBUILT_PROOF')
    return value


def renew(db,shared):
    from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
    from tools.okx_overnight import f4fit_renewal as renewal,f4gap_probe as probe,n04_budget as daily
    from tools.okx_overnight.f4gap_runtime import authenticate_probe
    r.require(r.NOT_BEFORE*1000<=now()<(r.PREP_END-480)*1000, 'HOST_RENEWAL_EXACT_NEW_UTC_PREP_WINDOW')
    cfg=candidate_config();raw=r.read(r.REPO/CONFIG)
    r.require(json.loads(raw)==cfg and r.call(['git','show','HEAD:'+CONFIG])==raw,
              'HOST_RENEWAL_SEPARATELY_COMMITTED_EXACT_CONFIG')
    row=db.execute('SELECT gets,response FROM reservations WHERE token=?',(r.TOKEN,)).fetchone()
    r.require(row==(0,0), 'HOST_RENEWAL_ONE_UNUSED_ALLOCATION_NO_RETRY')
    state=shared.report(now_ms=now())
    r.require(state['pending_reservations']==0 and not state['stop_reason'], 'HOST_RENEWAL_SHARED_CLEAN')
    folder=r.RECOVERY/'renewal';folder.mkdir(mode=0o700)
    (folder/'wire').mkdir(mode=0o700);(folder/'links').mkdir(mode=0o700)
    exclusive_bytes(folder/'config.json',raw)
    started=now()
    work=shared.reserve(kind='work',cycle=r.sha(r.encoded(cfg)),item=r.sha(b'HOST-PRESTART-RENEWAL'),
        limits=daily.costs(cpu_millis=100000,read_bytes=64*MIB,output_bytes=32*MIB,wall_millis=300000),now_ms=started)
    exclusive_json(folder/'intent.json',dict(work=work,started_ms=started,finite_token=r.TOKEN,retry=False))
    end=min(work['deadline_ms'],(r.PREP_END-180)*1000)
    def guard(response_bound=0):
        r.require(now()<end and resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024<2*GIB,
                  'HOST_RENEWAL_LIVE_WALL_MEMORY_BOUND')
        r.require(r.sha(r.read(Path('/mnt/primus_market_data_01/primus/historical-market-data/storage/_primus_metadata/release_manifest.json')))
            ==r.MANIFEST, 'HOST_RENEWAL_NO_REPIN')
    def growth():
        return state['growth_highwater_bytes']+sum(p.stat().st_blocks*512 for p in folder.rglob('*') if p.is_file())
    wire=renewal.Wire(ledger=RenewalMeter(shared,db,folder/'links'),root=folder/'wire',
        cycle=r.sha(r.encoded(cfg)),clock_ms=now,guard=guard,growth=growth)
    records=[]
    for number,item in enumerate(cfg['requests'],1):
        latest=shared.db.execute('SELECT last_get_ms FROM meta').fetchone()[0]
        delay=max(0,((latest or 0)+1011-now())/1000)
        if delay:time.sleep(delay)
        guard();result=wire.get(item['path'],item['params']);value=probe.inspect(item,result)
        records.append(value);exclusive_json(folder/('observation-'+str(number)+'.json'),value)
    original=authenticate_probe(now_ms=now(),revalidate_before_capture=True)
    with proof_policy() as renewal:value=renewal.proof(records,now_ms=now(),original=original)
    exclusive_json(folder/'source-proof.json',value)
    authenticated=authenticate(db=db,shared=shared)
    actual=dict(work['limits'],wall_millis=now()-started)
    result=shared.settle(work['token'],actual=actual,growth_bytes=growth(),now_ms=now())
    exclusive_json(folder/'completion.json',dict(status='ONE_NEW_HOST_PREP_RENEWAL_PASS',
        work_settlement=result,proof_sha256=r.sha(r.encoded(value)),old_renewal_preserved=True))
    return authenticated


def allowed_config(old,new):
    r.require(set(new)==set(old)|{'host_prestart_recovery'},'HOST_CONFIG_EXACT_ALLOWED_FIELD_SET')
    r.require({k:v for k,v in new.items() if k not in {'source_gap_probe_proof','host_prestart_recovery'}}
        =={k:v for k,v in old.items() if k!='source_gap_probe_proof'},
        'HOST_CONFIG_ONLY_RENEWAL_AND_RECOVERY_WITNESS_MAY_CHANGE')
    r.require(new['finite_token']==r.WORKER and new['source_zip_sha256']==r.ZIP
        and new['first_preparation_epoch']==r.FIRST and new['deadline_epoch']==r.DEADLINE
        and new['manifest_sha256']==r.MANIFEST, 'HOST_CONFIG_SAME_WORKER_PIN_CLOCKS')


def policy():
    from tools.okx_overnight import f4cache_prefreeze as old
    class HostPolicy:
        def __getattr__(self,name):return getattr(old,name)
    value=HostPolicy()
    value.PREP=r.PREP
    value.PRICING_PREP={k:old.PRICING_PREP[k]+r.PREP[k] for k in r.PREP}
    value.NEW=dict(cpu_millis=50200000,read_bytes=983547510784,output_bytes=34896609280,
                   requests=3220,response_bytes=2147384184)
    value.CAPS=dict(cpu_millis=260690367,read_bytes=4551061648692,output_bytes=192189300736,
                   requests=3331,response_bytes=2147946541)
    value.PREP_END=r.PREP_END
    value.DEADLINE=r.DEADLINE
    return value


def full_admission(config,db,shared,*,fresh=True):
    from tools.okx_overnight import f4_production18_control as ctl,f4full_pricing as pricing
    from tools.okx_overnight import f4cache_prefreeze as old,f4finish_fit as fit,f4_calendar_forecast as calendar
    from tools.okx_overnight import f4window_control as window
    from tools.okx_overnight.authority import exclusive_json
    prices=pricing.build(config,policy=old)  # Original qualified worker, no policy impersonation.
    new_policy=policy();prices['prep_debit']=dict(new_policy.PRICING_PREP)
    complete=fit.screen(finite_cycles=prices['finite_price'],modes=prices['modes'],
        prep=prices['prep_debit'],finalization=prices['finalization'],now_ms=now(),authority=new_policy)
    fit.require_fit(complete,authority=new_policy)
    state=shared.report(now_ms=now())
    six=lambda v:{k:v[k] for k in calendar.CAPS}
    packed=calendar.pack(finite=six(prices['finite_price']),
        modes={k:six(v['transaction']) for k,v in prices['modes'].items()},
        finalization=six(prices['finalization']),now_ms=now(),prep_wall_millis=180000 if fresh else 480000,
        deadline_ms=r.DEADLINE*1000,current_day_charged=state['charged'],split_finite=True,
        caps=old.DAY_CAPS,dated_caps=old.DATED_CAPS,mode_order=calendar.MODES,
        finite_costs=prices['transactions'])
    r.require(packed['status']=='FORECAST_PACKABLE_NOT_ADMISSION','HOST_SUCCESSOR_FULL_DATED_CALENDAR_FIT')
    first=packed['plan']['steps'][0]
    r.require(first['name']=='canary' and first['day']==now()//86400000,
              'HOST_SUCCESSOR_FRESH_RENEWAL_MUST_START_THIS_UTC_DAY')
    window.lifetime(prices)
    if fresh:
        window.ensure_live_window(config,now_ms=now())
        from tools.okx_overnight import f4_production18_runtime as runtime
        runtime.admitted_report(config,db,shared,manifest_pin=r.MANIFEST)
    r.require(all(prices['finite_price'][k]+prices['finalization'][k]
        +sum(v['transaction'][k] for v in prices['modes'].values())<=r.WORKER_LIMIT[k]
        for k in r.WORKER_LIMIT), 'HOST_SUCCESSOR_FULL_REMAINING_PIPELINE_INSIDE_UNCHANGED_WORKER_HOLD')
    exclusive_json(r.RECOVERY/('fresh-complete-admission.json' if fresh else 'before-renewal-complete-forecast.json'),dict(prices=prices,
        complete=complete,calendar=packed,old_worker_budget_unchanged=True))
    return complete


def commission():
    from tools.check_f4_host_runtime_20261125 import check_runtime
    check_runtime()  # FIRST commissioning operation in this exact process.
    from tools.okx_overnight import f4r_context as c
    r.require(os.environ.get(c.KEY)==c.PREFREEZE_NAME and os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_HOST_RECOVERY_APPROVED')=='approved',
        'HOST_SUCCESSOR_EXACT_OWNER_CONTEXT')
    from tools.okx_overnight import f4_production18_runtime as runtime,f4single_chain as chain
    from tools.okx_overnight import n04_budget as daily,f4r_stop,f_finish_budget as f,f4cache_prefreeze as old
    from tools.okx_overnight.authority import exclusive_json
    r.require(r.NOT_BEFORE<=time.time()<r.PREP_END-480, 'HOST_SUCCESSOR_NO_EARLY_OR_LATE_MARKET')
    r.require(doc(r.RECOVERY/'completion.json')['status']=='RECOVERY_PREP_RESERVED_OLD_WORKER_UNCHANGED',
              'HOST_SUCCESSOR_REAL_PREPARATION_REQUIRED')
    with r.financial_adapter(),chain.sequence():
        runtime.packet.WHOLE_CAPS=dict(r.WHOLE_CAPS)
        with runtime.original_db() as db,daily.DailyLedger(runtime.SHARED/'ledger.sqlite',
                binding=f4r_stop.SHARED_BINDING,policy_digest=f4r_stop.SHARED_POLICY,now_ms=now()) as shared:
            body,pin=pending(db)
            r.worker_row(db.execute('SELECT stage,kind,source_sha,state,reserved,actual,gets,response,fault '
                'FROM reservations WHERE token=?',(r.WORKER,)).fetchone())
            old_config=runtime.approved_config()
            # Full remaining pipeline must fit BEFORE spending the new20GET.
            # Then rebuild freshness and admission again after the ONE renewal.
            from tools.okx_overnight.f4_production18_control import qualified_source
            r.require(qualified_source()['source_zip_sha256']==r.ZIP,
                      'HOST_SUCCESSOR_LIVE_QUALIFIED_WORKER_BEFORE_GET')
            before=chain.cpu();chain.limit(60);signal.alarm(180)
            full_admission(old_config,db,shared,fresh=False)
            pre_cpu=chain.cpu()-before
            signal.alarm(0);r.require(pre_cpu<=60,'HOST_PRE_RENEWAL_ACTUAL_BOUND')
            resource.setrlimit(resource.RLIMIT_CPU,(chain.HARD_CPU,chain.HARD_CPU))
            before=chain.cpu();chain.limit(100);signal.alarm(300)
            proof=renew(db,shared)
            signal.alarm(0);r.require(chain.cpu()-before<=100,'HOST_RENEWAL_ACTUAL_100CPU')
            resource.setrlimit(resource.RLIMIT_CPU,(chain.HARD_CPU,chain.HARD_CPU))
            config=dict(old_config,source_gap_probe_proof=proof,host_prestart_recovery=dict(
                authority_sha256=pin,proposal_sha256=r.PROPOSAL,finite_prep_token=r.TOKEN,
                source_proof_sha256=r.sha(r.encoded(proof))))
            allowed_config(old_config,config)
            before=chain.cpu();chain.limit(60);signal.alarm(180)
            full_admission(config,db,shared)
            signal.alarm(0);r.require(pre_cpu+chain.cpu()-before<=60,'HOST_BOTH_ADMISSIONS_TOTAL_60CPU')
            resource.setrlimit(resource.RLIMIT_CPU,(chain.HARD_CPU,chain.HARD_CPU))
            actual=dict(r.PREP,requests=20,response_bytes=db.execute(
                'SELECT response FROM reservations WHERE token=?',(r.TOKEN,)).fetchone()[0])
            f.settle(db,binding=old.BINDING,token=r.TOKEN,actual=actual,outcome='PASS',now_ms=now())
            exclusive_json(r.RECOVERY/'preparation-settlement.json',dict(actual=actual,
                basis='FULL_APPROVED_RESOURCES_RETAINED_ACTUAL_NETWORK',worker_token_unchanged=True))
            # Keep the old config intact and atomically activate ONLY the two allowed fields.
            from tools.okx_overnight.authority import exclusive_bytes
            exclusive_bytes(r.RECOVERY/'successor-production-config.json',r.encoded(config))
            r.retain_rename(r.PACKET/'production-config.json',r.RECOVERY/'original-production-config.json',
                r.RECOVERY/'config-retention-intent.json')
            os.replace(r.RECOVERY/'successor-production-config.json',r.PACKET/'production-config.json')
            fd=os.open(r.PACKET,os.O_RDONLY|os.O_DIRECTORY)
            try:os.fsync(fd)
            finally:os.close(fd)
        runtime.run_cycle('canary')
    receipt=doc(r.STAGE/'canary/host-cycle-result.json')
    r.require(receipt['same_finite_worker_pending'] is True, 'HOST_SUCCESSOR_GENUINE_CANARY_RECEIPT')
    exclusive_json(r.PACKET/'slot-held-canary-completion.json',dict(
        status='ACTUAL_CANARY_EXIT0_SAME_SLOT_NOT_SECOND_MARKET_START',
        receipt_sha256=r.sha(r.read(r.STAGE/'canary/host-cycle-result.json'))))
    print(json.dumps(dict(status='ACTUAL_CANARY_COMPLETE_NOT_FULL_COMMISSIONING')))


if __name__=='__main__':
    import sys
    if sys.argv[1:]==['print-config']:print(json.dumps(candidate_config(),sort_keys=True))
    elif sys.argv[1:]==['commission']:commission()
    else:raise ValueError('HOST_SUCCESSOR_EXACT_ACTION')
