"""Exactly one approved20-GET renewal; original60 observations stay immutable."""
from dataclasses import asdict
import hashlib
import json
import os
import resource
import signal
import sqlite3
import time
from collectors.okx.client import decode_envelope
from collectors.okx.venue_bars import Instrument,METRIC_ROUTES,require
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f4fit_authority as a, f4fit_control as ctl, f4gap_probe as p
from tools.okx_overnight import f4r_context as c, f4r_stop, n04_budget as daily
from tools.okx_overnight.f_finish_f4_meter import CommissionLedger
from tools.okx_overnight.n04_wire import JsonWire
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json

CONFIG='configs/okx_f4_fit_renewal_20261121.json'
if c.context() and c.context()['name'] in c.COMMISSION_CONTEXTS:
    from tools.okx_overnight import f4commission_authority as a,f4commission_control as ctl
    CONFIG='configs/okx_f4_commission_renewal_20261122.json'
    if c.context()['name']==c.PINJOIN_NAME:
        a=c.authority_module(c.PINJOIN_NAME)
        CONFIG='configs/okx_f4_pin_join_renewal_20261122.json'
    if c.context()['name'] in c.CLOCK_CONTEXTS:
        a=c.authority_module(c.context()['name'])
        CONFIG='configs/okx_f4_stage9_clock_renewal_20261122.json'
        if c.context()['name'] in c.RESCHEDULE_CONTEXTS:
            CONFIG='configs/okx_f4_stage9_reschedule_renewal_20261123.json'
        if c.context()['name'] in c.REWINDOW_CONTEXTS:
            CONFIG='configs/okx_f4_rewindow_renewal_20261124'+('_corrective' if c.context()['name']==c.REWINDOW_CORRECTED_NAME else '')+'.json'
        if c.context()['name']==c.BOOTSTRAP_NIGHT_NAME:
            CONFIG='configs/okx_f4_bootstrap_night_renewal_20261124.json'
        if c.context()['name'] in c.WINDOW_CONTEXTS:
            CONFIG='configs/okx_f4_calendar_window_renewal_20261124'+('_corrected' if c.context()['name']==c.WINDOW_CORRECTED_NAME else '')+'.json'
        if c.context()['name'] in c.SINGLE_CONTEXTS:
            CONFIG='configs/okx_f4_single_successor_renewal_20261124'+('_corrected' if c.context()['name']==c.SINGLE_CORRECTED_NAME else '')+'.json'
        if c.context()['name']==c.BINDING_NAME:
            CONFIG='configs/okx_f4_pre_native_binding_renewal_20261124.json'
        if c.context()['name']==c.REPLACEMENT_NAME:
            CONFIG='configs/okx_f4_replacement_renewal_20261125.json'
        if c.context()['name']==c.UTC_NAME:
            CONFIG='configs/okx_f4_utc_transaction_renewal_20261125.json'
        if c.context()['name']==c.CACHE_NAME:
            CONFIG='configs/okx_f4_utc_cache_renewal_20261125.json'
        if c.context()['name']==c.PREFREEZE_NAME:
            CONFIG='configs/okx_f4_cache_prefreeze_renewal_20261125.json'
def items():
    return [dict(variant='latest',kind=k,instrument=asdict(Instrument(b+'-USDT-SWAP','SWAP',b,'USDT')),
        path=METRIC_ROUTES[k],params=dict(instId=b+'-USDT-SWAP',period='5m',limit='100'))
        for b in p.CORE5 for k in p.KINDS]


def proof(records,*,now_ms,original):
    value=p.latest_source_proof(records,now_ms=now_ms,old_empty=original['old_source_empty_streams'])
    require(not value['faults'],'F4FIT_RENEWAL_ALL_TWENTY_FULL_COMMON_GRIDS')
    return dict(value,renewal=dict(proposal_sha256=a.PROPOSAL,
        original60_proof_sha256=hashlib.sha256(encoded(original)).hexdigest(),
        original_unused_window_forfeited=True,one_renewal_only=True,requests=20,
        observations_sha256=hashlib.sha256(encoded(records)).hexdigest()))


class Ledger(CommissionLedger):
    def _finite(self,now_ms):
        a.pending(self.fdb,now_ms=now_ms)
        require(self.token==a.TOKEN and self.activation==a.BINDING,'F4FIT_EXACT_PREP_NETWORK_METER')
        row=self.fdb.execute('SELECT gets,response,reserved FROM reservations WHERE token=?',(a.TOKEN,)).fetchone()
        require(row is not None and json.loads(row[2])==a.PREP,'F4FIT_LIVE_CORRECTIVE_PREP')
        return dict(gets=row[0],response=row[1],limits=a.PREP)


class Wire(JsonWire):
    def _validate(self,path,params):
        require(any(path==v['path'] and encoded(params)==encoded(v['params']) for v in items()),
            'F4FIT_ONLY_APPROVED_TWENTY_LATEST_STREAMS')
    def _max_response(self,path,params):return p.MAX_RESPONSE


def candidate_config():
    from tools.okx_overnight.f4_production18_control import qualified_source
    from tools.okx_overnight.f4gap_runtime import authenticate_probe
    cfg=qualified_source();original=authenticate_probe(now_ms=ctl.now(),revalidate_before_capture=True)
    return dict(schema='HMD_F4_FIT_ONE_RENEWAL_CONFIG_V1',proposal_sha256=a.PROPOSAL,
        source_zip_sha256=cfg['source_zip_sha256'],source_commit=cfg['source_commit'],
        original60_proof_sha256=ctl.sha(encoded(original)),requests=items(),
        finite_token=a.TOKEN,first_epoch=a.FIRST,prep_end_epoch=c.context()['prep_end'],
        deadline_epoch=a.DEADLINE,max_gets=20,max_response_bytes=16*1024**2)


def run():
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight.f4gap_runtime import authenticate_probe
    from tools.okx_overnight.f4_production18_control import qualified_source
    from tools.okx_overnight.f4full_measure import require_pair
    from tools.okx_overnight.f4_m5_precreate import require_pass
    enforce(memory_bytes=1024**3)
    if c.context()['name'] in c.SINGLE_CONTEXTS:
        from tools.okx_overnight.f4single_chain import limit
        limit(100)
    else:resource.setrlimit(resource.RLIMIT_CPU,(95,100))
    assert ((c.context()['name'] in c.COMMISSION_CONTEXTS
        and os.environ.get('PRIMUS_HMD_F4_COMMISSIONING_APPROVED')=='approved')
        or (c.context()['name']==c.FIT_NAME
        and os.environ.get('PRIMUS_HMD_F4_FIT_ACCOUNTING_APPROVED')=='approved'))
    assert time.time()<c.context()['prep_end']-180
    cfg=candidate_config();raw=ctl.read(ctl.activation.REPO/CONFIG)
    assert json.loads(raw)==cfg
    from tools.okx_overnight.f4gap_control import git
    assert git('show','HEAD:'+CONFIG)==raw
    native=qualified_source();require_pair(dict(source_zip_sha256=native['source_zip_sha256'],
        native_profiles=dict(finite=str(c.context()['root']/c.context()['native_pair'][0]),
            ongoing=str(c.context()['root']/c.context()['native_pair'][1]))))
    require_pass(cfg['source_zip_sha256'])
    original=authenticate_probe(now_ms=ctl.now(),revalidate_before_capture=True)
    if c.context()['name'] in c.SUCCESSOR_CONTEXTS:
        # Exact old evidence is retained; this successor is conditional on
        # the UNCHANGED freshness gate, not a discretionary extra20GET.
        if c.context()['name'] in c.CLOSEOUT_CONTEXTS:
            from tools.okx_overnight import f4reschedule_authority as historical
            old_root=historical.parent.OLD_ROOT_NAME
        else:old_root=(a.parent.OLD_ROOT_NAME if c.context()['name'] in c.CLOCK_CONTEXTS else a.OLD_ROOT_NAME)
        old=ctl.doc(c.CONTROL/old_root/'renewal/source-proof.json')
        assert ctl.now()-120000-old['common_watermark_end_ms']>1800000
    folder=ctl.ROOT/'renewal';assert not folder.exists();folder.mkdir(mode=0o700)
    (folder/'wire').mkdir(mode=0o700);exclusive_bytes(folder/'config.json',raw)
    end=min(time.time()+300,c.context()['prep_end']-60)
    signal.signal(signal.SIGALRM,lambda *_:(_ for _ in ()).throw(TimeoutError('F4FIT_RENEWAL_WALL')))
    signal.alarm(max(1,int(end-time.time())))
    def guard(response_bound=0):
        assert time.time()<end
        assert ctl.sha(ctl.read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST
        assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024<1024**3
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now()) as shared:
        a.pending(db,now_ms=ctl.now())
        row=db.execute('SELECT gets,response FROM reservations WHERE token=?',(a.TOKEN,)).fetchone()
        assert row==(0,0)
        before=shared.report(now_ms=ctl.now())
        if c.context()['name'] in c.COMMISSION_CONTEXTS:
            assert before['pending_reservations']==0
            ctl.reserve_renewal_shared_work(shared)
            before=shared.report(now_ms=ctl.now())
        assert before['pending_reservations']==1
        exclusive_json(folder/'intent.json',dict(config_sha256=ctl.sha(raw),started_ms=ctl.now(),
            finite_token=a.TOKEN,old_proof_sha256=cfg['original60_proof_sha256'],automatic_retry=False))
        scope=ctl.doc(ctl.OLD/'probe-config.json')['scope_sha256']
        meter=Ledger(shared,db,activation=a.BINDING,token=a.TOKEN,scope=scope,now_ms=ctl.now())
        def growth():
            return before['growth_highwater_bytes']+sum(v.stat().st_blocks*512 for v in folder.rglob('*') if v.is_file())
        wire=Wire(ledger=meter,root=folder/'wire',cycle=ctl.sha(raw),clock_ms=ctl.now,guard=guard,growth=growth)
        records=[]
        for number,item in enumerate(items(),1):
            latest=shared.db.execute('SELECT last_get_ms FROM meta').fetchone()[0]
            delay=max(0,((latest or 0)+1011-ctl.now())/1000)
            if delay:time.sleep(delay)
            guard();result=wire.get(item['path'],item['params']);record=p.inspect(item,result)
            records.append(record);exclusive_json(folder/('observation-'+str(number)+'.json'),record)
        value=proof(records,now_ms=ctl.now(),original=original)
        exclusive_json(folder/'source-proof.json',value)
        row=db.execute('SELECT gets,response FROM reservations WHERE token=?',(a.TOKEN,)).fetchone()
        assert row[0]==20 and 0<row[1]<=a.PREP['response_bytes']
        exclusive_json(folder/'completion.json',dict(status='ONE_RENEWAL_PASS_NOT_COMMISSIONING',
            requests=row[0],response_bytes=row[1],source_proof_sha256=ctl.sha(encoded(value)),
            original60_preserved=True,market_started=False))
    signal.alarm(0)
    print(json.dumps(dict(status='ONE_RENEWAL_PASS_NOT_COMMISSIONING',requests=row[0],response_bytes=row[1],
        start_ms=value['bootstrap_start_ms'],end_ms=value['bootstrap_end_ms'])))


def authenticate(*,now_ms,guard=lambda:None,charge=lambda *args:None,revalidate_before_capture=False):
    from tools.okx_overnight.f4gap_runtime import authenticate_probe
    original=authenticate_probe(now_ms=now_ms,guard=guard,charge=charge,revalidate_before_capture=True)
    def read(path,cap=131072):
        guard();raw=ctl.read(path,cap);charge('read_bytes',len(raw));return raw
    def doc(path):return json.loads(read(path))
    folder=ctl.ROOT/'renewal';config_raw=read(folder/'config.json');cfg=json.loads(config_raw)
    done=doc(folder/'completion.json');intent=doc(folder/'intent.json')
    require(intent['config_sha256']==ctl.sha(config_raw) and intent['finite_token']==a.TOKEN
        and done['status']=='ONE_RENEWAL_PASS_NOT_COMMISSIONING'
        and type(revalidate_before_capture) is bool,'F4FIT_EXACT_FROZEN_RENEWAL_INTENT')
    require(cfg['requests']==items() and cfg['proposal_sha256']==a.PROPOSAL
        and cfg['finite_token']==a.TOKEN and cfg['original60_proof_sha256']==ctl.sha(encoded(original)),
        'F4FIT_RENEWAL_CONFIG_JOINS_ORIGINAL_SIXTY')
    records=[];size=0
    with sqlite3.connect((ctl.SHARED/'ledger.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        for number,item in enumerate(items(),1):
            value=doc(folder/('observation-'+str(number)+'.json'));token=value['wire_token'];finite= a.finite
            finite.digest(token);wire=folder/'wire'/token
            request=doc(wire/'request.json');receipt=doc(wire/'received.json');raw=read(wire/'response.bin')
            require((request['path'],request['params'])==(item['path'],item['params']) and request['token']==token
                and receipt['request_sha256']==ctl.sha(encoded(request)) and receipt['http_status']==200
                and receipt['response_sha256']==ctl.sha(raw) and receipt['bytes']==len(raw),'F4FIT_FSYNCED_RENEWAL_WIRE')
            row=db.execute('SELECT state,actual FROM reservations WHERE id=?',(token,)).fetchone()
            require(row is not None and row[0]=='SETTLED' and json.loads(row[1])['requests']==1
                and json.loads(row[1])['response_bytes']==len(raw),'F4FIT_BOTH_LEDGER_RENEWAL_DEBITS')
            require(encoded(value)==encoded(p.inspect(item,dict(rows=decode_envelope(raw),raw=raw,
                receipt=receipt,token=token))),'F4FIT_RENORMALIZE_RENEWAL_WITHOUT_GET')
            records.append(value);size+=len(raw)
    actual=doc(folder/'source-proof.json');rebuilt=proof(records,now_ms=actual['observed_ms'],original=original)
    require(encoded(actual)==encoded(rebuilt) and done['requests']==20 and done['response_bytes']==size
        and done['source_proof_sha256']==ctl.sha(encoded(actual)) and actual['observed_ms']<=now_ms
        and (revalidate_before_capture or now_ms-120000-actual['common_watermark_end_ms']<=1800000),
        'F4FIT_AUTHENTIC_ONE_RENEWED_WINDOW_NO_SECOND_SHIFT')
    with ctl.original_db() as db:
        row=db.execute('SELECT gets,response FROM reservations WHERE token=?',(a.TOKEN,)).fetchone()
        require(row==(20,size),'F4FIT_EXACT_ORIGINAL_FINITE_RENEWAL_COUNTERS')
    return actual


def main(argv=None):
    import sys
    argv=sys.argv[1:] if argv is None else argv
    if argv==['print-config']:print(json.dumps(candidate_config(),sort_keys=True,separators=(',',':')))
    elif argv==['run']:run()
    else:raise ValueError('F4FIT_EXPLICIT_FREEZE_OR_ONE_RUN')


if __name__=='__main__':main()
