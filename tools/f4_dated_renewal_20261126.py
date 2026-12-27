"""One unused HOST renewal; financial token stays old, executable stays new.

Separately pinned HOST-only adapter. Never changes the qualified worker ZIP,
old authority, financial reservation, provider plan or module-global policy.
Importing this module opens no ledger, starts no process and sends no GET.
"""
import json
import resource
import time
from pathlib import Path
from tools import f4_host_recovery_20261125 as old
from tools import f4_host_successor_20261125 as previous
from tools.okx_overnight import f4dated_authority as a, f4r_context as c
from tools.okx_overnight import f_finish_budget as f
if c.selected():a=c.authority_module(__import__('os').environ[c.KEY]) if __import__('os').environ[c.KEY] in c.DATED_CONTEXTS else a

CONFIG='configs/okx_f4_dated_host_renewal_20261126.json'
if __import__('os').environ.get(c.KEY)==c.FASTPATH_NAME:
    CONFIG='configs/okx_f4_fastpath_host_renewal_20261126.json'
if __import__('os').environ.get(c.KEY)==c.MIRROR_NAME:
    CONFIG='configs/okx_f4_shared_mirror_host_renewal_20261126.json'
if __import__('os').environ.get(c.KEY) in c.CPU_CONTEXTS:
    CONFIG='configs/okx_f4_cpu_contract_host_renewal_20261126.json'
if __import__('os').environ.get(c.KEY)==c.CLOSEOUT_28_NAME:
    CONFIG='configs/okx_f4_closeout_host_renewal_20261128.json'
if __import__('os').environ.get(c.KEY)==c.REENTRY_NAME:
    CONFIG='configs/okx_f4_fast_reentry_host_renewal_20261201.json'
ROOT=c.CONTROL/a.ROOT_NAME/'host-commissioning'
MIB,GIB=1024**2,1024**3


def now():return int(time.time()*1000)
def read(path):return old.read(path)
def doc(path):return json.loads(read(path))


def candidate(executable_sha256):
    from tools.okx_overnight import f4fit_renewal as renewal
    from tools.okx_overnight.f4gap_runtime import authenticate_probe
    f.digest(executable_sha256)
    original=authenticate_probe(now_ms=now(),revalidate_before_capture=True)
    return dict(schema='HMD_F4_DATED_HOST_RENEWAL_V1',proposal_sha256=a.PROPOSAL,
        financial_prep_token=old.TOKEN,financial_worker_token=old.WORKER,
        financial_source_zip_sha256=old.ZIP,executable_source_zip_sha256=executable_sha256,
        financial_manifest_sha256=a.read_pin.OLD,read_manifest_sha256=a.MANIFEST,
        original60_proof_sha256=old.sha(old.encoded(original)),requests=renewal.items(),
        first_epoch=a.FIRST,prep_end_epoch=a.PREP_END,deadline_epoch=a.DEADLINE,
        max_gets=20,max_response_bytes=old.PREP['response_bytes'])


def pending(db,executable_sha256):
    f.require(a.selected() and not (c.context()['root']/'STOP.json').exists(),
              'DATED_HOST_NO_FAILED_QUALIFICATION_OR_IMPLICIT_CONTEXT')
    body,pin=a.authority(db);old_body,old_pin=old.authority(db)
    f._meta(db,a.BINDING,now())
    row=db.execute('SELECT stage,kind,state,source_sha,reserved,gets,response '
                   'FROM reservations WHERE token=?',(old.TOKEN,)).fetchone()
    f.require(row is not None and row[:4]==('F4','PREP','PENDING',old_body['source_sha256'])
        and json.loads(row[4])==old.PREP and 0<=row[5]<=20
        and 0<=row[6]<=old.PREP['response_bytes'],'DATED_HOST_ORIGINAL_RENEWAL_HOLD')
    f.require(a.financial_source(db,token=old.WORKER,executable_sha256=executable_sha256)==old.ZIP,
              'DATED_HOST_QUALIFIED_EXECUTABLE_FINANCIAL_JOIN')
    return dict(authority_sha256=pin,financial_host_authority_sha256=old_pin,
        financial_prep_source_sha256=old_body['source_sha256'])


def authenticate(db,shared,executable_sha256):
    """Rebuild normalized proof and verify every original dual-debit link."""
    from collectors.okx.client import decode_envelope
    from tools.okx_overnight import f4fit_renewal as renewal,f4gap_probe as probe
    from tools.okx_overnight.f4gap_runtime import authenticate_probe
    from tools.okx_overnight.n04_wire import digest
    folder=ROOT/'renewal';cfg=doc(folder/'config.json')
    f.require(cfg==candidate(executable_sha256),'DATED_HOST_EXACT_CAPTURE_CONFIG')
    original=authenticate_probe(now_ms=now(),revalidate_before_capture=True)
    records=[];response=0
    for number,item in enumerate(cfg['requests'],1):
        value=doc(folder/('observation-'+str(number)+'.json'));token=value['wire_token']
        wire=folder/'wire'/token
        request,received=doc(wire/'request.json'),doc(wire/'received.json')
        raw=old.read(wire/'response.bin',131072)
        f.require((request['path'],request['params'])==(item['path'],item['params'])
            and request['token']==token and received['request_sha256']==old.sha(old.encoded(request))
            and received['http_status']==200 and received['response_sha256']==old.sha(raw)
            and received['bytes']==len(raw),'DATED_HOST_EXACT_NATIVE_RESPONSE')
        intent=doc(folder/'links'/(token+'-intent.json'))
        admitted=doc(folder/'links'/(token+'-admitted.json'))
        settled=doc(folder/'links'/(token+'-settled.json'))
        row=shared.db.execute('SELECT kind,state,actual,cycle,item FROM reservations WHERE id=?',(token,)).fetchone()
        f.require(row is not None and tuple(row[:2])==('get','SETTLED')
            and json.loads(row['actual'])==settled['actual']
            and settled['actual']['requests']==1 and settled['actual']['response_bytes']==len(raw)
            and row['cycle']==old.sha(old.encoded(cfg)) and row['item']==digest([item['path'],item['params']])
            and intent['finite_token']==old.TOKEN and intent['shared']['token']==token
            and intent['before_gets']==number-1 and intent['before_response']==response
            and admitted['finite_gets']==number and settled['finite_response']==response+len(raw),
            'DATED_HOST_BOTH_EXACT_ORIGINAL_DEBIT_PREFIXES')
        rebuilt=probe.inspect(item,dict(rows=decode_envelope(raw),raw=raw,receipt=received,token=token))
        f.require(old.encoded(value)==old.encoded(rebuilt),'DATED_HOST_RENORMALIZED_NO_GET')
        records.append(value);response+=len(raw)
    f.require(db.execute('SELECT gets,response FROM reservations WHERE token=?',(old.TOKEN,)).fetchone()
              ==(20,response),'DATED_HOST_NO_FINANCIAL_COUNTER_RESET')
    actual=doc(folder/'source-proof.json')
    rebuilt=renewal.proof(records,now_ms=actual['observed_ms'],original=original)
    f.require(rebuilt['renewal']['proposal_sha256']==a.PROPOSAL
              and old.encoded(actual)==old.encoded(rebuilt) and actual['observed_ms']<=now(),
              'DATED_HOST_AUTHENTIC_SOURCE_PROOF')
    return actual


def execute(db,shared,executable_sha256):
    from tools.okx_overnight import f4fit_renewal as renewal,f4gap_probe as probe,n04_budget as daily
    from tools.okx_overnight.f4gap_runtime import authenticate_probe
    from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
    pending(db,executable_sha256)
    f.require(a.selected() and now()<(a.PREP_END-480)*1000,'DATED_HOST_FIXED_RENEWAL_CUTOFF')
    cfg=candidate(executable_sha256);raw=read(old.REPO/CONFIG)
    f.require(json.loads(raw)==cfg and old.call(['git','show','HEAD:'+CONFIG])==raw,
              'DATED_HOST_SEPARATELY_COMMITTED_RENEWAL_CONFIG')
    f.require(db.execute('SELECT gets,response FROM reservations WHERE token=?',(old.TOKEN,)).fetchone()
              ==(0,0),'DATED_HOST_ONE_UNUSED_RENEWAL_NO_RETRY')
    state=shared.report(now_ms=now())
    f.require(state['pending_reservations']==0 and state['stop_reason'] is None,
              'DATED_HOST_SHARED_CLEAN_BEFORE_NETWORK')
    ROOT.mkdir(mode=0o700)
    folder=ROOT/'renewal';folder.mkdir(mode=0o700)
    (folder/'wire').mkdir(mode=0o700);(folder/'links').mkdir(mode=0o700)
    exclusive_bytes(folder/'config.json',raw);started=now()
    work=shared.reserve(kind='work',cycle=old.sha(old.encoded(cfg)),item=old.sha(b'HOST-PRESTART-RENEWAL'),
        limits=daily.costs(cpu_millis=100000,read_bytes=64*MIB,output_bytes=32*MIB,wall_millis=300000),now_ms=started)
    exclusive_json(folder/'intent.json',dict(work=work,started_ms=started,
        financial_prep_token=old.TOKEN,executable_source_zip_sha256=executable_sha256,retry=False))
    end=min(work['deadline_ms'],(a.PREP_END-180)*1000)
    def guard(response_bound=0):
        f.require(now()<end and resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*1024<2*GIB,
                  'DATED_HOST_LIVE_WALL_MEMORY_CAP')
        f.require(old.sha(read(Path('/mnt/primus_market_data_01/primus/historical-market-data/storage/_primus_metadata/release_manifest.json')))==a.MANIFEST,
                  'DATED_HOST_CURRENT_READ_SNAPSHOT_NO_LATEST')
    def growth():return state['growth_highwater_bytes']+sum(p.stat().st_blocks*512 for p in folder.rglob('*') if p.is_file())
    wire=renewal.Wire(ledger=previous.RenewalMeter(shared,db,folder/'links'),root=folder/'wire',
        cycle=old.sha(old.encoded(cfg)),clock_ms=now,guard=guard,growth=growth)
    records=[]
    for number,item in enumerate(cfg['requests'],1):
        latest=shared.db.execute('SELECT last_get_ms FROM meta').fetchone()[0]
        delay=max(0,((latest or 0)+1011-now())/1000)
        if delay:time.sleep(delay)
        guard();result=wire.get(item['path'],item['params']);value=probe.inspect(item,result)
        records.append(value);exclusive_json(folder/('observation-'+str(number)+'.json'),value)
    original=authenticate_probe(now_ms=now(),revalidate_before_capture=True)
    value=renewal.proof(records,now_ms=now(),original=original)
    f.require(value['renewal']['proposal_sha256']==a.PROPOSAL,'DATED_HOST_EXACT_DATED_PROOF_POLICY')
    exclusive_json(folder/'source-proof.json',value)
    proof=authenticate(db,shared,executable_sha256)
    actual=dict(work['limits'],wall_millis=now()-started)
    result=shared.settle(work['token'],actual=actual,growth_bytes=growth(),now_ms=now())
    exclusive_json(folder/'completion.json',dict(status='DATED_HOST_UNUSED_RENEWAL_PASS',
        settlement=result,proof_sha256=old.sha(old.encoded(proof)),original_financial_token=old.TOKEN))
    return proof
