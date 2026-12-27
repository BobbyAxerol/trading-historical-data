"""Approved host-only CREATE closeout; never replay CREATE or start its container.

Original STOP/result and missing original terminal stay unchanged. Only the
unstarted renewal/admission host entrypoints may consume the successor proof.
Qualified worker source is not patched or repinned.
"""
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import time

from tools.okx_overnight import f4r_context as c, f4bootstrap_night as a
from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight.authority import exclusive_json

TABLE='f4_night_create_closeout_20261124'
OWNER='đãbảo là auto duyệt rồi mà sao bạn cứ hỏi lại hoài v'
FIRST=1795460842  #23Nov19:07:22UTC, current owner clarification
END=FIRST+1800
ZIP='d29e1902d6c14f654e8d8742ffb9cfa682b04a4b84c46c24e8ebab2e5ad034b5'
CID='54db05cf83a0e9e67a4b20372a574f2fc708d57c4f55cc2a97f9997ee04bcf77'
PINS={
 'STOP.json':'f81ca3ab340ab6f3d1fae0c0055a3df40240943fb4ffc9a65949cb36dcfd026a',
 'action-create-result.json':'1a691f3e67cd3f0a3488bc646b38687ea13c795044638997f52f6ef79283501e',
 'action-finite-result.json':'6e7c6b65e75d9ac443755d1dc086a9cecd3e02c4164f73d348bb48dc31267923',
 'action-ongoing-result.json':'cfd4ab3aed8aa82ae8e19058c763e396f6d254cfef95905031a76f6dbda2e804'}
FILES=('tools/okx_overnight/f4night_create_recovery.py',
 'tools/okx_overnight/f4night_prepare_adapter.py',
 'tools/okx_overnight/f4night_renewal_adapter.py',
 'tests/test_okx_f4night_create_recovery.py')
CAPS=dict(cpu_millis=200000,read_bytes=1024**3,output_bytes=16*1024**2)
FOLDER_NAME='create-evidence-recovery'
NEXT=('renewal_config','renewal','whole_fit_prepare')


def sha(raw):return hashlib.sha256(raw).hexdigest()
def root():
    f.require(os.environ.get(c.KEY)==c.BOOTSTRAP_NIGHT_NAME,'F4CREATE_EXACT_NIGHT_CONTEXT')
    return c.context()['root']
def folder():return root()/FOLDER_NAME
def read(path,cap=4*1024**2):
    with Path(path).open('rb') as stream:raw=stream.read(cap+1)
    f.require(len(raw)<=cap,'F4CREATE_BOUNDED_FILE');return raw
def doc(path):return json.loads(read(path))


def validate_failed(result,stop):
    f.require(result['status']==stop['status']=='STOP_RETAINED'
        and result['error_type']=='AssertionError' and stop['action']=='create'
        and result['host_syscall_rchar_delta']==33835692
        and result['host_syscall_rchar_delta']>result['charged_upper']['read_bytes']==32*1024**2
        and result['charged_upper']['cpu_millis']==10000
        and result['host_cgroup_cpu_microseconds']==2358681,
        'F4CREATE_EXACT_RETAINED_READ_FAILURE')
    f.require({k:v for k,v in stop.items() if k!='action'}==result,
        'F4CREATE_STOP_RESULT_JOIN')


def retained():
    from tools.okx_overnight import f4rewindow_control as old
    base=root()
    for name,pin in PINS.items():
        f.require(sha(read(base/name))==pin,'F4CREATE_IMMUTABLE_FAILED_AND_MATCHING_PINS')
    validate_failed(doc(base/'action-create-result.json'),doc(base/'STOP.json'))
    f.require(doc(base/'action-plan.json')==a.plan(),'F4CREATE_ORIGINAL_PLAN_UNCHANGED')
    for name in old.ORDER[:old.ORDER.index('create')]:
        f.require(doc(base/('action-'+name+'-result.json'))['status']=='PASS',
            'F4CREATE_ALL_ORIGINAL_PRIOR_ACTIONS_PASS')
    f.require(not (base/'precreate-rewindow/terminal.json').exists(),
        'F4CREATE_ORIGINAL_MISSING_TERMINAL_NOT_SYNTHESIZED')
    return dict(PINS)


def inspected(pin):
    from tools.okx_overnight import f4_m5_precreate as original
    base=root()/'precreate-rewindow'
    f.require(pin==ZIP and doc(base/'create.json')['container_id']==CID,
        'F4CREATE_ONE_EXACT_EXISTING_CONTAINER')
    intent=doc(base/'intent.json')
    f.require(intent['start_authorized'] is False and intent['source_zip_sha256']==pin,
        'F4CREATE_ORIGINAL_NO_START_INTENT')
    actual=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',CID],timeout=15))[0]
    recorded=doc(base/'inspect.json')
    f.require(actual['Id']==recorded['Id']==CID and actual['State']==recorded['State'],
        'F4CREATE_ACTUAL_STILL_IDENTICAL_NEVER_STARTED')
    proof=original.checked(actual,argv=intent['command'],source=base/'source.zip',pin=pin)
    return dict(proof,argv_sha256=sha(f.encoded(intent['command'])),
        original_intent_sha256=sha(read(base/'intent.json')),
        original_inspect_sha256=sha(read(base/'inspect.json')))


def source_pins():
    from tools.okx_overnight import f4_production18 as packet
    commit=subprocess.check_output(['git','rev-parse','HEAD'],cwd=packet.REPO,timeout=15).decode().strip()
    pins={}
    for name in FILES:
        raw=read(packet.REPO/name)
        committed=subprocess.check_output(['git','show',commit+':'+name],cwd=packet.REPO,timeout=15)
        f.require(raw==committed,'F4CREATE_HOST_CORRECTION_COMMITTED_UNCHANGED')
        pins[name]=sha(raw)
    return commit,pins


def qualify():
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight import f4_production18_control as control
    from tools.okx_overnight.f4full_measure import require_pair
    from tools.okx_overnight.f4r_authority import immutable_record
    from tools.okx_overnight.a1_meter import allocation,process_io
    from tools.okx_overnight import n04_budget as daily,f4r_stop
    enforce();resource.setrlimit(resource.RLIMIT_CPU,(59,60));signal.alarm(180)
    f.require(FIRST<=time.time()<END-180 and not folder().exists(),
        'F4CREATE_ONE_APPROVED_CLOSEOUT_FIXED_WINDOW')
    commit,pins=source_pins();facts=retained()
    f.require(sha(read(control.runtime.STORAGE/'_primus_metadata/release_manifest.json'))==a.MANIFEST,
        'F4CREATE_CURRENT_MANIFEST_UNCHANGED')
    shared=daily.read_status(control.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=control.now_ms())
    f.require(shared['pending_reservations']==0 and shared['stop_reason'] is None
        and shared['historical_stop_acknowledged'],'F4CREATE_SHARED_QUIESCENT_ACK_UNCHANGED')
    with control.runtime.original_db() as db:
        a.pending(db,now_ms=control.now_ms())
        f.require(not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone(),
            'F4CREATE_NO_SECOND_SUCCESSOR_WITNESS')
    folder().mkdir(mode=0o700)
    exclusive_json(folder()/'intent.json',dict(owner=OWNER,first_epoch=FIRST,deadline_epoch=END,
        caps=CAPS,closeout_read_cap=64*1024**2,worker_zip_unchanged=ZIP,
        original_pins=facts,source_commit=commit,source_pins=pins,create_or_start_authorized=False))
    try:
        cfg=control.qualified_source()
        f.require(cfg['source_zip_sha256']==ZIP,'F4CREATE_SAME_QUALIFIED_WORKER_ZIP')
        matching=require_pair(dict(source_zip_sha256=ZIP,native_profiles=dict(
            finite=str(control.NATIVE),ongoing=str(control.LOWER))))
        proof=inspected(ZIP);usage=resource.getrusage(resource.RUSAGE_SELF)
        io=process_io();cost=allocation(folder())
        f.require(io['rchar']<=64*1024**2 and usage.ru_utime+usage.ru_stime<60
            and cost['allocated_bytes']+65536<CAPS['output_bytes'],'F4CREATE_ACTUAL_CLOSEOUT_ENVELOPE')
        value=dict(schema='HMD_F4_EXISTING_CREATE_SUCCESSOR_PROOF_V1',owner=OWNER,
            status='EXISTING_CREATE_INDEPENDENTLY_REVALIDATED_ORIGINAL_ACTION_STILL_FAILED',
            proof=proof,matching_sha256=matching,original_pins=facts,
            actual_cpu_seconds=usage.ru_utime+usage.ru_stime,actual_process_rchar=io['rchar'],
            source_commit=commit,source_pins=pins,full_supplement_charged=CAPS,
            original_absolute_read_baseline='UNAVAILABLE_NOT_ZERO_NOT_MEASURED',
            original_failed_costs_retained=True,worker_source_repinned=False,
            created_or_started=False,provider_requests=0)
        exclusive_json(folder()/'proof.json',value)
        with control.runtime.original_db() as db:
            with f.transaction(db):
                a.pending(db,now_ms=control.now_ms())
                before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
                witness=dict(owner=OWNER,proof_sha256=sha(read(folder()/'proof.json')),
                    pins=facts,source_pins=pins,worker_zip_sha256=ZIP,container_id=CID,
                    financial_caps_changed=False,unstarted_actions=list(NEXT))
                pin=immutable_record(db,TABLE,witness)
                f.require(db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()==before,
                    'F4CREATE_NO_FINANCIAL_ROW_CHANGED')
        exclusive_json(folder()/'terminal.json',dict(status='PASS_HOST_CLOSEOUT_NOT_COMMISSIONING',
            witness_sha256=pin,proof_sha256=sha(read(folder()/'proof.json'))))
        print(json.dumps(dict(status='PASS_HOST_CLOSEOUT_NOT_COMMISSIONING',container_id=CID,
            original_failure_retained=True,provider_requests=0,actual_rchar=io['rchar'])))
    except BaseException as error:
        exclusive_json(folder()/'STOP.json',dict(status='STOP_RETAINED',error_type=type(error).__name__,
            message=str(error)[:2048],retry_authorized=False))
        raise
    finally:signal.alarm(0)


def require_pass(pin):
    """New proof, never a fabricated original terminal or a PASS flag callback."""
    from tools.okx_overnight import f4_production18_control as control
    f.require(pin==ZIP and not (folder()/'STOP.json').exists(),'F4CREATE_NO_RECOVERY_STOP_OR_REPIN')
    retained();terminal=doc(folder()/'terminal.json');raw=read(folder()/'proof.json')
    f.require(terminal['status']=='PASS_HOST_CLOSEOUT_NOT_COMMISSIONING'
        and sha(raw)==terminal['proof_sha256'],'F4CREATE_EXACT_SUCCESSOR_TERMINAL')
    value=json.loads(raw)
    with control.runtime.original_db() as db:
        a.authority(db)
        rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
        f.require(len(rows)==1,'F4CREATE_ONE_IMMUTABLE_SUCCESSOR')
        body,pin_hash=rows[0];witness=json.loads(body)
        f.require(sha(body.encode())==pin_hash==terminal['witness_sha256']
            and witness['proof_sha256']==sha(raw) and witness['owner']==OWNER
            and witness['pins']==PINS and witness['worker_zip_sha256']==ZIP
            and witness['container_id']==CID and witness['financial_caps_changed'] is False
            and witness['unstarted_actions']==list(NEXT),'F4CREATE_AUTHENTIC_SUCCESSOR_WITNESS')
    _,pins=source_pins()
    f.require(pins==value['source_pins']==witness['source_pins'],'F4CREATE_NO_HOST_CORRECTION_DRIFT')
    f.require(value['proof']==inspected(ZIP),'F4CREATE_ACTUAL_REVALIDATION_UNCHANGED')
    return value


def forward(name):
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight import f4_production18_control as control,f4rewindow_control as old
    from tools.okx_overnight.f4prep_closeout_action import own_cpu
    from tools.okx_overnight.a1_meter import process_io,allocation_many
    enforce();f.require(name in NEXT,'F4CREATE_ONLY_ORIGINAL_UNSTARTED_ACTIONS')
    require_pass(ZIP);a.clock(time.time())
    with control.runtime.original_db() as db:a.pending(db,now_ms=control.now_ms())
    for prior in NEXT[:NEXT.index(name)]:
        f.require(doc(root()/('action-'+prior+'-result.json'))['status']=='PASS',
            'F4CREATE_SUCCESSOR_ORDERED_ORIGINAL_ACTIONS')
    intent=root()/('action-'+name+'-intent.json')
    f.require(not intent.exists(),'F4CREATE_NO_ACTION_RETRY_OR_REUSED_INTENT')
    upper=a.plan()['actions'][a.action_key(name)]
    f.require(time.time()+upper['wall_seconds']<a.PREP_END,'F4CREATE_UNCHANGED_ACTION_CLOCK')
    exclusive_json(intent,dict(name=name,upper=upper,command=list(old.command(name)),
        started_ms=control.now_ms(),accounting_basis='FULL_POSTED_UPPER_NO_REFUND',
        host_successor_sha256=sha(read(folder()/'terminal.json'))))
    cpu=own_cpu();io=process_io();start=time.monotonic();error=None
    try:
        if name=='renewal_config':
            from tools.okx_overnight.f4fit_renewal import candidate_config
            value=candidate_config();exclusive_json(folder()/'renewal-config-candidate.json',value)
            print(json.dumps(value,sort_keys=True,separators=(',',':')))
        elif name=='renewal':
            from tools.okx_overnight.f4night_renewal_adapter import run
            run()
        else:
            from tools.okx_overnight.f4night_prepare_adapter import prepare
            prepare()
    except BaseException as caught:error=caught;raise
    finally:
        cost=allocation_many(list(a.prep_roots()));actual_cpu=own_cpu()-cpu
        status='PASS' if error is None else 'STOP_RETAINED'
        if actual_cpu>upper['cpu_millis']*1000 or cost['allocated_bytes']>a.PRICING_PREP['output_bytes']:
            status='STOP_RETAINED'
        value=dict(status=status,charged_upper=upper,host_cgroup_cpu_microseconds=actual_cpu,
            host_syscall_rchar_delta=process_io()['rchar']-io['rchar'],elapsed_seconds=time.monotonic()-start,
            all_retained=cost,read_accounting='FULL_POSTED_UPPER_NO_REFUND',
            error_type=None if error is None else type(error).__name__,
            message=None if error is None else str(error)[:2048])
        exclusive_json(root()/('action-'+name+'-result.json'),value)
        if status!='PASS':exclusive_json(folder()/'STOP.json',dict(action=name,**value))
        f.require(status=='PASS','F4CREATE_SUCCESSOR_ACTION_STOP_RETAINED')


if __name__=='__main__':
    f.require(len(sys.argv)==2 and sys.argv[1] in ('qualify',*NEXT),'F4CREATE_EXPLICIT_BOUNDED_COMMAND')
    if sys.argv[1]=='qualify':qualify()
    else:forward(sys.argv[1])
