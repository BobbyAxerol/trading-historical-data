"""Owner-approved HOST-only handoff; never part of the frozen worker ZIP.

Only exact frozen entrypoints are callable. Old STOP/financial rows remain
immutable; an intent is an irrevocable full-upper debit, not a retry token.
"""
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import runpy
import signal
import sqlite3
import subprocess
import sys
import tarfile
import time
import zipfile
from tools.okx_overnight import f4producer_contract as p, f4r_context as c
from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight.authority import exclusive_json

DOC='OKX_F4_NATIVE_HOST_READMISSION_PROPOSAL_20261123.md'
CARD='b66f4f98c52e5228578a93d9b8e9b418b54f51692ae784e7d5156779a0caefa4'
OWNER='Duyệt F4 NATIVE HOST-READMISSION đúng card'
MODULE='tools/okx_overnight/f4host_readmission.py'
TEST='tests/test_okx_f4host_readmission.py'
CHILD='producer-host-readmission'
ZIP='10126c83f818f265027ea28c2384db07546e01d0134a94a9c43009eb266ac792'
CONFIG='1750b8038245bd8a8c9318cfb6000f1a8a8f0236db6fe1fa856df5fac5bb3be0'
IDS='b815b712d20e38b447654449466c935641991203e47f0b26e46aea34addae1e2'
FAILURES={'action-native102-intent.json':'0e86029d7e154e4142353be926c3a77a58f1f9c00426748fbc19d6dd63e951f2',
    'action-native102-result.json':'e2b8fd21cf4dc20560feb8e3312cb5b4a51920fb6550453c5693021ed4bf3262'}
NAME='primus-hmd-f4-production18-native-102-2g'
MEMORY=8*f.GIB
HOST_FIRST=1795433920  # first card work, 23Nov11:38:40UTC; never restarted
COMMANDS={
    'native102':('f4_production18_native','run','102','2'),
    'freeze103':('f4_production18_native','freeze','103','1'),
    'native103':('f4_production18_native','run','103','1'),
    'finite_producer':('f4full_measure','finite'),
    'ongoing_producer':('f4full_measure','ongoing'),
    'create_producer':('f4_m5_precreate',),
    'renewal_config':('f4fit_renewal','print-config'),
    'renewal':('f4fit_renewal','run'),
    'whole_fit_prepare':('f4_production18_control','prepare'),
}


def sha(raw):return hashlib.sha256(raw).hexdigest()
def read(path,cap=8*1024**2):
    with Path(path).open('rb') as stream:raw=stream.read(cap+1)
    f.require(len(raw)<=cap,'HOST_BOUNDED_METADATA_READ');return raw
def doc(path):return json.loads(read(path))
def call(argv):return subprocess.check_output(argv,timeout=30)


def plan():
    old=p.plan();actions=dict(old['actions'])
    actions['host_readmission_prep']=dict(cpu_millis=75000,read_bytes=512*1024**2,
        output_bytes=16*1024**2,wall_seconds=900)
    actions['host_native102']=dict(old['actions']['native102'])
    total={k:sum(v[k] for v in actions.values()) for k in old['full_upper_total']}
    f.require(total==dict(cpu_millis=7940000,read_bytes=136834973696,output_bytes=3670016000)
        and all(total[k]<=p.PRICING_PREP[k] for k in total),'HOST_COMPLETE_ADDITIVE_UPPERS')
    return dict(actions=actions,full_upper_total=total,old_plan=old,
        old_costs_reset=False,new_financial_hold=False,new_get_quota=0)


def clock(now,*,initial=False):
    f.require(type(now) in (int,float) and p.FIRST<=now<p.PREP_END,'HOST_ACTUAL_ORIGINAL_CLOCK')
    if initial:f.require(now+10440<p.PREP_END,'HOST_FRESH_FULL_10440_SECONDS')


def frozen(repo,root):
    folder=root/'native-102-2g';raw=read(folder/'source.zip');config_raw=read(folder/'config.json')
    config=json.loads(config_raw)
    f.require(sha(raw)==ZIP and sha(config_raw)==CONFIG
        and config['source_zip_sha256']==ZIP
        and config['params']['expected_test_ids_sha256']==IDS
        and config['params']['expected_tests']==1326,'HOST_EXACT_FROZEN_IDENTITIES')
    members=config['source_sha256']
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        f.require(len(members)==483 and set(z.namelist())==set(members)
            and MODULE not in members and TEST not in members,'HOST_OUTSIDE_FROZEN_483_CLOSURE')
        for name,pin in members.items():
            f.require(not Path(name).is_absolute() and '..' not in Path(name).parts
                and sha(z.read(name))==pin and sha(read(repo/name))==pin,'HOST_FROZEN_MEMBER_BYTES')
    archived=call(['git','archive','HEAD',*members])
    f.require(len(archived)<=16*1024**2,'HOST_COMMITTED_ARCHIVE_BOUND')
    with tarfile.open(fileobj=io.BytesIO(archived)) as archive:
        files={m.name:sha(archive.extractfile(m).read()) for m in archive if m.isfile()}
    f.require(files==members,'HOST_FROZEN_HEAD_IDENTICAL');return config


def retained(root,*,before_native):
    p.failed_proof(root)
    for name,pin in FAILURES.items():f.require(sha(read(root/name))==pin,'HOST_EXACT_MEMORY_REFUSAL')
    old=doc(root/'action-native102-result.json')
    intent=doc(root/'action-native102-intent.json')
    f.require(old['status']=='STOP_RETAINED_NO_RETRY' and old['error_type']=='QualificationError'
        and old['exit_code']==1 and intent['command']==list(COMMANDS['native102']),
        'HOST_ONLY_EXACT_PRE_DOCKER_EXCEPTION')
    if before_native:
        folder=root/'native-102-2g'
        f.require(all(not (folder/name).exists() for name in (
            'native-start-intent.json','launch.json','result.json','inspect.json')),
            'HOST_NO_ACTUAL_102_START_USED')
        preflight=doc(folder/'system310-preflight.json')
        f.require(preflight['source_zip_sha256']==ZIP and preflight['version']==[3,10]
            and preflight['imports']==9
            and preflight['status']=='FROZEN_SYSTEM_METADATA_PASS_NOT_COMMISSIONING',
            'HOST_AUTHENTIC_REUSABLE_PREFLIGHT')
        names=call(['sudo','-n','docker','ps','-a','--filter','name=^/'+NAME+'$',
            '--format','{{.Names}}']).decode().strip()
        f.require(not names,'HOST_NO_EXISTING_102_CONTAINER')
    for path in root.glob('action-*-intent.json'):
        name=doc(path)['name'];result=root/('action-'+name+'-result.json')
        f.require(result.is_file(),'HOST_NO_UNRESOLVED_OLD_INTENT')
        value=doc(result)
        f.require(value['status']=='PASS' or name in ('finite','create','native102'),
            'HOST_NO_OTHER_FAILURE_EXCEPTION')


def gates(root,*,initial=False,before_native=False):
    from tools.okx_overnight import f4commission_control as ctl,f4r_stop,n04_budget as daily,f4now_day
    f.require(os.getuid()==os.geteuid()==1000 and os.environ.get(c.KEY)==c.PRODUCER_NAME
        and os.environ.get('PRIMUS_HMD_F4_HOST_READMISSION_APPROVED')=='approved',
        'HOST_EXACT_OWNER_AND_CONTEXT')
    clock(time.time(),initial=initial);f.require(not c.context()['stage'].exists(),'HOST_STAGE9_ABSENT')
    frozen(ctl.activation.REPO,root);retained(root,before_native=before_native)
    f.require(sha(read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==p.MANIFEST,
        'HOST_UNCHANGED_MANIFEST')
    with ctl.original_db() as db:
        p.pending(db,now_ms=ctl.now())
        rows=db.execute("SELECT gets,response FROM reservations WHERE state='PENDING'").fetchall()
        if initial or before_native:f.require(rows==[(0,0),(0,0)],'HOST_TWO_HOLDS_NO_TRAFFIC')
    shared=daily.read_status(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=ctl.now())
    f.require(shared['pending_reservations']==0 and shared['stop_reason'] is None
        and shared['historical_stop_acknowledged'],'HOST_SHARED_ACK_NO_ACTIVE_STOP')
    shared_db=sqlite3.connect((ctl.SHARED/'ledger.sqlite').as_uri()+'?mode=ro',uri=True,timeout=0)
    try:f4now_day.authenticated(shared_db)
    finally:shared_db.close()
    health=p.health();host=ctl.activation.host()
    return dict(health=health,host=host,shared=shared)


def identity(repo):
    f.require(sha(read(repo/DOC))==CARD and call(['git','show','0d8e727:'+DOC])==read(repo/DOC),
        'HOST_COMMITTED_EXACT_APPROVED_CARD')
    pins={name:sha(read(repo/name)) for name in (MODULE,TEST)}
    for name,pin in pins.items():f.require(sha(call(['git','show','HEAD:'+name]))==pin,'HOST_COMMITTED_HOST_SOURCE')
    return dict(source_commit=call(['git','rev-parse','HEAD']).decode().strip(),source_sha256=pins)


def begin():
    from tools.okx_overnight import f4commission_control as ctl
    from tools.okx_overnight.f4_host_profile import enforce
    enforce(memory_bytes=f.GIB);resource.setrlimit(resource.RLIMIT_CPU,(20,25));signal.alarm(60)
    f.require(time.time()<HOST_FIRST+900,'HOST_SOURCE_PREP_ORIGINAL_900_SECONDS')
    root=c.context()['root'];child=root/CHILD;facts=gates(root,initial=True,before_native=True)
    pins=identity(ctl.activation.REPO);f.require(not child.exists(),'HOST_ONE_AUTHORITY_ONLY')
    value=dict(schema='HMD_F4_NATIVE_HOST_READMISSION_V1',owner_approval=OWNER,card_sha256=CARD,
        frozen_zip_sha256=ZIP,config_sha256=CONFIG,test_ids_sha256=IDS,
        parent_qualification_sha256=sha(read(root/'producer-contract-qualification.json')),
        retained_failures=FAILURES,plan=plan(),host_prep_first_epoch=HOST_FIRST,
        host_prep_end_epoch=HOST_FIRST+900,**pins)
    child.mkdir(mode=0o700);exclusive_json(child/'authority.json',value)
    exclusive_json(child/'initial-gates.json',facts)
    signal.alarm(0)
    print(json.dumps(dict(status='HOST_ONLY_AUTHORITY_POSTED_NO_START',sha256=sha(f.encoded(value)))))


def authority(root):
    from tools.okx_overnight import f4commission_control as ctl
    value=doc(root/CHILD/'authority.json');pins=identity(ctl.activation.REPO)
    f.require(value['schema']=='HMD_F4_NATIVE_HOST_READMISSION_V1' and value['owner_approval']==OWNER
        and value['card_sha256']==CARD and value['plan']==plan()
        and value['retained_failures']==FAILURES and value['frozen_zip_sha256']==ZIP
        and value['config_sha256']==CONFIG and value['test_ids_sha256']==IDS
        and value['source_sha256']==pins['source_sha256']
        and value['host_prep_first_epoch']==HOST_FIRST and value['host_prep_end_epoch']==HOST_FIRST+900
        and value['parent_qualification_sha256']==sha(read(root/'producer-contract-qualification.json')),
        'HOST_IMMUTABLE_AUTHORITY_AND_SOURCE')
    return value


def memory():return int(Path('/proc/meminfo').read_text().split('MemAvailable:')[1].split()[0])*1024


def stable(samples,now):
    f.require(len(samples)==3 and all(type(x['available_bytes']) is int and x['available_bytes']>=MEMORY
        for x in samples) and all(15<=b['epoch']-a['epoch']<=20 for a,b in zip(samples,samples[1:]))
        and 0<=now-samples[-1]['epoch']<=30,'HOST_THREE_FRESH_MEMORY_SAMPLES')


def wait_memory():
    from tools.okx_overnight.a1_meter import own_cgroup
    root=c.context()['root'];value=authority(root);clock(time.time(),initial=True)
    cg=own_cgroup()
    f.require('primus-build-' not in str(cg) and (cg/'cpu.max').read_text().strip()=='25000 100000'
        and (cg/'memory.max').read_text().strip()==str(512*1024**2)
        and (cg/'memory.swap.max').read_text().strip()=='0','HOST_IDLE_BOUNDED_NOT_BUILD_SLOT')
    resource.setrlimit(resource.RLIMIT_CPU,(20,25));signal.alarm(900)
    end=time.monotonic()+min(value['host_prep_end_epoch'],p.PREP_END-10440)-time.time()-1
    samples=[]
    while time.monotonic()<end:
        clock(time.time(),initial=True);available=memory()
        samples=(samples+[dict(epoch=time.time(),available_bytes=available)])[-3:] if available>=MEMORY else []
        if len(samples)==3:
            stable(samples,time.time())
            child=root/CHILD;number=1+len(list(child.glob('memory-screen-*.json')))
            receipt=child/('memory-screen-%d.json'%number)
            exclusive_json(receipt,dict(samples=samples,host_prep_end_epoch=value['host_prep_end_epoch']))
            print(json.dumps(dict(status='THREE_MEMORY_SAMPLES_PASS',receipt=str(receipt))));return
        time.sleep(min(15,max(.01,end-time.monotonic())))
    raise ValueError('HOST_MEMORY_WAIT_EXPIRED_NO_ACTION_POSTED')


def post(root,name,*,now,samples=None):
    f.require(name in COMMANDS,'HOST_EXACT_FROZEN_ARGV_ONLY')
    child=root/CHILD;order=list(COMMANDS);index=order.index(name)
    for previous in order[:index]:
        intent=doc(child/('action-'+previous+'-intent.json'))
        result=doc(child/('action-'+previous+'-result.json'))
        f.require(intent['command']==list(COMMANDS[previous]) and result['status']=='PASS',
            'HOST_PRIOR_ACTION_PASS_NO_RETRY')
    f.require(not list(child.glob('action-'+name+'-*')) and not (child/'STOP.json').exists(),
        'HOST_NO_REUSED_INTENT_OR_STOP')
    upper=plan()['actions']['host_native102' if name=='native102' else name]
    clock(now,initial=name=='native102')
    f.require(now+upper['wall_seconds']<p.PREP_END,'HOST_ACTION_INSIDE_ORIGINAL_CLOCK')
    if name=='native102':
        stable(samples,now);f.require(memory()>=MEMORY,'HOST_IN_SLOT_MEMORY_BEFORE_POST')
    value=dict(name=name,command=list(COMMANDS[name]),upper=upper,started_epoch=now,
        accounting_basis='FULL_POSTED_UPPER_NO_UNKNOWN_REFUND',provider_authority=False)
    exclusive_json(child/('action-'+name+'-intent.json'),value);return value


def run(name,samples_path=None):
    from tools.okx_overnight.f4_host_profile import enforce
    from tools.okx_overnight import f4prep_closeout_action as old
    from tools.okx_overnight.a1_meter import allocation,process_io
    enforce();root=c.context()['root'];authority(root)
    gates(root,before_native=name=='native102')
    samples=doc(samples_path)['samples'] if name=='native102' else None
    if name=='native102':
        receipt=Path(samples_path)
        f.require(receipt.parent==root/CHILD and receipt.name.startswith('memory-screen-')
            and receipt.suffix=='.json' and not receipt.is_symlink(),
            'HOST_OWN_EXCLUSIVE_MEMORY_RECEIPT')
    posted=post(root,name,now=time.time(),samples=samples)
    before=old.own_cpu();before_io=process_io();start=time.monotonic();error=None
    signal.alarm(posted['upper']['wall_seconds'])
    try:
        command=COMMANDS[name];sys.argv=list(command)
        try:runpy.run_module('tools.okx_overnight.'+command[0],run_name='__main__')
        except SystemExit as exception:
            if exception.code not in (None,0):raise
    except BaseException as exception:error=exception;raise
    finally:
        signal.alarm(0);cpu=old.own_cpu()-before;io=process_io();facts=allocation(root)
        within=(0<=cpu<=posted['upper']['cpu_millis']*1000
            and facts['output_bytes']+facts['temp_bytes']<=p.PRICING_PREP['output_bytes']
            and time.monotonic()-start<=posted['upper']['wall_seconds'])
        result=dict(status='PASS' if error is None and within else 'STOP_RETAINED_NO_RETRY',
            error_type=type(error).__name__ if error else None,charged_upper=posted['upper'],
            host_cgroup_cpu_microseconds=cpu,host_syscall_rchar_delta=io['rchar']-before_io['rchar'],
            elapsed_seconds=time.monotonic()-start,allocated=facts,full_upper_retained=True)
        exclusive_json(root/CHILD/('action-'+name+'-result.json'),result)
        if result['status']!='PASS':exclusive_json(root/CHILD/'STOP.json',result)
        f.require(within,'HOST_ACTUAL_CPU_OUTPUT_WALL_INSIDE_FULL_UPPER')


if __name__=='__main__':
    args=sys.argv[1:]
    if args==['begin']:begin()
    elif args==['wait']:wait_memory()
    elif len(args) in (1,2) and args[0] in COMMANDS:
        f.require((args[0]=='native102')==(len(args)==2),'HOST_NATIVE102_ONLY_MEMORY_RECEIPT_ARG')
        run(args[0],args[1] if len(args)==2 else None)
    else:raise ValueError('HOST_NO_ARBITRARY_COMMAND')
