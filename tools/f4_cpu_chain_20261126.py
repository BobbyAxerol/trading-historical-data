"""Finite ordinary-slot coordinator. No idle build-slot ownership or retry.

READY/GO prevents an expired queued command from starting. Only this own
queued child may be terminated before GO; admitted actions keep their own
original fences. No other job/session is inspected for cancellation.
"""
import json
import math
import os
from pathlib import Path
import resource
import select
import signal
import subprocess
import sys
import time
from tools.okx_overnight import f4cpu as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.authority import exclusive_json
ORIGINAL=a
if os.environ.get(c.KEY)==c.CPU_CLOCK_NAME:
    from tools.okx_overnight import f4cpuclock as a
if os.environ.get(c.KEY)==c.CPU_CLOCK_REPAIR_NAME:
    from tools.okx_overnight import f4cpuclock_repair as a
if os.environ.get(c.KEY)==c.BINDING_CONTINUATION_NAME:
    from tools.okx_overnight import f4binding_continuation as a
if os.environ.get(c.KEY)==c.EXACT_NAME:
    from tools.okx_overnight import f4exact as a
if os.environ.get(c.KEY)==c.DISK_NAME:
    from tools.okx_overnight import f4disk as a
if os.environ.get(c.KEY) in c.METADATA_CONTEXTS:
    from tools.okx_overnight import f4metadata as a
if os.environ.get(c.KEY) in c.CLOSEOUT_LINEAGE:
    a=c.authority_module(os.environ[c.KEY])

REPO=Path('/srv/primus/src/historical-market-data')
ROOT=c.CONTROL/a.ROOT_NAME
RETAINED_FOLDER=c.CONTROL/'f4-cpu-contract-controller-20261126-v1'
FOLDER=c.CONTROL/'f4-cpu-contract-controller-20261126-readmission-v1'
if os.environ.get(c.KEY)==c.CPU_CLOCK_NAME:
    FOLDER=c.CONTROL/'f4-cpu-clock-controller-20261127-v1'
if os.environ.get(c.KEY)==c.CPU_CLOCK_REPAIR_NAME:
    FOLDER=c.CONTROL/'f4-cpu-clock-controller-20261127-correction-v1'
if os.environ.get(c.KEY)==c.BINDING_CONTINUATION_NAME:
    FOLDER=c.CONTROL/'f4-binding-continuation-controller-20261127-v1'
if os.environ.get(c.KEY)==c.EXACT_NAME:
    FOLDER=c.CONTROL/'f4-sqlite-exact-controller-20261127-v1'
if os.environ.get(c.KEY)==c.DISK_NAME:
    FOLDER=c.CONTROL/'f4-disk-stop-controller-20261127-v1'
if os.environ.get(c.KEY) in c.METADATA_CONTEXTS:
    ROOT=c.context()['root']
    FOLDER=c.CONTROL/a.ROOT_NAME/('primary-controller' if os.environ[c.KEY]==c.METADATA_NAME else 'correction-controller')
if os.environ.get(c.KEY) in c.CLOSEOUT_LINEAGE:
    FOLDER=c.CONTROL/(a.ROOT_NAME+'-controller')
RETAINED_PINS={
    'STOP.json':'61e07784cb93ed1af0d715147fc1e42cbe2ba254f164e3609b377c09851c63a3',
    'authority.json':'d5ddc0e79781b104807f03838e2b6daa6e7a822332abd7c91d2612bf72ab0e97',
    'begin-entry.json':'f416214645544bb952302badd946f8f70c40d3eda19cdc781be34e611008fca1',
    'begin-queue-intent.json':'0776a29da1d66a5f2584d54f109e91f6fac51673e2d5b5f18c31ff72e9bf2d66',
    'begin-queue-result.json':'16b0fae4154db2bf41ef3d88a7a2ac7813ffab8a4128f263542e805d447f05f3',
    'begin-slot-wait-debit.json':'4f6744074d17371681a680cdd0f90ff50a233116ffb172707f51726d36a7663a'}
PYTHON='/home/bobby/pool_alpha/.venv-hmd-reader/bin/python'
MODULE='tools/f4_cpu_chain_20261126.py'
ACTIONS=('begin','freeze_a','native_a','freeze_b','native_b','finite','ongoing','create','commission')

def read(path):
    with Path(path).open('rb') as stream:raw=stream.read(4194305)
    f.require(len(raw)<=4194304,'F4CPU_COORDINATOR_BOUNDED_METADATA');return raw
def sha(raw):return __import__('hashlib').sha256(raw).hexdigest()
def doc(path):return json.loads(read(path))
def put(path,value):exclusive_json(path,value)
def wait_remaining(charges):
    f.require(type(charges) is list and all(type(v) is int and v>=0 for v in charges)
        and a.RETAINED_WAIT+sum(charges)<=a.WAIT_CAP,'F4CPU_CUMULATIVE_WAIT_NO_RESET')
    return a.WAIT_CAP-a.RETAINED_WAIT-sum(charges)
def clock(now):a.clock(now,initial=True)
def owner():
    f.require(a.selected() and os.getuid()==os.geteuid()==1000 and
        os.environ.get('PRIMUS_HMD_F4_CPU_APPROVED')=='approved' and
        os.environ.get('PRIMUS_HMD_F4_CPU_READMISSION_APPROVED')=='approved',
        'F4CPU_COORDINATOR_EXACT_OWNER_AND_READMISSION')
    if a is not ORIGINAL:
        f.require(os.environ.get('PRIMUS_HMD_F4_CPU_CLOCK_APPROVED')=='approved','F4CPUCLOCK_COORDINATOR_OWNER')
    if os.environ.get(c.KEY)==c.BINDING_CONTINUATION_NAME:
        f.require(os.environ.get('PRIMUS_HMD_F4_BINDING_CONTINUATION_APPROVED')=='approved',
            'F4BIND_EXPLICIT_NEW_CARD_OWNER')
    if os.environ.get(c.KEY)==c.EXACT_NAME:
        f.require(os.environ.get('PRIMUS_HMD_F4_SQLITE_EXACT_APPROVED')=='approved','F4EXACT_EXPLICIT_CARD_OWNER')
    if os.environ.get(c.KEY)==c.DISK_NAME:
        f.require(os.environ.get('PRIMUS_HMD_F4_SQLITE_EXACT_APPROVED')=='approved'
            and os.environ.get('PRIMUS_HMD_F4_DISK_READMISSION_APPROVED')=='approved','F4DISK_EXPLICIT_CARD_OWNER')
    if os.environ.get(c.KEY) in c.METADATA_LINEAGE:
        f.require(os.environ.get('PRIMUS_HMD_F4_SQLITE_EXACT_APPROVED')=='approved'
            and os.environ.get('PRIMUS_HMD_F4_METADATA_PROOF_APPROVED')=='approved','F4META_EXPLICIT_CARD_OWNER')
        for key in ('PRIMUS_HMD_FINISH_F_APPROVED','PRIMUS_HMD_F4_PRODUCTION_20261118_APPROVED',
            'PRIMUS_HMD_F4_REWINDOW_APPROVED'):
            f.require(os.environ.get(key)=='approved','F4META_INHERITED_LAUNCH_CONTRACT_'+key)
    if os.environ.get(c.KEY) in c.CLOSEOUT_LINEAGE:
        f.require(os.environ.get(a.APPROVAL)=='approved','F4C28_EXPLICIT_APPROVED_CARD')
def predecessor_witness():
    """Retain the exact pre-activation disk STOP; never retry its coordinator."""
    if os.environ.get(c.KEY)==c.REENTRY_NAME:
        from tools.okx_overnight.f4reentry_control import CONTROLLER, FIRST_STOP
        f.require(sha(read(CONTROLLER/'STOP.json'))==a.STOP_PIN and
            sha(read(CONTROLLER/'native_b-pre-GO-resource-STOP-retained.json'))==FIRST_STOP,
            'F4REENTRY_BOTH_PREDECESSOR_STOPS_RETAINED')
        return dict(stop_sha256=a.STOP_PIN,first_stop_sha256=FIRST_STOP,additional_wait_seconds=0)
    if os.environ.get(c.KEY)==c.CLOSEOUT_28_NAME:
        from tools.okx_overnight.f4closeout28_control import CONTROLLER
        f.require(sha(read(CONTROLLER/'STOP.json'))==a.STOP_PIN,'F4C28_OLD_STOP_UNCHANGED')
        return dict(stop_sha256=a.STOP_PIN,additional_wait_seconds=0)
    f.require({p.name for p in RETAINED_FOLDER.iterdir()}==set(RETAINED_PINS),
        'F4CPU_EXACT_RETAINED_PRE_ADMISSION_FILES')
    f.require(all(sha(read(RETAINED_FOLDER/name))==pin for name,pin in RETAINED_PINS.items()),
        'F4CPU_RETAINED_STOP_AUTHORITY_AND_WAIT_PINS')
    prior=doc(RETAINED_FOLDER/'authority.json')
    debit=doc(RETAINED_FOLDER/'begin-slot-wait-debit.json')['wait_seconds_upper']
    f.require(prior['proposal_sha256']==ORIGINAL.PROPOSAL and prior['retained_wait_seconds']==ORIGINAL.RETAINED_WAIT
        and prior['fixed_wait_end_epoch']==ORIGINAL.WAIT_END and prior['total_wait_cap_seconds']==ORIGINAL.WAIT_CAP
        and type(debit) is int and debit==1
        and doc(RETAINED_FOLDER/'begin-queue-result.json')==dict(action_started=True,exit_code=1),
        'F4CPU_READMISSION_NO_CLOCK_QUOTA_WAIT_OR_START_RESET')
    if a is not ORIGINAL:
        if os.environ.get(c.KEY) in c.BINDING_CONTEXTS:
            return dict(files_sha256=dict(RETAINED_PINS),**a.retained())
        from tools.okx_overnight.f4cpuclock_control import retained
        return dict(files_sha256=dict(RETAINED_PINS),**retained())
    return dict(files_sha256=dict(RETAINED_PINS),additional_wait_seconds=debit)
def charges():
    folders=[FOLDER]
    if os.environ.get(c.KEY)==c.METADATA_CORRECTED_NAME:
        folders.append(c.CONTROL/a.ROOT_NAME/'primary-controller')
    return [predecessor_witness()['additional_wait_seconds']]+[
        doc(p)['wait_seconds_upper'] for folder in folders for p in folder.glob('*-wait-debit.json')]
def authenticated():
    owner()
    if os.environ.get(c.KEY) in c.CLOSEOUT_LINEAGE:
        a.clock(time.time(),initial=not (ROOT/'activation-result.json').exists())
    else:clock(time.time())
    value=doc(FOLDER/'authority.json')
    f.require(not (FOLDER/'STOP.json').exists() and value['proposal_sha256']==a.PROPOSAL
        and value['source_sha256']==sha(read(REPO/MODULE))
        and value['retained_wait_seconds']==a.RETAINED_WAIT+predecessor_witness()['additional_wait_seconds']
        and value['fixed_wait_end_epoch']==a.WAIT_END
        and value['retained_predecessor']==predecessor_witness(),
        'F4CPU_COORDINATOR_PINNED_SOURCE_AND_OLD_WAIT')
    wait_remaining(charges());return value
def activate():
    owner();clock(time.time())
    if os.environ.get(c.KEY)==c.REENTRY_NAME:
        from tools.okx_overnight.f4reentry_control import locked_transition
        locked_transition()  # Refuse before creating the new controller folder.
    f.require(not FOLDER.exists() and not ROOT.exists() and sha(read(REPO/a.DOC))==a.PROPOSAL,
        'F4CPU_ONE_UNUSED_READMISSION_AND_UNACTIVATED_ROOT')
    prior=predecessor_witness()
    head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=REPO,timeout=10).decode().strip()
    f.require(subprocess.check_output(['git','show',head+':'+MODULE],cwd=REPO,timeout=10)==read(REPO/MODULE),
        'F4CPU_COMMITTED_COORDINATOR')
    if os.environ.get(c.KEY)==c.METADATA_NAME:
        FOLDER.parent.mkdir(mode=0o700)
    if os.environ.get(c.KEY) in c.METADATA_CONTEXTS:
        f.require(FOLDER.parent.resolve()==FOLDER.parent and
            FOLDER.parent.stat().st_mode&0o777==0o700,'F4META_PRIVATE_PHYSICAL_PACKET_PARENT')
    FOLDER.mkdir(mode=0o700)
    put(FOLDER/'authority.json',dict(source_commit=head,source_sha256=sha(read(REPO/MODULE)),
        proposal_sha256=a.PROPOSAL,retained_wait_seconds=a.RETAINED_WAIT+prior['additional_wait_seconds'],
        retained_predecessor=prior,total_wait_cap_seconds=a.WAIT_CAP,
        fixed_wait_end_epoch=a.WAIT_END,first_epoch=time.time(),new_market_starts=0))
def available_memory():
    return next(int(v.split()[1])*1024 for v in Path('/proc/meminfo').read_text().splitlines()
        if v.startswith('MemAvailable:'))
def resource_ready():
    root=os.statvfs('/');volume=os.statvfs(c.CONTROL)
    return a.resources_ready(root_free=root.f_bavail*root.f_frsize,root_inodes=root.f_favail,
        volume_free=volume.f_bavail*volume.f_frsize,volume_inodes=volume.f_favail,
        available=available_memory())
def memory(action):
    """One bounded window shared by both profiles; no idle slot ownership."""
    authenticated();now=time.time();attempt=ROOT/'resource-admission-attempt.json'
    seconds=a.RAM_WINDOW_SECONDS if os.environ.get(c.KEY) in c.DISK_CONTEXTS else 900
    if os.environ.get(c.KEY) in c.METADATA_CONTEXTS:attempt=c.CONTROL/a.ROOT_NAME/'resource-admission-attempt.json'
    if not attempt.exists():put(attempt,dict(epoch=now,end_epoch=min(now+seconds,a.WAIT_END)))
    window=doc(attempt);a.ram_clock(window['epoch'],window['end_epoch'],now)
    samples=[];started=time.time()
    try:
        while True:
            authenticated();a.ram_clock(window['epoch'],window['end_epoch'],time.time())
            available=available_memory()
            ready=available>=8*f.GIB and (os.environ.get(c.KEY) not in c.DISK_CONTEXTS or resource_ready())
            samples=(samples+[dict(epoch=time.time(),bytes=available)])[-3:] if ready else []
            if len(samples)==3:break
            time.sleep(min(15,max(.01,window['end_epoch']-time.time())))
    finally:
        upper=math.ceil(time.time()-started)
        put(FOLDER/(action+'-memory-wait-debit.json'),dict(wait_seconds_upper=upper,epoch=time.time()))
    wait_remaining(charges())
    suffix='-initial.json' if os.environ.get(c.KEY) in c.CPU_REPAIR_CONTEXTS else '.json'
    put(ROOT/('memory-'+action+suffix),dict(native=action,samples=samples,
        first_wait_epoch=doc(ROOT/'memory-wait-first.json')['epoch'],end_epoch=window['end_epoch'],no_idle_slot=True))
def disk_native_queue(action):
    """Resource refusals may wait BEFORE GO only; admitted actions never retry."""
    from tools.okx_overnight import f4_ram_samples as ram
    authenticated();f.require(os.environ.get(c.KEY) in c.DISK_CONTEXTS and action in ('native_a','native_b')
        and not (FOLDER/(action+'-queue-intent.json')).exists(),'F4DISK_ONE_NATIVE_QUEUE')
    native_pin(action);memory(action)
    initial=doc(ROOT/('memory-'+action+'-initial.json'));samples=initial['samples']
    window=doc((c.CONTROL/a.ROOT_NAME if os.environ.get(c.KEY) in c.METADATA_CONTEXTS else ROOT)/'resource-admission-attempt.json')
    started=time.time();sent=False;attempt=0
    put(FOLDER/(action+'-queue-intent.json'),dict(epoch=started,pre_intent_resource_wait=True))
    def remaining():
        authenticated();now=time.time();a.ram_clock(window['epoch'],window['end_epoch'],now)
        left=min(window['end_epoch']-now,a.WAIT_END-now,wait_remaining(charges())-(now-started))
        f.require(left>0,'F4DISK_PRE_INTENT_WAIT_LIMIT');return left
    def sample():
        nonlocal samples
        now=time.time();available=available_memory()
        samples=ram.sample(samples,epoch=now,available_bytes=available,floor_bytes=8*f.GIB) if resource_ready() else []
        return ram.ready(samples,now=now,floor_bytes=8*f.GIB)
    try:
        while True:
            remaining()
            if not sample():
                time.sleep(min(15,remaining()));continue
            attempt+=1;label=action+'-preintent-'+str(attempt)
            rr,rw=os.pipe();gr,gw=os.pipe();child=None;resource_refusal=False
            argv=['/usr/local/bin/primus-build','--wait','--',PYTHON,'-B','-m',
                'tools.f4_cpu_chain_20261126','entry',action,str(rw),str(gr)]
            put(FOLDER/(label+'-intent.json'),dict(argv=argv,epoch=time.time(),action_started=False))
            try:
                child=subprocess.Popen(argv,pass_fds=(rw,gr),cwd=REPO);os.close(rw);rw=-1;os.close(gr);gr=-1
                while child.poll() is None:
                    left=remaining();sample()
                    ready,_,_=select.select([rr],[],[],min(15,left))
                    if not ready:continue
                    token=os.read(rr,1)
                    if token!=b'R':break
                    if not sample():resource_refusal=True;break
                    # Identity/mount/health are not transient resource exceptions.
                    from tools.okx_overnight import f4commission_control as ctl
                    ctl.activation.host();a.health();remaining()
                    if not sample():resource_refusal=True;break
                    put(ROOT/('memory-'+action+'.json'),dict(initial,samples=samples,ready_epoch=time.time(),
                        initial_receipt_sha256=sha(read(ROOT/('memory-'+action+'-initial.json')))))
                    upper=math.ceil(time.time()-started);wait_remaining(charges()+[upper])
                    put(FOLDER/(action+'-slot-wait-debit.json'),dict(wait_seconds_upper=upper,epoch=time.time()))
                    os.write(gw,b'G');sent=True;os.close(gw);gw=-1
                    code=child.wait()
                    put(FOLDER/(label+'-result.json'),dict(exit_code=code,action_started=True))
                    put(FOLDER/(action+'-queue-result.json'),dict(exit_code=code,action_started=True))
                    f.require(code==0,'F4DISK_ADMITTED_NATIVE_FAILED_NO_RETRY');return
                # EOF/75 or stale resource witness: cancel only our pre-GO child.
                os.close(gw);gw=-1
                try:code=child.wait(timeout=12)
                except subprocess.TimeoutExpired:
                    child.terminate();code=child.wait(timeout=10)
                put(FOLDER/(label+'-result.json'),dict(exit_code=code,action_started=False,
                    status=('PRE_INTENT_RESOURCE_WAIT_NOT_NATIVE_RETRY' if code==75 or resource_refusal
                        else 'PRE_GO_LAUNCHER_FAILURE')))
                f.require(code==75 or (resource_refusal and code==1),'F4DISK_UNEXPECTED_PRE_GO_LAUNCHER_FAILURE')
            finally:
                if not sent and child is not None and child.poll() is None:
                    child.terminate()
                    try:child.wait(timeout=10)
                    except subprocess.TimeoutExpired:child.kill();child.wait(timeout=10)
                for fd in (rr,rw,gr,gw):
                    if fd>=0:os.close(fd)
    finally:
        if not sent:
            put(FOLDER/(action+'-slot-wait-debit.json'),dict(wait_seconds_upper=math.ceil(time.time()-started),
                epoch=time.time(),action_started=False))
def full_fit(action):
    """Fresh original ledgers/source/full pricing before CREATE or network."""
    from tools.okx_overnight import f4commission_control as ctl,f4r_stop,n04_budget as daily
    from tools.okx_overnight import f4_production18_control as control,f4full_pricing as pricing
    from tools.okx_overnight import f4finish_fit as fit,f4_calendar_forecast as cal,f4window_control as window,f4cache_prefreeze
    from tools import f4_dated_host_20261126 as host
    if os.environ.get(c.KEY) in c.CLOSEOUT_LINEAGE:a.clock(time.time())
    else:clock(time.time())
    a.health()
    f.require(sha(read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==a.MANIFEST,
        'F4CPU_QUEUE_UNCHANGED_MANIFEST')
    qualified=control.qualified_source()
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=host.now()) as shared:
        a.pending(db,now_ms=host.now());state=shared.report(now_ms=host.now())
        f.require(state['pending_reservations']==0 and state['stop_reason'] is None,'F4CPU_QUEUE_SHARED_CLEAN')
        config=host.config_for(qualified,doc(c.CONTROL/f4cache_prefreeze.ROOT_NAME/'production-config.json'))
        prices=pricing.build(config,policy=a)
        complete=fit.screen(finite_cycles=prices['finite_price'],modes=prices['modes'],prep=prices['prep_debit'],
            finalization=prices['finalization'],now_ms=host.now(),authority=a);fit.require_fit(complete,authority=a)
        six=lambda v:{k:v[k] for k in cal.CAPS}
        packed=cal.pack(finite=six(prices['finite_price']),modes={k:six(v['transaction']) for k,v in prices['modes'].items()},
            finalization=six(prices['finalization']),now_ms=host.now(),prep_wall_millis=480000,
            deadline_ms=a.DEADLINE*1000,current_day_charged=state['charged'],split_finite=True,
            caps=a.DAY_CAPS,dated_caps=a.DATED_CAPS,mode_order=cal.MODES,finite_costs=prices['transactions'])
        f.require(packed['status']=='FORECAST_PACKABLE_NOT_ADMISSION' and packed['plan']['steps'][0]['name']=='canary'
            and packed['plan']['steps'][0]['day']==host.now()//86400000,'F4CPU_QUEUE_FULL_CALENDAR')
        window.lifetime(prices);limit=a.worker_limit(db)
        f.require(all(prices['finite_price'][k]+prices['finalization'][k]+sum(v['transaction'][k]
            for v in prices['modes'].values())<=limit[k] for k in limit),'F4CPU_FULL_PRICE_WITHIN_LINKED12000')
        put(FOLDER/(action+'-fresh-fit.json'),dict(prices=prices,complete=complete,calendar=packed,shared=state,worker_limit=limit))
def entry(action,ready_fd,go_fd):
    authenticated();f.require(action in ACTIONS,'F4CPU_EXACT_QUEUED_ACTION')
    from tools.okx_overnight.f4_host_profile import enforce
    enforce();os.write(ready_fd,b'R');os.close(ready_fd)
    ready,_,_=select.select([go_fd],[],[],10)
    f.require(ready and os.read(go_fd,1)==b'G','F4CPU_PARENT_GO_BEFORE_ACTION');os.close(go_fd)
    authenticated();put(FOLDER/(action+'-entry.json'),dict(epoch=time.time()))
    if action in ('create','commission'):
        used=resource.getrusage(resource.RUSAGE_SELF)
        resource.setrlimit(resource.RLIMIT_CPU,(math.ceil(used.ru_utime+used.ru_stime)+60,6000));signal.alarm(180)
        full_fit(action);signal.alarm(0);resource.setrlimit(resource.RLIMIT_CPU,(6000,6000))
    if action=='commission':
        from tools.f4_dated_host_20261126 import bootstrap
        pin=doc(ROOT/c.context()['native_pair'][0]/'config.json')['source_zip_sha256']
        os.execv(PYTHON,[PYTHON,'-I','-B','-c',bootstrap(pin,'commission')])
    module=('tools.okx_overnight.f4exact_control' if os.environ.get(c.KEY) in c.EXACT_CONTEXTS else
        'tools.okx_overnight.f4cpuclock_control' if a is not ORIGINAL else 'tools.okx_overnight.f4cpu_control')
    interpreter=PYTHON if os.environ.get(c.KEY) in c.EXACT_CONTEXTS else '/usr/bin/python3'
    os.execv(interpreter,[interpreter,'-B','-m',module,action])
def native_pin(action):
    """A committed pin boundary, not permission to start or retry a native."""
    f.require(action in ('native_a','native_b'),'F4CPU_EXACT_NATIVE_PIN')
    freeze='freeze_a' if action=='native_a' else 'freeze_b'
    f.require(doc(FOLDER/(freeze+'-queue-result.json'))==dict(exit_code=0,action_started=True),
        'F4CPU_REAL_FREEZE_BEFORE_PIN')
    folder=ROOT/c.context()['native_pair'][0 if action=='native_a' else 1]
    raw=read(folder/'config.json');config=json.loads(raw)
    card=subprocess.check_output(['git','show','HEAD:'+a.EXECUTION_DOC],cwd=REPO,timeout=10)
    head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=REPO,timeout=10).decode().strip()
    f.require(card==read(REPO/a.EXECUTION_DOC) and head!=config['source_commit']
        and sha(raw).encode() in card and config['source_zip_sha256'].encode() in card
        and config['params']['expected_test_ids_sha256'].encode() in card,
        'F4CPU_SEPARATE_COMMITTED_NATIVE_PINS_BEFORE_INTENT')


def closeout_queue(action):
    """One nonwaiting ordinary-slot attempt. A pre-GO refusal is not a start."""
    authenticated()
    f.require(action in ACTIONS and not (FOLDER/(action+'-entry.json')).exists()
        and not (FOLDER/(action+'-queue-result.json')).exists(),'F4C28_NO_ADMITTED_ACTION_RETRY')
    reentry=os.environ.get(c.KEY)==c.REENTRY_NAME
    memory_ready=None
    if action.startswith('native_'):
        native_pin(action)
        receipt=ROOT/('memory-'+action+'.json')
        if reentry:
            f.require(not receipt.exists(),'F4REENTRY_NATIVE_RESOURCE_RECEIPT_ONLY_AT_GO')
            memory_ready=closeout_memory(action, defer=True)
            if memory_ready is None:return False
        elif not receipt.exists():closeout_memory(action)
    rr,rw=os.pipe();gr,gw=os.pipe();started=time.monotonic();sent=False;child=None
    attempt=len(list(FOLDER.glob(action+'-pre-go-*-wait-debit.json')))+1
    label=action+'-pre-go-'+str(attempt)
    budget=min(15,wait_remaining(charges()))
    f.require(budget>0,'F4C28_PRE_GO_WAIT_BUDGET_EXHAUSTED')
    argv=['/usr/local/bin/primus-build','--',PYTHON,'-B','-m','tools.f4_cpu_chain_20261126',
        'entry',action,str(rw),str(gr)]
    try:
        child=subprocess.Popen(argv,pass_fds=(rw,gr),cwd=REPO)
        os.close(rw);rw=-1;os.close(gr);gr=-1
        readable,_,_=select.select([rr],[],[],budget)
        status=os.read(rr,1) if readable else b''
        if status==b'R':
            authenticated()
            if os.environ.get(c.KEY)==c.REENTRY_NAME and not resource_ready():
                # No action was admitted. Release only our private GO pipe.
                os.close(gw);gw=-1
                child.wait(timeout=12)
                return False
            if action.startswith('native_'):
                values=(memory_ready or doc(ROOT/('memory-'+action+'.json')))['samples']
                f.require(resource_ready() and 0<=time.time()-values[-1]['epoch']<=60,'F4C28_FRESH_NATIVE_RESOURCE')
            upper=math.ceil(time.monotonic()-started)
            wait_remaining(charges()+[upper])
            if memory_ready is not None:
                put(receipt,memory_ready)
            put(FOLDER/(label+'-wait-debit.json'),dict(wait_seconds_upper=upper,epoch=time.time(),go=True))
            os.write(gw,b'G');sent=True
            code=child.wait()
            put(FOLDER/(action+'-queue-result.json'),dict(exit_code=code,action_started=True))
            f.require(code==0,'F4C28_ACTION_FAILED_RETAINED_NO_RETRY')
            return True
        if readable and child.wait(timeout=2)==75:return False
        raise ValueError('F4C28_ORDINARY_SLOT_DID_NOT_ADMIT')
    finally:
        if not sent:
            if child is not None and child.poll() is None:
                # Only close our private GO channel. The child has no action
                # authority without receiving GO; never terminate foreign work.
                os.close(gw);gw=-1
            put(FOLDER/(label+'-wait-debit.json'),dict(wait_seconds_upper=math.ceil(time.monotonic()-started),
                epoch=time.time(),go=False))
        for fd in (rr,rw,gr,gw):
            if fd>=0:os.close(fd)


def closeout_memory(action, *, defer=False):
    # Sampling never holds the build slot. Both profiles share the fixed
    # 1800-second original RAM admission window.
    path=ROOT/'resource-admission-attempt.json';started=time.time()
    if not path.exists():put(path,dict(epoch=started,end_epoch=min(started+a.RAM_WINDOW_SECONDS,a.PREP_END)))
    window=doc(path);samples=[]
    try:
        f.require(wait_remaining(charges())>=32,'F4C28_RAM_SAMPLE_WAIT_BUDGET')
        for i in range(3):
            if i:time.sleep(15.05)
            stamp=time.time();a.ram_clock(window['epoch'],window['end_epoch'],stamp)
            ready=resource_ready()
            if defer and not ready:return None
            f.require(ready,'F4C28_MEMORY_DISK_OR_INODE_FLOOR')
            samples.append(dict(epoch=stamp,bytes=available_memory()))
        value=dict(native=action,samples=samples,
            first_wait_epoch=doc(ROOT/'memory-wait-first.json')['epoch'],
            end_epoch=window['end_epoch'],no_idle_slot=True)
        if defer:return value
        put(ROOT/('memory-'+action+'.json'),value)
    finally:
        put(FOLDER/(action+'-memory-'+str(time.time_ns())+'-wait-debit.json'),
            dict(wait_seconds_upper=math.ceil(time.time()-started),epoch=time.time()))
    wait_remaining(charges())


def closeout_main(args):
    f.require(len(args)==2 and args[0]=='closeout' and args[1] in ACTIONS,'F4C28_EXACT_COORDINATOR_ACTION')
    action=args[1]
    if action=='begin' and not FOLDER.exists():activate()
    for prior in ACTIONS[:ACTIONS.index(action)]:
        f.require(doc(FOLDER/(prior+'-queue-result.json'))==dict(exit_code=0,action_started=True),
            'F4C28_REAL_PRECEDING_ACTION_REQUIRED')
    try:
        if not closeout_queue(action):
            print(json.dumps(dict(status='SLOT_BUSY_BEFORE_ACTION',action=action)),flush=True)
            return 75
        if action=='commission':
            from tools.f4_dated_host_20261126 import launch_follow
            pin=doc(ROOT/c.context()['native_pair'][0]/'config.json')['source_zip_sha256']
            launch_follow(pin)
    except BaseException as error:
        put(FOLDER/'STOP.json',dict(status='STOP_RETAINED_NO_RETRY',action=action,
            message=str(error)[:2048],epoch=time.time()))
        raise
    return 0


def queue(action):
    if os.environ.get(c.KEY) in c.DISK_CONTEXTS and action.startswith('native_'):
        return disk_native_queue(action)
    authenticated();f.require(action in ACTIONS and not (FOLDER/(action+'-queue-intent.json')).exists(),'F4CPU_ONE_ACTION_NO_RETRY')
    if action.startswith('native_'):native_pin(action);memory(action)
    rolling=action.startswith('native_') and os.environ.get(c.KEY) in c.CPU_REPAIR_CONTEXTS
    if rolling:
        from tools.okx_overnight import f4_ram_samples as ram
        initial=doc(ROOT/('memory-'+action+'-initial.json'));samples=initial['samples']
        window=doc(ROOT/'resource-admission-attempt.json')
    rr,rw=os.pipe();gr,gw=os.pipe();sent=False;started=time.time()
    argv=['/usr/local/bin/primus-build','--wait','--',PYTHON,'-B','-m','tools.f4_cpu_chain_20261126','entry',action,str(rw),str(gr)]
    put(FOLDER/(action+'-queue-intent.json'),dict(argv=argv,epoch=started))
    child=subprocess.Popen(argv,pass_fds=(rw,gr),cwd=REPO);os.close(rw);os.close(gr)
    try:
        while child.poll() is None:
            left=min(a.WAIT_END-time.time(),wait_remaining(charges())-(time.time()-started))
            if rolling:
                a.ram_clock(window['epoch'],window['end_epoch'],time.time())
                left=min(left,window['end_epoch']-time.time())
                available=next(int(v.split()[1])*1024 for v in Path('/proc/meminfo').read_text().splitlines()
                    if v.startswith('MemAvailable:'))
                samples=ram.sample(samples,epoch=time.time(),available_bytes=available,floor_bytes=8*f.GIB)
            f.require(left>0,'F4CPU_WAIT_END_OR_CUMULATIVE_CAP')
            ready,_,_=select.select([rr],[],[],min(15 if rolling else 45,left))
            if not ready:
                print(json.dumps(dict(status='WAITING_ORDINARY_SLOT',action=action,remaining_seconds=math.floor(left))),flush=True);continue
            f.require(os.read(rr,1)==b'R','F4CPU_READY_OR_LAUNCHER_REFUSAL');authenticated()
            if rolling:
                a.ram_clock(window['epoch'],window['end_epoch'],time.time())
                available=next(int(v.split()[1])*1024 for v in Path('/proc/meminfo').read_text().splitlines()
                    if v.startswith('MemAvailable:'))
                samples=ram.sample(samples,epoch=time.time(),available_bytes=available,floor_bytes=8*f.GIB)
                f.require(available>=8*f.GIB and ram.ready(samples,now=time.time(),floor_bytes=8*f.GIB),
                    'F4CPU_FRESH_THREE_ROLLING_SAMPLES_BEFORE_GO')
                put(ROOT/('memory-'+action+'.json'),dict(initial,samples=samples,ready_epoch=time.time(),
                    initial_receipt_sha256=sha(read(ROOT/('memory-'+action+'-initial.json')))))
            upper=math.ceil(time.time()-started);wait_remaining(charges()+[upper])
            put(FOLDER/(action+'-slot-wait-debit.json'),dict(wait_seconds_upper=upper,epoch=time.time()))
            os.write(gw,b'G');sent=True;os.close(gw);gw=-1
            code=child.wait();put(FOLDER/(action+'-queue-result.json'),dict(exit_code=code,action_started=True))
            f.require(code==0,'F4CPU_ACTION_FAILED_RETAINED_NO_RETRY');return
        raise ValueError('F4CPU_LAUNCHER_EXITED_BEFORE_ACTION')
    finally:
        if not sent and child.poll() is None:
            child.terminate()
            try:child.wait(timeout=10)
            except subprocess.TimeoutExpired:child.kill();child.wait(timeout=10)
        os.close(rr)
        if gw>=0:os.close(gw)
def phase(command):
    # Freeze output needs a reviewed, separate Git pin commit. Returning here
    # releases the slot; it is neither a failed attempt nor a new grant.
    if command=='qualify':
        activate();return ACTIONS[:2],'NATIVE_A_PIN_COMMIT_REQUIRED'
    if command=='continue_a':
        authenticated();native_pin('native_a')
        return ACTIONS[2:4],'NATIVE_B_PIN_COMMIT_REQUIRED'
    if command=='continue_b':
        authenticated();native_pin('native_b')
        return ACTIONS[4:7],'QUALIFICATION_COMPLETE'
    if command=='publish':
        authenticated();f.require(doc(FOLDER/'ongoing-queue-result.json')['exit_code']==0,'F4CPU_REAL_QUALIFICATION_FIRST')
        return ACTIONS[7:],'ACTUAL_CANARY_COMPLETE_FOLLOW_LAUNCHED'
    raise ValueError('F4CPU_EXACT_COORDINATOR_COMMAND')
def main():
    args=sys.argv[1:]
    if len(args)==4 and args[0]=='entry':return entry(args[1],int(args[2]),int(args[3]))
    if os.environ.get(c.KEY) in c.CLOSEOUT_LINEAGE:return closeout_main(args)
    f.require(len(args)==1,'F4CPU_EXACT_COORDINATOR_COMMAND')
    actions,status=phase(args[0])
    resource.setrlimit(resource.RLIMIT_CPU,(29,6000))
    try:
        for action in actions:queue(action)
    except BaseException as error:
        target=FOLDER/('coordinator-error.json' if (FOLDER/'STOP.json').exists() else 'STOP.json')
        put(target,dict(status='STOP_RETAINED_NO_RETRY',message=str(error)[:2048],epoch=time.time()));raise
    if args==['publish']:
        from tools.f4_dated_host_20261126 import launch_follow
        pin=doc(ROOT/c.context()['native_pair'][0]/'config.json')['source_zip_sha256'];launch_follow(pin)
    print(json.dumps(dict(status=status)),flush=True)

if __name__=='__main__':sys.exit(main())
