"""HOST-only bounded ordinary queue. No frozen worker or financial edits.

The parent never sends GO after expiry. It may terminate its own queued child
ONLY before sending GO; even a concurrent READY cannot begin an action. After
GO, original action/worker limits exclusively govern and no waiter kills it.
"""
import hashlib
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

REPO=Path('/srv/primus/src/historical-market-data')
ROOT=Path('/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1/f4-fastpath-shared-mirror-repair-20261126-v1')
FOLDER=ROOT/'slot-wait-completion'
DOC='OKX_F4_SLOT_WAIT_COMPLETION_PROPOSAL_20261126.md'
MODULE='tools/f4_slot_wait_20261126.py'
TEST='tests/test_f4_slot_wait_20261126.py'
CARD='8f49c59badd03f8a7f940d4b65c23ca0442499ff66bb64b1798e9660835fae38'
TERMINAL='28d79aee37a12e621cbebc013e7aaa353ce0373a48d4b9866f2ebfa0979469c5'
ZIP='14bfbb66bb80fdf301d520eec173d4a3f4599c079a0c43aa55dbcfd421599dc7'
MANIFEST='fa7db6b2793b30458d78245560b00002a1c11f9e8da9ab71cd153cc6dfdab41c'
END=1795690800 # 26Nov11:00UTC /18:00VN; never moved by activation.
PREP_END=1795708800
PYTHON='/home/bobby/pool_alpha/.venv-hmd-reader/bin/python'
CONTEXT='F4_SHARED_MIRROR_SOURCE_REPAIR_20261126'

def require(ok,reason):
    if not ok:raise ValueError(reason)
def read(path):
    with Path(path).open('rb') as stream:raw=stream.read(4194305)
    require(len(raw)<=4194304,'SLOT_WAIT_BOUNDED_METADATA');return raw
def sha(raw):return hashlib.sha256(raw).hexdigest()
def doc(path):return json.loads(read(path))
def put(path,value):
    from tools.okx_overnight.authority import exclusive_json
    exclusive_json(path,value)
def clock(first,end,now):
    require(all(type(v) in (int,float) and math.isfinite(v) for v in (first,end,now))
        and first<=now<end<=min(first+3600,END) and now+10800<PREP_END,
        'SLOT_WAIT_FIXED_CLOCK_OR_CAP')
def permitted(ready,go,now,first,end):
    clock(first,end,now)
    require(ready==b'R' and go==b'G','SLOT_WAIT_EXPLICIT_READY_AND_GO')
    return True
def extra_remaining(charges):
    require(type(charges) is list and all(type(v) is int and v>=0 for v in charges)
        and sum(charges)<=3600,'SLOT_WAIT_EXTRA_CUMULATIVE_CAP')
    return 3600-sum(charges)
def owner():
    require(os.getuid()==os.geteuid()==1000
        and os.environ.get('PRIMUS_HMD_F4_CONTEXT')==CONTEXT
        and os.environ.get('PRIMUS_HMD_F4_SLOT_WAIT_APPROVED')=='approved',
        'SLOT_WAIT_EXACT_OWNER_AND_CONTEXT')
def old_wait_pins():
    paths=sorted((ROOT/'resource-admission').glob('wait-*.json'))
    require(1792+sum(doc(p)['wait_seconds_upper'] for p in paths)==3600,
        'SLOT_WAIT_FULL_OLD_DEBIT_RETAINED')
    return {p.name:sha(read(p)) for p in paths}
def committed():
    require(sha(read(REPO/DOC))==CARD,'SLOT_WAIT_APPROVED_CARD')
    head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=REPO,timeout=10).decode().strip()
    for name in (DOC,MODULE,TEST):
        require(subprocess.check_output(['git','show',head+':'+name],cwd=REPO,timeout=10)==read(REPO/name),
            'SLOT_WAIT_COMMITTED_HOST_ONLY_ADAPTER')
    return head
def activate():
    owner();head=committed();first=time.time();end=min(first+3600,END);clock(first,end,first)
    require(not FOLDER.exists() and sha(read(ROOT/'resource-admission-terminal.json'))==TERMINAL
        and not (ROOT/'STOP.json').exists() and not (ROOT/'commission-intent.json').exists()
        and not (ROOT/'action-create-intent.json').exists(),'SLOT_WAIT_UNUSED_EXTENSION_RETAINED_TERMINAL')
    value=dict(proposal_sha256=CARD,owner_approval='Duyệt hết bạn làm tiếp nhé',source_commit=head,
        source_sha256=sha(read(REPO/MODULE)),old_terminal_sha256=TERMINAL,
        old_wait_pins=old_wait_pins(),old_wait_seconds=3600,total_wait_cap_seconds=7200,
        extra_wait_seconds=3600,first_epoch=first,end_epoch=end,fixed_end_epoch=END,
        source_zip_sha256=ZIP,manifest_sha256=MANIFEST,new_financial_reservations=0,
        extra_work_grant=0,host_admission_closeout_upper=dict(cpu_seconds=100,read_bytes=268435456,output_bytes=4194304),
        debit_basis='INSIDE_EXISTING_POSTED_PREP_MARGIN_NO_NEW_WORK_QUOTA')
    FOLDER.mkdir(mode=0o700);put(FOLDER/'authority.json',value);return value
def authenticated():
    owner();value=doc(FOLDER/'authority.json');clock(value['first_epoch'],value['end_epoch'],time.time())
    require(value['proposal_sha256']==CARD and value['old_terminal_sha256']==TERMINAL
        and value['total_wait_cap_seconds']==7200 and value['extra_work_grant']==0
        and value['old_wait_pins']==old_wait_pins() and value['source_sha256']==sha(read(REPO/MODULE))
        and sha(read(ROOT/'resource-admission-terminal.json'))==TERMINAL,
        'SLOT_WAIT_EXACT_APPEND_ONLY_EXTENSION')
    return value
def before_action(action):
    """Actual normal-slot, full original pricing/report/calendar before IO."""
    from tools.okx_overnight import f4mirror as a,f4commission_control as ctl,f4r_stop,n04_budget as daily
    from tools.okx_overnight import f4_production18_control as control,f4full_pricing as pricing
    from tools.okx_overnight import f4finish_fit as fit,f4_calendar_forecast as cal,f4window_control as window
    from tools import f4_dated_host_20261126 as host,f4_host_recovery_20261125 as finance
    from tools.okx_overnight import f4cache_prefreeze
    a.clock(time.time(),initial=True);require(not (ROOT/'STOP.json').exists(),'SLOT_WAIT_NO_STOP')
    require(sha(read(ctl.activation.PHYSICAL/'storage/_primus_metadata/release_manifest.json'))==MANIFEST,
        'SLOT_WAIT_NO_MANIFEST_REPIN')
    a.health();qualified=control.qualified_source();require(qualified['source_zip_sha256']==ZIP,'SLOT_WAIT_SAME_QUALIFIED_ZIP')
    with ctl.original_db() as db,daily.DailyLedger(ctl.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=host.now()) as shared:
        a.pending(db,now_ms=host.now());state=shared.report(now_ms=host.now())
        config=host.config_for(qualified,doc(ctl.activation.RUN/f4cache_prefreeze.ROOT_NAME/'production-config.json'))
        prices=pricing.build(config,policy=a)
        complete=fit.screen(finite_cycles=prices['finite_price'],modes=prices['modes'],prep=prices['prep_debit'],
            finalization=prices['finalization'],now_ms=host.now(),authority=a)
        fit.require_fit(complete,authority=a);six=lambda v:{k:v[k] for k in cal.CAPS}
        packed=cal.pack(finite=six(prices['finite_price']),modes={k:six(v['transaction']) for k,v in prices['modes'].items()},
            finalization=six(prices['finalization']),now_ms=host.now(),prep_wall_millis=480000,
            deadline_ms=a.DEADLINE*1000,current_day_charged=state['charged'],split_finite=True,
            caps=a.DAY_CAPS,dated_caps=a.DATED_CAPS,mode_order=cal.MODES,finite_costs=prices['transactions'])
        require(packed['status']=='FORECAST_PACKABLE_NOT_ADMISSION'
            and packed['plan']['steps'][0]['name']=='canary' and packed['plan']['steps'][0]['day']==host.now()//86400000,
            'SLOT_WAIT_COMPLETE_CALENDAR_FIT')
        window.lifetime(prices)
        require(all(prices['finite_price'][k]+prices['finalization'][k]+sum(v['transaction'][k]
            for v in prices['modes'].values())<=finance.WORKER_LIMIT[k] for k in finance.WORKER_LIMIT),
            'SLOT_WAIT_UNCHANGED_ORIGINAL_WORKER')
        put(FOLDER/(action+'-fresh-fit.json'),dict(prices=prices,complete=complete,calendar=packed,
            shared=state,provider_requests=0,new_reservations=0))
def entry(action,ready_fd,go_fd):
    authenticated()
    from tools.okx_overnight.f4_host_profile import enforce
    enforce();os.write(ready_fd,b'R');os.close(ready_fd)
    readable,_,_=select.select([go_fd],[],[],10)
    require(readable,'SLOT_WAIT_PARENT_ACK_TIMEOUT')
    go=os.read(go_fd,1);os.close(go_fd);value=authenticated()
    permitted(b'R',go,time.time(),value['first_epoch'],value['end_epoch'])
    put(FOLDER/(action+'-command-entry.json'),dict(epoch=time.time(),ready=True,parent_go=True))
    used=resource.getrusage(resource.RUSAGE_SELF);resource.setrlimit(resource.RLIMIT_CPU,
        (math.ceil(used.ru_utime+used.ru_stime)+20,resource.RLIM_INFINITY));signal.alarm(180)
    before_action(action);signal.alarm(0)
    used=resource.getrusage(resource.RUSAGE_SELF);children=resource.getrusage(resource.RUSAGE_CHILDREN)
    require(used.ru_utime+used.ru_stime+children.ru_utime+children.ru_stime<=45,
        'SLOT_WAIT_GUARD_FULL_PROCESS_TREE45CPU_IN_EXISTING100CPU_MARGIN')
    if action=='create':
        os.execv('/usr/bin/python3',['/usr/bin/python3','-B','-m','tools.okx_overnight.f4mirror_control','create'])
    from tools.f4_dated_host_20261126 import bootstrap
    os.execv(PYTHON,[PYTHON,'-I','-B','-c',bootstrap(ZIP,'commission')])
def queue(action):
    value=authenticated();require(action in ('create','commission'),'SLOT_WAIT_EXACT_ACTION')
    require(not (FOLDER/(action+'-queue-intent.json')).exists(),'SLOT_WAIT_NO_ACTION_RETRY')
    rr,rw=os.pipe();gr,gw=os.pipe();sent=False;started=time.time()
    argv=['/usr/local/bin/primus-build','--wait','--',PYTHON,'-B','-m','tools.f4_slot_wait_20261126',
        'entry',action,str(rw),str(gr)]
    put(FOLDER/(action+'-queue-intent.json'),dict(argv=argv,epoch=started,no_idle_build_slot=True))
    child=subprocess.Popen(argv,pass_fds=(rw,gr),cwd=REPO);os.close(rw);os.close(gr)
    try:
        while child.poll() is None:
            left=value['end_epoch']-time.time()
            if left<=0:raise TimeoutError('SLOT_WAIT_FIXED_END_OR_EXTRA3600S')
            readable,_,_=select.select([rr],[],[],min(45,left))
            if not readable:
                print(json.dumps(dict(status='WAITING_ORDINARY_SLOT_NO_ACTION',action=action,
                    remaining_wall_seconds=math.floor(left))),flush=True);continue
            ready=os.read(rr,1);require(ready==b'R','SLOT_WAIT_READY_OR_CHILD_REFUSAL')
            authenticated();permitted(ready,b'G',time.time(),value['first_epoch'],value['end_epoch'])
            upper=math.ceil(time.time()-started)
            extra_remaining([doc(p)['wait_seconds_upper'] for p in FOLDER.glob('*-wait-debit.json')]+[upper])
            put(FOLDER/(action+'-wait-debit.json'),dict(wait_seconds_upper=upper,
                old_wait_seconds=3600,epoch=time.time(),total_cap_seconds=7200))
            os.write(gw,b'G');sent=True;os.close(gw);gw=-1
            print(json.dumps(dict(status='NORMAL_SLOT_ADMITTED_ORIGINAL_ACTION',action=action)),flush=True)
            code=child.wait();put(FOLDER/(action+'-queue-result.json'),dict(exit_code=code,action_started=True))
            require(code==0,'SLOT_WAIT_ORIGINAL_ACTION_FAILED_NO_RETRY');return
        raise RuntimeError('SLOT_WAIT_LAUNCHER_REFUSED_BEFORE_ACTION')
    finally:
        if not sent and child.poll() is None:
            child.terminate()
            try:child.wait(timeout=10)
            except subprocess.TimeoutExpired:child.kill();child.wait(timeout=10)
        os.close(rr)
        if gw>=0:os.close(gw)
def main():
    args=sys.argv[1:]
    if len(args)==4 and args[0]=='entry':return entry(args[1],int(args[2]),int(args[3]))
    require(args==['chain'],'SLOT_WAIT_EXACT_COMMAND');activate()
    try:queue('create');queue('commission')
    except BaseException as error:
        put(FOLDER/'STOP.json',dict(status='STOP_RETAINED_NO_AUTOMATIC_RETRY',
            error_type=type(error).__name__,message=str(error)[:2048],epoch=time.time()))
        raise
    from tools.f4_dated_host_20261126 import launch_follow
    launch_follow(ZIP)
    print(json.dumps(dict(status='ACTUAL_CANARY_COMPLETE_ORIGINAL_FOLLOW_LAUNCHED_NOT_F4_COMPLETE')),flush=True)

if __name__=='__main__':main()
