"""One frozen FINISH-NOW coordinator. Idle sleeps never own the normal build slot.

Each action has an exclusive intent. No replay, market retry, cap renewal or
adoption of another source/frontier. Installed timers, not this waiter, do
ongoing work. Observation is not permission to force a timer invocation.
"""
import json
import os
from pathlib import Path
import resource
import subprocess
import time
from tools.okx_overnight import f4r_context as c,f4now_authority as a
from tools.okx_overnight import f4_production18_runtime as r,n04_budget as daily
from tools.okx_overnight.authority import exclusive_json
if os.environ.get(c.KEY) in (*c.JOURNAL_CONTEXTS,*c.UNIVERSE_CONTEXTS):a=c.authority_module(os.environ[c.KEY])

NOT_BEFORE=a.FIRST  # No mandatory next-day wait; exact retained original clock.
FOLDER=r.ROOT/'waiter'
UNIT='primus-hmd-okx-f4-now-waiter-20261119.service'
UNIT_PREFIX='primus-hmd-okx-f4-now-'
LIVE=('activating','active','reloading','deactivating')
if os.environ.get(c.KEY) in c.JOURNAL_CONTEXTS:
    UNIT_PREFIX='primus-hmd-okx-f4-journal-'
    UNIT=UNIT_PREFIX+'waiter-20261119.service'
if os.environ.get(c.KEY) in c.UNIVERSE_CONTEXTS:
    UNIT_PREFIX='primus-hmd-okx-f4-full-'
    UNIT=UNIT_PREFIX+'waiter-20261119.service'
if os.environ.get(c.KEY) in c.GAP_CONTEXTS:
    UNIT_PREFIX='primus-hmd-okx-f4-gap-'
    UNIT=UNIT_PREFIX+'waiter-20261121.service'
if os.environ.get(c.KEY)==c.FIT_NAME:
    UNIT_PREFIX='primus-hmd-okx-f4-fit-final-'
    UNIT=UNIT_PREFIX+'waiter-20261121.service'
if os.environ.get(c.KEY) in c.COMMISSION_CONTEXTS:
    UNIT_PREFIX='primus-hmd-okx-f4-commission-'
    UNIT=UNIT_PREFIX+'waiter-20261122.service'
if os.environ.get(c.KEY)==c.UTC_NAME:
    UNIT_PREFIX='primus-hmd-okx-f4-utc-'
    UNIT=UNIT_PREFIX+'waiter-20261125.service'
if os.environ.get(c.KEY)==c.CACHE_NAME:
    UNIT_PREFIX='primus-hmd-okx-f4-utc-cache-'
    UNIT=UNIT_PREFIX+'waiter-20261125.service'
if os.environ.get(c.KEY)==c.PREFREEZE_NAME:
    UNIT_PREFIX='primus-hmd-okx-f4-cache-prefreeze-'
    UNIT=UNIT_PREFIX+'waiter-20261125.service'
if os.environ.get(c.KEY)==c.DATED_NAME:
    UNIT_PREFIX='primus-hmd-okx-f4-dated-'
    UNIT=UNIT_PREFIX+'waiter-20261126.service'
if os.environ.get(c.KEY)==c.DATED_RECOVERY_NAME:
    UNIT_PREFIX='primus-hmd-okx-f4-dated-recovery-'
    UNIT=UNIT_PREFIX+'waiter-20261126.service'
if os.environ.get(c.KEY)==c.FASTPATH_NAME:
    UNIT_PREFIX='primus-hmd-okx-f4-fastpath-'
    UNIT=UNIT_PREFIX+'waiter-20261126.service'
if os.environ.get(c.KEY)==c.MIRROR_NAME:
    UNIT_PREFIX='primus-hmd-okx-f4-shared-mirror-'
    UNIT=UNIT_PREFIX+'waiter-20261126.service'
if os.environ.get(c.KEY) in c.CPU_CONTEXTS:
    UNIT_PREFIX='primus-hmd-okx-f4-cpu-contract-'
    UNIT=UNIT_PREFIX+'waiter-20261126.service'
if os.environ.get(c.KEY)==c.CLOSEOUT_28_NAME:
    UNIT_PREFIX='primus-hmd-okx-f4-closeout-'
    UNIT=UNIT_PREFIX+'waiter-20261128.service'
if os.environ.get(c.KEY)==c.REENTRY_NAME:
    UNIT_PREFIX='primus-hmd-okx-f4-reentry-'
    UNIT=UNIT_PREFIX+'waiter-20261201.service'

def read(path):return json.loads(r.read(path,65536))

def clean(value):
    assert value['Result']=='success' and value['ExecMainStatus']==value['NRestarts']=='0'
    assert value['MainPID']=='0' and value['ActiveState'] not in ('active','activating')

def next_step(*,now,canary,scheduled,installed,observed):
    """Pure transition choice; every real side effect still has its own gates."""
    assert now<a.DEADLINE-180
    if now<NOT_BEFORE:return 'SLEEP'
    if not canary:return 'CANARY'
    if not scheduled:return 'SCHEDULED'
    if not installed:return 'FINALIZE'
    return 'COMPLETE' if set(observed)=={'eth-rest','eth-archive','venue'} else 'OBSERVE'

def show(unit):
    fields=('Result','ExecMainStatus','NRestarts','MainPID','ActiveState','LoadState',
        'ExecMainExitTimestampMonotonic')
    raw=subprocess.check_output(['sudo','-n','systemctl','show',unit,*('-p'+v for v in fields)],timeout=15)
    return dict(line.split('=',1) for line in raw.decode().splitlines())

def scheduled_complete(folder,facts):
    """A publication receipt is visible before inclusive settlement and exit."""
    assert (facts['LoadState']=='loaded' and facts['Result'] in ('success','')
        and facts['ExecMainStatus']==facts['NRestarts']=='0'), 'F4_SCHEDULED_UNIT_FAILED_OR_LOST'
    if facts['ActiveState'] in LIVE:
        return False
    assert facts['ActiveState']=='inactive', 'F4_SCHEDULED_UNIT_NOT_CLEAN'
    clean(facts)
    if int(facts['ExecMainExitTimestampMonotonic'])==0:
        return False  # A scheduled unit is loaded before its timer fires.
    cycle=read(folder/'host-cycle-result.json')
    debit=read(folder/'inclusive-host-settlement.json')
    assert (cycle['status']=='F4_ORIGINAL_CYCLE_USERS_AND_PUBLICATION_COMPLETE_NOT_COMMISSIONED'
        and cycle['mode']=='scheduled' and cycle['same_finite_worker_pending'] is True
        and debit['original_finite_worker_still_pending'] is True
        and cycle['manifest_sha256']==debit['manifest_sha256']), 'F4_SCHEDULED_RECEIPT_SETTLEMENT_JOIN'
    return True

def bootstrap(pin,statement):
    return c.prefix()+'import hashlib,sys;from pathlib import Path;'+\
        f'p=Path({str(r.STAGE/"source.zip")!r});b=p.read_bytes();'+\
        f'assert len(b)<=4194304 and hashlib.sha256(b).hexdigest()=={pin!r};'+\
        'sys.path.insert(0,str(p));'+statement

def argv(name,code,*,root=False,wall=600):
    unit=UNIT_PREFIX+name+'-20261119'
    assert name.split('-')[0] in ('canary','queue','heartbeat','alert','complete','install','finish')
    base=['sudo','-n','systemd-run','--wait','--pipe','--unit='+unit,
        '--property=User='+('root' if root else 'bobby'),
        '--property=WorkingDirectory='+str(r.packet.REPO),'--property=Slice=primus-build.slice',
        '--property=CPUQuota=100%','--property=MemoryMax='+str(2*1024**3),
        '--property=MemorySwapMax=0','--property=TasksMax=128','--property=Restart=no',
        '--property=RuntimeMaxSec='+str(wall),
        '--setenv=PRIMUS_HMD_FINISH_F_APPROVED=approved']
    return base+([] if root else ['/usr/local/bin/primus-build','--wait','--'])+[
        ('/usr/bin/python3' if root and os.environ.get(c.KEY) not in (c.DATED_RECOVERY_NAME,*c.FASTPATH_CONTEXTS) else r.PYTHON),
        '-I','-B','-c',code]

def day_ready(delay=0):
    from tools.okx_overnight import f4_m4_day,f4r_stop
    stamp=r.now_ms()
    state=daily.read_status(r.SHARED/'ledger.sqlite',binding=f4r_stop.SHARED_BINDING,
        policy_digest=f4r_stop.SHARED_POLICY,now_ms=stamp)
    assert state['pending_reservations']==0 and state['stop_reason'] is None
    report=read(r.ROOT/'whole-fit-before-admission-pair700.json')
    mode='scheduled' if delay else 'canary'
    price=(report['utc_day_plan']['transaction_bounds'][mode]
        if report.get('schema')==r.fit.UTC_SCHEMA else
        f4_m4_day.cycle_price(report['priced_subset_with_margin']))
    return f4_m4_day.fits(price,
        {k:state['caps'][k]-state['charged'][k] for k in daily.CAPS},
        now_ms=stamp,deadline_ms=a.DEADLINE*1000,delay_ms=delay)

def admitted_canary():
    """Recheck after acquiring a possibly long-waited normal build slot."""
    from tools.okx_overnight.n02_tests import normal_slot
    normal_slot()
    if not day_ready():
        print(json.dumps(dict(status='WAITING_PRE_WORK_ADMISSION_NO_WORK_STARTED',
            provider_requests=0,updater_cycle_complete=False)),flush=True)
        return
    if c.context()['name'] in (*c.WINDOW_CONTEXTS,*c.SINGLE_CONTEXTS):
        from tools.okx_overnight.f4window_control import ensure_live_window
        ensure_live_window(r.approved_config(),now_ms=r.now_ms())
    r.run_cycle('canary')

class Waiter:
    def __init__(self):
        assert os.getuid()==os.geteuid()==1000 and c.context()['name'] in c.NOW_CONTEXTS
        assert not FOLDER.exists() and os.environ.get('INVOCATION_ID')
        # Actual idle unit, not a normal build scope or a requested descriptor.
        group=Path('/proc/self/cgroup').read_text().strip().split('::')[1]
        assert group.endswith('/'+UNIT)
        node=Path('/sys/fs/cgroup'+group)
        assert (node/'cpu.max').read_text().strip()=='25000 100000'
        assert (node/'memory.max').read_text().strip()==str(512*1024**2)
        assert (node/'memory.swap.max').read_text().strip()=='0'
        resource.setrlimit(resource.RLIMIT_CPU,(39,40))
        self.cfg=r.approved_config();self.pin=self.cfg['source_zip_sha256'];self.observed={};self.cache=set()
        self.deferrals=0
        FOLDER.mkdir(mode=0o700)
        exclusive_json(FOLDER/'intent.json',dict(source_zip_sha256=self.pin,deadline=a.DEADLINE,
            not_before=NOT_BEFORE,unit=UNIT,no_idle_build_slot=True,market_retry=False))

    def guard(self):
        from tools.okx_overnight.a1_meter import process_io,allocation
        use=resource.getrusage(resource.RUSAGE_SELF)
        assert use.ru_utime+use.ru_stime<39 and process_io()['rchar']<640*1024**2
        assert allocation(FOLDER)['output_bytes']<8*1024**2 and time.time()<a.DEADLINE-180

    def action(self,name,statement,*,root=False,wall=600):
        if name in ('canary','queue'):
            self.deferrals+=1;assert self.deferrals<=8
            name=name+'-'+str(self.deferrals)
        self.guard();path=FOLDER/(name+'-intent.json')
        args=argv(name,bootstrap(self.pin,statement),root=root,wall=wall)
        exclusive_json(path,dict(argv=args,source_zip_sha256=self.pin,epoch=time.time()))
        # No PIPE accumulation. Keep bounded own logs and poll with sleep.
        with (FOLDER/(name+'.out')).open('xb') as out,(FOLDER/(name+'.err')).open('xb') as err:
            process=subprocess.Popen(args,stdout=out,stderr=err,stdin=subprocess.DEVNULL)
            end=min(a.DEADLINE-180,time.time()+wall+30)
            while process.poll() is None:
                self.guard()
                assert time.time()<end and sum((FOLDER/(name+suffix)).stat().st_size
                    for suffix in ('.out','.err'))<65536
                time.sleep(30)
            assert process.returncode==0
        clean(show(UNIT_PREFIX+name+'-20261119.service'))
        rows=[]
        for line in (FOLDER/(name+'.out')).read_bytes().splitlines():
            if line.startswith(b'{'):
                value=json.loads(line)
                if isinstance(value,dict):rows.append(value)
        waiting=any(str(v.get('status','')).startswith('WAIT') for v in rows)
        exclusive_json(FOLDER/(name+'-done.json'),dict(status='PRE_WORK_WAIT_NO_CYCLE' if waiting
            else 'ACTUAL_UNIT_EXIT0',epoch=time.time()))
        return not waiting

    def day_ready(self,delay=0):
        return day_ready(delay)

    def observe(self):
        from tools.okx_overnight import n2_services
        folder=r.SHARED/'foreman'
        events=list(folder.iterdir());assert len(events)<=1024
        for event in events:
            path=event/'result.json'
            if str(path) in self.cache:continue
            mode,sep,invocation=event.name.rpartition('-')
            assert (sep and mode in n2_services.MODES and len(invocation)==32
                and all(k in '0123456789abcdef' for k in invocation)), 'F4_ONGOING_FOREMAN_EVENT_ID'
            facts=show(n2_services.name(mode)+'.service')
            if facts['ActiveState'] in LIVE:
                # The root controller creates result.json before its own
                # observation transaction commits. Neither a file nor the
                # earlier worker exit proves the root controller is done.
                continue
            clean(facts)
            assert (facts['LoadState']=='loaded' and facts['ActiveState']=='inactive'
                and int(facts['ExecMainExitTimestampMonotonic'])>0), 'F4_ONGOING_FOREMAN_REAL_TERMINAL'
            assert path.is_file(), 'F4_ONGOING_FOREMAN_TERMINAL_WITHOUT_RESULT'
            value=read(path)
            assert value['mode']==mode, 'F4_ONGOING_FOREMAN_RESULT_MODE'
            if value['status'] in ('WAITING_NORMAL_SHARED_SLOT_NO_WORK_STARTED','WAITING_PRE_WORK_ADMISSION_NO_WORK_STARTED'):
                self.cache.add(str(path));continue
            assert value['status']=='F4_ACTUAL_SCHEDULED_ONGOING_CYCLE_SETTLED'
            report=value['report']
            assert report['source_zip_sha256']==self.pin
            assert value['scheduled_execution_observed'] is True
            facts=show(value['actual_unit']['Id']);clean(facts)
            self.observed.setdefault(mode,dict(path=str(path),sha256=r.sha(r.read(path,65536)),
                archive_idle_only=bool(report.get('actual_archive_idle')),
                bounded_idle=bool(report.get('actual_bounded_idle'))))
            self.cache.add(str(path))

    def run(self):
        canary=scheduled=installed=False;scheduled_queued=False
        if c.context()['name'] in c.SINGLE_CONTEXTS:
            # The slot-held renewal/admission command already ran exactly ONE
            # canary. Authenticate its real receipt; never run a second one.
            receipt=read(r.STAGE/'canary/host-cycle-result.json')
            marker=read(r.ROOT/'slot-held-canary-completion.json')
            assert receipt['same_finite_worker_pending'] is True and marker['status']==\
                'ACTUAL_CANARY_EXIT0_SAME_SLOT_NOT_SECOND_MARKET_START'
            assert marker['receipt_sha256']==r.sha(r.read(r.STAGE/'canary/host-cycle-result.json'))
            canary=True
        while True:
            self.guard()
            step=next_step(now=time.time(),canary=canary,scheduled=scheduled,
                installed=installed,observed=self.observed)
            if step=='CANARY':
                if self.day_ready():
                    wall=self.cfg['per_cycle_work_limits']['wall_millis']//1000
                    if not self.action('canary','from tools.okx_overnight.f4now_waiter import admitted_canary;admitted_canary()',wall=wall):
                        time.sleep(60);continue
                    assert read(r.STAGE/'canary/host-cycle-result.json')['same_finite_worker_pending'] is True
                    canary=True
            elif step=='SCHEDULED':
                if not scheduled_queued and self.day_ready(600000):
                    if not self.action('queue','from tools.okx_overnight.f4_production18_control import queue_scheduled;queue_scheduled()'):
                        time.sleep(60);continue
                    assert (r.ROOT/'scheduled-queue-intent.json').exists();scheduled_queued=True
                if scheduled_queued:
                    facts=show('primus-hmd-okx-'+c.context()['stage_name']+'-scheduled.service')
                    scheduled=scheduled_complete(r.STAGE/'scheduled',facts)
            elif step=='FINALIZE':
                self.action('heartbeat','from tools.okx_overnight.f4_production18_control import heartbeat;heartbeat()')
                for name in ('alert','complete'):
                    self.action(name,'from tools.okx_overnight.f4_production18_control import '+name+';'+name+'()',root=True)
                self.action('install','from tools.okx_overnight.f4_production18_install import install;install()',root=True)
                assert read(r.ROOT/'installation-observed.json')['status']=='INSTALLED_ENABLED_REQUIRES_ACTUAL_SCHEDULED_OBSERVATION'
                installed=True
            elif step=='OBSERVE':self.observe()
            elif step=='COMPLETE':
                self.action('finish','from tools.okx_overnight.f4now_root import finish;finish()',root=True)
                exclusive_json(FOLDER/'terminal.json',dict(status='FINISH_NOW_ACTUAL_INSTALLED_MODES_OBSERVED',
                    source_zip_sha256=self.pin,observed=self.observed,epoch=time.time(),
                    **(dict(data_status='COMMISSIONED_INCREMENTAL_WITH_DOCUMENTED_HISTORICAL_GAPS',
                        source_history_complete=False) if c.context()['name'] in c.GAP_CONTEXTS else {}),
                    archive_idle_is_not_historical_backfill=True));return
            time.sleep(60)

def main():
    waiter=Waiter()
    try:waiter.run()
    except BaseException as exc:
        exclusive_json(FOLDER/'terminal.json',dict(status='STOP_RETAINED_NO_RETRY',
            error_type=type(exc).__name__,reason=str(exc)[:300],epoch=time.time()))
        # Only timers installed by this exact FINISH-NOW execution; never kill a
        # running worker or alter another project's service on failure.
        if (FOLDER/'install-done.json').exists():
            from tools.okx_overnight import n2_services
            subprocess.run(['sudo','-n','systemctl','stop',*(n2_services.name(v)+'.timer'
                for v in n2_services.MODES)],timeout=20,check=True)
        raise

if __name__=='__main__':main()
