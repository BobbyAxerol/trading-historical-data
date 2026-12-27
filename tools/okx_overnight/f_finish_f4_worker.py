"""F4 actual container session/guard; not an updater entry point or release.

No work on import. The host still owes original F3/environment/source/scope/
lease/fit admission, exact Docker inspection and a separate finite watchdog.
This session refuses GET until a fresh exact host ACK and BOTH existing
ledgers bind. It never creates/reset budgets or settles a running work lease.
"""
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import sys
import time
from dataclasses import asdict,replace

from collectors.okx.commissioning_kernel import kernel_facts
from tools.okx_overnight.f4_guard_path import checked_ack
from collectors.okx.numeric_archive import atomic_json
from collectors.okx.venue_bars import require
from tools.okx_overnight import a1_meter as meter,f_finish_budget as finite
from tools.okx_overnight import f_finish_f4_meter as dual,f_finish_f4_profile as profile
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.f_finish_f4_pauses import Registry
from tools.okx_overnight.n04_budget import CAPS,DAY,GROWTH_CAP,DailyLedger,costs

ROOT=Path('/output')
CANONICAL=Path('/canonical')
DAILY=ROOT/'f4-shared/ledger.sqlite'
BASELINE=ROOT/'f4-shared/baseline.json'
CODEC_READ_RESERVE=512*1024**2
MIB,GIB=1024**2,1024**3
SCHEMA='HMD_F4_FINITE_CONTAINER_SESSION_V1'


def bounded(path,maximum=65536):
    """Bound allocation even if a mutable ACK changes between stat and read."""
    path=Path(path)
    require(type(maximum) is int and maximum>0 and path.is_absolute()
        and path.resolve()==path and not path.is_symlink(),
        'F4_WORKER_EXISTING_PHYSICAL_BOUNDED_INPUT')
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    try:
        before=os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and 0<=before.st_size<=maximum,
            'F4_WORKER_BOUNDED_REGULAR_INPUT')
        with os.fdopen(fd,'rb',closefd=False) as stream:raw=stream.read(maximum+1)
        after=os.fstat(fd)
    finally:os.close(fd)
    signature=lambda st:(st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns)
    require(signature(before)==signature(after)==signature(path.stat())
        and path.resolve()==path and len(raw)==before.st_size<=maximum,
        'F4_WORKER_BOUNDED_INPUT_IDENTITY_DRIFT')
    return raw


def pinned(path,pin,maximum=65536):
    finite.digest(pin);raw=bounded(path,maximum)
    require(hashlib.sha256(raw).hexdigest()==pin,'F4_WORKER_INPUT_HASH_OR_IDENTITY_DRIFT')
    return raw


def deny_child_processes(event,args):
    """Frozen worker runs codecs in-process; no unmetered short-lived child.

    This is a source constraint, not a security boundary against hostile C.
    Native threads remain inside the actual cgroup and process IO counters.
    """
    require(event not in {'subprocess.Popen','os.fork','os.forkpty','os.posix_spawn',
        'os.system','os.exec','pty.spawn'},'F4_WORKER_NO_UNMETERED_CHILD_OR_EXEC')


def registration(reg,*,relative,now):
    """Validate frozen content only; supplied hashes are not source proof."""
    from tools.okx_overnight import f4r_context
    require(type(reg) is dict and reg.get('schema')==SCHEMA
        and type(relative) is str and re.fullmatch(__import__('tools.okx_overnight.f4r_context',fromlist=['stage_pattern']).stage_pattern()+r'/(fixtures|canary|scheduled)',relative) # legacy f4-stage-[1-4]
        and reg.get('relative_folder')==relative and reg.get('mode')==relative.split('/')[1]
        and reg['mode'] in profile.MODES,'F4_WORKER_EXACT_SUBSTAGE_REGISTRATION')
    for field in ('source_zip_sha256','manifest_sha256','finite_token','activation_binding',
            'scope_sha256','daily_work_token','cycle_sha256','growth_baseline_sha256','request_plan_sha256'):
        finite.digest(reg.get(field))
    for field in ('phase_started_epoch','deadline_epoch'):
        require(type(reg.get(field)) in (int,float) and math.isfinite(reg[field]),'F4_WORKER_ORIGINAL_FINITE_CLOCK')
    require(finite.ACTIVATED<=reg['phase_started_epoch']<=now<reg['deadline_epoch']-60
        and reg['deadline_epoch']<=f4r_context.finite_clock_limit(),'F4_WORKER_NO_PHASE_OR_F_CLOCK_RESET')
    limits=costs(**reg.get('work_limits',{}))
    require(reg.get('work_limits')==limits
        and limits['requests']==limits['response_bytes']==0 and limits['cpu_millis']>60000
        and limits['wall_millis']>120000 and limits['read_bytes']>CODEC_READ_RESERVE
        and limits['output_bytes']>MIB and all(limits[k]<=CAPS[k] for k in CAPS),
        'F4_WORKER_EXACT_SHARED_DAILY_WORK_LIMITS')
    require(type(reg.get('work_deadline_ms')) is int and now*1000<reg['work_deadline_ms']
        and reg['work_deadline_ms']<=reg['deadline_epoch']*1000,'F4_WORKER_ORIGINAL_WORK_LEASE_DEADLINE')
    require(type(reg.get('boot_id')) is str and re.fullmatch(
        '[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}',reg['boot_id'])
        and type(reg.get('storage_identity')) is list and len(reg['storage_identity'])==2
        and all(type(v) is int and v>=0 for v in reg['storage_identity']),
        'F4_WORKER_ORIGINAL_BOOT_AND_STORAGE_IDENTITY')
    for field in ('allocation_baseline_bytes','growth_baseline_bytes'):
        require(type(reg.get(field)) is int and reg[field]>=0,'F4_WORKER_ACTUAL_IMMUTABLE_ALLOCATION_BASELINES')
    require(reg['allocation_baseline_bytes']>=reg['growth_baseline_bytes'],
        'F4_WORKER_LOCAL_BASELINE_CANNOT_PRECEDE_ORIGINAL_GROWTH_BASELINE')
    ns=reg.get('host_namespaces')
    require(type(ns) is dict and set(ns)=={'net','pid','ipc'}
        and all(type(v) is str and re.fullmatch(k+r':\[[0-9]+\]',v) for k,v in ns.items()),
        'F4_WORKER_ORIGINAL_HOST_NAMESPACES')
    return limits


def security(kernel,reg):
    """Actual collection uses kernel_facts; generated tests are not attestation."""
    return security_profile(kernel,reg,profile.profile(reg['mode']))


def security_profile(kernel,reg,p):
    """Same actual kernel checks with an explicit independently admitted profile.

    Finite security() retains its original profile/modes. Ongoing sessions use
    their distinct original REST/venue sizes, never a renamed canary profile.
    """
    from collectors.okx.commissioning_readiness import ExecutionProfile
    require(type(p) is ExecutionProfile,'F4_WORKER_EXPLICIT_ORIGINAL_EXECUTION_PROFILE')
    p.validate();interfaces=kernel.get('interfaces',[])
    require(kernel.get('uid')==kernel.get('euid')==1000
        and kernel.get('source_zip_sha256')==reg['source_zip_sha256']
        and kernel.get('root_readonly') is True and kernel.get('no_new_privileges')=='1'
        and type(kernel.get('container_hostname')) is str
        and re.fullmatch('[0-9a-f]{12}',kernel['container_hostname'])
        and all(kernel.get(k)=='0000000000000000' for k in
            ('capabilities_effective','capabilities_permitted','capabilities_bounding')),
        'F4_WORKER_ACTUAL_UID_CAPABILITIES_READONLY_NNP_SOURCE')
    require(type(interfaces) is list and interfaces==sorted(set(interfaces)) and 'lo' in interfaces
        and (interfaces==['lo'] if p.network=='none' else any(v!='lo' for v in interfaces)),
        'F4_WORKER_ACTUAL_OFFLINE_OR_PUBLIC_NETWORK_ISOLATION')
    require(kernel.get('cgroup')=={'cpu.max':str(p.cpu_count*100000)+' 100000','memory.max':str(p.memory_bytes),
        'memory.swap.max':'0','pids.max':'128','oom_kill':0},'F4_WORKER_ACTUAL_KERNEL_CPU_RAM_SWAP_PIDS_OOM')
    ns=kernel.get('namespaces',{})
    require(type(ns) is dict and set(ns)==set(reg['host_namespaces'])
        and all(type(v) is str and re.fullmatch(k+r':\[[0-9]+\]',v)
            and v!=reg['host_namespaces'][k] for k,v in ns.items()),'F4_WORKER_ACTUAL_SEPARATE_NAMESPACES')
    return kernel


def ack(document,reg,regpin,kernel,*,now,bootstrap=False):
    """A running default ExitCode0/old heartbeat cannot grant forward IO."""
    require(type(bootstrap) is bool and type(document) is dict
        and document.get('registration_sha256')==regpin
        and document.get('manifest_sha256')==reg['manifest_sha256']
        and type(document.get('container_id')) is str
        and re.fullmatch('[0-9a-f]{64}',document['container_id'])
        and document['container_id'][:12]==kernel['container_hostname']
        and type(document.get('epoch')) in (int,float) and math.isfinite(document['epoch'])
        and 0<=now-document['epoch']<90,'F4_WORKER_FRESH_EXACT_CID_REGISTRATION_CONTROLLER_ACK')
    qualified=document.get('profile_qualified')
    require(qualified is True or (bootstrap and qualified is False),
        'F4_WORKER_NO_PAYLOAD_OR_GET_BEFORE_ACTUAL_PROFILE_QUALIFICATION')
    return document['container_id']


def work_lease(shared,reg,*,now_ms):
    row=shared.db.execute('SELECT * FROM reservations WHERE id=?',(reg['daily_work_token'],)).fetchone()
    require(row is not None and row['kind']=='work' and row['state']=='PENDING'
        and row['cycle']==reg['cycle_sha256'] and row['item']==reg['source_zip_sha256']
        and costs(**json.loads(row['reserved']))==reg['work_limits']
        and row['actual'] is None and row['deadline_ms']==reg['work_deadline_ms']
        and row['started_ms']<=now_ms<row['deadline_ms']
        and row['day']==row['started_ms']//DAY==now_ms//DAY,
        'F4_WORKER_SAME_PENDING_DAY_AND_WORK_LEASE_NOT_RENEWED')
    meta=shared.db.execute('SELECT * FROM meta WHERE id=1').fetchone()
    from tools.okx_overnight.f4r_stop import active_reason
    require(not active_reason(shared.db,meta) and meta['last_ms']<=now_ms
        and meta['growth_highwater']<=GROWTH_CAP,'F4_WORKER_SHARED_STOP_CLOCK_AND_GROWTH_GUARDS')
    return row


def wire_plan(plan,*,venue_windows,catalogue,spreads,native_pages,native_authenticate,core_windows=()):
    """Exact frozen window admission, not certificate or cursor authentication.

    Trade continuation IDs do not exist at first registration. Freeze ONLY
    window skeletons (cursor=None), then require actual journal authentication
    for each immutable one-page wire. Never mutate a frozen plan after GET.
    """
    from tools.okx_overnight.f_finish_f4_native_page import NativePage
    fields={'schema','venue_windows','catalogue','spreads'}
    require(type(plan) is dict and fields<=set(plan)<=fields|{'native_windows','core_windows'}
        and plan.get('schema')=='HMD_F4_FROZEN_REQUEST_PLAN_V1'
        and type(venue_windows) is type(catalogue) is type(spreads) is type(native_pages) is tuple
        and len(venue_windows)+len(native_pages)<=4096
        and all(type(page) is NativePage for page in native_pages),
        'F4_WORKER_EXACT_FROZEN_PLAN_SHAPE_AND_IMMUTABLE_NATIVE_PAGES')
    from collectors.okx.core_history import HistoryRequest
    require(type(core_windows) is tuple and len(core_windows)<=8
        and all(type(r) is HistoryRequest and r.kind in {'index','funding','borrow'} for r in core_windows)
        and plan.get('core_windows',[])==[asdict(r) for r in core_windows],
        'F4_WORKER_EXACT_FROZEN_CORE_WINDOWS_NOT_IMPLICIT_LEGACY_RANGE')
    frozen=plan.get('native_windows',[])
    require(type(frozen) is list and len(frozen)<=4096
        and all(type(doc) is dict and set(doc)=={'kind','identity','start_ms','end_ms','cursor'} for doc in frozen),
        'F4_WORKER_NATIVE_WINDOW_SKELETONS_NOT_MUTABLE_CURSOR_PLANS')
    identities=set()
    for doc in frozen:
        page=NativePage(**doc);page.request()
        require(page.cursor is None and page.item() not in identities,
            'F4_WORKER_ORIGINAL_UNIQUE_NATIVE_WINDOWS_WITHOUT_CAPTURED_CONTINUATION')
        identities.add(page.item())
    require(plan.get('venue_windows')==[w.document() for w in venue_windows]
        and plan.get('catalogue')==list(catalogue) and plan.get('spreads')==list(spreads)
        and all(asdict(replace(page,cursor=None)) in frozen for page in native_pages),
        'F4_WORKER_ONLY_EXACT_ADMITTED_FROZEN_VENUE_AND_LIQUIDITY_PLAN')
    require(not native_pages or callable(native_authenticate),
        'F4_WORKER_NATIVE_PAGE_REQUIRES_ORIGINAL_JOURNAL_CURSOR_AUTHENTICATOR')


def measured(reg,*,now,cpu,rchar,logical,allocation,output_highwater,growth_highwater,reserved):
    """Inclusive forward fence, not actual final accounting or settlement."""
    require(all(type(v) in (int,float) and math.isfinite(v) and v>=0
        for v in (now,cpu,rchar,logical,output_highwater,growth_highwater,reserved))
        and type(reserved) is int and type(allocation) is dict
        and all(type(allocation.get(k)) is int and allocation[k]>=0 for k in ('output_bytes','temp_bytes')),
        'F4_WORKER_FINITE_RESOURCE_MEASUREMENTS')
    limits=reg['work_limits'];reads=rchar+logical+CODEC_READ_RESERVE
    retained=max(output_highwater,0,allocation['output_bytes']-reg['allocation_baseline_bytes'])
    growth=max(growth_highwater,0,allocation['output_bytes']-reg['growth_baseline_bytes'])
    value=dict(cpu_seconds=cpu,read_decode_bytes=reads,retained_output_highwater_bytes=retained,
        growth_highwater_bytes=growth,temp_bytes=allocation['temp_bytes'],reserved_response_bytes=reserved)
    require(now<reg['deadline_epoch']-60 and now*1000<reg['work_deadline_ms']
        and cpu*1000<limits['cpu_millis']-30000 and reads<limits['read_bytes']
        and retained+reserved<limits['output_bytes'] and growth+reserved<=GROWTH_CAP
        and allocation['temp_bytes']<4*GIB,'F4_WORKER_CPU_READ_TEMP_OUTPUT_GROWTH_OR_TIME_STOP')
    return value


def allocation(*,root=None,stages=None):
    """Count only all retained F4 generations/shared state, not huge F2/F3 IO.

    Includes original finite-control DB/journal bytes too. Metadata-only walks
    dedupe payload hardlinks; no raw reads, deletions or per-restart baseline.
    """
    root=ROOT if root is None else root
    stages=(__import__('tools.okx_overnight.f4r_context',fromlist=['allocation_stages']).allocation_stages()
        if stages is None else stages)
    roots=[root/name for name in (*stages,'f4-shared') if (root/name).is_dir()]
    require(roots,'F4_WORKER_EXISTING_OWNED_OUTPUT_ROOTS')
    result=meter.allocation_many(roots)
    for name in ('budget.sqlite','budget.sqlite-journal','budget.sqlite-wal','budget.sqlite-shm'):
        path=root/name
        try:st=path.lstat()
        except FileNotFoundError:
            require(name!='budget.sqlite','F4_WORKER_ORIGINAL_FINITE_DB_MISSING');continue
        require(stat.S_ISREG(st.st_mode) and st.st_dev==root.stat().st_dev and st.st_nlink==1,
            'F4_WORKER_NO_FINITE_DB_LINK_ALIAS_OR_DEVICE_DRIFT')
        result['output_bytes']+=max(st.st_size,st.st_blocks*512)
    return result


class Session:
    """Actual container-bound resources and wire, with no automatic job body.

    Host reserves ONE shared work lease before Docker start. It later settles
    against actual clean terminal plus all host costs; this class deliberately
    leaves both work/finite reservations pending on exit, including failures.
    """
    def __init__(self,relative,registration_pin):
        self.shared=None;self.fdb=None;self.latest=None;self.container_id=None
        self.last=-math.inf;self.last_host=-math.inf;self.logical=0
        self.output_highwater=0;self.growth_highwater=0
        require(type(relative) is str and re.fullmatch(__import__('tools.okx_overnight.f4r_context',fromlist=['stage_pattern']).stage_pattern()+r'/(fixtures|canary|scheduled)',relative),
            'F4_WORKER_ONLY_ORIGINAL_FROZEN_SUBSTAGE_PATH')
        self.folder=ROOT/relative;self.regpin=finite.digest(registration_pin)
        self.reg=json.loads(pinned(self.folder/'registration.json',self.regpin))
        registration(self.reg,relative=relative,now=time.time())
        self.kernel=security(kernel_facts(self.reg['source_zip_sha256']),self.reg)
        self.cgroup=meter.own_cgroup()
        tasks=list(Path('/proc/self/task').iterdir())
        require(0<len(tasks)<=128,'F4_WORKER_BOUNDED_OWN_TASKS')
        for task in tasks:
            # procfs reports st_size0 and /proc/self is a kernel alias; it is
            # intentionally NOT treated as a physical JSON/control file.
            with (task/'children').open('rb') as stream:children=stream.read(4097)
            require(len(children)<=4096 and not children.strip(),
                'F4_WORKER_NO_PREEXISTING_UNMETERED_CHILD')
        sys.addaudithook(deny_child_processes)
        # This metadata precedes ACK so the independent host can join actual
        # Docker/kernel facts. No ledger writes/native imports/provider IO yet.
        atomic_json(self.folder/'kernel.json',dict(self.kernel,registration_sha256=self.regpin))
        started=time.monotonic()
        while True:
            require(time.monotonic()-started<75,'F4_WORKER_ACTUAL_PROFILE_ACK_NOT_RECEIVED')
            if (self.folder/'guard.json').is_file():
                document,cid=checked_ack(self.folder/'guard.json',ack,
                    self.reg,self.regpin,self.kernel,bootstrap=True)
                if document['profile_qualified'] is True:self.container_id=cid;break
            time.sleep(.5)
        try:
            for path in (ROOT/'budget.sqlite',DAILY):
                st=path.stat()
                require(path.resolve()==path and not path.is_symlink() and stat.S_ISREG(st.st_mode)
                    and st.st_nlink==1 and 0<st.st_size<=256*MIB,
                    'F4_WORKER_EXISTING_UNALIASED_ORIGINAL_LEDGERS_ONLY')
            baseline=json.loads(pinned(BASELINE,self.reg['growth_baseline_sha256']))
            require(baseline==dict(schema='HMD_F4_IMMUTABLE_GROWTH_BASELINE_V1',
                activation_binding=self.reg['activation_binding'],scope_sha256=self.reg['scope_sha256'],
                allocation_bytes=self.reg['growth_baseline_bytes']),
                'F4_WORKER_ORIGINAL_SHARED_GROWTH_BASELINE_NOT_NEW_START_BASELINE')
            pinned(self.folder/'request-plan.json',self.reg['request_plan_sha256'],4*MIB)
            self.fdb=sqlite3.connect((ROOT/'budget.sqlite').as_uri()+'?mode=rw',uri=True,timeout=0,isolation_level=None)
            row=self.fdb.execute('SELECT stage,kind,state,source_sha FROM reservations WHERE token=?',
                (self.reg['finite_token'],)).fetchone()
            from tools.okx_overnight import f4dated_authority as dated
            financial_source=dated.financial_source(self.fdb,token=self.reg['finite_token'],
                executable_sha256=self.reg['source_zip_sha256'])
            require(row==('F4','WORKER','PENDING',financial_source),
                'F4_WORKER_SAME_PENDING_FINITE_SOURCE_LEASE')
            self.fdb.execute('PRAGMA synchronous=FULL')
            self.shared=DailyLedger(DAILY,binding=dual.binding(self.reg['activation_binding'],self.reg['scope_sha256']),
                policy_digest=dual.policy(self.reg['scope_sha256']),now_ms=int(time.time()*1000))
            work_lease(self.shared,self.reg,now_ms=int(time.time()*1000))
            self.ledger=dual.CommissionLedger(self.shared,self.fdb,activation=self.reg['activation_binding'],
                token=self.reg['finite_token'],scope=self.reg['scope_sha256'],now_ms=int(time.time()*1000))
            self.pauses=Registry(self.shared,activation=self.reg['activation_binding'],scope=self.reg['scope_sha256'])
            self.guard(force=True)
        except BaseException:self.close();raise

    def close(self):
        if self.shared is not None:self.shared.__exit__(None,None,None);self.shared=None
        if self.fdb is not None:self.fdb.close();self.fdb=None
    def __enter__(self):return self
    def __exit__(self,*args):self.close()

    def charge_decode(self,size):
        require(type(size) is int and size>=0,'F4_WORKER_EXACT_LOGICAL_READ_DECODE_CHARGE')
        self.logical+=size;self.guard()

    def growth(self):
        self.guard(force=True);return self.growth_highwater

    def guard(self,reserved=0,*,force=False):
        require(type(reserved) is int and reserved>=0 and type(force) is bool,'F4_WORKER_EXACT_RESPONSE_RESERVATION')
        from tools.okx_overnight.f4_guard_path import run
        run(self,reserved=reserved,force=force,quick=self._quick_guard,allocate=allocation,
            check=lambda sizes:self._resource_guard(sizes,reserved),host=self._host_guard)

    def _quick_guard(self):
        now=time.time()
        self.ledger._finite(int(now*1000));work_lease(self.shared,self.reg,now_ms=int(now*1000))
        require(int(dict(row.split() for row in (self.cgroup/'memory.events').read_text().splitlines())['oom_kill'])==0,
            'F4_WORKER_ACTUAL_OOM_STOP_RETAIN_PENDING')
        _,cid=checked_ack(self.folder/'guard.json',ack,self.reg,self.regpin,self.kernel)
        require(cid==self.container_id,
            'F4_WORKER_SAME_ACTUAL_CID_ACK')

    def _resource_guard(self,sizes,reserved):
        cpu=int(dict(row.split() for row in (self.cgroup/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
        previous_growth=self.shared.db.execute('SELECT growth_highwater FROM meta WHERE id=1').fetchone()[0]
        self.latest=measured(self.reg,now=time.time(),cpu=cpu,rchar=meter.process_io()['rchar'],logical=self.logical,
            allocation=sizes,output_highwater=self.output_highwater,
            growth_highwater=max(previous_growth,self.growth_highwater),reserved=reserved)
        self.output_highwater=self.latest['retained_output_highwater_bytes']
        self.growth_highwater=self.latest['growth_highwater_bytes']

    def _host_guard(self):
        now=time.time()
        pinned(self.folder/'registration.json',self.regpin)
        pinned(self.folder/'request-plan.json',self.reg['request_plan_sha256'],4*MIB)
        require(Path('/proc/sys/kernel/random/boot_id').read_text().strip()==self.reg['boot_id'],
            'F4_WORKER_ACTUAL_BOOT_CHANGE_STOP')
        st=CANONICAL.stat()
        require([st.st_dev,st.st_ino]==self.reg['storage_identity'] and ROOT.stat().st_dev==st.st_dev
            and bool(os.statvfs(CANONICAL).f_flag&os.ST_RDONLY),'F4_WORKER_ACTUAL_READONLY_VOLUME_BIND_IDENTITY')
        fs=os.statvfs(CANONICAL)
        require(fs.f_bavail*fs.f_frsize>=305*GIB and fs.f_favail>=100000,'F4_WORKER_VOLUME_DISK_INODE_FLOOR')
        pinned(CANONICAL/'_primus_metadata/release_manifest.json',self.reg['manifest_sha256'],4*MIB)
        atomic_json(self.folder/'worker-progress.json',dict(status='F4_PRIVATE_WORKER_GUARDED_NOT_COMMISSIONED',
            mode=self.reg['mode'],container_id=self.container_id,registration_sha256=self.regpin,
            source_zip_sha256=self.reg['source_zip_sha256'],epoch=now,measured=self.latest,
            work_reservation_pending=True,finite_reservation_pending=True,commissioned=False))
        self.last=time.monotonic()

    def wire(self,*,venue_windows=(),catalogue=(),spreads=(),native_pages=(),native_authenticate=None,core_windows=()):
        require(self.reg['mode']!='fixtures','F4_OFFLINE_FIXTURES_CANNOT_ACQUIRE_PROVIDER_WIRE')
        self.guard(force=True)
        plan=json.loads(pinned(self.folder/'request-plan.json',self.reg['request_plan_sha256'],4*MIB))
        wire_plan(plan,venue_windows=venue_windows,catalogue=catalogue,spreads=spreads,
            native_pages=native_pages,native_authenticate=native_authenticate,core_windows=core_windows)
        root=self.folder/'wire'
        require(root.is_dir() and root.resolve()==root,'F4_WORKER_PREPARED_PHYSICAL_WIRE_ROOT')
        return VenueWire(venue_windows=venue_windows,pauses=self.pauses,catalogue=catalogue,spreads=spreads,
            native_pages=native_pages,native_authenticate=native_authenticate,core_windows=core_windows,
            ledger=self.ledger,root=root,cycle=self.reg['cycle_sha256'],clock_ms=lambda:int(time.time()*1000),
            guard=self.guard,growth=self.growth)
