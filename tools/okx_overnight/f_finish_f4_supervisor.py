"""F4 exact-ID host lifecycle, not an admission/publisher/timer installer.

Runs only inside the ordinary Bobby slot and an ORIGINAL pending F4 worker
lease. Its caller still authenticates successful F3/environment finalization,
committed config/scope, all leases and remaining whole-pipeline fit. No import
side effects. No fallback to native N204 or automatic worker/start retry.
"""
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import stat
import time

from collectors.okx.numeric_archive import atomic_json,sha
from collectors.okx.venue_bars import require
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as finite
from tools.okx_overnight import f_finish_f4_profile as profile
from tools.okx_overnight.authority import exclusive_json
from tools.okx_overnight.n02_tests import normal_slot

MIB=1024**2


class _Inspect:
    """Keep root metadata imports independent of the Python3.12 F2 builder."""
    @staticmethod
    def inspect(cid):
        from tools.okx_overnight import f_finish_f2_control
        return f_finish_f2_control.inspect(cid)


c2=_Inspect()


def frozen_identity(path):
    """Cheap exact-inode witness after one authenticated initial hash.

    A changed inode, size or modification/change time stops the original
    controller; never rehash and adopt replacement bytes or follow latest.
    """
    path=Path(path);node=path.lstat()
    require(path.is_absolute() and path.resolve()==path and not path.is_symlink()
        and stat.S_ISREG(node.st_mode) and 0<node.st_size<=4*MIB,
        'F4_SUPERVISOR_PHYSICAL_BOUNDED_FROZEN_IDENTITY')
    return (node.st_dev,node.st_ino,node.st_size,node.st_mtime_ns,node.st_ctime_ns)


def pin_identity(path,pin):
    finite.digest(pin);before=frozen_identity(path)
    require(sha(path)==pin and frozen_identity(path)==before,
        'F4_SUPERVISOR_INITIAL_HASH_AND_STABLE_INODE')
    return before


def check_identity(path,expected):
    require(frozen_identity(path)==expected,'F4_SUPERVISOR_FROZEN_RUNTIME_IDENTITY_DRIFT')


def state(actual,*,cid):
    """Content checks never replace collecting the exact actual Docker facts."""
    finite.digest(cid)
    require(type(actual) is dict and actual.get('Id')==cid
        and actual.get('Image')==profile.PINNED_IMAGE
        and type(actual.get('RestartCount')) is int and actual['RestartCount']==0,
        'F4_SUPERVISOR_EXACT_ORIGINAL_CID_IMAGE_NO_RESTART')
    s=actual.get('State',{})
    require(all(type(s.get(k)) is bool for k in ('Running','Paused','Restarting','OOMKilled','Dead'))
        and type(s.get('Pid')) is type(s.get('ExitCode')) is int
        and all(s[k] is False for k in ('Paused','Restarting','OOMKilled','Dead'))
        and s.get('Error')=='','F4_SUPERVISOR_UNSAFE_ACTUAL_STATE_NO_RETRY')
    if s['Running']:
        require(s.get('Status')=='running' and s['Pid']>0,'F4_SUPERVISOR_ACTUAL_RUNNING_PID')
        return 'RUNNING_NOT_TERMINAL'
    require(s['Pid']==0,'F4_SUPERVISOR_STOPPED_ACTUAL_PID_ZERO')
    if s.get('Status')=='created':return 'CREATED_NOT_STARTED'
    require(s.get('Status')=='exited','F4_SUPERVISOR_ACTUAL_TERMINAL_STATUS')
    require(s['ExitCode']==0,'F4_SUPERVISOR_NONZERO_ACTUAL_EXIT_RETAIN_NO_RETRY')
    return 'EXITED_ZERO_REQUIRES_KERNEL_AND_RESULT'


def cpu_bound(sample,*,started,now):
    """ONE CPU upper bound if final cgroup vanished, never clamped to cap."""
    require(all(type(v) in (int,float) and math.isfinite(v) and v>=0 for v in (started,now))
        and started<=now,'F4_SUPERVISOR_ORIGINAL_FINITE_CLOCK')
    if sample is None:return math.ceil(now-started)+1
    cpu,at=sample['cpu_seconds'],sample['observed_epoch']
    require(all(type(v) in (int,float) and math.isfinite(v) and v>=0 for v in (cpu,at))
        and started<=at<=now,'F4_SUPERVISOR_ORIGINAL_ONE_CPU_SAMPLE')
    return math.ceil(cpu+now-at)+1


def inspect_same(cid,*,guard,sleep=time.sleep):
    """Observation errors are NOT terminal and never cause another start.

    Three bounded metadata observations target the SAME exact ID. On continued
    unavailability, raise and retain UNKNOWN; do not invent exit0/noOOM facts.
    The worker's stale-ACK guard and independent deadline watchdog remain live.
    """
    finite.digest(cid)
    for attempt in range(3):
        guard()
        try:return c2.inspect(cid)
        except (subprocess.TimeoutExpired,subprocess.CalledProcessError):
            if attempt==2:raise RuntimeError('F4_EXACT_CID_OBSERVATION_UNKNOWN_NO_RESTART') from None
            sleep(2)


def lease(db,*,activation,token,source_pin,now_ms):
    finite.digest(token);finite.digest(source_pin);finite._meta(db,activation,now_ms)
    row=db.execute('SELECT stage,kind,state,source_sha,reserved FROM reservations WHERE token=?',(token,)).fetchone()
    require(row is not None and row[:4]==('F4','WORKER','PENDING',source_pin),
        'F4_SUPERVISOR_ORIGINAL_PENDING_STAGE_LEASE_NOT_NEW_AUTHORITY')
    return json.loads(row[4])


def watchdog_argv(*,cid,command,source_pin,name,deadline,now):
    """Render one independent deadline stop, not a production updater timer.

    Caller must install/inspect its exact source/controller/profile BEFORE
    starting Docker. Never remove the container: retain actual terminal facts.
    Root controls touch only this named CID after checking original image/Cmd.
    """
    from tools.okx_overnight import f4r_context
    finite.digest(cid);finite.digest(source_pin)
    require(type(name) is str and name.startswith('primus-hmd-okx-f4-')
        and all(c in 'abcdefghijklmnopqrstuvwxyz0123456789-' for c in name)
        and len(name)<=80 and type(command) is list and 1<=len(command)<=16
        and all(type(v) is str and '\x00' not in v and 0<len(v)<=65536 for v in command)
        and sum(map(len,command))<=32768
        and all(type(v) in (int,float) and math.isfinite(v) for v in (deadline,now))
        and finite.ACTIVATED<=now<deadline-90 and deadline<=f4r_context.finite_clock_limit(),
        'F4_SUPERVISOR_FINITE_EXACT_WATCHDOG_NOT_ONGOING_SERVICE')
    code=('import json,subprocess;'
        f'cid={cid!r};expected={command!r};'
        'raw=subprocess.check_output(["/usr/bin/docker","inspect",cid],timeout=20);'
        'assert len(raw)<=2097152;v=json.loads(raw);assert len(v)==1;d=v[0];'
        f'assert d["Id"]==cid and d["Image"]=={profile.PINNED_IMAGE!r} and d["RestartCount"]==0;'
        'assert d["Config"]["Entrypoint"]==["python"] and d["Config"]["Cmd"]==expected;'
        's=d["State"];'
        'subprocess.run(["/usr/bin/docker","stop","--time","30",cid],check=True,timeout=45) if s["Running"] else None')
    return ['sudo','-n','systemd-run','--unit='+name+'-deadline',
        '--description=Primus HMD F4 independent exact-CID deadline stop '+source_pin[:12],
        '--on-active='+str(max(1,math.floor(deadline-now-60)))+'s',
        '--timer-property=AccuracySec=1s','--timer-property=RandomizedDelaySec=0',
        '--property=User=root','--property=Group=bobby','--property=Slice=primus-build.slice',
        '--property=CPUQuota=25%','--property=MemoryMax=128M','--property=MemorySwapMax=0',
        '--property=TasksMax=32','--property=NoNewPrivileges=yes','--property=PrivateNetwork=yes',
        '--property=RestrictAddressFamilies=AF_UNIX','--property=ProtectSystem=strict',
        '--property=ProtectHome=yes','--property=Restart=no','--property=RuntimeMaxSec=75',
        '/usr/bin/python3','-I','-B','-c',code]


def _sample(actual,cid):
    """Read only the admitted live Docker cgroup, never other process trees."""
    require(state(actual,cid=cid)=='RUNNING_NOT_TERMINAL','F4_SUPERVISOR_LIVE_SAMPLE_ONLY')
    pid=actual['State']['Pid'];raw=Path('/proc/'+str(pid)+'/cgroup').read_text().strip()
    require(raw.startswith('0::/'),'F4_SUPERVISOR_ACTUAL_UNIFIED_CGROUP')
    path=Path('/sys/fs/cgroup')/raw.split('::',1)[1].lstrip('/')
    require(path.resolve()==path and path.name=='docker-'+cid+'.scope'
        and path.parent.name=='primus-build.slice','F4_SUPERVISOR_ONLY_OWN_EXACT_CGROUP')
    expected={'cpu.max':'100000 100000','memory.max':str(2*1024**3),'memory.swap.max':'0','pids.max':'128'}
    require(all((path/k).read_text().strip()==v for k,v in expected.items()),'F4_SUPERVISOR_ACTUAL_CGROUP_CAPS')
    require(int(dict(line.split() for line in (path/'memory.events').read_text().splitlines())['oom_kill'])==0,
        'F4_SUPERVISOR_ACTUAL_CGROUP_OOM_STOP')
    return dict(cpu_seconds=int(dict(line.split() for line in (path/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6,
        observed_epoch=time.time(),memory_current_bytes=int((path/'memory.current').read_text()),
        memory_peak_bytes=int((path/'memory.peak').read_text()) if (path/'memory.peak').is_file() else None)


def install_watchdog(argv,*,cid,command,source_pin,name,deadline,now):
    """Actually create and inspect ONLY the finite owned deadline timer.

    No scheduled data/production updater is enabled here. Record independently
    collected unit properties and both root-owned transient fragments. A
    successful systemd-run return alone is not an armed-watchdog receipt.
    """
    require(argv==watchdog_argv(cid=cid,command=command,source_pin=source_pin,name=name,
        deadline=deadline,now=now),'F4_WATCHDOG_EXACT_FROZEN_CREATION_ARGV')
    timer=name+'-deadline.timer';service=name+'-deadline.service'
    def properties(unit,names):
        raw=subprocess.check_output(['sudo','-n','systemctl','show',unit,*['-p'+k for k in names]],
            timeout=20,text=True)
        require(len(raw)<=65536,'F4_WATCHDOG_BOUNDED_ACTUAL_UNIT_PROPERTIES')
        rows=[line.split('=',1) for line in raw.splitlines()]
        require(all(len(v)==2 for v in rows) and len({v[0] for v in rows})==len(rows),
            'F4_WATCHDOG_UNAMBIGUOUS_ACTUAL_UNIT_PROPERTIES')
        return dict(rows)
    # Never reset/reuse an existing timer, including a failed old generation.
    before=properties(timer,('LoadState',))
    require(before.get('LoadState')=='not-found','F4_WATCHDOG_ONE_NEW_OWNED_TIMER_ONLY')
    subprocess.run(argv,check=True,timeout=30,capture_output=True)
    tp=properties(timer,('LoadState','ActiveState','SubState','Unit','Transient','TimersMonotonic','FragmentPath'))
    sp=properties(service,('LoadState','ActiveState','User','Group','Slice','CPUQuotaPerSecUSec',
        'MemoryMax','MemorySwapMax','TasksMax','NoNewPrivileges','PrivateNetwork','ProtectSystem',
        'ProtectHome','Restart','Transient','FragmentPath'))
    require(tp.get('LoadState')=='loaded' and tp.get('ActiveState')=='active'
        and tp.get('SubState')=='waiting' and tp.get('Unit')==service and tp.get('Transient')=='yes'
        and tp.get('TimersMonotonic'),'F4_WATCHDOG_ACTUAL_WAITING_TIMER_REQUIRED')
    expected=dict(LoadState='loaded',ActiveState='inactive',User='root',Group='bobby',
        Slice='primus-build.slice',CPUQuotaPerSecUSec='250ms',MemoryMax=str(128*MIB),MemorySwapMax='0',
        TasksMax='32',NoNewPrivileges='yes',PrivateNetwork='yes',ProtectSystem='strict',
        ProtectHome='yes',Restart='no',Transient='yes')
    require(all(sp.get(k)==v for k,v in expected.items()),'F4_WATCHDOG_ACTUAL_ISOLATED_FINITE_SERVICE_PROFILE')
    fragments={}
    for unit,values in ((timer,tp),(service,sp)):
        path=Path('/run/systemd/transient')/unit
        require(values.get('FragmentPath')==str(path) and path.resolve()==path
            and not path.is_symlink(),'F4_WATCHDOG_EXACT_TRANSIENT_ROOT_FRAGMENT')
        st=path.stat();require(stat.S_ISREG(st.st_mode) and st.st_uid==0
            and not st.st_mode&0o022 and 0<st.st_size<=128*1024
            and st.st_mtime>=now-2,'F4_WATCHDOG_NEW_ROOT_OWNED_BOUNDED_FRAGMENT')
        fragments[unit]=dict(path=str(path),sha256=sha(path),bytes=st.st_size)
    return dict(status='F4_ACTUAL_FINITE_DEADLINE_WATCHDOG_ARMED_NOT_UPDATER',
        actual_timer_active=True,container_id=cid,deadline_epoch=deadline,
        argv_sha256=hashlib.sha256(finite.encoded(argv)).hexdigest(),
        actual_timer_properties=tp,actual_service_properties=sp,fragments=fragments,
        permanent_updater=False)


def run_one(*,folder,mode,name,source,command,reg,registration_pin,db,activation,token,
            admit,guard,watchdog_install=install_watchdog,clock=time.time,sleep=time.sleep):
    """Execute ONE frozen substage, with fresh host admission and no retries.

    The qualified caller supplies the original whole-phase registration and
    controller watchdog installer (which must attest an actual live timer).
    This function does not reserve/refund the stage or advance release state.
    Fixture/offline, live canary and genuinely scheduled cycles have separate
    owned folders, one original whole F4 lease and cumulative finalization.
    """
    require(os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==a.REPO
        and os.environ.get('PRIMUS_HMD_FINISH_F_APPROVED')=='approved',
        'F4_SUPERVISOR_APPROVED_BOBBY_PHYSICAL_PROJECT')
    normal_slot();finite.digest(registration_pin)
    folder=Path(folder);source=Path(source)
    require(folder.resolve()==folder and folder.is_dir() and not folder.is_symlink()
        and folder.is_relative_to(a.RUN) and source.resolve()==source
        and source.is_file() and 0<source.stat().st_size<=4*MIB,
        'F4_SUPERVISOR_PHYSICAL_APPROVED_SOURCE_AND_NEW_SUBSTAGE')
    source_before=frozen_identity(source);source_pin=sha(source)
    require(frozen_identity(source)==source_before,'F4_SUPERVISOR_SOURCE_CHANGED_DURING_INITIAL_HASH')
    registration_identity=pin_identity(folder/'registration.json',registration_pin)
    budget=lease(db,activation=activation,token=token,
        source_pin=source_pin,now_ms=int(clock()*1000))
    from tools.okx_overnight import f4r_context
    require(a.document(folder/'registration.json')==reg
        and reg.get('mode')==mode and reg.get('source_zip_sha256')==source_pin
        and reg.get('finite_token')==token
        and type(reg.get('deadline_epoch')) in (int,float)
        and reg['deadline_epoch']<=f4r_context.finite_clock_limit() and clock()<reg['deadline_epoch']-90,
        'F4_SUPERVISOR_ORIGINAL_FROZEN_SUBSTAGE_REGISTRATION')
    for fn in (admit,guard,watchdog_install,clock,sleep):require(callable(fn),'F4_SUPERVISOR_REQUIRED_ACTUAL_HOST_GATES')
    require(not any((folder/name).exists() for name in ('launch-intent.json','container.json','terminal.json','failure.json',
        'kernel.json','result.json','guard.json','controller-progress.json','watchdog.json')),
        'F4_SUPERVISOR_ONE_START_NEVER_REUSE_FAILED_SUBSTAGE')
    admit();guard()
    argv=profile.create_argv(mode=mode,name=name,source=str(source),command=command)
    require(not subprocess.check_output(['sudo','-n','docker','ps','-aq','--no-trunc',
        '--filter','name=^/'+name+'$'],timeout=20).strip(),'F4_SUPERVISOR_EXACT_NAME_UNUSED')
    exclusive_json(folder/'launch-intent.json',dict(argv=argv,registration_sha256=registration_pin,
        source_sha256=source_pin,epoch=clock(),automatic_retry=False))
    cid=None;sample=None;started=clock();qualified=False;failure=None
    try:
        raw=subprocess.check_output(argv,timeout=30).strip().decode('ascii');finite.digest(raw);cid=raw
        actual=inspect_same(cid,guard=guard,sleep=sleep)
        require(actual.get('Name')=='/'+name and state(actual,cid=cid)=='CREATED_NOT_STARTED',
            'F4_SUPERVISOR_ORIGINAL_CREATED_NOT_PREEXISTING_OR_RUNNING')
        exclusive_json(folder/'container.json',dict(container_id=cid,created_epoch=clock()))
        wd_now=clock()
        wd=watchdog_install(watchdog_argv(cid=cid,command=command,source_pin=source_pin,
            name=name,deadline=reg['deadline_epoch'],now=wd_now),cid=cid,command=command,
            source_pin=source_pin,name=name,deadline=reg['deadline_epoch'],now=wd_now)
        require(type(wd) is dict and wd.get('actual_timer_active') is True
            and wd.get('container_id')==cid and wd.get('deadline_epoch')==reg['deadline_epoch'],
            'F4_SUPERVISOR_ACTUAL_INDEPENDENT_WATCHDOG_REQUIRED_BEFORE_START')
        exclusive_json(folder/'watchdog.json',wd);guard();admit()
        subprocess.run(['sudo','-n','docker','start',cid],check=True,timeout=30,capture_output=True)
        while True:
            guard();lease(db,activation=activation,token=token,source_pin=source_pin,now_ms=int(clock()*1000))
            require(clock()<reg['deadline_epoch']-60,'F4_SUPERVISOR_FIXED_SUBSTAGE_DEADLINE')
            check_identity(folder/'registration.json',registration_identity)
            check_identity(source,source_before)
            actual=inspect_same(cid,guard=guard,sleep=sleep);current=state(actual,cid=cid)
            if (folder/'kernel.json').is_file():
                kernel=a.document(folder/'kernel.json')
                require(kernel.get('registration_sha256')==registration_pin
                    and type(kernel.get('collected_epoch_ns')) is int
                    and int(started*1_000_000_000)<=kernel['collected_epoch_ns']<=int(clock()*1_000_000_000),
                    'F4_SUPERVISOR_EXACT_FRESH_KERNEL_REGISTRATION')
                profile.check_execution(actual,kernel,mode=mode,container_id=cid,command=command,
                    source_zip_sha256=source_pin,source=str(source),host_namespaces=reg['host_namespaces'],
                    terminal=current=='EXITED_ZERO_REQUIRES_KERNEL_AND_RESULT')
                qualified=True
            require(qualified or clock()<started+90,'F4_SUPERVISOR_NO_PAYLOAD_BEFORE_ACTUAL_PROFILE_ACK')
            if current=='EXITED_ZERO_REQUIRES_KERNEL_AND_RESULT':
                require(qualified,'F4_SUPERVISOR_TERMINAL_MISSING_ACTUAL_KERNEL')
                result=a.document(folder/'result.json')
                require(result.get('registration_sha256')==registration_pin
                    and result.get('source_zip_sha256')==source_pin
                    and result.get('container_id')==cid and result.get('mode')==mode,
                    'F4_SUPERVISOR_EXACT_ORIGINAL_WORKER_RESULT')
                receipt=dict(status='F4_SUBSTAGE_ACTUAL_CLEAN_TERMINAL_NOT_COMMISSIONING',
                    container_id=cid,mode=mode,actual=actual,result=result,
                    cpu_seconds_upper_bound=cpu_bound(sample,started=started,now=clock()),
                    cpu_basis='LAST_ACTUAL_ONE_CPU_SAMPLE_PLUS_ELAPSED_NOT_FAKE_FINAL_COUNTER',
                    finished_epoch=clock(),registration_sha256=registration_pin,
                    daily_work_settlement_required=True,whole_f4_settlement_required=True,
                    commissioned=False,permanent_updater=False)
                check_identity(folder/'registration.json',registration_identity)
                check_identity(source,source_before)
                exclusive_json(folder/'terminal.json',receipt);return receipt
            require(current=='RUNNING_NOT_TERMINAL','F4_SUPERVISOR_WORKER_MUST_ACTUALLY_START')
            sample=_sample(actual,cid)
            require(sample['cpu_seconds']<budget['cpu_millis']/1000-60,'F4_SUPERVISOR_ORIGINAL_TOTAL_CPU_CAP')
            # Fresh profile+healthy controller ACK permits the frozen worker to
            # move past bootstrap. The worker MUST expire this within90seconds.
            atomic_json(folder/'guard.json',dict(registration_sha256=registration_pin,
                container_id=cid,manifest_sha256=reg['manifest_sha256'],profile_qualified=qualified,epoch=clock()))
            atomic_json(folder/'controller-progress.json',dict(container_id=cid,mode=mode,
                status=current,profile_qualified=qualified,sample=sample,epoch=clock(),commissioned=False))
            check_identity(folder/'registration.json',registration_identity)
            check_identity(source,source_before)
            sleep(15)
    except BaseException as exc:
        failure=dict(status='F4_SUBSTAGE_FAILED_RETAINED_NO_AUTOMATIC_START',error_type=type(exc).__name__,
            reason=str(exc)[:240],container_id=cid,qualified=qualified,finished_epoch=clock(),
            terminal_known=False,whole_original_reservation_retained=True,commissioned=False)
        # No optimistic settlement/another start. The independent watchdog and
        # stale-ACK fence still protect an unobservable or orphaned own worker.
        if cid:
            try:
                actual=inspect_same(cid,guard=lambda:None,sleep=sleep)
                failure['actual']=actual;failure['terminal_known']=not actual['State']['Running'] and actual['State']['Pid']==0
            except (RuntimeError,subprocess.TimeoutExpired,subprocess.CalledProcessError):pass
        exclusive_json(folder/'failure.json',failure);raise
