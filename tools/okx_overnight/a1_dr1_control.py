"""Ordinary-slot one-start DR1 supervision. No fetch/build/retry/publication."""
from contextlib import ExitStack
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import time

from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import a1_dr1 as d,a1_meter as meter,a1_full as old
from tools.okx_overnight import a1_dr1_worker  # include dynamic entrypoint in closure
from tools.okx_overnight import a1_full_control as retained,n2_r1 as engine
from tools.okx_overnight.n02_tests import normal_slot,inspect
from tools.okx_overnight.n204_offline_profile import validate
from tools.okx_overnight.n2_r2_measurement import actual_memory
from tools.run_okx_nonbook_t1_20261112 import IMAGE,OUTPUT,S1,IDENTITY,POLICY,LEASES


def bootstrap(pin):
    require(isinstance(pin,str) and len(pin)==64 and all(c in '0123456789abcdef' for c in pin),'DR1_ZIP_PIN')
    return ['-I','-B','-c',
        "import hashlib,zipfile,os,sys;from pathlib import Path;"
        f"p=Path('/source.zip');assert hashlib.sha256(p.read_bytes()).hexdigest()=={pin!r};"
        "z=zipfile.ZipFile(p);ns=z.namelist();assert len(ns)==len(set(ns));"
        "assert all(not Path(n).is_absolute() and '..' not in n.split('/') and '\\\\' not in n for n in ns);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "from tools.okx_overnight.a1_dr1_worker import inside;inside()"]


def mounts():
    return [(d.RUN/'source.zip','/source.zip',False),(d.RUN/'activation.json','/activation.json',False),
        (d.RUN/'registration.json','/registration.json',False),(d.RUN/'out','/out',True),
        (d.RUN/'out/_tmp','/worker-tmp',True),(old.RUN,'/old',False),(OUTPUT,'/t1',False),(S1,'/s1',False),
        (engine.MANIFEST,'/manifest.json',False),(old.n.RUNTIME/'storage','/storage',False),
        (IDENTITY,'/identity.json',False),(Path('/etc/primus-hmd-volume/policy.json'),'/policy.json',False),
        (old.n.RUNTIME/'state/monitoring','/monitor',False),(old.n.RUNTIME/'logs','/local-check',False),
        (old.n.RUNTIME/'state/locks','/locks',True),*[(p,f'/lease-{i}.lock',True) for i,p in enumerate(LEASES)]]


def command(pin):
    result=['sudo','-n','docker','run','-d','--pull','never','--name','primus-hmd-okx-a1-dr1-20261114',
        '--restart','no','--read-only','--network','none','--cgroup-parent','primus-build.slice',
        '--cap-drop','ALL','--security-opt','no-new-privileges','--cpus','2','--memory',str(4*d.GIB),
        '--memory-swap',str(4*d.GIB),'--pids-limit','128','--user','1000:1000',
        '--tmpfs','/tmp:rw,nosuid,size=64m','--log-opt','max-size=1m','--log-opt','max-file=1',
        '-e','TMPDIR=/worker-tmp','-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1']
    for src,dst,rw in mounts():
        result+=['--mount',f'type=bind,src={src.resolve()},dst={dst}'+('' if rw else ',readonly')]
    return result+['--entrypoint','python',IMAGE,*bootstrap(pin)]


def profile(actual,kernel,pin,host_netns):
    result=validate(actual,kernel,container_id=actual['Id'],command=bootstrap(pin),
        host_netns=host_netns,resource_profile=(2,4*d.GIB))
    expected={dst:(str(src.resolve()),rw) for src,dst,rw in mounts()}
    observed={v['Destination']:(v['Source'],v['RW']) for v in actual['Mounts'] if v['Type']=='bind'}
    require(observed==expected,'DR1_EXACT_MOUNTS_ORIGINAL_RO')
    return result


def run():
    os.umask(0o027)
    require(os.getuid()==1000 and Path.cwd().resolve()==old.n.REPO
        and os.environ.get(d.APPROVAL_ENV)=='approved','DR1_EXACT_OWNER_PROJECT')
    normal_slot();require(not d.RUN.exists(),'DR1_ONE_ACTIVATION_NO_RETRY')
    start=meter.process_measurement();before=start['process_io']['rchar']
    actual=inspect(d.OLD_CID);inspect_read=max(1,meter.process_io()['rchar']-before)
    cpu_bound=d.stopped_cpu_bound(actual)
    require(sha(old.RUN/'completion.json')==d.OLD_COMPLETION
        and sha(old.RUN/'n02-a1-registration.json')==d.OLD_REGISTRATION
        and sha(old.RUN/'bulk/a1/input-inventory.json')==d.OLD_INVENTORY,'DR1_RETAINED_EXACT_RECEIPTS')
    oldreg=json.loads((old.RUN/'n02-a1-registration.json').read_bytes())
    completion=json.loads((old.RUN/'completion.json').read_bytes())
    before=meter.process_io()['rchar'];admission=retained.host(True)
    host_read=max(1,meter.process_io()['rchar']-before);actual_memory()
    polling=d.polling_fit(d.DEADLINE-time.time(),inspect_bytes=inspect_read,host_bytes=host_read)
    approved=subprocess.check_output(['git','show',d.PROPOSAL_COMMIT+':'+d.PROPOSAL],timeout=15)
    # The entire historical proposal is recorded; scope is its exact section6.
    require(hashlib.sha256(approved).hexdigest()==d.PROPOSAL_SHA,'DR1_COMMITTED_APPROVAL_TARGET')
    raw,pins=engine.source(context=d);pin=hashlib.sha256(raw).hexdigest()
    prior=retained.predecessors();allocated=meter.allocation(old.RUN)
    cpu_debit=oldreg['cpu_seconds_debit']+cpu_bound['cpu_seconds']+d.POST_OLD_CPU+d.PREP_CPU+d.CONTROLLER_CPU
    require(cpu_debit<110000-600 and time.time()<d.DEADLINE-900,'DR1_REMAINING_CPU_CLOCK')
    own=meter.own_cgroup().name
    require(own.startswith('primus-build-') and own.endswith('.scope'),'DR1_ORDINARY_BUILD_SCOPE')
    subprocess.run(['sudo','-n','systemctl','set-property','--runtime',own,'CPUQuota=25%',
        'MemoryHigh=192M','MemoryMax=256M','MemorySwapMax=0','TasksMax=64'],check=True,timeout=15)
    d.RUN.mkdir(parents=True,mode=0o750);(d.RUN/'out').mkdir();(d.RUN/'out/_tmp').mkdir()
    activation=dict(packet=d.PACKET,owner_reply=d.OWNER_REPLY,proposal_commit=d.PROPOSAL_COMMIT,
        proposal_sha256=hashlib.sha256(approved).hexdigest(),deadline_epoch=d.DEADLINE,caps=d.CAPS,
        registered_epoch=time.time(),source_commit=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
        source_zip_sha256=pin,source_sha256=pins,admission=admission,polling=polling,
        old_stopped_cpu_bound=cpu_bound,old_read_known_lower_bound=max(223636035593,completion['read_bytes_charged']),
        old_read_terminal_tail='UNKNOWN_NOT_REFUNDED',new_read_grant_bytes=256*d.GIB,
        prior_budgets_reset=False,max_starts=1,network_requests=0,consumer_released=False,raw_deleted=0)
    old.old.exclusive_json(d.RUN/'activation.json',activation);old.old.exclusive_bytes(d.RUN/'source.zip',raw)
    reg=dict(packet=d.PACKET,owner_reply=d.OWNER_REPLY,activation_sha256=sha(d.RUN/'activation.json'),
        source_zip_sha256=pin,source_sha256=pins,caps=d.CAPS,deadline_epoch=d.DEADLINE,max_starts=1,
        host_netns=os.readlink('/proc/self/ns/net'),output_device=d.RUN.stat().st_dev,
        manifest_sha256=old.MANIFEST,identity_sha256=sha(IDENTITY),policy_sha256=POLICY,
        cpu_seconds_debit=cpu_debit,read_bytes_debit=d.PREP_READ+d.CONTROLLER_READ,
        retained_temp_bytes_debit=prior['allocations']['temp_bytes']+allocated['temp_bytes']+64*d.MIB,
        metadata_output_bytes_debit=prior['allocations']['output_bytes']+allocated['output_bytes']+16*d.MIB,
        old_read_terminal_tail='UNKNOWN_NOT_REFUNDED')
    old.old.exclusive_json(d.RUN/'registration.json',reg)
    cid=None;failure=None;terminal=None;actual=None;consumed=False;last_host=0;qualified=False
    def stop(*_):raise TimeoutError('DR1_CONTROLLER_SIGNAL')
    signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGALRM,stop)
    signal.alarm(max(1,int(d.DEADLINE-time.time()-30)))
    try:
        normal_slot();retained.host(True);actual_memory()
        require(engine.source(context=d)[1]==pins,'DR1_SAME_COMMITTED_SOURCE_BEFORE_START')
        with ExitStack() as stack:
            for path in (old.n.RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES):
                h=stack.enter_context(path.open('r+'));fcntl.flock(h,fcntl.LOCK_EX|fcntl.LOCK_NB)
            old.old.exclusive_json(d.RUN/'start.json',dict(command=command(pin),start_number=1,no_retry=True,
                started_epoch=time.time()))
        consumed=True
        cid=subprocess.check_output(command(pin),text=True,timeout=30).strip()
        old.old.exclusive_json(d.RUN/'launch.json',dict(container_id=cid))
        print(json.dumps(dict(status='DR1_STARTED',container_id=cid,source_zip_sha256=pin)),flush=True)
        begun=time.monotonic()
        while True:
            actual=inspect(cid)
            if not actual['State']['Running']:break
            own_sample=meter.process_measurement()
            require(own_sample['process_tree_cpu_seconds']<d.CONTROLLER_CPU-30
                and own_sample['process_io']['rchar']<d.CONTROLLER_READ-16*d.MIB
                and time.time()<d.DEADLINE-60,'DR1_CONTROLLER_CAP_RESERVE')
            normal_slot()
            if time.monotonic()-last_host>=60:retained.host();last_host=time.monotonic()
            kernel=d.RUN/'out/kernel.json'
            if kernel.exists() and not qualified:
                result=profile(actual,json.loads(kernel.read_bytes()),pin,reg['host_netns'])
                atomic_json(d.RUN/'out/profile-qualification.json',dict(passed=True,profile=result,
                    container_id=cid,source_zip_sha256=pin));qualified=True
            else:require(qualified or time.monotonic()-begun<60,'DR1_BOUNDED_STARTUP')
            progress=d.RUN/'out/progress.json'
            if qualified and progress.exists():require(time.time()-progress.stat().st_mtime<120,'DR1_FRESH_HEARTBEAT')
            time.sleep(1 if not qualified else 30)
        old.old.exclusive_json(d.RUN/'actual-terminal.json',actual)
        terminal=json.loads((d.RUN/'out/terminal.json').read_bytes())
        require(qualified,'DR1_PROFILE_QUALIFIED_BEFORE_PASS');d.terminal_gate(actual,terminal)
        own_sample=meter.process_measurement()
        require(own_sample['process_tree_cpu_seconds']<=d.CONTROLLER_CPU
            and own_sample['process_io']['rchar']<=d.CONTROLLER_READ,'DR1_FINAL_CONTROLLER_CAPS')
    except Exception as exc:
        failure=dict(type=type(exc).__name__,reason=str(exc)[:240])
        if cid:
            # SIGTERM is handled cooperatively; budget allows a durable final
            # receipt. Docker's eventual forced kill is reported, not hidden.
            subprocess.run(['sudo','-n','docker','stop','--time','30',cid],check=False,timeout=45)
            actual=inspect(cid);atomic_json(d.RUN/'actual-terminal.json',actual)
    finally:
        signal.alarm(0)
        if (d.RUN/'out/terminal.json').exists():terminal=json.loads((d.RUN/'out/terminal.json').read_bytes())
        own_sample=meter.process_measurement()
        # No stale progress is substituted for missing terminal accounting.
        final=dict(status='DR1_COMPLETE_PRIVATE_NOT_PUBLISHED' if failure is None and terminal else 'DR1_STOP_RETAINED_NO_RETRY',
            failure=failure,container_id=cid,extra_start_consumed=consumed,finished_epoch=time.time(),
            worker_terminal=terminal,controller=own_sample,old_stopped_cpu_bound=cpu_bound,
            old_read_terminal_tail='UNKNOWN_NOT_REFUNDED',old_read_known_lower_bound=activation['old_read_known_lower_bound'],
            new_read_grant_bytes=256*d.GIB,controller_read_cap=d.CONTROLLER_READ,
            new_terminal_accounting='AVAILABLE' if terminal else 'UNKNOWN_NO_STALE_SUBSTITUTION',
            consumer_released=False,network_requests=0,raw_deleted=0)
        atomic_json(d.RUN/'completion.json',final)
        print(json.dumps(dict(status=final['status'],failure=failure)),flush=True)
    return 0 if failure is None else 1


if __name__=='__main__':raise SystemExit(run())
