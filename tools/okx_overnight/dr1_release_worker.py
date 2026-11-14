"""ONE offline private P1 package unit; never grants ACL or publishes."""
import json
import os
from pathlib import Path
import signal
import threading
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import a1_meter as meter
from tools.okx_overnight import dr1_release_contract as c,dr1_release_package as package
from tools.okx_overnight import n03_contract,n03_worker


def allocation(run,*,public,source_prefix):
    total=n03_worker.metadata_bytes(run,public,source_prefix,run=run)
    temp=0
    for path in (run/'out/_tmp',run/'out/work/_tmp'):
        if path.exists():
            values=meter.allocation(path);temp+=values['temp_bytes']+values['output_bytes']
    require(temp<=total,'P1_TEMP_IS_SUBSET_OF_RETAINED_OUTPUT')
    return dict(output_bytes=total-temp,temp_bytes=temp)


def phase_facts(reg, *, context=None):
    c=globals()['c'].settings(context)
    root=Path('/sys/fs/cgroup'+c.PHASE_CGROUP)
    require([root.stat().st_dev,root.stat().st_ino]==reg['phase_cgroup_identity'],
        'P1_ORIGINAL_PHASE_CGROUP_IDENTITY')
    own={key:(root/key).read_text().strip() for key in c.LIMITS}
    parent={key:(root.parent/key).read_text().strip() for key in ('cpu.max','memory.max')}
    n03_contract.validate_slice(c.PHASE_CGROUP,own,parent,execution_profile=c.PROFILE)
    require(dict(line.split() for line in (root/'memory.events').read_text().splitlines())['oom_kill']=='0',
        'P1_NO_PHASE_OOM')
    return dict(cpu_seconds=int(dict(line.split() for line in (root/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6,
        memory_current_bytes=int((root/'memory.current').read_text()),
        memory_peak_bytes=int((root/'memory.peak').read_text()) if (root/'memory.peak').exists() else None)


def package_security(reg, *, context=None):
    c=globals()['c'].settings(context)
    relative=Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]
    expected=c.PHASE_CGROUP+'/'+c.NAME+'package.service'
    require(relative==expected and os.getuid()==os.geteuid()==1000,'P1_EXACT_OFFLINE_NATIVE_PACKAGE_UNIT')
    own=Path('/sys/fs/cgroup'+relative)
    require(all((own/key).read_text().strip()==value for key,value in c.LIMITS.items()),'P1_PACKAGE_OWN_LIMITS')
    status=dict(line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())
    require(status['NoNewPrivs'].strip()=='1' and all(status[key].strip()=='0000000000000000'
        for key in ('CapEff','CapPrm','CapBnd','CapAmb')),'P1_PACKAGE_ACTUAL_CAPS_AND_NNP')
    interfaces={line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:] if ':' in line}
    require(interfaces=={'lo'} and os.readlink('/proc/self/ns/net')!=reg['host_netns'],
        'P1_PACKAGE_ACTUAL_OFFLINE_NAMESPACE')
    require(bool(os.statvfs(c.old.RUNTIME/'storage').f_flag & os.ST_RDONLY),
        'P1_PACKAGE_CANONICAL_ACTUALLY_READ_ONLY')
    phase_facts(reg,context=context)
    return dict(status='ACTUAL_PRIVATE_PACKAGE_SECURITY_PASS_NOT_PUBLICATION',unit=expected,
        network_interfaces=['lo'],canonical_readonly=True,uid=1000,capabilities_dropped=True,
        source_readonly=bool(os.statvfs(Path(reg['physical_run'])/'source').f_flag & os.ST_RDONLY))


def inside(*, context=None):
    c=globals()['c'].settings(context)
    package=globals()['package']
    if context=='DR3':
        from tools.okx_overnight import dr3_release_package as package
    os.umask(0o027);run=c.physical(c.RUN);out=run/'out'
    reg=json.loads((run/'registration.json').read_bytes())
    require(reg['physical_run']==str(run) and reg['phase']==c.PHASE
        and sha(run/'activation.json')==reg['activation_sha256'],'P1_EXACT_REGISTERED_ACTIVATION')
    source=run/'source';source_prefix=c.physical(c.PREDECESSOR_RUN)/'out/shadow'/package.PREFIX
    require(Path.cwd()==source and sha(run/'source.zip')==reg['source_zip_sha256'],
        'P1_FROZEN_SOURCE_NOT_CHECKOUT')
    stop=threading.Event();lock=threading.RLock();fault=[];logical=0;last=-1.;latest={}
    def guard(force=False):
        nonlocal last,latest
        with lock:
            require(not fault,'P1_STICKY_PACKAGE_WATCHDOG')
            require(not (run/'controller-stop.json').exists(),'P1_OWN_CONTROLLER_STOP_REQUEST')
            if not force and time.monotonic()-last<5:return
            last=time.monotonic();facts=phase_facts(reg,context=context)
            allocated=allocation(run,public=Path('/nonexistent-p1-public'),source_prefix=source_prefix)
            latest=c.child_resources(reg,now=time.time(),phase_cpu=facts['cpu_seconds'],
                rchar=meter.process_io()['rchar'],logical=logical,
                output=allocated['output_bytes'],temp=allocated['temp_bytes'])
            require(sha(c.old.RUNTIME/'storage/_primus_metadata/release_manifest.json')==reg['manifest_sha256']
                and sha(run/'source-packet.json')==reg['source_packet_sha256']
                and sha('/etc/primus-hmd-volume/policy.json')==reg['policy_sha256']
                and sha(c.IDENTITY)==reg['identity_sha256']
                and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==reg['clock_domain'],
                'P1_PACKAGE_MANIFEST_MOUNT_POLICY_BOOT_PINS')
            require(monitor_health(c.old.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
                'P1_PACKAGE_FRESH_MONITOR')
            atomic_json(out/'progress.json',dict(status='PRIVATE_P1_PACKAGE_RUNNING',updated_epoch=time.time(),
                charged=latest,observed=facts,consumer_released=False))
    def charge(amount):
        nonlocal logical
        require(type(amount) is int and amount>=0,'P1_INTEGER_READ_CHARGE')
        with lock:logical+=amount
        guard()
    def interrupt(*_):raise RuntimeError('P1_PRIVATE_PACKAGE_INTERRUPTED_RETAINED_NO_RETRY')
    def watch():
        while not stop.wait(10):
            try:guard(True)
            except Exception as exc:fault.append(str(exc)[:200]);os.kill(os.getpid(),signal.SIGUSR1);return
    signal.signal(signal.SIGUSR1,interrupt);signal.signal(signal.SIGTERM,interrupt);signal.signal(signal.SIGALRM,interrupt)
    signal.alarm(max(1,int(reg['activation']['deadline_epoch']-time.time()-120)))
    try:
        security=package_security(reg,context=context)
        require(security['source_readonly'],'P1_PACKAGE_FROZEN_SOURCE_ACTUALLY_READ_ONLY')
        atomic_json(out/'security.json',security);guard(True)
        threading.Thread(target=watch,daemon=True).start()
        documents={name:package.package.pinned(run/'predecessor'/name,pin,
            maximum=c.MIB,guard=guard,charge=charge) for name,pin in reg['predecessor_receipt_sha256'].items()}
        actuals=json.loads(package.package.pinned(run/'actual-predecessors.json',reg['actuals_sha256'],
            maximum=c.MIB,guard=guard,charge=charge))
        result=package.prepare(reg,documents=documents,actuals=actuals,
            storage=c.PHYSICAL/'storage',source_root=c.physical(c.PREDECESSOR_RUN)/'out/shadow',
            source=source,work=out/'work',guard=guard,charge=charge)
        guard(True);atomic_json(out/'prepared.json',dict(result,charged=latest,actual_security=security))
    except BaseException as exc:
        atomic_json(out/'failure.json',dict(status='P1_PRIVATE_PACKAGE_STOPPED_RETAINED_NO_RETRY',
            reason=str(exc)[:300],error_type=type(exc).__name__,charged=latest,consumer_released=False))
        raise
    finally:stop.set();signal.alarm(0)
