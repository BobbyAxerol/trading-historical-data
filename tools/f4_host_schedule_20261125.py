"""Pinned host overlay and metadata-only UTC waiter. No import-time actions.

Worker payload/native qualification remain the original ZIP. New HOST source
has its own fixtures, commit and frozen overlay; never claim a native retry.
"""
import io
import json
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import time
import zipfile
from tools import f4_host_recovery_20261125 as r

MODULE='tools/f4_host_schedule_20261125.py'
HOST_FILES=('tools/f4_host_recovery_20261125.py','tools/f4_host_successor_20261125.py',
    MODULE,'tools/check_f4_host_runtime_20261125.py')
TEST_FILES=('tests/test_f4_host_recovery_20261125.py','tests/test_f4_host_successor_20261125.py',
    'tests/test_f4_host_schedule_20261125.py','tests/test_f4_host_runtime_preflight_20261125.py')
PYTHON='/home/bobby/pool_alpha/.venv-hmd-reader/bin/python'
UNIT='primus-hmd-okx-f4-host-prestart-20261125.service'
BUNDLE=r.RECOVERY/'host-source.zip'
ACTIONS={'commission','scheduled','queue','heartbeat','alert','complete','install','finish','wait'}
STATEMENTS={
    'from tools.okx_overnight.f4_production18_control import queue_scheduled;queue_scheduled()':'queue',
    **{'from tools.okx_overnight.f4_production18_control import '+name+';'+name+'()':name
       for name in ('heartbeat','alert','complete')},
    'from tools.okx_overnight.f4_production18_install import install;install()':'install',
    'from tools.okx_overnight.f4now_root import finish;finish()':'finish',
}


def bootstrap(pin,action):
    r.require(action in ACTIONS and type(pin) is str and len(pin)==64
        and all(v in '0123456789abcdef' for v in pin), 'HOST_SCHEDULE_EXACT_PIN_ACTION')
    return ('import hashlib,os,sys;from pathlib import Path;'
        'os.environ["PRIMUS_HMD_F4_CONTEXT"]="F4_UTC_CACHE_PREFREEZE_20261125";'
        'os.environ["PRIMUS_HMD_F4_HOST_RECOVERY_APPROVED"]="approved";'
        'os.environ["PRIMUS_HMD_FINISH_F_APPROVED"]="approved";'
        f'p=Path({str(BUNDLE)!r});b=p.read_bytes();'
        f'assert len(b)<=4194304 and hashlib.sha256(b).hexdigest()=={pin!r};'
        'sys.path.insert(0,str(p));'
        'from tools.f4_host_schedule_20261125 import dispatch;'
        f'dispatch({action!r},{pin!r})')


def exact_host_command(pin,action):
    return [PYTHON,'-I','-B','-c',bootstrap(pin,action)]


def seal():
    from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
    r.require(os.getuid()==os.geteuid()==1000 and not BUNDLE.exists()
        and (r.RECOVERY/'completion.json').is_file(), 'HOST_SCHEDULE_PREPARED_ONE_UNUSED_SOURCE')
    worker=r.read(r.STAGE/'source.zip')
    r.require(r.sha(worker)==r.ZIP, 'HOST_SCHEDULE_UNCHANGED_WORKER_ZIP')
    commit=r.call(['git','rev-parse','HEAD']).decode().strip()
    files={}
    for name in (*HOST_FILES,*TEST_FILES):
        raw=r.read(r.REPO/name)
        r.require(r.call(['git','show',commit+':'+name])==raw, 'HOST_SCHEDULE_COMMITTED_HOST_SOURCE')
        files[name]=raw
    cfg='configs/okx_f4_host_prestart_renewal_20261125.json'
    raw=r.read(r.REPO/cfg)
    r.require(r.call(['git','show',commit+':'+cfg])==raw, 'HOST_SCHEDULE_COMMITTED_CONFIG')
    buffer=io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(worker)) as old,zipfile.ZipFile(buffer,'w',zipfile.ZIP_DEFLATED) as new:
        r.require(len(old.namelist())==len(set(old.namelist()))==529
            and not set(files)&set(old.namelist()), 'HOST_SCHEDULE_EXPLICIT_HOST_ONLY_ADDITIONS')
        for name in sorted(old.namelist()):new.writestr(name,old.read(name))
        for name,raw in sorted(files.items()):new.writestr(name,raw)
    payload=buffer.getvalue()
    r.require(len(payload)<4*1024**2,'HOST_SCHEDULE_CODE_ONLY_BOUND')
    exclusive_bytes(BUNDLE,payload)
    descriptor=dict(schema='HMD_F4_SEPARATELY_QUALIFIED_HOST_OVERLAY_V1',
        source_commit=commit,source_sha256={name:r.sha(raw) for name,raw in files.items()},
        config_sha256=r.sha(r.read(r.REPO/cfg)),host_zip_sha256=r.sha(payload),
        worker_zip_sha256=r.ZIP,qualified_worker_members_unchanged=529,
        new_native_matching_starts=0,new_worker_generation=False,
        host_tests='tests.test_f4_host_recovery_20261125 tests.test_f4_host_successor_20261125 tests.test_f4_host_schedule_20261125 tests.test_f4_host_runtime_preflight_20261125')
    exclusive_json(r.RECOVERY/'host-source.json',descriptor)
    print(json.dumps(dict(status='HOST_OVERLAY_SEALED_NOT_STARTED',**descriptor)))


def authenticate_host(pin):
    from tools import f4_host_successor_20261125 as successor
    descriptor=json.loads(r.read(r.RECOVERY/'host-source.json'))
    r.require(descriptor['host_zip_sha256']==pin and descriptor['worker_zip_sha256']==r.ZIP
        and r.sha(r.read(BUNDLE))==pin, 'HOST_SCHEDULE_EXACT_SEALED_OVERLAY')
    with zipfile.ZipFile(io.BytesIO(r.read(BUNDLE))) as z:
        for name,value in descriptor['source_sha256'].items():
            r.require(r.sha(z.read(name))==value, 'HOST_SCHEDULE_OVERLAY_MEMBER_HASH')
    # Host config never adopts an uncommitted or moving checkout descriptor.
    r.require(r.sha(r.read(r.REPO/successor.CONFIG))==descriptor['config_sha256'],
              'HOST_SCHEDULE_FROZEN_RENEWAL_CONFIG')
    return descriptor


def launch():
    from tools.okx_overnight.authority import exclusive_json
    descriptor=json.loads(r.read(r.RECOVERY/'host-source.json'));pin=descriptor['host_zip_sha256']
    authenticate_host(pin)
    r.require(time.time()<r.NOT_BEFORE and os.getuid()==os.geteuid()==1000,
              'HOST_SCHEDULE_ONE_PRE_UTC_IDLE_LAUNCH')
    facts=r.call(['sudo','-n','systemctl','show',UNIT,'-pLoadState']).strip()
    r.require(facts==b'LoadState=not-found','HOST_SCHEDULE_ONLY_UNUSED_OWN_UNIT')
    argv=['sudo','-n','systemd-run','--unit='+UNIT.removesuffix('.service'),
        '--property=User=bobby','--property=WorkingDirectory='+str(r.REPO),
        '--property=Slice=primus-build.slice','--property=CPUQuota=25%',
        '--property=MemoryMax='+str(512*1024**2),'--property=MemorySwapMax=0',
        '--property=TasksMax=128','--property=Restart=no',
        '--property=RuntimeMaxSec='+str(int(r.DEADLINE-time.time())),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1',
        '--setenv=OPENBLAS_NUM_THREADS=1',*exact_host_command(pin,'wait')]
    exclusive_json(r.RECOVERY/'waiter-launch-intent.json',dict(argv=argv,
        host_source_sha256=pin,not_before_epoch=r.NOT_BEFORE,prep_end_epoch=r.PREP_END,
        deadline_epoch=r.DEADLINE,no_idle_build_slot=True,no_market_retry=True))
    subprocess.run(argv,check=True,timeout=20)
    exclusive_json(r.RECOVERY/'waiter-launched.json',dict(unit=UNIT,host_source_sha256=pin,
        status='METADATA_WAIT_NOT_COMMISSIONING',requests=0,market_starts=0))
    print(json.dumps(dict(status='METADATA_WAIT_NOT_COMMISSIONING',unit=UNIT,
        not_before_epoch=r.NOT_BEFORE,prep_end_epoch=r.PREP_END,requests=0,market_starts=0)))


def wait_for_slot_and_canary(pin):
    """Retry ONLY launcher exit75, before source/market has started.

    A successful launcher execs source that can return only0/1. Never retry
    that source, kill a waiting/exec-racing PID or hold a slot during sleeps.
    """
    from tools.okx_overnight.authority import exclusive_json
    start=time.time();end=start+1800
    argv=['/usr/local/bin/primus-build','--',*exact_host_command(pin,'commission')]
    exclusive_json(r.RECOVERY/'commissioning-intent.json',dict(argv=argv,
        started_epoch=start,slot_wait_end_epoch=end,one_market_attempt=True))
    with (r.RECOVERY/'commissioning.out').open('xb') as out,(r.RECOVERY/'commissioning.err').open('xb') as err:
        attempt=0
        while time.time()<end:
            attempt+=1
            process=subprocess.Popen(argv,cwd=r.REPO,stdin=subprocess.DEVNULL,stdout=out,stderr=err)
            while process.poll() is None:
                idle_guard()
                r.require(sum((r.RECOVERY/name).stat().st_size for name in
                    ('commissioning.out','commissioning.err'))<128*1024,'HOST_SCHEDULE_BOUNDED_CHILD_LOGS')
                time.sleep(30)
            if process.returncode==0:return
            if process.returncode!=75:
                raise RuntimeError('HOST_SCHEDULE_COMMISSIONING_STOP_RETAINED_NO_RETRY')
            exclusive_json(r.RECOVERY/('slot-deferral-'+str(attempt)+'.json'),dict(
                launcher_exit=75,no_job_started=True,epoch=time.time(),retry_source=False))
            time.sleep(min(30,max(0.1,end-time.time())))
        raise RuntimeError('HOST_SCHEDULE_BOUNDED_SLOT_WAIT_EXHAUSTED_NO_WORK_STARTED')


def idle_guard():
    use=resource.getrusage(resource.RUSAGE_SELF)
    r.require(use.ru_utime+use.ru_stime<30 and time.time()<r.DEADLINE-180,
              'HOST_SCHEDULE_METADATA_ONLY_CPU_FIXED_END')
    values=dict(line.split(':',1) for line in Path('/proc/self/io').read_text().splitlines())
    r.require(int(values['rchar'])<128*1024**2,'HOST_SCHEDULE_METADATA_ONLY_READ_CAP')


def follow_through(pin):
    """Reuse actual waiter/timer/user/root checks, with PINNED new host entry.

    Only host bootstraps change. Worker create argv/ZIP and old qualification
    remain byte-identical; natural observations are NEVER manufactured.
    """
    from tools.okx_overnight import f4now_waiter as waiter
    from tools.okx_overnight import f4_production18_runtime as runtime
    waiter.UNIT=UNIT
    def host_bootstrap(worker,pin_worker,mode):
        r.require(worker==r.STAGE/'source.zip' and pin_worker==r.ZIP and mode=='scheduled',
                  'HOST_SCHEDULE_ONLY_QUALIFIED_SCHEDULED_HOST')
        return exact_host_command(pin,'scheduled')
    runtime.host_bootstrap=host_bootstrap
    def action_bootstrap(worker_pin,statement):
        r.require(worker_pin==r.ZIP and statement in STATEMENTS,'HOST_SCHEDULE_EXACT_EXISTING_HOST_ACTION')
        return bootstrap(pin,STATEMENTS[statement])
    waiter.bootstrap=action_bootstrap
    original_argv=waiter.argv
    def action_argv(name,code,*,root=False,wall=600):
        argv=original_argv(name,code,root=root,wall=wall)
        if root:
            r.require(argv[-5]=='/usr/bin/python3','HOST_SCHEDULE_EXACT_ROOT_INTERPRETER_POSITION')
            argv[-5]=PYTHON
        return argv
    waiter.argv=action_argv
    waiter.main()


def dispatch(action,pin):
    r.require(action in ACTIONS,'HOST_SCHEDULE_ALLOWLISTED_ACTION')
    if action=='wait':
        r.require(os.getuid()==os.geteuid()==1000 and os.environ.get('INVOCATION_ID'),
                  'HOST_SCHEDULE_ACTUAL_IDLE_UNIT')
        group=Path('/proc/self/cgroup').read_text().strip().split('::')[1]
        node=Path('/sys/fs/cgroup'+group)
        r.require(group.endswith('/'+UNIT) and (node/'cpu.max').read_text().strip()=='25000 100000'
            and (node/'memory.max').read_text().strip()==str(512*1024**2)
            and (node/'memory.swap.max').read_text().strip()=='0','HOST_SCHEDULE_ACTUAL_IDLE_PROFILE')
        resource.setrlimit(resource.RLIMIT_CPU,(29,160))
        try:
            authenticate_host(pin)
            while time.time()<r.NOT_BEFORE:
                idle_guard();time.sleep(min(60,max(0.1,r.NOT_BEFORE-time.time())))
            wait_for_slot_and_canary(pin)
            with r.financial_adapter():follow_through(pin)
        except BaseException as exc:
            from tools.okx_overnight.authority import exclusive_json
            exclusive_json(r.RECOVERY/'waiter-terminal.json',dict(status='STOP_RETAINED_NO_RETRY',
                reason=str(exc)[:300],error_type=type(exc).__name__,epoch=time.time()))
            raise
        return
    # Every real host action uses the correct CURRENT interpreter BEFORE any
    # commissioning import or proof/ledger mutation. Root is not systemPython.
    from tools.check_f4_host_runtime_20261125 import check_runtime
    check_runtime();authenticate_host(pin)
    if action=='commission':
        from tools.f4_host_successor_20261125 import commission
        return commission()
    from tools.okx_overnight import f4_production18_runtime as runtime
    runtime.packet.WHOLE_CAPS=dict(r.WHOLE_CAPS)
    # Revalidate the separate HOST PREP journal before original finite/closeout
    # actions. This is additive verification; original WORKER links stay exact.
    with r.financial_adapter():
        from tools.f4_host_successor_20261125 import authenticate
        with runtime.original_db() as db,runtime.shared_open(runtime.approved_config()) as shared:
            authenticate(db=db,shared=shared)
        if action=='scheduled':return runtime.run_cycle('scheduled')
        if action=='queue':
            runtime.host_bootstrap=lambda worker,worker_pin,mode: exact_host_command(pin,'scheduled')
        if action in {'queue','heartbeat','alert','complete'}:
            from tools.okx_overnight import f4_production18_control as ctl
            return getattr(ctl,'queue_scheduled' if action=='queue' else action)()
        if action=='install':
            from tools.okx_overnight.f4_production18_install import install
            return install()
        if action=='finish':
            from tools.okx_overnight.f4now_root import finish
            return finish()


if __name__=='__main__':
    if sys.argv[1:]==['seal']:seal()
    elif sys.argv[1:]==['launch']:launch()
    else:raise ValueError('HOST_SCHEDULE_EXACT_SEAL_OR_LAUNCH')
