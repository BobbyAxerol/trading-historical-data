"""One F3Y certification: matching fixtures, two locks, three installed queries.

No manifest writer, installer, provider, native acceptance worker or retry.
"""
from contextlib import ExitStack
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import resource
import signal
import sqlite3
import subprocess
import time
import zipfile
from tools.okx_overnight import f3y_host as h,f3y_certify as c,f_finish_f3y_budget as b
from tools.okx_overnight import f_finish_f3y_runtime as rt,f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import f_finish_f3x_budget as x,a1_meter as meter
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools.okx_overnight.n02_tests import normal_slot
from tools.run_okx_nonbook_t1_20261112 import LEASES

def cpu():
    return sum(v.ru_utime+v.ru_stime for v in
        (resource.getrusage(resource.RUSAGE_SELF),resource.getrusage(resource.RUSAGE_CHILDREN)))

def fixture_unit(config,root,guard):
    raw,pins=c.source();root.mkdir(mode=0o700);exclusive_bytes(root/'source.zip',raw)
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:archive.extractall(root/'source')
    name=h.NAME+'matching-tests'
    code="""import hashlib,importlib.metadata,json,os,resource,signal,sys,time,unittest
from pathlib import Path
root=Path(%r);pins=%r;started=time.time()
assert os.getuid()==os.geteuid()==1000 and started<%r-120
group=Path('/sys/fs/cgroup'+Path('/proc/self/cgroup').read_text().split('::',1)[1].strip())
assert group.name==%r+'.service'
assert {n:(group/n).read_text().strip() for n in ('cpu.max','memory.max','memory.swap.max','pids.max')}=={'cpu.max':'100000 100000','memory.max':'2147483648','memory.swap.max':'0','pids.max':'128'}
assert {n.split(':',1)[0].strip() for n in Path('/proc/self/net/dev').read_text().splitlines()[2:]}=={'lo'}
status=Path('/proc/self/status').read_text();assert 'NoNewPrivs:\\t1' in status and 'CapEff:\\t0000000000000000' in status
for name,pin in pins.items():assert hashlib.sha256((root/'source'/name).read_bytes()).hexdigest()==pin
assert {n:importlib.metadata.version(n) for n in ('duckdb','pandas','pyarrow','primus-historical-market-data')}=={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0','primus-historical-market-data':'0.1.0rc13'}
resource.setrlimit(resource.RLIMIT_CPU,(60,61));signal.alarm(110)
sys.path.insert(0,str(root/'source'));suite=unittest.defaultTestLoader.loadTestsFromNames(%r)
result=unittest.TextTestRunner(verbosity=1).run(suite)
used=int(dict(n.split() for n in (group/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
reads=int(Path('/proc/self/io').read_text().split('rchar:',1)[1].split()[0]);assert used<60 and reads<256*1024**2
ok=result.wasSuccessful() and not result.skipped and result.testsRun==%r
receipt=dict(status='F3Y_MATCHING_OFFLINE_FIXTURES_PASS' if ok else 'F3Y_FIXTURES_FAILED',tests=result.testsRun,errors=len(result.errors),failures=len(result.failures),skips=len(result.skipped),source_zip_sha256=%r,cpu_seconds=used,read_rchar_bytes=reads,peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,wall_seconds=time.time()-started)
with (root/'result.json').open('x') as out:json.dump(receipt,out);out.flush();os.fsync(out.fileno())
raise SystemExit(0 if ok else 1)
"""%(str(root),pins,b.DEADLINE,name,list(c.TESTS),config['expected_tests'],config['source_zip_sha256'])
    argv=['sudo','-n','systemd-run','--unit='+name,'--wait','--pipe','--collect','--uid=1000','--gid=1000',
        '--property=Slice='+h.SLICE,'--property=CPUQuota=100%','--property=MemoryMax=2G','--property=MemorySwapMax=0',
        '--property=TasksMax=128','--property=RuntimeMaxSec=120','--property=Restart=no','--property=PrivateNetwork=yes',
        '--property=PrivateTmp=yes','--property=ProtectSystem=strict','--property=ProtectHome=read-only',
        '--property=NoNewPrivileges=yes','--property=CapabilityBoundingSet=','--property=AmbientCapabilities=',
        '--property=ReadWritePaths='+str(root),'--property=TemporaryFileSystem=/tmp/f3y_uv:rw,nosuid,nodev,size=64M,mode=1777',
        '--setenv=TMPDIR=/tmp/f3y_uv','--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1',
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',code]
    exclusive_json(root/'start.json',dict(argv=argv,epoch=time.time()))
    with (root/'native.log').open('xb') as output:
        process=subprocess.Popen(argv,stdout=output,stderr=subprocess.STDOUT)
        try:
            while process.poll() is None:guard();time.sleep(1)
            assert process.returncode==0,'F3Y_MATCHING_FIXTURES_NONZERO'
        finally:
            if process.poll() is None:
                subprocess.run(['sudo','-n','systemctl','stop',name+'.service'],capture_output=True,timeout=15)
                process.wait(timeout=10)
    guard();result=a.document(root/'result.json');assert result['status']=='F3Y_MATCHING_OFFLINE_FIXTURES_PASS'
    return result

def program(root):
    helper=a.read(root/'source/tools/okx_overnight/f3_env_native.py',32768)
    pure=a.read(root/'source/tools/okx_overnight/f_finish_f3_env.py',32768)
    unit=a.read(root/'source/tools/okx_overnight/f3y_lock_native.py',32768)
    prefix="scope={'__name__':'_frozen_kernel'};exec(compile("+repr(helper.decode())+",'<frozen-F3-kernel>','exec'),scope);kernel=scope['kernel'];bounded=scope['bounded'];inventory=scope['inventory']"
    second="import types;pure={'__name__':'_frozen_contract'};exec(compile("+repr(pure.decode())+",'<frozen-F3-contract>','exec'),pure);contract=types.SimpleNamespace(**pure)"
    return unit.decode().replace('from tools.okx_overnight.f3_env_native import kernel,bounded,inventory',prefix).replace('from tools.okx_overnight import f_finish_f3_env as contract',second).encode()

def run():
    normal_slot();assert os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==a.REPO
    assert os.environ.get('PRIMUS_HMD_FINISH_F_APPROVED')=='approved'
    h.old.cap_controller();resource.setrlimit(resource.RLIMIT_CPU,(150,155))
    config=c.checked();reg,native,pub,plans=h.retained();users=h.c2.users()
    diag=a.document(b.ROOT/'preparation-1/diagnostic-completion.json')
    assert diag['status']=='F3Y_DIAGNOSTICS_CAPTURED_NOT_CERTIFICATION' and set(diag['users'])==set(users)
    h.start_phase();base=h.phase_cpu();last_mount=-float('inf')
    common=h.guard_factory(reg,root=b.ROOT,phase_base=base,cpu_cap=900,read_cap=512*h.MIB)
    def guard():
        nonlocal last_mount
        common();assert cpu()<145,'F3Y_FIXED_CONTROLLER_CPU'
        if time.monotonic()-last_mount>=60:a.host();h.c2.clean_prior();last_mount=time.monotonic()
    def stop(*_):raise TimeoutError('F3Y_FIXED_WINDOW_STOP_NO_RETRY')
    for sig in (signal.SIGALRM,signal.SIGTERM,signal.SIGXCPU):signal.signal(sig,stop)
    signal.alarm(max(1,int(b.DEADLINE-time.time()-60)))
    binding=a.document(a.RUN/'activation.json')['config_sha256'];reserved=False;prep_settled=False
    failure=None;receipts={};locks={};test=None
    try:
        guard();test=fixture_unit(config,b.ROOT/'matching-tests-1',guard)
        with sqlite3.connect(b.ROOT/'budget.sqlite',isolation_level=None) as db:
            b.settle(db,binding=binding,token=b.PREP_TOKEN,actual=b.PREP,outcome='PASS',fault=None,now_ms=int(time.time()*1000))
            prep_settled=True;b.reserve(db,source_sha=config['source_zip_sha256'],now_ms=int(time.time()*1000));reserved=True
        rt.RUN.mkdir(mode=0o700)
        for name in ('source','control','out'):(rt.RUN/name).mkdir(mode=0o700)
        raw,pins=c.source();exclusive_bytes(rt.RUN/'source.zip',raw)
        with zipfile.ZipFile(io.BytesIO(raw)) as archive:archive.extractall(rt.RUN/'source')
        exclusive_json(rt.RUN/'config.json',config)
        exclusive_json(rt.RUN/'control/registration.json',dict(finite_token=b.TOKEN,approval_epoch=b.APPROVAL,
            deadline_epoch=b.DEADLINE,source_zip_sha256=config['source_zip_sha256'],manifest_sha256=h.MANIFEST))
        with ExitStack() as stack:
            for path in (a.RUNTIME/'state/locks/maintenance__single_heavy.lock',*LEASES,
                    a.RUNTIME/'state/locks/manifest__storage_release.lock'):
                stream=stack.enter_context(path.open('r+'));fcntl.flock(stream,fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard();native_program=program(rt.RUN)
            for user in ('bobby','thanhvuong'):
                inventories={}
                for u,venv in c.ENVS:
                    if u==user:inventories[venv]=a.document(x.ROOT/('closeout-1/out/env-finalization/installed-'+u+'-'+venv+'.json'))['payload']['after']
                params=dict(user=user,venv='.venv',unit=h.NAME+'lock-'+user,groups=users[user]['groups'],
                    deadline_epoch=b.DEADLINE,inventories=inventories,
                    config_sha256={Path(n['path']).name:n['after_sha256'] for n in plans['users'][user]['plan']['changes']})
                argv=c.lock_argv(user,native_program,params)
                assert len(argv[-1].encode())<120000,'F3Y_BOUNDED_INLINE_USER_ARGUMENT'
                result=h.invoke(argv,rt.RUN/'out'/('lock-'+user+'.log'),params['unit'],guard)
                assert result['passed'] is result['configs_unchanged'] is result['dependency_inventories_unchanged'] is True
                assert result['uv_exit']==result['network_requests']==0
                exclusive_json(rt.RUN/'out'/('lock-'+user+'.json'),result);locks[user]=result
            frozen=a.read(rt.RUN/'source/tools/okx_overnight/f_finish_f3y_probe.py',65536)
            baseline=a.document(x.ROOT/'closeout-1/publication/post-bobby-receipt.json')
            for user,venv in c.ENVS:
                original=a.document(x.ROOT/('closeout-1/publication/primus-hmd-okx-f3x-20261117-user-post-'+user+'-start.json'))
                params=json.loads(original['argv'][-1]);params.update(deadline_epoch=b.DEADLINE,**users[user])
                argv=c.p.native_argv(params,frozen,source_sha256=config['source_sha256']['tools/okx_overnight/f_finish_f3y_probe.py'],
                    proposed_path=rt.RUN/'publication/proposed-manifest.json',now=time.time(),installed=True,venv=venv)
                result=h.invoke(argv,rt.RUN/'out'/('installed-'+user+'-'+venv+'.log'),c.p.NAME+'post-'+user,guard)
                c.validate_probe(result,params,venv,baseline)
                exclusive_json(rt.RUN/'out'/('installed-'+user+'-'+venv+'.json'),result);receipts[user+'/'+venv]=result
            guard();assert h.c2.users()==users,'F3Y_FINAL_EXISTING_IDENTITIES_UNCHANGED'
    except BaseException as exc:failure=dict(error_type=type(exc).__name__,reason=str(exc)[:500])
    finally:
        signal.alarm(0)
        with sqlite3.connect(b.ROOT/'budget.sqlite',isolation_level=None) as db:
            if not prep_settled:
                b.settle(db,binding=binding,token=b.PREP_TOKEN,actual=b.PREP,outcome='FAILED',fault='PREP_STOP',now_ms=int(time.time()*1000))
            if reserved:
                actual=b.RESERVATION if failure is not None else f.costs(cpu_millis=int((h.phase_cpu()-base+cpu()+1)*1000),
                    read_bytes=b.RESERVATION['read_bytes'],output_bytes=b.RESERVATION['output_bytes'])
                b.settle(db,binding=binding,token=b.TOKEN,actual=actual,outcome='FAILED' if failure else 'PASS',
                    fault='CERTIFICATION_STOP_RETAINED' if failure else None,now_ms=int(time.time()*1000),temp_peak_bytes=64*h.MIB)
        exclusive_json(b.ROOT/'certification-completion.json',dict(status='F3Y_INSTALLED_ENV_CERTIFICATION_PASS' if failure is None else 'F3Y_STOP_RETAINED',
            failure=failure,source_zip_sha256=config['source_zip_sha256'],manifest_sha256=h.MANIFEST,
            actual_lock_users=list(locks),actual_installed_environments=list(receipts),matching_tests=test,
            controller_cpu_seconds=cpu(),user_phase_cpu_seconds=h.phase_cpu()-base,
            finished_epoch=time.time(),consumer_released=failure is None,installed_default_readers_qualified=failure is None,
            new_manifest_writes=0,installs=0,provider_requests=0,raw_deleted=0,automatic_retry=False))
    return 0 if failure is None else 1
if __name__=='__main__':raise SystemExit(run())
