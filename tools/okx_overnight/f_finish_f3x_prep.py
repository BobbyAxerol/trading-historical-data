"""One offline source/wheel/profile fixture unit; no data-worker start."""
import hashlib
import io
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time
import zipfile
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import f_finish_f3x_host as host,f_finish_f3x_budget as b
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools.okx_overnight.n02_tests import normal_slot

NAME='primus-hmd-okx-f3x-prep-20261117'
ROOT=b.ROOT/'prep-1'

def run():
    normal_slot();config=host.checked_config();host.retained_native()
    require=lambda ok:ok or (_ for _ in ()).throw(ValueError('F3X_PREP_WINDOW_OR_PROFILE'))
    require(time.time()<b.DEADLINE-240 and not ROOT.exists())
    ROOT.mkdir(mode=0o700);(ROOT/'tmp').mkdir(mode=0o700)
    raw,pins=host.source();exclusive_bytes(ROOT/'source.zip',raw)
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:archive.extractall(ROOT/'source')
    # Only the retained code wheel is audited; no backend/build/data scan.
    wheel=b.NATIVE/'out/build/wheel/primus_historical_market_data-0.1.0rc13-py3-none-any.whl'
    native_reg=a.document(b.NATIVE/'control/registration.json')
    code="""import hashlib,importlib.metadata,json,os,resource,signal,sys,time,unittest,zipfile
from pathlib import Path
root=Path(%r);started=time.time();deadline=%r
assert os.getuid()==os.geteuid()==1000 and started<deadline-120
relative=Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]
assert relative.endswith('/%s.service')
group=Path('/sys/fs/cgroup'+relative)
assert {k:(group/k).read_text().strip() for k in ('cpu.max','memory.max','memory.swap.max','pids.max')}=={'cpu.max':'100000 100000','memory.max':'1073741824','memory.swap.max':'0','pids.max':'128'}
assert {line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:]}=={'lo'}
status=Path('/proc/self/status').read_text()
assert 'NoNewPrivs:\\t1' in status and 'CapEff:\\t0000000000000000' in status
for name,pin in %r.items():assert hashlib.sha256((root/'source'/name).read_bytes()).hexdigest()==pin
assert {n:importlib.metadata.version(n) for n in ('duckdb','pandas','pyarrow')}=={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0'}
wheel=Path(%r);assert hashlib.sha256(wheel.read_bytes()).hexdigest()==%r
with zipfile.ZipFile(wheel) as z:
 actual={n:hashlib.sha256(z.read(n)).hexdigest() for n in z.namelist() if n.endswith('.py')}
 assert actual==%r and len(actual)==25
resource.setrlimit(resource.RLIMIT_CPU,(80,85));signal.alarm(110)
sys.path.insert(0,str(root/'source'))
from tools.okx_overnight import f_finish_f3x_release as release,f_finish_f3x_budget as budget,f_finish_f3w_budget as old
native=json.loads((budget.NATIVE/'out/native-result.json').read_bytes())
saved=(old.ROOT/'closeout-1/publication/prepared.json').read_bytes()
assert hashlib.sha256(saved).hexdigest()==release.SAVED_PREPARED_SHA
release.preflight_cases(native,json.loads(saved)['cases'])
suite=unittest.defaultTestLoader.loadTestsFromNames(%r)
result=unittest.TextTestRunner(verbosity=1).run(suite)
cpu=int(dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
reads=int(Path('/proc/self/io').read_text().split('rchar:',1)[1].split()[0])
passed=result.wasSuccessful() and not result.skipped and result.testsRun==%r
report=dict(status='PASS' if passed else 'FAILED',tests=result.testsRun,errors=len(result.errors),failures=len(result.failures),skipped=len(result.skipped),source_zip_sha256=%r,cpu_seconds=cpu,read_rchar_bytes=reads,peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,wall_seconds=time.time()-started,retained_wheel_code_members=25)
with (root/'result.json').open('x') as out:json.dump(report,out);out.flush();os.fsync(out.fileno())
assert cpu<90 and reads<192*1024**2
raise SystemExit(0 if passed else 1)
"""%(str(ROOT),b.DEADLINE,NAME,pins,str(wheel),config['wheel_sha256'],native_reg['reader_sha256'],
       list(host.TESTS),config['expected_tests'],config['source_zip_sha256'])
    argv=['sudo','-n','systemd-run','--unit='+NAME,'--wait','--pipe',
        '-p','User=bobby','-p','Group=bobby','-p','Slice=primus-build.slice',
        '-p','CPUQuota=100%','-p','MemoryMax=1G','-p','MemorySwapMax=0','-p','TasksMax=128',
        '-p','RuntimeMaxSec=120','-p','Restart=no','-p','PrivateNetwork=yes','-p','PrivateTmp=yes',
        '-p','ProtectSystem=strict','-p','ProtectHome=read-only','-p','NoNewPrivileges=yes',
        '-p','CapabilityBoundingSet=','-p','ReadWritePaths='+str(ROOT),
        '-p','Environment=PYTHONDONTWRITEBYTECODE=1','-p','Environment=OMP_NUM_THREADS=1',
        '-p','Environment=OPENBLAS_NUM_THREADS=1','-p','Environment=TMPDIR='+str(ROOT/'tmp'),
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',code]
    exclusive_json(ROOT/'start.json',dict(argv=argv,epoch=time.time()))
    failure=None;exit_code=None
    try:
        with (ROOT/'native.log').open('xb') as out:
            result=subprocess.run(argv,stdout=out,stderr=subprocess.STDOUT,timeout=135)
        exit_code=result.returncode
        require(exit_code==0 and a.document(ROOT/'result.json')['status']=='PASS')
    except BaseException as exc:failure=dict(error_type=type(exc).__name__,reason=str(exc)[:500])
    with sqlite3.connect(b.ROOT/'budget.sqlite',isolation_level=None) as db:
        b.settle(db,binding=a.document(a.RUN/'activation.json')['config_sha256'],token=b.PREP_TOKEN,
            actual=b.PREP,outcome='PASS' if failure is None else 'FAILED',fault=None if failure is None else 'PREP_STOP',
            now_ms=int(time.time()*1000))
    exclusive_json(ROOT/'completion.json',dict(status='F3X_MATCHING_OFFLINE_PREP_PASS' if failure is None else 'F3X_PREP_STOP_RETAINED',
        failure=failure,source_zip_sha256=config['source_zip_sha256'],debit=b.PREP,exact_unit_exit=exit_code))
    return 0 if failure is None else 1
