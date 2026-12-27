"""One normal-slot/offline F3 fixture gate; settle existing prep once."""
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
from tools.okx_overnight import f_finish_f3v_host as host,f_finish_f3v_protocol as p
from tools.okx_overnight import f_finish_f3v_admission as admission
from tools.okx_overnight.authority import exclusive_bytes,exclusive_json
from tools.okx_overnight.n02_tests import normal_slot
from tools.okx_overnight import f_finish_f3v_budget as recovery

ROOT=a.RUN.parent/'20261117-F3V-v1/prep-1'
NAME='primus-hmd-okx-f3v-prep-1-20261117'
TOKEN='e4f19863d805897bcb18a4f8a49a86216055b1046349ab392d0c4b71214cffc7'
DEBIT=f.costs(cpu_millis=250000,read_bytes=1024**3,output_bytes=32*1024**2)

def run():
    assert os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==a.REPO
    normal_slot();config=host.checked_config();admission.inspect_predecessor()
    assert (recovery.ROOT/'prep-reservation.json').is_file();ROOT.mkdir(mode=0o700);target=ROOT/'qualification-1';target.mkdir(mode=0o700)
    raw,pins=host.source();exclusive_bytes(target/'source.zip',raw)
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:archive.extractall(target/'source')
    (target/'tmp').mkdir(mode=0o700)
    tests=(*p.TESTS,*host.HOST_TESTS)
    code="""import hashlib,importlib.metadata,io,json,os,resource,signal,sys,time,unittest
from pathlib import Path
root=Path(%r);deadline=%r;started=time.time()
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
resource.setrlimit(resource.RLIMIT_CPU,(60,65));signal.alarm(110)
sys.path.insert(0,str(root/'source'))
suite=unittest.defaultTestLoader.loadTestsFromNames(%r)
result=unittest.TextTestRunner(verbosity=1).run(suite)
cpu=int(dict(line.split() for line in (group/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
reads=int(Path('/proc/self/io').read_text().split('rchar:',1)[1].split()[0])
passed=result.wasSuccessful() and not result.skipped and result.testsRun==%r
report=dict(status='PASS' if passed else 'FAILED',tests=result.testsRun,errors=len(result.errors),failures=len(result.failures),skipped=len(result.skipped),source_zip_sha256=%r,cpu_seconds=cpu,read_rchar_bytes=reads,peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,wall_seconds=time.time()-started)
with (root/'result.json').open('x') as out:json.dump(report,out);out.flush();os.fsync(out.fileno())
assert cpu<80 and reads<192*1024**2
raise SystemExit(0 if passed else 1)
"""%(str(target),p.DEADLINE,NAME,pins,tests,p.EXPECTED_TESTS+41,config['source_zip_sha256'])
    argv=['sudo','-n','systemd-run','--unit',NAME,'--wait','--pipe',
        '-p','User=bobby','-p','Group=bobby','-p','Slice=primus-build.slice',
        '-p','CPUQuota=100%','-p','MemoryMax=1G','-p','MemorySwapMax=0',
        '-p','TasksMax=128','-p','RuntimeMaxSec=120','-p','PrivateNetwork=yes',
        '-p','PrivateTmp=yes','-p','ProtectSystem=strict','-p','ProtectHome=read-only',
        '-p','NoNewPrivileges=yes','-p','CapabilityBoundingSet=',
        '-p','ReadWritePaths='+str(target),'-p','Environment=PYTHONDONTWRITEBYTECODE=1',
        '-p','Environment=OMP_NUM_THREADS=1','-p','Environment=OPENBLAS_NUM_THREADS=1',
        '-p','Environment=TMPDIR='+str(target/'tmp'),
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',code]
    exclusive_json(target/'start.json',dict(argv=argv,epoch=time.time()))
    result=None;failure=None
    try:
        with (target/'native.log').open('xb') as out:
            result=subprocess.run(argv,stdout=out,stderr=subprocess.STDOUT,timeout=135)
        assert result.returncode==0,'F3N_OFFLINE_NATIVE_PREP_FAILED'
        assert a.document(target/'result.json')['status']=='PASS'
    except BaseException as exc:failure=dict(error_type=type(exc).__name__,reason=str(exc)[:300])
    db=sqlite3.connect(recovery.ROOT/'budget.sqlite',isolation_level=None)
    recovery.settle(db,binding=a.document(a.RUN/'activation.json')['config_sha256'],token=TOKEN,
        actual=DEBIT,outcome='PASS' if failure is None else 'FAILED',
        fault=None if failure is None else 'HARNESS',now_ms=int(time.time()*1000))
    receipt=dict(status='F3N_PREP_PASS_NOT_WORKER_ADMISSION' if failure is None else 'STOP_RETAINED',
        failure=failure,source_zip_sha256=config['source_zip_sha256'],debit=DEBIT,
        exact_native_exit=None if result is None else result.returncode,old_budgets_reset=False)
    exclusive_json(ROOT/'completion.json',receipt);print(json.dumps(receipt))
    return 0 if failure is None else 1

if __name__=='__main__':raise SystemExit(run())
