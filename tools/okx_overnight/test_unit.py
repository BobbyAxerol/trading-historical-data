"""At most four NEW finite packet-N fixture units; no old exception reuse."""
import argparse
import fcntl
import io
import json
import os
from pathlib import Path
import selectors
import signal
import subprocess
import sys
import threading
import time
import unittest

REPO=Path('/srv/primus/src/historical-market-data')
RUN=Path('/srv/primus/historical-market-data/state/okx_historical/phase_n_overnight/20261113-N-v1')
PYTHON='/home/bobby/pool_alpha/.venv/bin/python'
SLICE=Path('/sys/fs/cgroup/primus.slice/primus-build.slice')
CAP=16*1024**2


def inside(number,parent_netns):
    sys.path.insert(0,str(REPO))
    from collectors.okx.nonbook_t1 import require
    from collectors.okx.numeric_archive import sha
    from tools.okx_overnight.authority import validate_activation
    require(os.getuid()==1000 and Path.cwd().resolve()==REPO,'N_TEST_IDENTITY')
    activation=json.loads((RUN/'activation.json').read_bytes());validate_activation(activation,now=time.time())
    doc=json.loads((RUN/f'test-exception-{number}-authority.json').read_bytes())
    relative=Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]
    cg=Path('/sys/fs/cgroup')/relative.lstrip('/')
    require(cg.name==f'primus-hmd-okx-n-20261113-test-{number}.service'
        and cg.parent==SLICE,'N_TEST_CGROUP_PLACEMENT')
    for root,expected in ((cg,{'cpu.max':'100000 100000','memory.max':str(2*1024**3),
        'memory.swap.max':'0','pids.max':'128'}),(SLICE,{'cpu.max':'300000 100000','memory.max':str(8*1024**3)})):
        require(all((root/key).read_text().strip()==value for key,value in expected.items()),'N_TEST_LIMITS')
    interfaces={line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:] if ':' in line}
    require(os.readlink('/proc/self/ns/net')!=parent_netns and interfaces=={'lo'},'N_TEST_NO_NETWORK')
    require(all(sha(REPO/name)==pin for name,pin in {**doc['source_sha256'],**doc['test_sha256']}.items()),'N_TEST_INPUT_PIN')
    start=time.monotonic();end=threading.Event()
    def cpu_used():return int(dict(line.split() for line in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    def fence():
        while not end.wait(.5):
            if cpu_used()>=230 or time.monotonic()-start>=285:os._exit(124)
    threading.Thread(target=fence,daemon=True).start()
    try:
        suite=unittest.defaultTestLoader.loadTestsFromNames(doc['tests'])
        count=suite.countTestCases();require(count>=340,'N_TEST_EXPECTED_SUITE')
        result=unittest.TextTestRunner(verbosity=1).run(suite)
        require(all(sha(REPO/name)==pin for name,pin in {**doc['source_sha256'],**doc['test_sha256']}.items()),'N_TEST_OUTPUT_PIN')
        ok=result.wasSuccessful() and not result.skipped and result.testsRun==count
        measurement=dict(status='N_TEST_UNIT_RESULT',passed=ok,tests_run=result.testsRun,skipped=len(result.skipped),
            cpu_seconds_charged=min(240,int(cpu_used())+2),wall_seconds=time.monotonic()-start,
            memory_peak_bytes=int((cg/'memory.peak').read_text()) if (cg/'memory.peak').exists() else None,
            cgroup=str(cg),network_isolated=True)
        print('\n'+json.dumps(measurement,sort_keys=True),flush=True)
        raise SystemExit(0 if ok else 1)
    finally:end.set()


def run_exception(source_pins,test_pins,tests):
    from collectors.okx.nonbook_t1 import require
    from tools.okx_overnight import authority as a
    require(os.environ.get('PRIMUS_HMD_N_20261113_APPROVED')=='approved','N_TEST_OWNER_GRANT')
    a.validate_activation(json.loads((RUN/'activation.json').read_bytes()),now=time.time())
    require(not (RUN/'n01-a1-registration.json').exists(),'N_TEST_NO_CAPTURE')
    with Path('/home/bobby/.cache/primus-build/slot.lock').open('r+') as lock:
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:pass
        else:raise RuntimeError('N_NORMAL_TEST_SLOT_FREE_USE_WRAPPER')
    a.host_admission(bulk=RUN,local=a.RUNTIME/'logs')
    require(int((SLICE/'memory.current').read_text())+2*a.GIB<=8*a.GIB,'N_TEST_SHARED_MEMORY_HEADROOM')
    number=1+len(list(RUN.glob('test-exception-*-authority.json')))
    require(1<=number<=4,'N_TEST_FOUR_TOTAL_MAX')
    unit=f'primus-hmd-okx-n-20261113-test-{number}'
    props=('Slice=primus-build.slice','CPUQuota=100%','MemoryHigh=1536M','MemoryMax=2G',
        'MemorySwapMax=0','TasksMax=128','RuntimeMaxSec=300','TimeoutStopSec=5','KillMode=control-group',
        'Restart=no','PrivateNetwork=yes','PrivateTmp=yes','NoNewPrivileges=yes',
        'ProtectSystem=strict','ProtectHome=read-only',f'ReadOnlyPaths={REPO} /home/bobby/pool_alpha')
    command=['sudo','-n','systemd-run',f'--unit={unit}','--wait','--pipe','--collect','--uid=1000','--gid=1000',
        f'--working-directory={REPO}',*['--property='+p for p in props],
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1',
        PYTHON,'-I','-B',str(REPO/'tools/okx_overnight/test_unit.py'),'--inside',str(number),
        '--parent-netns',os.readlink('/proc/self/ns/net')]
    a.exclusive_json(RUN/f'test-exception-{number}-authority.json',dict(status='OWNER_APPROVED_ONE_N_TEST_UNIT',
        phase='N01',activation_sha256=__import__('hashlib').sha256((RUN/'activation.json').read_bytes()).hexdigest(),
        source_sha256=source_pins,test_sha256=test_pins,tests=tests,command=command,
        registered_epoch=time.time(),cpu_seconds_cap=240,wall_seconds_cap=300,output_bytes_cap=CAP))
    process=subprocess.Popen(command,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
    captured=io.BytesIO();started=time.monotonic();path=RUN/f'test-exception-{number}-output.log'
    try:
        with path.open('xb') as stream,selectors.DefaultSelector() as selector:
            selector.register(process.stdout,selectors.EVENT_READ)
            while selector.get_map():
                require(time.monotonic()-started<315,'N_TEST_UNIT_WALL')
                for key,_ in selector.select(1):
                    data=os.read(key.fileobj.fileno(),65536)
                    if not data:selector.unregister(key.fileobj);continue
                    require(captured.tell()+len(data)<=CAP-256*1024,'N_TEST_UNIT_OUTPUT')
                    captured.write(data);stream.write(data)
            stream.flush();os.fsync(stream.fileno())
        returncode=process.wait(timeout=5)
    except BaseException:
        subprocess.run(['sudo','-n','systemctl','stop',unit+'.service'],check=False,timeout=10)
        raise
    finally:process.stdout.close()
    output=captured.getvalue().decode(errors='replace')
    candidates=[json.loads(line) for line in output.splitlines() if line.startswith('{"cgroup":')]
    measured=candidates[-1] if candidates else dict(status='N_TEST_MEASUREMENT_UNAVAILABLE',
        cpu_seconds_charged=240,wall_seconds=min(300,time.monotonic()-started))
    measured.update(exception_number=number,unit=unit,returncode=returncode)
    a.exclusive_json(RUN/f'test-exception-{number}-result.json',measured)
    return subprocess.CompletedProcess(command,returncode,'',output),measured


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--inside',type=int,required=True)
    parser.add_argument('--parent-netns',required=True);args=parser.parse_args();inside(args.inside,args.parent_netns)
