"""Fresh finite N02 fixture units, never a launcher for real acceptance.

Default caller holds the ordinary build slot for the complete unit lifecycle.
An explicitly selected packet-N exception consumes ONE of the four shared
markers, only when that slot is actually busy. Existing N01 grants are not
reused. Same frozen ZIP and existing image as the forthcoming A1 worker.
"""
import io
import json
import math
import os
from pathlib import Path
import resource
import signal
import subprocess
import sys
import threading
import time
import unittest

from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json,sha
from tools.okx_overnight import authority as a,n02_contract as c
from tools.okx_overnight.a1_meter import own_cgroup
from tools.okx_overnight.a1_meter import process_io
from tools.okx_overnight.control import TESTS as OLD_TESTS,VERIFIED as OLD_VERIFIED
from tools.okx_overnight.n02_authority import validate_phase
from tools.okx_overnight.n02_bundle import closure,pack
from tools.okx_overnight.n02_readiness import check as readiness

CAP=16*1024**2
SLICE=Path('/sys/fs/cgroup/primus.slice/primus-build.slice')
TESTS=list(dict.fromkeys([*OLD_TESTS,*['tests.test_okx_'+name for name in (
    'history_snapshot','supplement_plan','supplement_s1','lifecycle','nonbook_contract','nonbook_acceptance',
    'nonbook_reader','nonbook_io','nonbook_batch','nonbook_input','overnight_n01_batch',
    'overnight_n02_authority','overnight_n02_contract','overnight_n02_bundle',
    'overnight_n02_tests','overnight_a1_exact','overnight_a1_inventory','overnight_a1_meter',
    'overnight_a1_queries','overnight_a1_pipeline','overnight_a1_benchmark','overnight_n02_readiness',
    'overnight_status','overnight_n02_worker','overnight_n02_worker_codecs','overnight_n02_control',
    'overnight_b2_handoff','overnight_n02_waiter','overnight_b2_waiter','nonbook_archive_transaction')]]))
ROOTS=list(dict.fromkeys([*OLD_VERIFIED,'tools/plan_okx_nonbook_recovery.py',
    'tools/okx_overnight/n02_worker.py','tools/okx_overnight/n02_tests.py','tools/okx_overnight/n02_control.py',
    'tools/okx_overnight/n02_b2_waiter.py',
    *[name.replace('.','/')+'.py' for name in TESTS],
    *['collectors/okx/liquidity_pilot/'+name+'.py' for name in ('liquidity','liquidity_parquet','reader_candidate')]]))


def source():return pack(closure(a.REPO,ROOTS))


def bootstrap(digest,number):
    require(isinstance(digest,str) and len(digest)==64 and all(x in '0123456789abcdef' for x in digest)
        and type(number) is int and 1<=number<=100,'N02_TEST_FROZEN_IDENTITY')
    code=("import hashlib,os,sys,zipfile;from pathlib import Path;"
        f"p=Path('/n/n02-regression-{number}-source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={digest!r};"
        "z=zipfile.ZipFile(p);names=z.namelist();assert len(names)==len(set(names));"
        "assert all(not Path(n).is_absolute() and '..' not in Path(n).parts and '\\\\' not in n for n in names);"
        "assert sum(i.file_size for i in z.infolist())<=4194304;"
        "z.extractall('/tmp/source');os.chdir('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "from tools.okx_overnight.n02_tests import inside;"
        f"inside({number})")
    return ['-I','-B','-c',code]


def argv(digest,number,tmp):
    return ['sudo','-n','docker','run','-d','--pull','never','--name',
        f'primus-hmd-okx-n-20261113-n02-test-{number}','--restart','no','--read-only',
        '--network','none','--cgroup-parent','primus-build.slice','--cap-drop','ALL',
        '--security-opt','no-new-privileges','--cpus','1','--memory','2g','--memory-swap','2g',
        '--pids-limit','128','--user','1000:1000','--tmpfs','/tmp:rw,nosuid,size=64m',
        '--log-opt','max-size=8m','--log-opt','max-file=2',
        '-e','PYTHONDONTWRITEBYTECODE=1','-e','OMP_NUM_THREADS=1','-e','OPENBLAS_NUM_THREADS=1',
        '-e','TMPDIR=/fixture-tmp','--mount',f'type=bind,src={a.RUN},dst=/n,readonly',
        '--mount',f'type=bind,src={tmp},dst=/fixture-tmp','--entrypoint','python',c.IMAGE,*bootstrap(digest,number)]


def normal_slot():
    relative=Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]
    targets=[]
    for path in Path('/proc/self/fd').iterdir():
        try:targets.append(os.readlink(path))
        except FileNotFoundError:pass
    return c.validate_slot(relative,targets,{key:(SLICE/key).read_text().strip()
        for key in ('cpu.max','memory.max')})


def debit(measured):
    """Missing accounting is NOT a pass; conservatively consume the full cap."""
    if measured is None:return 240
    cpu=measured.get('cgroup_cpu_seconds')
    require(type(cpu) in (int,float) and math.isfinite(cpu) and 0<=cpu<240,'N02_TEST_CPU_ACCOUNTING')
    return min(240,math.ceil(cpu)+2)


def inspect(cid):
    return json.loads(subprocess.check_output(['sudo','-n','docker','inspect',cid],text=True,timeout=20))[0]


def run(*,exception=False):
    """Called only after one N02 activation; returns all actual failure evidence."""
    require(os.environ.get('PRIMUS_HMD_N_20261113_APPROVED')=='approved' and os.getuid()==1000,
        'N02_TEST_OWNER_APPROVAL_AND_BOBBY')
    activation=json.loads((a.RUN/'activation.json').read_bytes());ready=readiness()
    phase=json.loads((a.RUN/'n02-activation.json').read_bytes())
    validate_phase(phase,activation,ready,now=time.time())
    require(not any((a.RUN/f'n02-{attempt}-registration.json').exists() for attempt in ('a1','a2')),
        'N02_TEST_INITIAL_WORKER_NOT_REGISTERED')
    require(time.time()+360<phase['deadline_epoch'],'N02_TEST_REMAINING_PHASE_WALL')
    ledger=json.loads((a.RUN/'n02-ledger.json').read_bytes())
    require(ledger['phase_started_epoch']==phase['phase_started_epoch'] and
        phase['initial_cpu_seconds_debit']<=ledger['cpu_seconds_charged']<14700
        and ledger['read_bytes_charged']+4*a.GIB<256*a.GIB,'N02_TEST_CUMULATIVE_DEBIT')
    if exception:
        import fcntl
        with Path('/home/bobby/.cache/primus-build/slot.lock').open('r+') as lock:
            try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:pass
            else:require(False,'N02_NORMAL_SLOT_FREE_USE_WRAPPER')
        admission=dict(mode='NEW_FINITE_PACKET_N_TEST_EXCEPTION')
    else:admission=dict(mode='NORMAL_SLOT_HELD_BY_CONTROLLER',**normal_slot())
    a.host_admission(bulk=c.BULK,local=a.RUNTIME/'logs')
    require(int((SLICE/'memory.current').read_text())+2*a.GIB<=8*a.GIB,'N02_TEST_SHARED_MEMORY_HEADROOM')
    require((SLICE/'cpu.max').read_text().strip()=='300000 100000'
        and (SLICE/'memory.max').read_text().strip()==str(8*a.GIB),'N02_TEST_SHARED_LIMITS')
    raw,pins=source();number=1+len(list(a.RUN.glob('n02-regression-*-authority.json')))
    tmp=c.BULK/f'test-{number}';require(not tmp.exists(),'N02_TEST_NEW_TMP');tmp.mkdir()
    command=argv(__import__('hashlib').sha256(raw).hexdigest(),number,tmp)
    authority=dict(status='OWNER_APPROVED_FINITE_N02_FIXTURE_UNIT',phase='N02',number=number,
        activation_sha256=sha(a.RUN/'activation.json'),phase_activation_sha256=sha(a.RUN/'n02-activation.json'),
        readiness=ready,phase_activation=phase,source_sha256=pins,tests=TESTS,command=command,admission=admission,
        host_netns=os.readlink('/proc/self/ns/net'),registered_epoch=time.time(),
        wall_seconds_cap=300,cpu_seconds_cap=240,output_bytes_cap=CAP,network_requests=0)
    if exception:
        index=1+len(list(a.RUN.glob('test-exception-*-authority.json')))
        require(1<=index<=4,'N02_FOUR_NEW_TEST_EXCEPTIONS_TOTAL')
        authority['exception_number']=index
        a.exclusive_json(a.RUN/f'test-exception-{index}-authority.json',authority)
    a.exclusive_bytes(a.RUN/f'n02-regression-{number}-source.zip',raw)
    a.exclusive_json(a.RUN/f'n02-regression-{number}-authority.json',authority)
    cid=None;measured=None;output='';actual=None;started=time.monotonic();failure=None
    try:
        cid=subprocess.check_output(command,text=True,timeout=45).strip()
        a.exclusive_json(a.RUN/f'n02-regression-{number}-launch.json',dict(container_id=cid))
        while True:
            actual=inspect(cid)
            if not actual['State']['Running']:break
            require(time.monotonic()-started<300 and time.time()<phase['deadline_epoch']-60,
                'N02_TEST_OUTER_WALL')
            a.host_admission(bulk=c.BULK,local=a.RUNTIME/'logs',headroom=False);time.sleep(2)
        output=subprocess.check_output(['sudo','-n','docker','logs',cid],stderr=subprocess.STDOUT,timeout=20).decode(errors='replace')
        require(len(output.encode())<=CAP,'N02_TEST_ALL_OUTPUT_CAP')
        lines=[json.loads(line.removeprefix('N02_TEST_RESULT ')) for line in output.splitlines()
            if line.startswith('N02_TEST_RESULT ')]
        require(len(lines)==1,'N02_TEST_ONE_MEASUREMENT');measured=lines[0]
        state,host=actual['State'],actual['HostConfig']
        require(actual['Image']==c.IMAGE and actual['RestartCount']==0 and state['Status']=='exited'
            and not any(state[k] for k in ('Running','OOMKilled','Dead','Restarting','Paused')) and not state['Error']
            and host['NanoCpus']==1000000000 and host['Memory']==host['MemorySwap']==2*a.GIB
            and host['ReadonlyRootfs'] is True and host['NetworkMode']=='none'
            and host['CgroupParent']=='primus-build.slice' and host['PidsLimit']==128
            and host['CapDrop']==['ALL'] and host['SecurityOpt']==['no-new-privileges']
            and host['RestartPolicy']['Name']=='no' and actual['Config']['User']=='1000:1000'
            and actual['Config']['Entrypoint']==['python'] and actual['Config']['Cmd']==bootstrap(sha(a.RUN/f'n02-regression-{number}-source.zip'),number),
            'N02_TEST_ACTUAL_ISOLATION_AND_TERMINAL')
        require(state['ExitCode']==0 and measured['passed'] is True and measured['skipped']==0
            and measured['tests_run']>=400 and measured['output_overflow'] is False,'N02_FULL_MATCHING_TESTS_PASS_ZERO_SKIPS')
        require(source()[1]==pins,'N02_TEST_CURRENT_SOURCE_STILL_MATCHES_FROZEN')
    except Exception as exc:
        failure=dict(error_type=type(exc).__name__,reason=str(exc)[:200] if type(exc).__name__=='QualificationError'
            else 'N02_FIXTURE_UNIT_FAILED_RETAIN_EVIDENCE')
        if cid and (actual is None or actual['State']['Running']):
            subprocess.run(['sudo','-n','docker','stop','--time','5',cid],check=False,capture_output=True,timeout=15)
    finally:
        try:charged=debit(measured)
        except Exception:
            charged=240;failure=dict(error_type='QualificationError',reason='N02_TEST_INVALID_ACCOUNTING_FULL_CAP_DEBITED')
        receipt=dict(status='N02_MATCHING_FIXTURES_PASS' if failure is None else 'STOPPED_FIXTURES_NOT_ACCEPTANCE',
            number=number,container_id=cid,authority_sha256=sha(a.RUN/f'n02-regression-{number}-authority.json'),
            source_zip_sha256=sha(a.RUN/f'n02-regression-{number}-source.zip'),source_sha256=pins,
            passed=failure is None,measurement=measured,cpu_seconds_charged=charged,wall_seconds=time.monotonic()-started,
            read_bytes_charged=4*a.GIB,read_basis='CONSERVATIVE4GIB_FIXTURES_AND_CHILDREN_NOT_MARKET_DATA',
            failure=failure,exception_used=exception,consumer_released=False,network_requests=0)
        a.exclusive_bytes(a.RUN/f'n02-regression-{number}-output.log',output.encode())
        a.exclusive_json(a.RUN/f'n02-regression-{number}-result.json',receipt)
        ledger['cpu_seconds_charged']+=charged;ledger['read_bytes_charged']+=4*a.GIB;ledger['status']=receipt['status']
        ledger.setdefault('fixture_receipts',[]).append(dict(path=f'n02-regression-{number}-result.json',
            sha256=sha(a.RUN/f'n02-regression-{number}-result.json')))
        atomic_json(a.RUN/'n02-ledger.json',ledger)
        if exception:a.exclusive_json(a.RUN/f'test-exception-{index}-result.json',receipt)
    return receipt


def inside(number):
    """Run frozen synthetic fixtures only. No original market-data mount exists."""
    os.umask(0o027);doc=json.loads(Path(f'/n/n02-regression-{number}-authority.json').read_bytes())
    activation=json.loads(Path('/n/activation.json').read_bytes());phase=json.loads(Path('/n/n02-activation.json').read_bytes())
    validate_phase(phase,activation,doc['readiness'],now=time.time())
    require(os.getuid()==1000 and sha('/n/activation.json')==doc['activation_sha256']
        and sha('/n/n02-activation.json')==doc['phase_activation_sha256'],'N02_TEST_BOUND_PHASE')
    cg=own_cgroup();limits={'cpu.max':'100000 100000','memory.max':str(2*a.GIB),'memory.swap.max':'0','pids.max':'128'}
    require(all((cg/key).read_text().strip()==value for key,value in limits.items()),'N02_TEST_OWN_CAPS')
    interfaces={line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:] if ':' in line}
    require(interfaces=={'lo'} and os.readlink('/proc/self/ns/net')!=doc['host_netns'],'N02_TEST_NO_NETWORK')
    for name,pin in doc['source_sha256'].items():require(sha(Path('/tmp/source')/name)==pin,'N02_TEST_FROZEN_MEMBER')
    resource.setrlimit(resource.RLIMIT_CPU,(230,240));signal.alarm(285)
    started=time.monotonic();end=threading.Event()
    def cpu():return int(dict(line.split() for line in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    def fence():
        while not end.wait(.5):
            if cpu()>=230 or time.monotonic()-started>=280 or process_io()['rchar']>=2*a.GIB:os._exit(124)
    threading.Thread(target=fence,daemon=True).start()
    original_out,original_err=sys.stdout,sys.stderr
    class Limited(io.TextIOBase):
        used=0;overflow=False
        def write(self,value):
            length=len(value.encode())
            if self.used+length>CAP-8192:self.overflow=True
            else:original_out.write(value);self.used+=length
            return len(value)
        def flush(self):original_out.flush()
    limited=Limited();sys.stdout=sys.stderr=limited
    try:
        with frozen_fixture_environment():
            suite=unittest.defaultTestLoader.loadTestsFromNames(doc['tests']);count=suite.countTestCases()
            require(count>=400,'N02_TEST_EXPECTED_FULL_SUITE')
            result=unittest.TextTestRunner(verbosity=1).run(suite)
        for name,pin in doc['source_sha256'].items():require(sha(Path('/tmp/source')/name)==pin,'N02_TEST_FROZEN_MEMBER_AFTER')
        import importlib.metadata
        passed=result.wasSuccessful() and not result.skipped and result.testsRun==count and not limited.overflow
        measurement=dict(passed=passed,tests_run=result.testsRun,skipped=len(result.skipped),output_overflow=limited.overflow,
            cgroup_cpu_seconds=cpu(),wall_seconds=time.monotonic()-started,
            process_io=process_io(),device_io_stat=(cg/'io.stat').read_text()[:65536],
            memory_peak_bytes=int((cg/'memory.peak').read_text()) if (cg/'memory.peak').exists() else None,
            codec_versions={name:importlib.metadata.version(name) for name in ('pyarrow','duckdb')},
            network_isolated=True,synthetic_fixtures_not_data_acceptance=True)
        original_out.write('\nN02_TEST_RESULT '+json.dumps(measurement,sort_keys=True)+'\n');original_out.flush()
        raise SystemExit(0 if passed else 1)
    finally:sys.stdout,sys.stderr=original_out,original_err;end.set();signal.alarm(0)


def frozen_fixture_environment():
    """Relocate ONLY legacy synthetic inputs, never production authority."""
    from contextlib import ExitStack
    from unittest.mock import patch
    from tools import resume_okx_nonbook_t1_r3_20261112 as r3,resume_okx_nonbook_t1_r4_20261112 as r4
    root=Path(__file__).resolve().parents[2]
    stack=ExitStack()
    stack.enter_context(patch.object(sys,'path',[str(root/'collectors/okx/liquidity_pilot'),*sys.path]))
    stack.enter_context(patch.object(r3,'REPO',root));stack.enter_context(patch.object(r4,'REPO',root))
    return stack
