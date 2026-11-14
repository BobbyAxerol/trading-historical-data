"""ONE tiny public-reader diagnostic, not a full H07 audit or native-user gate.

Six index minutes, one day's metadata and four selector comparisons.
No held payload, full-store scan, market request,
publication, installation or background worker. Frozen collector helpers are
compiled from verified bytes; ALL reader code comes from the public wheel.
"""
import argparse
import datetime as dt
import hashlib
import importlib
import json
import os
from pathlib import Path
import resource
import signal
import sys
import time
import types

REPO = Path('/srv/primus/src/historical-market-data')
RUNTIME = Path('/srv/primus/historical-market-data')
ROOT = RUNTIME/'storage'
RUN = RUNTIME/'state/okx_historical/phase_h07_policy/20261114-M1-v1'
CONFIG = REPO/'configs/okx_h07_m1_source_20261114.json'
MANIFEST = 'dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8'
REFERENCE = 'fa3b8ad3b99de98fbdeddaac7543848f72a504867daf6596875c5f19631aea3e'
BOOK = '30819a5c6fd804f67a12421fa6d0db2b7750693086d7f24c00351c48069ced84'
WHEEL = ROOT/'crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=20261114N2v1/primus_historical_market_data-0.1.0rc12-py3-none-any.whl'
WHEEL_SHA = 'fd95ac1de9b0861254d54f0850854f1600bd4e4953b54c928c3fc579dc280c14'
PREP = int(dt.datetime(2026,11,14,19,30,tzinfo=dt.timezone.utc).timestamp())
DEADLINE = int(dt.datetime(2026,11,14,20,40,tzinfo=dt.timezone.utc).timestamp())
CAPS = dict(total_cpu_seconds=180,prep_cpu_debit=120,tail_cpu_reserve=15,
    process_cpu_seconds=45,process_wall_seconds=120,address_space_bytes=1024**3,
    total_read_bytes=512*1024**2,prep_read_debit=128*1024**2,
    process_read_bytes=320*1024**2,tail_read_reserve=64*1024**2,
    output_bytes=2*1024**2,starts=1,retries=0)
MODULES = ('collectors/__init__.py','collectors/okx/__init__.py',
    'collectors/okx/catalog.py','collectors/okx/numeric_archive.py',
    'collectors/okx/core30.py','collectors/okx/option_prefilter.py',
    'collectors/okx/native_selection_acceptance.py')
SELF = 'tools/check_okx_h07_native_policy_20261114.py'


def require(ok, reason):
    if not ok:raise ValueError('H07_M1_'+reason)


def sha(raw):return hashlib.sha256(raw).hexdigest()


def config(value):
    require(value.get('schema') == 'hmd-okx-h07-m1-source-v1'
        and value.get('caps') == CAPS and value.get('prep_started_epoch') == PREP
        and value.get('hard_deadline_epoch') == DEADLINE
        and value.get('manifest_sha256') == MANIFEST
        and value.get('reference_sha256') == REFERENCE and value.get('book_sha256') == BOOK
        and value.get('reader_artifact_sha256') == WHEEL_SHA
        and set(value.get('source_sha256',{})) == {*MODULES,SELF}
        and all(isinstance(v,str) and len(v)==64 and all(c in '0123456789abcdef' for c in v)
            for v in value['source_sha256'].values()),'EXACT_FINITE_CONFIG_AND_SOURCE_PINS')
    return value


def io():
    return dict(line.split(':',1) for line in Path('/proc/self/io').read_text().splitlines())


def bytes_at(path, maximum):
    require(path.is_file() and not path.is_symlink() and 0<path.stat().st_size<=maximum,'BOUNDED_INPUT')
    before=path.stat();raw=path.read_bytes();after=path.stat()
    fields=('st_dev','st_ino','st_size','st_mtime_ns','st_ctime_ns')
    require(len(raw)<=maximum and all(getattr(before,k)==getattr(after,k) for k in fields),'INPUT_CHANGED')
    return raw


def exclusive(name, value):
    body=json.dumps(value,sort_keys=True,indent=2).encode()
    require(len(body)<=512*1024,'BOUNDED_RECEIPT')
    with (RUN/name).open('xb') as stream:
        stream.write(body);stream.flush();os.fsync(stream.fileno())


def frozen_modules(files):
    for relative in MODULES:
        name=relative[:-3].replace('/','.')
        package=relative.endswith('/__init__.py')
        if package:name=name.rsplit('.__init__',1)[0]
        require(name not in sys.modules,'NO_CHECKOUT_COLLECTOR_IMPORT')
        module=types.ModuleType(name);module.__file__=str(REPO/relative)
        module.__package__=name if package else name.rpartition('.')[0]
        if package:module.__path__=[]
        sys.modules[name]=module
        exec(compile(files[relative],str(REPO/relative),'exec'),module.__dict__)


def io_policy(event, args):
    """Diagnostic Python audit hooks, NOT an OS network/isolation certificate."""
    if event.startswith('socket.') and event not in {'socket.__new__','socket.gethostname'}:
        raise RuntimeError('H07_M1_NO_NETWORK_OPERATION')
    if event=='open':
        path,mode,flags=args
        if isinstance(path,(str,bytes,os.PathLike)):
            path=Path(os.fsdecode(path))
            if str(path).startswith(str(ROOT)+'/crypto/okx/eth_coin_derivatives/') and path.suffix=='.parquet':
                raise RuntimeError('H07_M1_OPTION_BOOK_PAYLOAD_FORBIDDEN')
            if flags & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC|os.O_APPEND):
                require(path in {RUN/'result.json',RUN/'failure.json'},'NO_OTHER_FILE_WRITES')
    if event in {'os.remove','os.rename','os.rmdir','os.mkdir','subprocess.Popen','os.system'}:
        raise RuntimeError('H07_M1_NO_MUTATION_OR_SUBPROCESS')


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--run-approved',action='store_true')
    args=parser.parse_args()
    require(args.run_approved and os.environ.get('PRIMUS_HMD_H07_M1_APPROVED')=='approved',
        'EXPLICIT_ORDERED_GOAL_DIAGNOSTIC_APPROVAL')
    require(os.getuid()==os.geteuid()==1000 and Path.cwd().resolve()==REPO,'BOBBY_AND_EXACT_PROJECT')
    started=time.monotonic();cpu0=time.process_time()
    os.umask(0o027)
    os.sched_setaffinity(0,{min(os.sched_getaffinity(0))})
    resource.setrlimit(resource.RLIMIT_AS,(CAPS['address_space_bytes'],)*2)
    resource.setrlimit(resource.RLIMIT_CPU,(CAPS['process_cpu_seconds'],)*2)
    def interrupt(*_):raise RuntimeError('H07_M1_FINITE_DIAGNOSTIC_STOP')
    signal.signal(signal.SIGALRM,interrupt);signal.signal(signal.SIGTERM,interrupt)
    signal.alarm(CAPS['process_wall_seconds'])
    for name in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','ARROW_NUM_THREADS'):
        os.environ[name]='1'
    raw=bytes_at(CONFIG,32768);settings=config(json.loads(raw))
    require(PREP<=time.time()<DEADLINE-CAPS['process_wall_seconds']-30,'FIXED_PREP_AND_DEADLINE')
    files={p:bytes_at(REPO/p,128*1024) for p in (*MODULES,SELF)}
    require(all(sha(b)==settings['source_sha256'][p] for p,b in files.items()),'FROZEN_SOURCE_DRIFT')
    require(sha(bytes_at(WHEEL,1024**2))==WHEEL_SHA,'PUBLIC_READER_ARTIFACT_DRIFT')
    policy=Path('/etc/primus-hmd-volume/policy.json');policy_sha=sha(bytes_at(policy,32768))
    boot=Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    physical=Path('/mnt/primus_market_data_01/primus/historical-market-data/storage')
    require((ROOT.stat().st_dev,ROOT.stat().st_ino)==(physical.stat().st_dev,physical.stat().st_ino)
        and ROOT.stat().st_dev != Path('/').stat().st_dev,'ACTUAL_VOLUME_STORAGE_BINDING')
    require(sha(bytes_at(ROOT/'_primus_metadata/release_manifest.json',4*1024**2))==MANIFEST,
        'ACCEPTED_MANIFEST_PIN')
    RUN.mkdir(mode=0o750,parents=True,exist_ok=False)
    exclusive('registration.json',dict(schema='hmd-okx-h07-m1-registration-v1',caps=CAPS,
        source_config_sha256=sha(raw),source_sha256=settings['source_sha256'],
        prep_started_epoch=PREP,started_epoch=time.time(),hard_deadline_epoch=DEADLINE,
        uid=os.getuid(),pid=os.getpid(),boot_id=boot,volume_device=ROOT.stat().st_dev,
        manifest_sha256=MANIFEST,reference_sha256=REFERENCE,book_sha256=BOOK,
        reader_artifact_sha256=WHEEL_SHA,process_starts_consumed=1,prior_budgets_reset=False))
    sys.addaudithook(io_policy)
    latest={};health=None
    def guard():
        nonlocal latest
        current=io();cpu=time.process_time()-cpu0;wall=time.monotonic()-started
        latest=dict(cpu_seconds=cpu,wall_seconds=wall,rchar=int(current['rchar']),
            peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
        require(cpu<CAPS['process_cpu_seconds'] and wall<CAPS['process_wall_seconds']-5
            and latest['rchar']<CAPS['process_read_bytes'] and time.time()<DEADLINE-5,'PROCESS_CAP')
        require(sha(bytes_at(ROOT/'_primus_metadata/release_manifest.json',4*1024**2))==MANIFEST
            and sha(bytes_at(policy,32768))==policy_sha
            and Path('/proc/sys/kernel/random/boot_id').read_text().strip()==boot,'AUTHORITY_DRIFT')
        for path,minimum in ((ROOT,305*1024**3),(RUNTIME/'logs',105*1024**3)):
            value=os.statvfs(path)
            require(value.f_bavail*value.f_frsize>=minimum and value.f_favail>=100000,'DISK_INODE_FLOOR')
        if health is not None:
            require(health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],'FRESH_MONITOR')
    try:
        guard();sys.path.insert(0,str(WHEEL))
        import pyarrow as pa
        pa.set_cpu_count(1);pa.set_io_thread_count(1)
        import data_loader
        for name in ('data_loader','loaders.okx_history','loaders.okx_options',
                'loaders.okx_selection','loaders.okx_derivative_books'):
            require(importlib.import_module(name).__file__.startswith(str(WHEEL)+'/'),'PUBLIC_WHEEL_ONLY_READER')
        frozen_modules(files)
        from collectors.okx.core30 import monitor_health
        from collectors.okx import native_selection_acceptance as check
        health=monitor_health;guard()
        start=int(dt.datetime(2026,10,5,tzinfo=dt.timezone.utc).timestamp()*1000);end=start+6*60000
        result=check.audit_released_day(ROOT,start_ms=start,end_ms=end,reference_pin=REFERENCE,
            book_pin=BOOK,guard=guard)
        # This public adapter intentionally does not claim actual-user, payload,
        # whole-day/month or fresh executable held-quote certification.
        guard()
        exclusive('result.json',dict(status='ACTUAL_PINNED_PUBLIC_SIX_MINUTE_POLICY_DIAGNOSTIC_PASS',
            result=result,measured=latest,reader_artifact_sha256=WHEEL_SHA,
            actual_bobby_process=True,actual_both_user_gate=False,full_h07_accepted=False,
            consumer_released=False,network_requests=0,book_payload_route_used=False,
            prep_cpu_debit=CAPS['prep_cpu_debit'],tail_cpu_reserve=CAPS['tail_cpu_reserve']))
        print(json.dumps(dict(status='ACTUAL_PINNED_PUBLIC_SIX_MINUTE_POLICY_DIAGNOSTIC_PASS',
            result=result,measured=latest),sort_keys=True))
    except BaseException as exc:
        exclusive('failure.json',dict(status='H07_M1_STOPPED_RETAINED_NO_RETRY',error_type=type(exc).__name__,
            reason=str(exc)[:300],measured=latest,full_h07_accepted=False,consumer_released=False))
        raise
    finally:signal.alarm(0)


if __name__=='__main__':main()
