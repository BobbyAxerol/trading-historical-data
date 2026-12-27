"""Frozen H07 normal-slot actual-user worker; no launcher or publication.

Source arrives as a bounded verified ZIP argument, not a user-readable private
state directory. Every reader comes from the accepted public wheel. Run only
inside the finite named native unit of the separately registered controller.
"""
import base64
from decimal import Decimal
import hashlib
import importlib.metadata
import io
import json
import os
from pathlib import Path
import pwd
import resource
import signal
import sys
import time
import types
import unittest
import zipfile

GIB=1024**3
ROOT=Path('/srv/primus/historical-market-data/storage')
PHASE='/primus.slice/primus-build.slice/primus-build-hmdh07w1.slice'
NAME='primus-hmd-okx-h07-w1-20261114-'
START=1791158400000
REFERENCE='fa3b8ad3b99de98fbdeddaac7543848f72a504867daf6596875c5f19631aea3e'
BOOK='30819a5c6fd804f67a12421fa6d0db2b7750693086d7f24c00351c48069ced84'
WHEEL=ROOT/'crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=20261114N2v1/primus_historical_market_data-0.1.0rc12-py3-none-any.whl'
WHEEL_SHA='fd95ac1de9b0861254d54f0850854f1600bd4e4953b54c928c3fc579dc280c14'
KNOWN_MIDNIGHT_BROKEN_WHEEL='fd95ac1de9b0861254d54f0850854f1600bd4e4953b54c928c3fc579dc280c14'
DEADLINE=1794765600  #15Nov2026 18:00UTC, never renewed at queue admission.
LIMITS={'cpu.max':'100000 100000','memory.max':str(2*GIB),'memory.swap.max':'0','pids.max':'128'}
TESTS=('tests.test_okx_option_prefilter','tests.test_okx_h07_expiry_selection_boundaries',
    'tests.test_okx_option_contracts','tests.test_okx_native_selection_acceptance',
    'tests.test_okx_native_presence_acceptance','tests.test_okx_native_period_acceptance')
EXPECTED_FIXTURES=71
SOURCES=('collectors/__init__.py','collectors/okx/__init__.py',
    'collectors/okx/catalog.py','collectors/okx/numeric_archive.py','collectors/okx/core30.py',
    'collectors/okx/option_prefilter.py','collectors/okx/native_selection_acceptance.py',
    'collectors/okx/native_presence_acceptance.py',
    'collectors/okx/native_period_acceptance.py','tests/__init__.py',
    *[name.replace('.','/')+'.py' for name in TESTS])


def require(ok,reason):
    if not ok:raise ValueError('H07_W1_'+reason)


def require_qualified_reader_candidate():
    # Source-only preparation is deliberately non-admissible on known-broken
    # rc12. A separately committed fixed artifact, actual regression and a
    # finite normal-slot packet are required; a different hash alone is NOT
    # reader qualification. No launcher/config/controller is supplied here.
    require(WHEEL_SHA != KNOWN_MIDNIGHT_BROKEN_WHEEL,
        'KNOWN_PUBLIC_RC12_MIDNIGHT_DEFECT_REQUIRES_FIXED_ARTIFACT_AND_NEW_PACKET')


def validate_security(params,relative,own,phase,parent,status,interfaces,readonly):
    require(relative==PHASE+'/'+NAME+params['username']+'.service'
        and own==phase==LIMITS and parent=={'cpu.max':'300000 100000','memory.max':str(8*GIB)},
        'ACTUAL_NAMED_USER_PHASE_AND_AGGREGATE_PROFILE')
    require(status.get('NoNewPrivs')=='1' and all(status.get(k)=='0000000000000000'
        for k in ('CapEff','CapPrm','CapBnd','CapAmb')) and interfaces=={'lo'} and readonly,
        'ACTUAL_OFFLINE_CAPS_NNP_AND_CANONICAL_READONLY')
    return dict(cgroup=relative,phase=PHASE,limits=LIMITS,network_interfaces=['lo'],
        canonical_readonly=True,no_new_privileges=True,capabilities_dropped=True)


def observe_security(params):
    relative=Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]
    def limits(path,keys=LIMITS):return {k:(Path('/sys/fs/cgroup'+path)/k).read_text().strip() for k in keys}
    status={k:v.strip() for k,v in (line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())}
    interfaces={line.split(':',1)[0].strip() for line in Path('/proc/self/net/dev').read_text().splitlines()[2:] if ':' in line}
    require(os.readlink('/proc/self/ns/net')!=params['host_netns'],'ACTUAL_PRIVATE_NETWORK_NAMESPACE')
    return validate_security(params,relative,limits(relative),limits(PHASE),
        limits(str(Path(PHASE).parent),('cpu.max','memory.max')),status,interfaces,
        bool(os.statvfs(ROOT).f_flag & os.ST_RDONLY))


def frozen_sources(params):
    require(isinstance(params['source_zip_b64'],str) and len(params['source_zip_b64'])<=100000,
        'BOUNDED_SOURCE_ARGUMENT')
    raw=base64.b64decode(params['source_zip_b64'],validate=True)
    require(hashlib.sha256(raw).hexdigest()==params['source_zip_sha256'],'FROZEN_SOURCE_ZIP')
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        require(set(archive.namelist())==set(SOURCES) and len(archive.namelist())==len(SOURCES)
            and sum(v.file_size for v in archive.infolist())<=512*1024,'EXACT_BOUNDED_SOURCE_MEMBERS')
        files={name:archive.read(name) for name in SOURCES}
    require({n:hashlib.sha256(b).hexdigest() for n,b in files.items()}==params['source_sha256'],
        'EVERY_FROZEN_SOURCE_HASH')
    for path in SOURCES:
        name=path[:-3].replace('/','.');package=path.endswith('/__init__.py')
        if package:name=name.rsplit('.__init__',1)[0]
        require(name not in sys.modules,'NO_CHECKOUT_SOURCE_IMPORT')
        module=types.ModuleType(name);module.__file__='<frozen-h07>/'+path
        module.__package__=name if package else name.rpartition('.')[0]
        if package:module.__path__=[]
        sys.modules[name]=module
        if '.' in name:setattr(sys.modules[name.rpartition('.')[0]],name.rpartition('.')[2],module)
        exec(compile(files[path],module.__file__,'exec'),module.__dict__)


def codec_fixture():
    import pyarrow as pa
    import pyarrow.parquet as pq
    from collectors.okx.numeric_archive import table_for
    from loaders.okx_derivative_books import quote_row,quote_schema
    numeric=table_for([[0,0,'ETH-USD-261127-2000-C',0,START,
        [(100000000,1000000000,1)],[(110000000,2000000000,2)]]])
    quote=pa.Table.from_pylist([quote_row('ETH-USD-261127-2000-C',START,
        [(100000000,1000000000,1)],[(110000000,2000000000,2)])],schema=quote_schema())
    for table in (numeric,quote):
        output=pa.BufferOutputStream();pq.write_table(table,output,compression='zstd')
        actual=pq.read_table(pa.BufferReader(output.getvalue()),use_threads=False)
        require(actual.equals(table,check_metadata=True),'ACTUAL_ARROW24_EXACT_ZSTD_ROUNDTRIP')
    return dict(status='ACTUAL_ARROW24_SYNTHETIC_CODEC_PASS_NOT_MARKET_DATA',tables=2)


def payload_cases(root,held,chosen,*,guard):
    from collectors.okx.native_selection_acceptance import DAY,MINUTE,stamp
    from loaders.okx_derivative_books import resolve_bundle
    from loaders.okx_replay import _pinned_json
    cases=[]
    for role in ('inside','outside'):
        item=chosen[role]
        at=max(s['ts_ms'] for s in item['member']['snapshots'] if s['ts_ms']<=held['start_ms'])
        cases.append(dict(instrument=item['instrument'],start_ms=at,end_ms=at+1))
    name=chosen['outside']['instrument'];tomorrow=held['day_ms']+DAY
    guard();book,actual=resolve_bundle(root,BOOK);require(actual==BOOK,'HELD_CROSSDAY_BOOK_PIN')
    basename='ETH-USD-optionchain-'+stamp(tomorrow)[:10]+'.json'
    refs=[r for r in book['instruments'][name]['segments'] if r['path'].rsplit('/',1)[-1]==basename]
    require(len(refs)==1,'HELD_CROSSDAY_EXACT_NEXT_DAY')
    guard();_,doc=_pinned_json(root,refs[0]);first=doc['members'][name]['first_ms']
    require(tomorrow<=first<tomorrow+MINUTE-1,'HELD_BOUNDED_CROSSDAY_SOURCE_WINDOW')
    cases.append(dict(instrument=name,start_ms=tomorrow-1,end_ms=first+1))
    return cases


def run(params):
    started=time.monotonic();cpu0=time.process_time()
    require(params['username'] in {'bobby','thanhvuong'},'EXACT_LINUX_USERS')
    uid=1000 if params['username']=='bobby' else 1001;pool=Path('/home')/params['username']/'pool_alpha'
    cpu_cap=600 if uid==1000 else 180;read_cap=(48 if uid==1000 else 12)*GIB
    require(os.getuid()==os.geteuid()==uid==pwd.getpwnam(params['username']).pw_uid
        and params['uid']==uid and Path.cwd().resolve()==pool and Path(sys.prefix)==pool/'.venv',
        'OWN_REAL_USER_POOL_AND_EXISTING_VENV')
    if uid==1001:require(996 in {*os.getgroups(),os.getgid()},'EXISTING_READER_GROUP')
    require(type(params['deadline_epoch']) in (int,float) and time.time()<params['deadline_epoch']<=DEADLINE,
        'FIXED_FINITE_DEADLINE')
    os.sched_setaffinity(0,{min(os.sched_getaffinity(0))})
    resource.setrlimit(resource.RLIMIT_AS,(2*GIB,)*2);resource.setrlimit(resource.RLIMIT_CPU,(cpu_cap,)*2)
    def stop(*_):raise TimeoutError('H07_W1_NATIVE_FINITE_STOP')
    signal.signal(signal.SIGALRM,stop);signal.signal(signal.SIGTERM,stop)
    signal.alarm(max(1,min(900 if uid==1000 else 300,int(params['deadline_epoch']-time.time()))))
    require_qualified_reader_candidate()
    security=observe_security(params)
    versions={n:importlib.metadata.version(n) for n in ('duckdb','pandas','pyarrow')}
    require(versions=={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0'},'EXISTING_NATIVE_DEPENDENCY_CONTRACT')
    require(hashlib.sha256(WHEEL.read_bytes()).hexdigest()==WHEEL_SHA,'ACCEPTED_PUBLIC_WHEEL')
    sys.path.insert(0,str(WHEEL))
    import pyarrow as pa
    pa.set_cpu_count(1);pa.set_io_thread_count(1)
    import data_loader
    for name in ('data_loader','loaders.okx_history','loaders.okx_options','loaders.okx_selection',
            'loaders.okx_derivative_books','loaders.okx_replay'):
        require(__import__(name,fromlist=['']).__file__.startswith(str(WHEEL)+'/'),'ALL_READERS_FROM_PUBLIC_WHEEL')
    frozen_sources(params)
    from collectors.okx import native_period_acceptance as audit
    from collectors.okx.native_selection_acceptance import DAY
    from collectors.okx.native_presence_acceptance import NativePresenceOracle,audit_released_presence_day
    last=-1.;measured={}
    def guard():
        nonlocal last,measured
        cpu=time.process_time()-cpu0;wall=time.monotonic()-started
        reads=int(Path('/proc/self/io').read_text().split('rchar:')[1].split()[0])
        require(cpu<cpu_cap-5 and reads<read_cap and time.time()<params['deadline_epoch']-10,
            'NATIVE_CPU_READ_OR_FIXED_TIME_CAP')
        measured=dict(cpu_seconds=cpu,wall_seconds=wall,read_rchar_bytes=reads)
        if time.monotonic()-last<1:return
        last=time.monotonic()
        require(hashlib.sha256((ROOT/'_primus_metadata/release_manifest.json').read_bytes()).hexdigest()
            ==params['manifest_sha256'],'ADMITTED_MANIFEST_CHANGED')
        require((ROOT.stat().st_dev,ROOT.stat().st_ino)==tuple(params['storage_identity']),
            'ACTUAL_ADMITTED_STORAGE_IDENTITY')
        for key,value in LIMITS.items():
            require((Path('/sys/fs/cgroup'+PHASE)/key).read_text().strip()==value,'PHASE_PROFILE_DRIFT')
        require(dict(line.split() for line in (Path('/sys/fs/cgroup'+PHASE)/'memory.events').read_text().splitlines())
            ['oom_kill']=='0','NO_PHASE_OOM')
    guard();suite=unittest.defaultTestLoader.loadTestsFromNames(TESTS)
    tested=unittest.TextTestRunner(stream=io.StringIO(),verbosity=1).run(suite)
    require(tested.wasSuccessful() and tested.testsRun==EXPECTED_FIXTURES and not tested.skipped,
        'ALL_MATCHING_SOURCE_FIXTURES_WITH_INDEPENDENT_PRESENCE_ORACLE')
    codec=codec_fixture();guard()
    def emit(report):
        guard();print(json.dumps(dict(type='progress',day=report['day'],measured=measured)),flush=True)
    if uid==1000:
        period=audit.audit_released_period(ROOT,start_ms=START,end_ms=START+30*DAY,
            reference_pin=REFERENCE,book_pin=BOOK,guard=guard,emit=emit)
        require(period['member_days']==23910,'FULL30_EXPECTED_NATIVE_MEMBER_DAY_COUNT')
    else:
        days=[];oracle=NativePresenceOracle(reference_pin=REFERENCE,book_pin=BOOK,guard=guard)
        for i in range(30):
            report=audit_released_presence_day(ROOT,oracle=oracle,start_ms=START+i*DAY,
                end_ms=START+(i+1)*DAY,reference_pin=REFERENCE,book_pin=BOOK,guard=guard,
                compare=i in (0,15,29))
            if i in (0,15,29):days.append(report)
        period=dict(status='ACTUAL_THANHVUONG_THREE_DAY_PUBLIC_READER_SMOKE',day_reports=days)
    held=[];payload=[]
    for i in (0,15,29):
        guard();report,chosen=audit.held_case(ROOT,day_ms=START+i*DAY,
            reference_pin=REFERENCE,book_pin=BOOK,guard=guard);held.append(report)
        if i==0:
            for case in payload_cases(ROOT,report,chosen,guard=guard):
                payload.append(audit.replay_witness(ROOT,book_pin=BOOK,guard=guard,**case))
    guard()
    process={k:v.strip() for k,v in (line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())}
    return dict(type='result',status='ACTUAL_H07_NATIVE_USER_POLICY_HELD_REPLAY_PASS_NOT_PUBLICATION',
        username=params['username'],uid=uid,pool=str(pool),venv=sys.prefix,security=security,
        codec_versions=versions,fixtures=dict(tests_run=EXPECTED_FIXTURES,passed=True,skipped=0),codec=codec,
        period=period,held=held,payload=payload,measured=measured,
        process_vm_hwm=process.get('VmHWM'),process_vm_peak=process.get('VmPeak'),
        wheel_sha256=WHEEL_SHA,reference_sha256=REFERENCE,book_sha256=BOOK,
        historical_factor_vintages=False,economic_conversion=False,venue_sequence_continuity=False,
        consumer_released=False,user_environment_changed=False,network_requests=0,raw_deleted=0)


def main():
    require(len(sys.argv)==2 and len(sys.argv[1].encode())<=120000,'ONE_BOUNDED_FROZEN_ARGUMENT')
    try:print(json.dumps(run(json.loads(sys.argv[1])),sort_keys=True),flush=True)
    finally:signal.alarm(0)


if __name__=='__main__':main()
