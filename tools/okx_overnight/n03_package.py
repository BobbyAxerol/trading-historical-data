"""Offline PRIVATE N03 package/staging pipeline, not a release launcher.

The approved controller must first bind actual clean N02 completion, hold the
normal build slot, freeze this source and enforce the N03 phase/cgroup guards.
No invocation here starts a worker, grants ACL, publishes a manifest, changes
a user environment or removes anything. A private shadow PASS is NOT N03 PASS.
"""
from contextlib import closing
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import resource
import re
import signal
import sqlite3
import subprocess
import sys
import time

from collectors.okx.catalog import strict_json
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sync_dir
from storage_manifest import validate_accepted_release_manifest,write_release_manifest
from tools.okx_overnight import n03_artifact as artifact,n03_bundle as bundle
from tools.okx_overnight import n03_projection as projection,n03_shadow as shadow

MIB=1024**2
PREFIX='crypto/okx/nonbook_history/version=v1/snapshot=20261113Nv1'


def pinned(path,pin,*,maximum,guard,charge):
    path=Path(path);guard()
    require(path.is_absolute() and path.resolve()==path and path.is_file() and not path.is_symlink()
        and 0<path.stat().st_size<=maximum,'N03_PACKAGE_BOUNDED_PINNED_INPUT')
    before=path.stat();raw=path.read_bytes();charge(len(raw));after=path.stat()
    require(shadow.identity(before)==shadow.identity(after) and hashlib.sha256(raw).hexdigest()==pin,
        'N03_PACKAGE_INPUT_HASH_OR_IDENTITY_CHANGED')
    return raw


def write_new(path,raw):
    path=Path(path);require(type(raw) is bytes and len(raw)<=4*MIB,'N03_PACKAGE_METADATA_WRITE_BOUND')
    require(path.resolve()==path and not path.exists(),'N03_PACKAGE_NEW_METADATA_ONLY')
    path.parent.mkdir(parents=True,exist_ok=True,mode=0o750)
    with path.open('xb') as stream:stream.write(raw);stream.flush();os.fsync(stream.fileno())
    sync_dir(path.parent)


def child_limits():
    # Only a child created below is affected. This is not a host classifier,
    # a signal to another session, or a replacement for the phase cgroup.
    resource.setrlimit(resource.RLIMIT_CPU,(240,240))
    resource.setrlimit(resource.RLIMIT_FSIZE,(2*MIB,2*MIB))


def live_child_reads(pid,highwater):
    """Sample only this owned child tree; exited samples remain charged.

    A very short child may exit between samples. Its read total is UNKNOWN,
    not zero: the caller keeps the full pre-reserved allowance regardless.
    Sampling is a forward fence, not a claim to complete syscall accounting.
    """
    queue=[pid];seen=set()
    while queue:
        current=queue.pop()
        if current in seen:continue
        seen.add(current);require(len(seen)<=128,'N03_PACKAGE_OWNED_PROCESS_TREE_BOUND')
        path=Path('/proc')/str(current)
        try:
            # starttime disambiguates a vanished/reused PID; do not attribute
            # another session's counters to this child generation.
            identity=(path/'stat').read_text().rsplit(')',1)[1].split()[19]
            raw=(path/'io').read_text();value=int(raw.split('rchar:',1)[1].split()[0])
            children=(path/'task'/str(current)/'children').read_text().split()
        except (FileNotFoundError,ProcessLookupError):continue
        key=(current,identity);highwater[key]=max(highwater.get(key,0),value)
        queue.extend(map(int,children))
    return sum(highwater.values())


def child(argv,log,*,cwd,tmp,guard,charge,timeout=240,read_reserve=4*1024**3):
    """Finite owned child; charge a conservative read allowance BEFORE start.

    /proc/self/io excludes dead children. Never pretend that an empty parent
    rchar delta measures build/pip/test IO. The phase additionally meters live
    processes/cgroup CPU; the conservative child reservation is not refunded.
    """
    require(0<timeout<=240 and 0<read_reserve<=4*1024**3,'N03_PACKAGE_CHILD_FINITE_LIMITS')
    guard();charge(read_reserve);log=Path(log)
    require(log.resolve()==log and not log.exists() and Path(tmp).is_dir(), 'N03_PACKAGE_PRIVATE_CHILD_LOG_AND_TEMP')
    env=dict(os.environ,PYTHONDONTWRITEBYTECODE='1',PYTHONNOUSERSITE='1',PIP_NO_INDEX='1',
        PIP_DISABLE_PIP_VERSION_CHECK='1',OPENBLAS_NUM_THREADS='1',OMP_NUM_THREADS='1',TMPDIR=str(tmp))
    started=time.monotonic();before=resource.getrusage(resource.RUSAGE_CHILDREN);read_highwater={}
    with log.open('xb') as out:
        process=subprocess.Popen(argv,cwd=cwd,env=env,stdin=subprocess.DEVNULL,
            stdout=out,stderr=subprocess.STDOUT,preexec_fn=child_limits,start_new_session=True)
        try:
            while process.poll() is None:
                guard();require(time.monotonic()-started<timeout,'N03_PACKAGE_OWN_CHILD_WALL_STOP')
                observed=live_child_reads(process.pid,read_highwater)
                if observed>read_reserve:charge(observed-read_reserve)
                require(observed<=read_reserve,'N03_PACKAGE_OWN_CHILD_OBSERVED_READ_CAP')
                require(log.stat().st_size<2*MIB,'N03_PACKAGE_CHILD_LOG_CAP');time.sleep(.1)
            require(process.returncode==0,'N03_PACKAGE_CHILD_FAILED_RETAIN_LOG')
        finally:
            if process.poll() is None:
                try:os.killpg(process.pid,signal.SIGTERM)
                except ProcessLookupError:pass
                try:process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    try:os.killpg(process.pid,signal.SIGKILL)
                    except ProcessLookupError:pass
                    process.wait(timeout=2)
    guard();after=resource.getrusage(resource.RUSAGE_CHILDREN)
    require(log.stat().st_size<=2*MIB,'N03_PACKAGE_CHILD_LOG_CAP')
    return dict(wall_seconds=time.monotonic()-started,
        child_cpu_seconds=after.ru_utime+after.ru_stime-before.ru_utime-before.ru_stime,
        charged_read_bytes=read_reserve,read_basis='CONSERVATIVE_CHILD_RESERVATION_NOT_MEASURED_TOTAL',
        observed_rchar_lower_bound_bytes=sum(read_highwater.values()) if read_highwater else None,
        terminal_rchar_complete=False,
        output_log_bytes=log.stat().st_size)


def installed_program(installed,source):
    """Fresh process: reader imports MUST originate from the private target."""
    return '''import importlib.metadata,json,sys,unittest
sys.path[:0]=%r
import data_loader,storage_manifest,loaders.okx_nonbook,loaders.okx_nonbook_io
from primus import historical_market_data as namespace
for module in (data_loader,storage_manifest,loaders.okx_nonbook,loaders.okx_nonbook_io):
    assert module.__file__.startswith(%r),'installed wheel origin required'
assert namespace.OkxNonbookHistory is data_loader.OkxNonbookHistory
versions={name:importlib.metadata.version(name) for name in ('duckdb','pandas','pyarrow')}
assert versions=={'duckdb':'1.5.5','pandas':'2.3.3','pyarrow':'24.0.0'}
r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(%r))
print(json.dumps(dict(status='INSTALLED_WHEEL_FIXTURES_PASS_NOT_DATA_ACCEPTANCE',tests=r.testsRun,
    failures=len(r.failures),errors=len(r.errors),skipped=len(r.skipped),codec_versions=versions)))
sys.exit(0 if r.wasSuccessful() and r.testsRun>=100 and not r.skipped else 1)
'''%([str(installed),str(source)],str(installed)+'/',list(bundle.TESTS))


def probe_cases(index,*,guard,charge):
    """Eight real bounded native series; no payload read or all-chain list."""
    index=Path(index);charge(index.stat().st_size);cases=[]
    selectors=[('trades','instrument=?',('BETH-ETH',)),('trades','instrument=?',('ETH-USDT',)),
        ('trades','instrument=?',('ETH-USDT-SWAP',)),('trades','instrument=?',('ETH-USD-SWAP',)),
        ('trades',"instrument GLOB 'ETH-USD-[0-9]*' AND instrument NOT GLOB '*-[CP]'",()),
        ('trades',"instrument GLOB 'ETH-USD-[0-9]*-[CP]'",()),
        ('bars','instrument=?',('BETH-ETH',)),('mark','instrument=?',('ETH-USD-SWAP',))]
    with closing(sqlite3.connect(index.as_uri()+'?mode=ro&immutable=1',uri=True,timeout=1)) as db:
        db.execute('PRAGMA query_only=ON');db.execute('PRAGMA trusted_schema=OFF');db.execute('PRAGMA cache_size=-4096')
        db.set_progress_handler(lambda:(guard(),0)[1],10000)
        for kind,where,args in selectors:
            guard();row=db.execute('SELECT instrument,bar,rows,first_ms,last_ms FROM series '
                'WHERE kind=? AND ('+where+') AND rows>0 ORDER BY instrument,bar LIMIT 1',(kind,*args)).fetchone()
            require(row is not None,'N03_PACKAGE_ALL_NATIVE_GROUPS_REQUIRED')
            instrument,bar,count,first,last=row
            require(type(count) is int and count>0 and type(first) is type(last) is int and 0<=first<=last
                and bar==('' if kind=='trades' else '1m'),'N03_PACKAGE_NATIVE_SERIES_METADATA')
            cases.append(dict(kind=kind,instrument=instrument,bar=bar or None,start_ms=first,
                end_ms=min(first+86400000,last+1),coverage_rows=count))
    require(len({(v['kind'],v['instrument'],v['bar']) for v in cases})==8,'N03_PACKAGE_DISTINCT_NATIVE_CASES')
    return cases


def shadow_program(installed,source,root,snapshot_pin,cases):
    return '''import json,sys
sys.path[:0]=%r
import data_loader,loaders.okx_nonbook
assert data_loader.__file__.startswith(%r) and loaders.okx_nonbook.__file__.startswith(%r)
from tools.okx_overnight.n03_probe import page_values
reader=data_loader.OkxNonbookHistory(storage_root=%r,snapshot_id=%r)
result=[]
for case in %r:
    query={key:case[key] for key in ('kind','instrument','bar')}
    assert reader.coverage(**query)['rows']==case['coverage_rows']
    query.update(start_ms=case['start_ms'],end_ms=case['end_ms'],max_rows=16,max_bytes=256*1024)
    first=reader.page(**query);keys=page_values(first,case,snapshot_sha256=reader.snapshot_id)
    resumed=False
    if first['cursor'] is not None:
        second=reader.page(**query,cursor=first['cursor'])
        following=page_values(second,case,snapshot_sha256=reader.snapshot_id)
        assert following[0]>keys[-1] and not set(keys)&set(following)
        resumed=True
    result.append(dict(kind=case['kind'],instrument=case['instrument'],bar=case['bar'],
        coverage_rows=case['coverage_rows'],page_rows=first['rows'],page_bytes=first['bytes'],cursor_resumed=resumed))
print(json.dumps(dict(status='PRIVATE_INSTALLED_WHEEL_REAL_SHADOW_QUERY_PASS_NOT_PUBLICATION',
    snapshot_sha256=reader.snapshot_id,queries=result)))
'''%([str(installed),str(source)],str(installed)+'/',str(installed)+'/',str(root),snapshot_pin,cases)


def last_json(log,*,guard,charge):
    guard();path=Path(log);require(0<path.stat().st_size<=2*MIB,'N03_PACKAGE_BOUNDED_CHILD_RESULT')
    raw=path.read_bytes();charge(len(raw));return strict_json(raw.splitlines()[-1])


def new_reader_version(previous,version):
    """Do not publish changed code under an already released artifact version."""
    known=set()
    for entry in validate_accepted_release_manifest(previous)['datasets']:
        ref=entry.get('reader_artifact_reference',{})
        for value in (entry.get('reader_version'),ref.get('version')):
            if value is not None:known.add(value)
        match=re.fullmatch(r'primus_historical_market_data-(0\.1\.0rc[0-9]+)-py3-none-any\.whl',Path(ref.get('path','')).name)
        if match:known.add(match.group(1))
    require(isinstance(version,str) and re.fullmatch(r'0\.1\.0rc[0-9]+',version) is not None
        and version not in known,'N03_PACKAGE_NEW_UNIQUE_READER_VERSION')


def prepare(reg,*,run,a1,storage,source,work,wheelhouse,guard,charge):
    """Build/test/link ONE private candidate; caller still owns ACL/CAS/users.

    Requires hash-linked COMPLETE A1 before writing even a build directory.
    All build/install/test scratch is in the N03 volume; no pip user install.
    The mutable checkout is never used as a build source or decoder input.
    """
    guard();run,a1,storage,source,work,wheelhouse=map(Path,(run,a1,storage,source,work,wheelhouse))
    require(reg['phase']=='N03' and reg['attempt'] in {'a1','a2'}
        and reg['network_requests']==reg['raw_deleted']==0 and reg['consumer_released'] is False,
        'N03_PACKAGE_EXPLICIT_PRIVATE_REGISTRATION')
    for path in (run,a1,storage,source,wheelhouse):
        require(path.is_absolute() and path.resolve()==path and path.is_dir(),'N03_PACKAGE_PHYSICAL_INPUT_ROOTS')
    require(work.is_absolute() and work.resolve()==work and not work.exists()
        and work.parent.is_dir() and work.parent.stat().st_dev==a1.stat().st_dev,
        'N03_PACKAGE_NEW_PRIVATE_SAME_VOLUME_WORK')
    pins=reg['n02'];completion=strict_json(pinned(run/'n02-completion.json',pins['completion_sha256'],
        maximum=4*MIB,guard=guard,charge=charge))
    result_raw=pinned(run/f'n02-{pins["attempt"]}-result.json',pins['result_sha256'],maximum=4*MIB,guard=guard,charge=charge)
    registration_raw=pinned(run/f'n02-{pins["attempt"]}-registration.json',pins['registration_sha256'],
        maximum=4*MIB,guard=guard,charge=charge)
    expected=f'{pins["attempt"]}/shadow/{PREFIX}/candidate.json'
    require(completion['candidate_relative']==expected and completion['candidate_sha256']==pins['candidate_sha256'],
        'N03_PACKAGE_EXACT_A1_CANDIDATE_LOCATION')
    candidate_raw=pinned(a1/expected,pins['candidate_sha256'],maximum=MIB,guard=guard,charge=charge)
    projected=projection.a1_projection(completion=completion,result_bytes=result_raw,candidate_bytes=candidate_raw,
        registration_bytes=registration_raw,qualification_path=PREFIX+'/qualification.json')
    previous_raw=pinned(storage/'_primus_metadata/release_manifest.json',reg['manifest_sha256'],
        maximum=4*MIB,guard=guard,charge=charge)
    previous=strict_json(previous_raw);new_reader_version(previous,reg['version'])
    require(type(reg['source_sha256']) is dict and 0<len(reg['source_sha256'])<=1024,
        'N03_PACKAGE_FROZEN_INPUT_COUNT')
    # Read each bounded code/asset pin before creating any build output.
    files={};expanded=0
    for name,pin in reg['source_sha256'].items():
        require(name==str(Path(name)) and not Path(name).is_absolute() and '..' not in Path(name).parts
            and (name in bundle.ASSETS or name.endswith('.py')),'N03_PACKAGE_FROZEN_SOURCE_PATH')
        files[name]=pinned(source/name,pin,maximum=MIB,guard=guard,charge=charge)
        expanded+=len(files[name]);require(expanded<=4*MIB,'N03_PACKAGE_FROZEN_INPUT_EXPANSION')
    _,reviewed=bundle.pack(files,version=reg['version'])
    require(reviewed['reader_sha256']==reg['reader_sha256'],'N03_PACKAGE_READER_INVENTORY_EQUALS_FROZEN_BUNDLE')
    work.mkdir(mode=0o750);temporary=work/'_tmp';temporary.mkdir(mode=0o750)
    build_source=work/'build-source';build_source.mkdir(mode=0o750)
    for name in (*bundle.ASSETS,*sorted(reg['reader_sha256'])):write_new(build_source/name,files[name])
    backend=artifact.extract_backend(wheelhouse,files['requirements-build.lock'],work/'backend',guard=guard,charge=charge)
    wheels=work/'wheel';wheels.mkdir(mode=0o750)
    code='import sys;sys.path.insert(0,'+repr(str(work/'backend'))+');import setuptools.build_meta as b;print(b.build_wheel('+repr(str(wheels))+'))'
    build_cost=child([sys.executable,'-I','-S','-B','-c',code],work/'build.log',cwd=build_source,tmp=temporary,
        guard=guard,charge=charge,timeout=120,read_reserve=512*MIB)
    wheel=wheels/f'primus_historical_market_data-{reg["version"]}-py3-none-any.whl'
    audited=artifact.audit_wheel(wheel,reader_pins=reg['reader_sha256'],version=reg['version'],guard=guard,charge=charge)
    installed=work/'installed'
    install_cost=child([sys.executable,'-I','-B','-m','pip','install','--no-index','--no-deps','--no-compile',
        '--target',str(installed),str(wheel)],work/'install.log',cwd=build_source,tmp=temporary,
        guard=guard,charge=charge,timeout=120,read_reserve=512*MIB)
    fixture_cost=child([sys.executable,'-I','-B','-c',installed_program(installed,source)],work/'fixtures.log',
        cwd=source,tmp=temporary,guard=guard,charge=charge)
    fixtures=last_json(work/'fixtures.log',guard=guard,charge=charge)
    require(fixtures['status']=='INSTALLED_WHEEL_FIXTURES_PASS_NOT_DATA_ACCEPTANCE'
        and fixtures['tests']>=100 and fixtures['failures']==fixtures['errors']==fixtures['skipped']==0,
        'N03_PACKAGE_FRESH_INSTALLED_WHEEL_FIXTURES_REQUIRED')
    linked=shadow.stage(a1/f'{pins["attempt"]}/shadow',work/'shadow',candidate_bytes=candidate_raw,
        candidate_sha256=pins['candidate_sha256'],guard=guard,charge=charge)
    prefix=work/'shadow'/PREFIX
    write_new(prefix/'qualification.json',projected['qualification_bytes'])
    write_new(prefix/'release.json',projected['descriptor_bytes'])
    wheel_ref=dict(path=PREFIX+'/'+wheel.name,sha256=audited['sha256'],version=reg['version'])
    write_new(prefix/wheel.name,pinned(wheel,audited['sha256'],maximum=2*MIB,guard=guard,charge=charge))
    snapshot_ref=dict(path=PREFIX+'/release.json',sha256=hashlib.sha256(projected['descriptor_bytes']).hexdigest())
    catalogue,catalogue_ref=projection.initial_catalogue(snapshot_ref,path=PREFIX+'/snapshots.jsonl')
    write_new(prefix/'snapshots.jsonl',catalogue)
    manifest=projection.additive_manifest(previous,snapshot_reference=snapshot_ref,
        catalogue_reference=catalogue_ref,wheel=wheel_ref,stamp=dt.datetime.now(dt.timezone.utc).isoformat())
    write_release_manifest(work/'shadow',manifest)
    write_new(work/'proposed-manifest.json',encoded(manifest))
    cases=probe_cases(prefix/'index.sqlite',guard=guard,charge=charge)
    query_cost=child([sys.executable,'-I','-B','-c',shadow_program(installed,source,work/'shadow',snapshot_ref['sha256'],cases)],
        work/'queries.log',cwd=source,tmp=temporary,guard=guard,charge=charge)
    queries=last_json(work/'queries.log',guard=guard,charge=charge)
    require(queries['status']=='PRIVATE_INSTALLED_WHEEL_REAL_SHADOW_QUERY_PASS_NOT_PUBLICATION'
        and queries['snapshot_sha256']==snapshot_ref['sha256'] and len(queries['queries'])==8,
        'N03_PACKAGE_REAL_PRIVATE_QUERIES_REQUIRED')
    guard()
    manifest_raw=(work/'shadow/_primus_metadata/release_manifest.json').read_bytes();charge(len(manifest_raw));guard()
    return dict(status='PRIVATE_N03_WHEEL_FIXTURES_LINKS_AND_QUERY_PASS_NOT_PUBLICATION',
        snapshot_reference=snapshot_ref,catalogue_reference=catalogue_ref,wheel=wheel_ref,
        proposed_manifest_sha256=hashlib.sha256(manifest_raw).hexdigest(),
        n02_completion_sha256=pins['completion_sha256'],n02_result_sha256=pins['result_sha256'],
        backend=backend,artifact=audited,fixtures=fixtures,links=linked,queries=queries,cases=cases,
        child_costs=dict(build=build_cost,install=install_cost,fixtures=fixture_cost,queries=query_cost),
        acl_tested=False,both_linux_users_tested=False,consumer_released=False,manifest_changed=False,
        user_environments_changed=False,network_requests=0,raw_deleted=0)
