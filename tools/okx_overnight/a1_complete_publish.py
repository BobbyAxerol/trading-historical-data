"""Explicit COMPLETE publication context; never treats failed DR3 as PASS.

Reuse the audited shard/index, ACL, projection, native probe and atomic
manifest primitives. The manifest-published wheel is the reader authority;
its modules are pinned separately, NOT asserted equal to current H07 source.
"""
import copy
import datetime as dt
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import zipfile

from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha, atomic_json, sync_dir
from storage_manifest import write_release_manifest
from tools.okx_overnight import a1_complete as p, a1_meter as meter
from tools.okx_overnight import n03_artifact as artifact, n03_shadow as shadow
from tools.okx_overnight import n03_package as package, n03_projection as projection
from tools.okx_overnight import n03_worker as old_worker, n03_acl as acl, n03_contract as contract
from tools.okx_overnight import dr1_release_package as shared
from tools.okx_overnight.dr1_release_control import users
from tools.okx_overnight.n02_worker import PREFIX

PROFILE='A1-COMPLETE'
SLICE='primus-build-hmda1complete.slice'
NAME=p.NAME+'-pub-'


def freeze_reader(storage, manifest, *, guard, charge):
    selected = next(d['reader_artifact_reference'] for d in manifest['datasets']
        if d['dataset_id']=='okx_ohlcv_1m_v1')
    shared.published_reader(manifest, selected)
    path = Path(storage)/selected['path']
    archive,pin = artifact.load_zip(path,byte_cap=2*p.MIB,expanded_cap=8*p.MIB,
        guard=guard,charge=charge)
    require(pin==selected['sha256'],'COMPLETE_EXACT_MANIFEST_PUBLISHED_READER')
    with archive:
        pins={info.filename:hashlib.sha256(archive.read(info)).hexdigest()
            for info in archive.infolist() if artifact.reader_module(info.filename)}
    audited=artifact.audit_wheel(path,reader_pins=pins,version=selected['version'],guard=guard,charge=charge)
    return dict(reference=selected,module_sha256=pins,audit=audited,
        binding='EXACT_EXISTING_MANIFEST_ARTIFACT_NOT_CURRENT_CHECKOUT_H07')


def reader_program(wheel, source):
    return '''import sys,json,unittest,importlib.metadata
sys.path[:0]=%r
import data_loader,loaders.okx_nonbook,loaders.okx_nonbook_io
from primus.historical_market_data import OkxNonbookHistory
assert OkxNonbookHistory is data_loader.OkxNonbookHistory
assert all(m.__file__.startswith(%r) for m in (data_loader,loaders.okx_nonbook,loaders.okx_nonbook_io))
v={n:importlib.metadata.version(n) for n in ('duckdb','pandas','pyarrow')}
assert v==%r,v
r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(%r))
print(json.dumps(dict(tests=r.testsRun,failures=len(r.failures),errors=len(r.errors),skipped=len(r.skipped),codec_versions=v)))
sys.exit(0 if r.wasSuccessful() and not r.skipped and r.testsRun>=20 else 1)
''' % ([str(wheel),str(source)],str(wheel)+'/',shared.CONSUMER_CODECS,p.READER_TESTS)


def prepare(reg, *, guard, charge):
    """Called ONLY by the actual isolated 1CPU/2GiB native package unit."""
    run=p.physical(p.RUN); out=run/'publication'; source=run/'source'
    terminal=json.loads((run/'full/terminal.json').read_bytes())
    value=p.accepted(terminal)
    require(sha(run/'full/terminal.json')==reg['full_terminal_sha256']
        and sha(run/'full-completion.json')==reg['full_completion_sha256'],
        'COMPLETE_SETTLED_FULL_RECEIPTS_NOT_DR3')
    full=json.loads((run/'full-completion.json').read_bytes())
    require(full['status']=='COMPLETE_FULL_ACTUALLY_SETTLED_PASS'
        and full['source_zip_sha256']==reg['source_zip_sha256'], 'COMPLETE_GENUINE_SETTLED_FULL')
    storage=p.PHYSICAL/'storage'; previous_raw=package.pinned(storage/'_primus_metadata/release_manifest.json',
        p.MANIFEST,maximum=4*p.MIB,guard=guard,charge=charge)
    previous=json.loads(previous_raw)
    reader=freeze_reader(storage,previous,guard=guard,charge=charge)
    require(reader==reg['published_reader'], 'COMPLETE_FROZEN_READER_BINDING')
    selected=reader['reference']; work=out/'work'; require(not work.exists(),'COMPLETE_NEW_PUBLICATION_WORK')
    work.mkdir(mode=0o750); (work/'_tmp').mkdir()
    wheel=work/Path(selected['path']).name
    package.write_new(wheel,package.pinned(storage/selected['path'],selected['sha256'],
        maximum=2*p.MIB,guard=guard,charge=charge))
    fixture_cost=package.child([sys.executable,'-I','-B','-c',reader_program(wheel,source)],
        work/'fixtures.log',cwd=source,tmp=work/'_tmp',guard=guard,charge=charge)
    fixtures=package.last_json(work/'fixtures.log',guard=guard,charge=charge)
    require(fixtures['tests']>=20 and fixtures['errors']==fixtures['failures']==fixtures['skipped']==0,
        'COMPLETE_ACTUAL_PUBLISHED_WHEEL_REGRESSION')
    candidate_path=run/'full/shadow'/PREFIX/'candidate.json'
    candidate=package.pinned(candidate_path,terminal['result']['candidate_sha256'],
        maximum=p.MIB,guard=guard,charge=charge)
    # Both physical paths share one RW state mount in this native unit.
    linked=shadow.stage(run/'full/shadow',work/'shadow',candidate_bytes=candidate,
        candidate_sha256=terminal['result']['candidate_sha256'],guard=guard,charge=charge)
    target=work/'shadow'/PREFIX
    proof=dict(status='A1_COMPLETE_GENUINE_FULL_QUALIFICATION',source_rows=value['source_rows'],
        rows=value['rows'],full_terminal_sha256=reg['full_terminal_sha256'],
        full_completion_sha256=reg['full_completion_sha256'],prefix_proof_sha256=terminal['result']['prefix_proof_sha256'],
        source_zip_sha256=reg['source_zip_sha256'],every_prefix_row_compared=True,
        published_reader_binding=reader,old_costs=p.PRIOR,budgets_reset=False,
        benchmark=terminal['result']['benchmark'],source_proof_verified=True,
        network_requests=0,raw_deleted=0)
    raw=encoded(proof)+b'\n'; package.write_new(target/'qualification.json',raw)
    descriptor=copy.deepcopy(value)
    descriptor.update(status='ACCEPTED_PUBLIC_NONBOOK_SNAPSHOT',source_proof_verified=True,
        consumer_released=True,qualification_reference=dict(path=PREFIX+'/qualification.json',sha256=hashlib.sha256(raw).hexdigest()))
    descriptor_raw=encoded(descriptor)+b'\n'; package.write_new(target/'release.json',descriptor_raw)
    ref=dict(path=PREFIX+'/release.json',sha256=hashlib.sha256(descriptor_raw).hexdigest())
    catalogue,catalogue_ref=projection.initial_catalogue(ref,path=PREFIX+'/snapshots.jsonl')
    package.write_new(target/'snapshots.jsonl',catalogue)
    package.write_new(target/wheel.name,package.pinned(wheel,selected['sha256'],maximum=2*p.MIB,guard=guard,charge=charge))
    wheel_ref=dict(selected,path=PREFIX+'/'+wheel.name)
    manifest=projection.additive_manifest(previous,snapshot_reference=ref,
        catalogue_reference=catalogue_ref,wheel=wheel_ref,stamp=dt.datetime.now(dt.timezone.utc).isoformat())
    write_release_manifest(work/'shadow',manifest)
    package.write_new(work/'proposed-manifest.json',encoded(manifest))
    cases=package.probe_cases(target/'index.sqlite',guard=guard,charge=charge)
    package.child([sys.executable,'-I','-B','-c',package.shadow_program(wheel,source,work/'shadow',ref['sha256'],cases)],
        work/'queries.log',cwd=source,tmp=work/'_tmp',guard=guard,charge=charge)
    queries=package.last_json(work/'queries.log',guard=guard,charge=charge)
    require(queries['status']=='PRIVATE_INSTALLED_WHEEL_REAL_SHADOW_QUERY_PASS_NOT_PUBLICATION'
        and queries['snapshot_sha256']==ref['sha256'] and len(queries['queries'])==8,
        'COMPLETE_EIGHT_REAL_SHADOW_QUERIES')
    # Hash/ACL work stays in the approved publication child read allowance;
    # the lightweight controller keeps its original 16GiB read cap unchanged.
    verified=old_worker.verify_and_acl(target,value,guard=guard,charge=charge)
    return dict(status='COMPLETE_PRIVATE_PACKAGE_PASS',candidate=value,links=linked,fixtures=fixtures,
        post_acl_verification=verified,
        fixture_cost=fixture_cost,queries=queries,cases=cases,snapshot_reference=ref,
        catalogue_reference=catalogue_ref,wheel=wheel_ref,consumer_released=False)


def native_argv(code,reg):
    run=p.physical(p.RUN); state=p.physical(p.RUN.parents[1])
    seconds=max(1,min(5400,int(p.DEADLINE-time.time()-120)))
    return ['sudo','-n','systemd-run','--unit='+NAME+'package','--wait','--pipe','--collect',
        '--uid=1000','--gid=1000','--working-directory='+str(run/'source'),
        '--property=Slice='+SLICE,'--property=CPUQuota=100%','--property=MemoryMax=2G',
        '--property=MemorySwapMax=0','--property=TasksMax=128','--property=RuntimeMaxSec='+str(seconds),
        '--property=TimeoutStopSec=10','--property=KillMode=control-group','--property=Restart=no',
        '--property=PrivateNetwork=yes','--property=NoNewPrivileges=yes','--property=CapabilityBoundingSet=',
        '--property=AmbientCapabilities=','--property=ProtectSystem=strict',
        '--property=ReadWritePaths='+str(state),'--property=ReadOnlyPaths='+str(run/'source')+' '+str(run/'registration.json'),
        '--setenv=PYTHONDONTWRITEBYTECODE=1','--setenv=OMP_NUM_THREADS=1','--setenv=OPENBLAS_NUM_THREADS=1',
        '--setenv=TMPDIR='+str(run/'publication/_tmp'),
        '/home/bobby/pool_alpha/.venv/bin/python','-I','-B','-c',code]


def inside():
    """Native package guard accounts process tree AND its entire phase cgroup."""
    run=p.physical(p.RUN); reg=json.loads((run/'publication/registration.json').read_bytes())
    expected='/primus.slice/primus-build.slice/'+SLICE+'/'+NAME+'package.service'
    require(os.getuid()==1000 and Path('/proc/self/cgroup').read_text().strip().split('::',1)[1]==expected,
        'COMPLETE_NATIVE_PACKAGE_EXACT_UNIT')
    cg=Path('/sys/fs/cgroup'+expected)
    require({k:(cg/k).read_text().strip() for k in ('cpu.max','memory.max','memory.swap.max','pids.max')} ==
        {'cpu.max':'100000 100000','memory.max':str(2*p.GIB),'memory.swap.max':'0','pids.max':'128'},
        'COMPLETE_NATIVE_PACKAGE_ACTUAL_LIMITS')
    status=dict(line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())
    require(status['NoNewPrivs'].strip()=='1' and all(status[k].strip()=='0000000000000000'
        for k in ('CapEff','CapPrm','CapBnd','CapAmb')) and os.readlink('/proc/self/ns/net')!=reg['host_netns']
        and bool(os.statvfs(p.PHYSICAL/'storage').f_flag & os.ST_RDONLY), 'COMPLETE_NATIVE_PACKAGE_SECURITY')
    logical=0; begun=time.monotonic(); last=-1.
    def guard():
        nonlocal last
        if time.monotonic()-last<2:return
        require(time.time()<p.DEADLINE-120 and time.monotonic()-begun<5400
            and sha(p.RUNTIME/'storage/_primus_metadata/release_manifest.json')==p.MANIFEST,
            'COMPLETE_PACKAGE_CLOCK_AND_MANIFEST')
        measured=meter.process_measurement()
        cpu=int(dict(line.split() for line in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
        require(max(cpu,measured['process_tree_cpu_seconds'])<p.PUBLICATION_CPU-600
            and logical+measured['process_io']['rchar']<192*p.GIB, 'COMPLETE_PACKAGE_CPU_READ')
        atomic_json(run/'publication/progress.json',dict(updated_epoch=time.time(),logical_read=logical,
            measured=measured,phase_cpu=cpu));last=time.monotonic()
    def charge(n):
        nonlocal logical
        require(type(n) is int and n>=0,'COMPLETE_PACKAGE_INTEGER_READ');logical+=n;guard()
    result=prepare(reg,guard=guard,charge=charge);guard()
    atomic_json(run/'publication/prepared.json',dict(result,logical_read=logical))
