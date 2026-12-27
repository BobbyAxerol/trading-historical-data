"""Owner-approved packet R, exact existing60 native ETH derivative files only.

--check is read-only. --run-approved is one-shot and cannot run before the
original worker settles60/60 with actual native acceptance. No automatic
release watcher, latest-pin refresh, fetch/build/prune or consumer-env install.
"""
from __future__ import annotations

import argparse
from contextlib import ExitStack
import datetime as dt
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import zipfile

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
CANDIDATE=RUNTIME/'state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1'
ROOT=RUNTIME/'state/okx_historical/phase_h10_derivative_release'
READER=RUNTIME/'state/okx_historical/phase_h05_h10/20261109T083627Z/primus_historical_market_data-0.1.0rc8-py3-none-any.whl'
READER_SHA='39ea676234113d33d70ef0f421512451a372328aa94c3738934cff810ae00ab6'
# Exact owner-approved11Nov metadata-only amendment, never follow latest.
PRIOR_SHA='a8c8ab8efda86c767728eafb8429aa40f8bffba9a46a88c25893f41013588c49'
POLICY_SHA='40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9'
IMAGE='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45'
WHEELHOUSE=RUNTIME/'releases/okx-core30/20261109T055910Z/wheelhouse'
LIMITS=dict(cpu=1,memory_bytes=2*1024**3,tmpfs_bytes=1536*1024**2,pids=128,
    cpu_seconds=1500,wall_seconds=1800,metadata_output_bytes=512*1024**2,
    metadata_source_read_bytes=1024**3,public_metadata_bytes=384*1024**2,
    source_bytes=16*1024**2,full_hash_bytes=32*1024**3,reader_checksum_bytes=64*1024**3,
    actual_user_checksum_upper_bytes=16*1024**3,min_mem_available_bytes=6*1024**3)


def accepted_converter_source(spec):
    """Old frozen source OR the exact owner-approved, tested optimization.

    No mutable latest pin: the R queue pins this predicate and the protected
    optimizer config/grant/source/probe receipts before it may run.
    """
    from collectors.okx.numeric_archive import sha
    from collectors.okx.derivative_release import _require
    original='8cf3823218098e540fe85da78c9f348c62a7fb60e55268e3eec7cd15a2d7bd83'
    if spec.get('source_sha256')==original:return
    control=Path('/etc/primus-hmd-volume/optimizer-20261111.json')
    _require(control.is_file() and not control.is_symlink(),'exact optimizer control missing')
    st=control.stat()
    _require(st.st_uid==0 and not st.st_mode&0o022,'optimizer authority must be root-owned/read-only')
    config=json.loads(control.read_text())
    folder=CANDIDATE/'derivative-optimization-20261111-v2'
    _require(sha(folder/'grant.json')==config['grant_sha256'],'optimizer grant pin changed')
    grant=json.loads((folder/'grant.json').read_text())
    _require(grant.get('status')=='OWNER_APPROVED_SAME60_OPTIMIZATION_20261111'
        and grant.get('prior_source_sha256')==original and grant.get('no_scope_budget_change') is True
        and grant.get('measured_speedup',0)>=1.10
        and spec.get('source_sha256')==grant.get('source_sha256')==sha(folder/'source.zip'),
        'unreviewed conversion source or missing measured improvement')
    for name,digest in grant['pins'].items():
        _require(sha(folder/name)==digest,'optimizer proof changed: '+name)
    proof=json.loads((folder/'check/probe.json').read_text())
    _require(proof.get('status')=='MATCHING_SOURCE_OPTIMIZATION_PROBE_PASS'
        and proof.get('source_sha256')==grant['source_sha256']
        and proof.get('tests',{}).get('passed') and proof['tests'].get('skipped')==0,
        'matching-source optimization acceptance missing')


def completed_worker():
    from collectors.okx.numeric_archive import sha
    from collectors.okx.derivative_release import _require
    ledger=json.loads((CANDIDATE/'ledger.json').read_text());attempt=ledger['attempts']
    receipt=json.loads((CANDIDATE/'attempt-result.json').read_text())
    launch=CANDIDATE/f'volume-launch-attempt-{attempt}.json'
    spec=json.loads(launch.read_text())
    name=f'primus-hmd-okx-derivatives30-volume-20261110-a{attempt}'
    _require(receipt.get('attempt')==attempt and receipt.get('success') is True
             and spec.get('container')==name,
             'original worker clean receipt/source missing')
    accepted_converter_source(spec)
    info=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',name],text=True,timeout=10))[0]
    state=info['State']
    _require(info['Image']==IMAGE and not state['Running'] and state['ExitCode']==0
             and not state['OOMKilled'],'original converter not cleanly stopped')
    return {'attempt-result.json':sha(CANDIDATE/'attempt-result.json'),launch.name:sha(launch)}


def sources():
    files=['requirements-reader.lock','pyproject.toml','README.md','collectors/__init__.py',
           'collectors/common/__init__.py','collectors/common/storage_manifest.py','tests/__init__.py',
           'tests/test_storage_manifest.py','tests/test_data_loader_parquet.py','tests/test_package_namespace.py',
           'tools/plan_okx_derivatives30_release.py','tools/release_okx_derivatives30.py',
           'tools/wait_okx_derivatives30_release_20261111.py',
           'tools/okx_derivative_release_worker.py']
    for directory,pattern in [('collectors/okx','*.py'),('tests','test_okx*.py'),('tests','okx*.json'),('configs','okx*.json')]:
        files += [str(p.relative_to(REPO)) for p in sorted((REPO/directory).glob(pattern))]
    hashes={};memory=io.BytesIO();total=0
    with zipfile.ZipFile(memory,'w',zipfile.ZIP_DEFLATED) as z:
        for name in sorted(set(files)):
            p=REPO/name
            if p.is_symlink():raise RuntimeError('symlink source refused')
            body=p.read_bytes();total+=len(body)
            if total>LIMITS['source_bytes']:raise RuntimeError('reviewed source cap')
            hashes[name]=hashlib.sha256(body).hexdigest();z.writestr(name,body)
    return memory.getvalue(),hashes


def host_headroom():
    from collectors.okx.derivative_release import _require
    mem=dict(line.split(':',1) for line in Path('/proc/meminfo').read_text().splitlines())
    available=int(mem['MemAvailable'].strip().split()[0])*1024
    _require(available>=LIMITS['min_mem_available_bytes'],'host available RAM below6GiB; retain and stop')
    return available


def reader_probe(user,destination,plan,*,endpoint,instruments):
    """Actual Linux identity; use its deps + pinned wheel, NEVER pip-install it."""
    wheel=str(destination/plan['artifact']['filename'])
    smokes=[]
    bundle=plan['documents'][plan['entry']['release_index_reference']['path']]
    from collectors.okx.derivative_release import public_document
    for name in instruments:
        ref=bundle['instruments'][name]['segments'][0]
        day=public_document(plan,ref['path'],candidate_root=CANDIDATE)
        at=day['members'][name]['first_ms']
        smokes.append(dict(instrument=name,start_ms=at,part=str(RUNTIME/'storage'/day['part']['path'])))
    # Every reader integrity pass is conservatively bounded by one whole file
    # per request. Small Arrow requests are capped at16rows/64KiB each.
    if 2*sum(Path(s['part']).stat().st_size for s in smokes)>LIMITS['actual_user_checksum_upper_bytes']:
        raise RuntimeError('actual-user hash-read envelope exceeded')
    params=dict(storage=str(RUNTIME/'storage'),wheel=wheel,wheel_sha=plan['artifact']['sha256'],
        probes=smokes,readonly=user=='thanhvuong',private=str(RUNTIME/'state/okx_historical'))
    code=USER_ENDPOINT if endpoint else USER_FILES
    python=f'/home/{user}/pool_alpha/.venv/bin/python' if endpoint else '/usr/bin/python3'
    result=subprocess.run(['sudo','-n','-u',user,'--',python,'-I','-B','-c',code,json.dumps(params)],
                          text=True,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=180)
    if result.returncode:raise RuntimeError('actual '+user+' '+('endpoint' if endpoint else 'ACL')+' check failed: '+result.stderr[-1000:])
    return json.loads(result.stdout)


USER_FILES=r'''
import hashlib,json,os,pathlib,sys
p=json.loads(sys.argv[1]);wheel=pathlib.Path(p['wheel'])
assert hashlib.sha256(wheel.read_bytes()).hexdigest()==p['wheel_sha']
for item in p['probes']:
    with open(item['part'],'rb') as f:assert f.read(4)==b'PAR1'
if p['readonly']:
    assert not os.access(p['storage'],os.W_OK)
    assert not os.access(p['private'],os.R_OK|os.X_OK)
    assert all(not os.access(v['part'],os.W_OK) for v in p['probes'])
print(json.dumps(dict(status='ACTUAL_IDENTITY_FILES_ACL_PASS',uid=os.getuid(),reader_only=p['readonly'])))
'''

USER_ENDPOINT=r'''
import datetime as dt,hashlib,json,os,pathlib,resource,sys
resource.setrlimit(resource.RLIMIT_CPU,(120,120))
os.sched_setaffinity(0,{min(os.sched_getaffinity(0))})
os.environ['OPENBLAS_NUM_THREADS']='1';os.environ['OMP_NUM_THREADS']='1';os.environ['MKL_NUM_THREADS']='1'
p=json.loads(sys.argv[1]);assert hashlib.sha256(pathlib.Path(p['wheel']).read_bytes()).hexdigest()==p['wheel_sha']
sys.path.insert(0,p['wheel'])
import data_loader
assert data_loader.__file__.startswith(p['wheel']+'/')
from data_loader import HistoricalOrderBook,HistoricalDataCoverage
reports=[]
for item in p['probes']:
    iso=lambda n:dt.datetime.fromtimestamp(n/1000,dt.timezone.utc).isoformat()
    req=dict(venue='OKX',instruments=[item['instrument']],start_date=iso(item['start_ms']),
             end_date=iso(item['start_ms']+1),end_exclusive=True,depth=100,check_val=True)
    HistoricalDataCoverage(storage_root=p['storage']).check(req).require('book_replay').require('native_quantity')
    with HistoricalOrderBook(storage_root=p['storage']).open_replay(**req,target_bytes=65536) as r:
        b=next(r.iter_batches(max_rows=16),None);assert b is not None and b.num_rows>0 and b.nbytes<=65536
        reports.append(dict(instrument=item['instrument'],rows=b.num_rows))
print(json.dumps(dict(status='ACTUAL_IDENTITY_NATIVE_ENDPOINT_PASS',uid=os.getuid(),reports=reports,
    reader_import=data_loader.__file__,consumer_environment_modified=False)))
'''


def main(argv=None):
    # Explicit mutually exclusive flags avoid treating any other option as approval.
    parser=argparse.ArgumentParser(description=__doc__)
    group=parser.add_mutually_exclusive_group();group.add_argument('--check',action='store_true');group.add_argument('--run-approved',action='store_true')
    args=parser.parse_args(argv)
    sys.path.insert(0,str(REPO))
    from collectors.okx.derivative_release import readiness,_require
    from collectors.okx.derivative_publish import reader_artifact,prepare_plan,plan_digest,stage_release,publish
    from collectors.okx.numeric_archive import sha,atomic_json
    from collectors.okx.core30 import monitor_health
    from storage_manifest import read_release_manifest
    state=readiness(CANDIDATE)
    # Generic read-only readiness cannot know owner authority. Do not report
    # its default false as a revocation of this separately approved R packet.
    state.pop('shared_release_approved',None)
    if state['status']=='NOT_READY_BATCH_INCOMPLETE':
        print(json.dumps(dict(state,R_owner_approved=True,publication_performed=False,runtime_writes=0,reason='WAIT_SAME60_NO_PUBLICATION'),sort_keys=True))
        return 2 if args.run_approved else 0
    authority=RUNTIME/'storage/_primus_metadata/release_manifest.json'
    _require(sha(authority)==PRIOR_SHA,'R prior manifest pin changed; no latest repin')
    artifact=reader_artifact(READER,READER_SHA,source_root=REPO)
    if not args.run_approved:
        print(json.dumps(dict(state,reader_sha256=READER_SHA,prior_manifest_sha256=PRIOR_SHA,
              next='--run-approved with exact R approval; no writes by --check'),sort_keys=True));return 0
    _require(os.getuid()==1000 and Path.cwd().resolve()==REPO
             and os.environ.get('PRIMUS_HMD_OKX_DERIVATIVE_RELEASE_APPROVED')=='approved', 'exact Bobby checkout/R approval required')
    _require(subprocess.check_output(['git','branch','--show-current'],text=True).strip()=='feat/option-ingestion','wrong branch')
    _require(sha('/etc/primus-hmd-volume/policy.json')==POLICY_SHA,'volume policy pin changed')
    host_headroom();os.umask(0o027)
    prior=read_release_manifest(RUNTIME/'storage')
    stamp=dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    # Planning itself is a guarded, CPU-accounted part of R, not an unbounded
    # prelude before the wall clock starts. The host service bounds its RAM.
    started=time.monotonic();host_cpu_started=time.process_time()
    def planning_guard():
        _require(time.monotonic()-started<LIMITS['wall_seconds'],'R planning wall budget')
        _require(time.process_time()-host_cpu_started<LIMITS['cpu_seconds']-10,'R planning CPU budget')
        _require(sha(authority)==PRIOR_SHA,'R planning authority drift')
        _require(monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],'R planning monitor')
        host_headroom()
    plan=prepare_plan(CANDIDATE,prior,release_id=stamp,planned_at=dt.datetime.now(dt.timezone.utc).isoformat(),
                      artifact=artifact,stream_documents=True,guard=planning_guard)
    plan['source_pins'].update(completed_worker())
    _require(plan['part_bytes']<=LIMITS['full_hash_bytes'],'candidate payload exceeds R hash cap')
    source,hashes=sources()
    last_volume=0;last_size=0;published=False;job=None
    def guard():
        nonlocal last_volume,last_size
        _require(time.monotonic()-started<LIMITS['wall_seconds'],'R finite wall budget')
        expected=plan['proposed_manifest_sha256'] if published else PRIOR_SHA
        _require(sha(authority)==expected,'canonical manifest changed; no overwrite/repin')
        _require(monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],'fresh passing monitor required')
        host_headroom()
        if time.monotonic()-last_volume>10:
            subprocess.run(['sudo','-n','python3','-I','-B','/etc/primus-hmd-volume/guard.py','--require-active'],
                           check=True,stdout=subprocess.DEVNULL,timeout=15);last_volume=time.monotonic()
        if job is not None and time.monotonic()-last_size>5:
            parts={str(job/'shadow'/p['target_relative']):p for p in plan['part_links']}
            output_bytes=0
            for p in job.rglob('*'):
                _require(not p.is_symlink(),'unexpected R output symlink')
                if p.is_file():
                    item=parts.get(str(p))
                    if item and p.samefile(CANDIDATE/item['source_relative']):continue
                    output_bytes+=p.stat().st_size
            _require(output_bytes<=LIMITS['metadata_output_bytes'],'R metadata/output cap exceeded')
            last_size=time.monotonic()
    guard()
    with ExitStack() as stack:
        original=json.loads((CANDIDATE/'packet.json').read_text())
        for name in original['locks']:
            f=stack.enter_context(Path(name).open('r+'));fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        guard();ROOT.mkdir(exist_ok=True)
        claim=ROOT/'activation.json'
        with claim.open('x') as f:
            json.dump(dict(owner_approved=True,run=stamp,plan_sha256=plan_digest(plan)),f,sort_keys=True)
            f.flush();os.fsync(f.fileno())
        job=ROOT/stamp;job.mkdir()
        packet=dict(status='OWNER_APPROVED_R_NATIVE_ETH_DERIVATIVES',prior_manifest_sha256=PRIOR_SHA,
            plan_sha256=plan_digest(plan),reader=artifact,image=IMAGE,limits=LIMITS,source_files=hashes,
            source_zip_sha256=hashlib.sha256(source).hexdigest(),candidate_source_pins=plan['source_pins'],
            dirty_source=True,source_commit=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
            consumer_environments_changed=False,new_provider_requests=0,raw_deleted=0)
        atomic_json(job/'packet.json',packet);atomic_json(job/'plan.json',plan)
        (job/'source.zip').write_bytes(source)
        worker=(REPO/'tools/okx_derivative_release_worker.py').read_bytes()
        (job/'worker.py').write_bytes(worker)
        stage_release(CANDIDATE,job/'shadow',plan,READER,guard=guard)
        name='primus-hmd-okx-derivative-R-'+stamp.lower()
        command=['sudo','-n','docker','run','-d','--name',name,'--pull','never','--restart','no',
            '--network','none','--read-only','--user','1000:1000','--cap-drop','ALL','--security-opt','no-new-privileges',
            '--cpus','1','--memory','2g','--memory-swap','2g','--pids-limit','128',
            '--tmpfs','/tmp:rw,exec,nosuid,size=1536m','-e','PYTHONDONTWRITEBYTECODE=1',
            '-e','OPENBLAS_NUM_THREADS=1','-e','OMP_NUM_THREADS=1','-e','MKL_NUM_THREADS=1',
            '-e','HISTORICAL_MARKET_DATA_ROOT=/storage',
            '--mount',f'type=bind,src={job},dst=/output',
            '--mount',f'type=bind,src={RUNTIME}/storage,dst=/storage,readonly',
            '--mount',f'type=bind,src={RUNTIME}/state/monitoring,dst=/monitor,readonly',
            '--mount',f'type=bind,src={READER.parent},dst=/reader-artifact,readonly',
            '--mount',f'type=bind,src={WHEELHOUSE},dst=/wheelhouse,readonly',
            '--entrypoint','/usr/bin/timeout',IMAGE,'--signal=TERM','--kill-after=5s',
            str(LIMITS['wall_seconds']),'python','-I','-B','/output/worker.py']
        atomic_json(job/'command.json',dict(argv=command));subprocess.run(command,check=True,timeout=30)
        cpu_used=0
        try:
            while True:
                guard()
                info=json.loads(subprocess.check_output(['sudo','-n','docker','inspect',name],text=True,timeout=10))[0]
                if not info['State']['Running']:break
                pid=info['State']['Pid'];rel=next(l.split(':',2)[2] for l in Path(f'/proc/{pid}/cgroup').read_text().splitlines() if l.startswith('0::'))
                cpu_used=int(dict(l.split() for l in (Path('/sys/fs/cgroup')/rel.lstrip('/')/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
                _require(cpu_used+time.process_time()-host_cpu_started<LIMITS['cpu_seconds']-10,'R aggregate cgroup CPU budget stop margin')
                time.sleep(2)
            _require(info['State']['ExitCode']==0 and not info['State']['OOMKilled'],'R worker failed; retain, no auto-retry')
        except BaseException:
            subprocess.run(['sudo','-n','docker','stop','--timeout','5',name],stdout=subprocess.DEVNULL,check=False)
            raise
        finally:
            logs=subprocess.run(['sudo','-n','docker','logs','--tail','600',name],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=15).stdout
            (job/'worker.log').write_bytes(logs)
        acceptance=json.loads((job/'acceptance.json').read_text());guard()
        accounting=json.loads((job/'worker-accounting.json').read_text())
        _require(accounting['cpu_seconds']+time.process_time()-host_cpu_started<=LIMITS['cpu_seconds'],
                 'R measured CPU grant exceeded; no publication')
        for path,digest in hashes.items():_require(sha(REPO/path)==digest,'reviewed R source changed')
        def acl(staged,parent):
            paths=[staged,*sorted(staged.rglob('*'))]
            for at in range(0,len(paths),100):subprocess.run(['setfacl','-m','g:996:r-X',*[str(p) for p in paths[at:at+100]]],check=True)
            # Only new derivative-prefix ancestors; never recursive whole-storage ACL.
            for p in [parent,*parent.parents]:
                if p==RUNTIME/'storage/crypto/okx':break
                subprocess.run(['setfacl','-m','g:996:r-X',str(p)],check=True)
        def file_checks(destination):
            for user in ['bobby','thanhvuong']:
                subprocess.run(['sudo','-n','-u',user,'--',f'/home/{user}/pool_alpha/.venv/bin/python',
                    '-I','-B','-c','import pandas,pyarrow,duckdb'],check=True,timeout=30)
            atomic_json(job/'actual-user-acl.json',{u:reader_probe(u,destination,plan,endpoint=False,
                instruments=[s['instrument'] for s in acceptance['public_reader_smokes']]) for u in ['bobby','thanhvuong']})
        lock=RUNTIME/'state/locks/manifest__storage_release.lock'
        with lock.open('a') as f:
            fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
            receipt=publish(job/'shadow',CANDIDATE,RUNTIME/'storage',plan,acceptance,
                expected_manifest_sha256=PRIOR_SHA,guard=guard,grant_readers=acl,prerelease_reader_check=file_checks)
        published=True;atomic_json(job/'publication.json',receipt)
        destination=RUNTIME/'storage'/plan['entry']['canonical_components'][0]
        real={u:reader_probe(u,destination,plan,endpoint=True,
            instruments=[s['instrument'] for s in acceptance['public_reader_smokes']]) for u in ['bobby','thanhvuong']}
        guard();atomic_json(job/'actual-user-endpoints.json',real)
        receipt.update(status='PUBLISHED_NATIVE_ETH_DERIVATIVES',actual_users=['bobby','thanhvuong'],
                       wall_seconds=time.monotonic()-started,worker_cpu_seconds=accounting['cpu_seconds'],
                       completed_at=dt.datetime.now(dt.timezone.utc).isoformat())
        atomic_json(job/'publication.json',receipt)
        print(json.dumps(receipt,sort_keys=True));return 0


if __name__=='__main__':
    def interrupted(*_):raise RuntimeError('R host interrupted; retain evidence, no automatic retry')
    signal.signal(signal.SIGTERM,interrupted)
    try:raise SystemExit(main())
    except (OSError,ValueError,RuntimeError,subprocess.SubprocessError) as exc:
        print(json.dumps(dict(status='BLOCKED_NO_AUTOMATIC_RETRY_OR_MANIFEST_ROLLBACK',error=str(exc))),file=sys.stderr)
        raise SystemExit(2)
