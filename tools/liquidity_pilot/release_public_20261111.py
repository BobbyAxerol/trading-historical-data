"""ONE owner-approved packet L execution; no network, retries or user installs.

The dedicated systemd unit enforces 1 CPU/1 GiB/1200s inside primus-build.slice.
The runner accounts its entire unit CPU, limits ALL new metadata to256MiB,
freezes source, installs only into its private job, and publishes exactly2 IDs.
"""
from contextlib import ExitStack
import copy
import datetime as dt
import fcntl
import hashlib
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
PHYSICAL=Path('/mnt/primus_market_data_01/primus/historical-market-data')
PILOT=RUNTIME/'state/okx_historical/phase_eth_liquidity/20261111-v1'
OLD_JOB=RUNTIME/'state/okx_historical/phase_liquidity_release/20261111-L-v1'
RECOVERY=os.getenv('PRIMUS_HMD_L_BACKEND_RECOVERY_20261111_APPROVED')=='approved'
JOB=OLD_JOB.parent/'20261111-L-v2' if RECOVERY else OLD_JOB
PRIOR='2f899dd6b8ada84c66c57e13ca8737218dcfa95da7f69c21e9a29bad03f9cd8f'
POLICY='40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9'
PACKET='89c9ac3c9cca0e3b244152f5497cd4d663ada8aafed61357e526c509f5bea356'
PYTHON='/home/bobby/pool_alpha/.venv/bin/python'
WHEELHOUSE=RUNTIME/'releases/okx-core30/20261109T055910Z/wheelhouse'
if __name__=='__main__':sys.path.insert(0,str(REPO))
from collectors.okx.liquidity_pilot.liquidity import atomic,encoded,sync_dir
from collectors.okx.liquidity_pilot.public_snapshot import build_snapshot
from collectors.okx.core30 import monitor_health
from collectors.okx.derivative_publish import publication_rename_paths
from loaders.okx_liquidity import RFQ_ID,NITRO_ID,CONTRACT,_require
from storage_manifest import read_release_manifest,write_release_manifest,validate_accepted_release_manifest


def sha(path):
    digest=hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda:stream.read(1024**2),b''):digest.update(block)
    return digest.hexdigest()


def additive_manifest(prior,*,reference,wheel,stamp):
    result=copy.deepcopy(validate_accepted_release_manifest(prior))
    _require(not {RFQ_ID,NITRO_ID}.intersection(d['dataset_id'] for d in prior['datasets']),
             'liquidity dataset already declared; not an incremental updater')
    if CONTRACT not in result['storage']['supported_loader_contract_versions']:
        result['storage']['supported_loader_contract_versions']=[*result['storage']['supported_loader_contract_versions'],CONTRACT]
    for ident in (RFQ_ID,NITRO_ID):
        result['datasets'].append(dict(dataset_id=ident,canonical_schema_version='hmd.okx.liquidity.v1',
            partition_layout_version='immutable-series-index-v1',supported_loader_contract_versions=[CONTRACT],
            source_report_reference=reference['path'],release_index_reference=reference,
            reader_artifact_reference=wheel))
    result['updated_at']=stamp
    return validate_accepted_release_manifest(result)


def execution_deadline(now,*,recovery=False):
    # Subsequent owner grant allows ONE backend correction with the old deadline.
    return dt.datetime(2026,11,11,14,56,7,tzinfo=dt.timezone.utc).timestamp() if recovery else now+1200


SMOKE=r'''
import sys,json,os,hashlib,time,resource
p=json.loads(sys.argv[1]);sys.path.insert(0,p['artifact'])
if p.get('artifact_sha256'):
    assert hashlib.sha256(open(p['artifact'],'rb').read()).hexdigest()==p['artifact_sha256']
import data_loader
from data_loader import HistoricalRfqExecutions,HistoricalNitroHistory
from primus.historical_market_data import HistoricalRfqExecutions as namespaced
assert HistoricalRfqExecutions is namespaced
assert data_loader.__file__.startswith(p['artifact'])
root=p['storage'];results=[];started=time.monotonic()
for case in p['cases']:
    cls=HistoricalRfqExecutions if case['dataset'].startswith('rfq_') else HistoricalNitroHistory
    reader=cls(storage_root=root)
    query=dict(dataset=case['dataset'],instrument=case['instrument'],bar=case['bar'])
    coverage=reader.coverage(**query);assert coverage['rows']==case['rows']
    page=reader.page(**query,start_ms=case['first_ms'],end_ms=case['last_ms']+1,max_rows=16,max_bytes=262144)
    assert 0<page['rows']<=16 and page['table'].get_total_buffer_size()<=262144
    if page['cursor']:
        following=reader.page(**query,start_ms=case['first_ms'],end_ms=case['last_ms']+1,
                              max_rows=16,max_bytes=262144,cursor=page['cursor'])
        assert not set(page['table']['row_id'].to_pylist()).intersection(following['table']['row_id'].to_pylist())
    results.append(dict(dataset=case['dataset'],bar=case['bar'],rows=page['rows'],cursor=bool(page['cursor'])))
if p.get('readonly'):
    for path in p['deny_write']:assert not os.access(path,os.W_OK),path
    assert not os.access(p['private'],os.R_OK|os.X_OK)
print(json.dumps(dict(status='PASS',module=data_loader.__file__,queries=results,
    wall_seconds=time.monotonic()-started,max_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)))
'''


def main():
    _require(os.getuid()==1000 and Path.cwd().resolve()==REPO and not sys.argv[1:] and
        os.getenv('PRIMUS_HMD_L_RELEASE_20261111_APPROVED')=='approved','exact packet L authority required')
    cgroup=Path('/sys/fs/cgroup')/Path('/proc/self/cgroup').read_text().strip().split('::',1)[1].lstrip('/')
    _require(cgroup.parent.name=='primus-build.slice' and 'liquidity-l' in cgroup.name,
             'dedicated approved aggregate-build unit required')
    _require((cgroup/'memory.max').read_text().strip()=='1073741824' and
             (cgroup/'cpu.max').read_text().split()==['100000','100000'], 'exact1CPU/1GiB cgroup required')
    started=time.monotonic();deadline=execution_deadline(time.time(),recovery=RECOVERY)
    _require(time.time()<deadline-10,'approved original execution window expired')
    signal.alarm(max(1,int(deadline-time.time())-5))
    if RECOVERY:
        _require(sha(OLD_JOB/'failure.json')=='792ab0c18bf9c08640acd3b705c91ace9209e03a1aa81335e8f8753c1767263a',
                 'exact failed backend receipt drift')
        old=json.loads((OLD_JOB/'failure.json').read_bytes())
        _require(old['published'] is False and old['authority_sha256']==PRIOR and old['cpu_seconds']<1,
                 'recovery cannot reuse a published/changed/overspent failure')
    JOB.mkdir(parents=True,exist_ok=False)
    authority=RUNTIME/'storage/_primus_metadata/release_manifest.json'
    published=False;proposed_sha=None;last_check=0
    destination=None
    def cpu():return (1 if RECOVERY else 0)+int(dict(line.split() for line in (cgroup/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    def output_bytes():
        total=0
        for p in JOB.rglob('*'):
            if p.is_file() and p.suffix!='.parquet':total+=p.stat().st_size
        if RECOVERY:
            total+=sum(p.stat().st_size for p in OLD_JOB.rglob('*') if p.is_file() and p.suffix!='.parquet')
        if destination and destination.exists():
            total+=sum(p.stat().st_size for p in destination.rglob('*') if p.is_file() and p.suffix!='.parquet')
        return total
    def guard(force=False):
        nonlocal last_check
        _require(time.time()<deadline and cpu()<890,'finite1200wall/900CPU budget stop margin')
        if not force and time.monotonic()-last_check<5:return
        last_check=time.monotonic()
        _require(sha(authority)==(proposed_sha if published else PRIOR),'canonical manifest drift; no automatic repin')
        _require(sha('/etc/primus-hmd-volume/policy.json')==POLICY,'volume policy pin drift')
        _require(monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
                 'fresh passing Discord monitor required')
        for root,floor in ((RUNTIME/'storage',305),(RUNTIME/'releases',105)):
            s=os.statvfs(root)
            _require(s.f_bavail*s.f_frsize>=floor*1024**3 and s.f_favail>=100000,'disk/inode reserve')
        _require(output_bytes()<256*1024**2,'aggregate new metadata256MiB cap')
    def run(command,name,*,cwd=None,env=None,timeout=300):
        guard();log=JOB/(name+'.log')
        with log.open('wb') as output:
            child=subprocess.Popen(command,cwd=cwd or REPO,env=env,stdout=output,stderr=subprocess.STDOUT)
            at=time.monotonic()
            try:
                while child.poll() is None:
                    guard();_require(time.monotonic()-at<timeout,'bounded child timeout: '+name);time.sleep(.2)
                _require(child.returncode==0,'child failed; retained '+str(log))
            finally:
                if child.poll() is None:
                    child.terminate()
                    try:child.wait(timeout=3)
                    except subprocess.TimeoutExpired:child.kill();child.wait(timeout=2)
        guard();return log.read_text()
    def record(name,value):atomic(JOB/name,encoded(value))
    try:
        guard(force=True)
        _require(not any(x.is_symlink() for x in (RUNTIME/'storage',PILOT)),'unexpected root symlink')
        run(['sudo','-n','python3','-I','-B','/etc/primus-hmd-volume/guard.py','--require-active'],'mount-guard',timeout=20)
        mem=dict(line.split(':',1) for line in Path('/proc/meminfo').read_text().splitlines())
        _require(int(mem['MemAvailable'].split()[0])*1024>=6*1024**3,'host RAM headroom6GiB')
        prior=read_release_manifest(RUNTIME/'storage');record('prior-manifest.json',prior)
        _require(len(prior['datasets'])==13,'exact prior13datasets required')
        source=JOB/'source';source.mkdir()
        names=['data_loader.py','storage_manifest.py','pyproject.toml','README.md','requirements-build.lock',
            'requirements-reader.lock','collectors/__init__.py','collectors/common/__init__.py',
            'collectors/common/storage_manifest.py','tests/__init__.py']
        for folder in ('loaders','primus','collectors/okx','tests/liquidity_pilot','tools/liquidity_pilot'):
            names += [str(p.relative_to(REPO)) for p in (REPO/folder).rglob('*.py')]
        test_names=['tests.test_data_loader_parquet',
            'tests.test_storage_manifest','tests.test_package_namespace','tests.liquidity_pilot.test_reader_candidate',
            'tests.liquidity_pilot.test_public_snapshot','tests.liquidity_pilot.test_public_release']
        for name in test_names:
            names.append(name.replace('.','/')+'.py')
        names += [str(p.relative_to(REPO)) for p in (REPO/'tests').glob('okx*.json')]
        names += ['tools/__init__.py'] if (REPO/'tools/__init__.py').exists() else []
        pins={}
        for relative in sorted(set(names)):
            origin=REPO/relative;_require(not origin.is_symlink(),'source symlink refused')
            body=origin.read_bytes();target=source/relative;target.parent.mkdir(parents=True,exist_ok=True)
            target.write_bytes(body);pins[relative]=hashlib.sha256(body).hexdigest()
        _require(sum(p.stat().st_size for p in source.rglob('*') if p.is_file())<12*1024**2,'source cap12MiB')
        record('source-pins.json',dict(files=pins,head=subprocess.check_output(['git','rev-parse','HEAD'],text=True).strip(),
            dirty_source=True,approved_prior_sha256=PRIOR,limits=dict(wall_seconds=1200,cpu_seconds=900,metadata_bytes=256*1024**2)))
        # Build with the existing hash-locked backend wheels, never an index/network.
        backend=JOB/'build-backend';backend.mkdir();lock=(source/'requirements-build.lock').read_text()
        for name in ('setuptools-80.10.2-py3-none-any.whl','wheel-0.46.3-py3-none-any.whl','packaging-26.3-py3-none-any.whl'):
            p=WHEELHOUSE/name;_require(sha(p) in lock,'offline backend SHA not in build lock')
            with zipfile.ZipFile(p) as archive:
                _require(sum(i.file_size for i in archive.infolist())<8*1024**2,'offline backend decoded cap')
                _require(all(not Path(i.filename).is_absolute() and '..' not in Path(i.filename).parts
                             for i in archive.infolist()),'offline backend path traversal')
                archive.extractall(backend)
        wheel_dir=JOB/'wheel';wheel_dir.mkdir()
        code='import sys;sys.path.insert(0,'+repr(str(backend))+');import setuptools.build_meta as b;print(b.build_wheel('+repr(str(wheel_dir))+'))'
        run([PYTHON,'-I','-S','-B','-c',code],'wheel-build',cwd=source,timeout=90)
        wheel=wheel_dir/'primus_historical_market_data-0.1.0rc9-py3-none-any.whl'
        _require(wheel.is_file() and wheel.stat().st_size<1024**2,'exact code-only rc9 wheel')
        installed=JOB/'installed'
        run([PYTHON,'-I','-B','-m','pip','install','--no-index','--no-deps','--no-compile','--target',str(installed),str(wheel)],
            'private-install',timeout=60)
        # Installed package takes precedence; frozen tests/source supply only fixtures/collectors.
        test_code='''import sys,unittest,json
sys.path[:0]=%r
import data_loader,loaders.okx_liquidity
assert data_loader.__file__.startswith(%r)
assert loaders.okx_liquidity.__file__.startswith(%r)
r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(%r))
print(json.dumps(dict(tests=r.testsRun,failures=len(r.failures),errors=len(r.errors),skipped=len(r.skipped))))
sys.exit(0 if r.wasSuccessful() and not r.skipped else 1)
'''%([str(installed),str(source)],str(installed),str(installed),test_names)
        run([PYTHON,'-I','-B','-c',test_code],'installed-tests',cwd=source,timeout=180)
        stamp=dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
        prefix='crypto/okx/liquidity/version=v1/snapshot='+stamp
        shadow=JOB/'shadow'
        # Use matching frozen snapshot/auditor modules, not a subsequently edited checkout.
        _require(all(sha(REPO/n)==v for n,v in pins.items()),'source drift after tests')
        report=build_snapshot(PILOT,shadow,prefix=prefix,snapshot_id=stamp,guard=guard)
        _require(report['source_packet_identity']==PACKET,'unexpected source pilot authority')
        record('snapshot-audit.json',report)
        staged=shadow/prefix;wheel_public=staged/wheel.name
        atomic(wheel_public,wheel.read_bytes())
        wheel_ref=dict(path=prefix+'/'+wheel.name,sha256=sha(wheel),version='0.1.0rc9')
        ref=dict(path=prefix+'/release.json',sha256=sha(staged/'release.json'))
        proposed=additive_manifest(prior,reference=ref,wheel=wheel_ref,stamp=dt.datetime.now(dt.timezone.utc).isoformat())
        write_release_manifest(shadow,proposed);proposed_sha=sha(shadow/'_primus_metadata/release_manifest.json')
        record('proposed-manifest.json',proposed)
        cases=[]
        for dataset,bar in [('rfq_package',None),('rfq_leg',None),('nitro_candle','1m'),
                            ('nitro_candle','1Dutc'),('nitro_book_l5',None)]:
            eligible=[c for c in report['coverage'] if c['dataset']==dataset and c['bar']==bar and c['rows']>0]
            _require(bool(eligible),'missing required materialized capability: '+dataset)
            cases.append(max(eligible,key=lambda c:c['rows']))
        params=dict(artifact=str(installed),storage=str(shadow),cases=cases)
        candidate=run([PYTHON,'-I','-B','-c',SMOKE,json.dumps(params)],'shadow-endpoints',timeout=120)
        record('shadow-endpoints.json',json.loads(candidate.strip().splitlines()[-1]))
        # Exact original/source/part content fingerprints; ACL ctime changes are intentional.
        stats={str(p.relative_to(staged)):[p.stat().st_dev,p.stat().st_ino,p.stat().st_size,p.stat().st_mtime_ns]
               for p in staged.rglob('*.parquet')}
        with ExitStack() as stack:
            locks=[RUNTIME/'state/okx_historical'/p for p in ('phase_h03_numeric30/pilot.lock',
                'phase_h03_estimate/pilot.lock','phase_h09_raw30/batch.lock','phase_h02/metadata.lock')]
            locks += [RUNTIME/'state/locks/maintenance__single_heavy.lock',RUNTIME/'state/locks/manifest__storage_release.lock']
            for lock in locks:
                fd=stack.enter_context(lock.open('a'));fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard(force=True)
            _require(all(sha(REPO/n)==v for n,v in pins.items()),'reviewed source drift before CAS')
            destination=RUNTIME/'storage'/prefix
            destination.parent.mkdir(parents=True,exist_ok=True)
            ps=PHYSICAL/'state/okx_historical'/shadow.relative_to(RUNTIME/'state/okx_historical')
            a,b=publication_rename_paths(shadow,RUNTIME/'storage',prefix,namespace=(ps,PHYSICAL/'storage'))
            paths=[staged,*staged.rglob('*')]
            for at in range(0,len(paths),100):
                run(['setfacl','-m','g:996:r-X',*[str(p) for p in paths[at:at+100]]],f'acl-{at}',timeout=15)
            for p in (destination.parent,destination.parent.parent):
                run(['setfacl','-m','g:996:r-X',str(p)],'acl-parent-'+p.name.replace('=','-'),timeout=15)
            _require(all([p.stat().st_dev,p.stat().st_ino,p.stat().st_size,p.stat().st_mtime_ns]==stats[str(p.relative_to(staged))]
                         for p in staged.rglob('*.parquet')),'part changed after audited content/ACL')
            os.rename(a,b);sync_dir(destination.parent)
            # Real Linux user checks on public files BEFORE shared CAS, no private access.
            paths=[str(destination/'release.json'),str(destination/'locator.sqlite'),str(destination/wheel.name),
                   str(next(destination.rglob('*.parquet')))]
            for user in ('bobby','thanhvuong'):
                code='import os,json,sys;p=json.loads(sys.argv[1]);assert all(os.access(x,os.R_OK) for x in p);'+(
                    'assert all(not os.access(x,os.W_OK) for x in p);assert not os.access('+repr(str(PILOT))+',os.R_OK|os.X_OK)' if user=='thanhvuong' else '')
                run(['sudo','-n','-u',user,'--','/usr/bin/python3','-I','-B','-c',code,json.dumps(paths)],'acl-user-'+user,timeout=20)
            guard(force=True);_require(sha(authority)==PRIOR,'final prior CAS drift')
            write_release_manifest(RUNTIME/'storage',proposed);published=True;sync_dir(authority.parent)
            guard(force=True)
            record('publication.json',dict(status='PUBLISHED_PENDING_USER_SMOKE',previous_manifest_sha256=PRIOR,
                current_manifest_sha256=proposed_sha,datasets=[RFQ_ID,NITRO_ID],prefix=prefix,wheel=wheel_ref))
        for user in ('bobby','thanhvuong'):
            params=dict(artifact=str(destination/wheel.name),storage=str(RUNTIME/'storage'),cases=cases,
                artifact_sha256=wheel_ref['sha256'],
                readonly=user=='thanhvuong',deny_write=paths+[str(authority)],private=str(PILOT))
            output=run(['sudo','-n','-u',user,'--',f'/home/{user}/pool_alpha/.venv/bin/python','-I','-B','-c',SMOKE,
                        json.dumps(params)],'endpoint-user-'+user,timeout=120)
            record('endpoint-'+user+'.json',json.loads(output.strip().splitlines()[-1]))
        guard(force=True)
        receipt=dict(status='PUBLISHED_RFQ_NITRO',previous_manifest_sha256=PRIOR,current_manifest_sha256=proposed_sha,
            datasets=[RFQ_ID,NITRO_ID],prefix=prefix,wheel=wheel_ref,parts=report['selected_parts'],rows=report['rows'],
            payload_bytes=report['payload_bytes'],new_parquet_payload_bytes=0,metadata_bytes=output_bytes(),
            cpu_seconds=cpu(),wall_seconds=time.monotonic()-started,raw_deleted=0,consumer_environments_changed=False,
            permanent_updater_enabled=False,source_disposition=report['source_disposition'])
        record('publication.json',receipt);print(json.dumps(receipt,sort_keys=True));return 0
    except BaseException as exc:
        record('failure.json',dict(status='STOPPED_RETAINED',error=type(exc).__name__+': '+str(exc),
            published=published,authority_sha256=sha(authority),cpu_seconds=cpu(),wall_seconds=time.monotonic()-started))
        raise


if __name__=='__main__':
    def stop(*_):raise RuntimeError('finite L unit interrupted; retain evidence, no auto retry')
    signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGALRM,stop)
    raise SystemExit(main())
