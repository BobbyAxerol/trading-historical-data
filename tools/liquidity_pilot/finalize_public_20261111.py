"""Explicit third L grant: reuse accepted all-row audit; fix catalogue only.

Owner subsequently approved ONE600s window from execution start;900CPU TOTAL
and256MiB across ALL prior attempts remain unchanged. This is not a retry loop.
No wheel rebuild, capture, Parquet conversion/copy, user install or retry.
"""
from contextlib import ExitStack
import fcntl
import json
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
import zipfile

REPO=Path('/srv/primus/src/historical-market-data');sys.path.insert(0,str(REPO))
from tools.liquidity_pilot import release_public_20261111 as base
from collectors.okx.liquidity_pilot.public_snapshot import write_public_descriptor
from collectors.okx.liquidity_pilot.liquidity import atomic,encoded,sync_dir
from collectors.okx.core30 import monitor_health
from collectors.okx.derivative_publish import publication_rename_paths
from loaders.okx_liquidity import _require,RFQ_ID,NITRO_ID
from storage_manifest import read_release_manifest,write_release_manifest

OLD=base.OLD_JOB.parent/'20261111-L-v2'
JOB=base.OLD_JOB.parent/'20261111-L-v3'
AUDIT_SHA='7b4b29e8429eb996f9fe8970fa66d1e7ffafa2a3a3c47e8e185773d88781b569'
FAILURE_SHA='51e17e92ffbf5196554288646ad37b239c90f6c94f101ab9faf4e043f4eb4d0e'
WHEEL_SHA='846188f9f1b3af986d1bdb2533c15a7a611b8ff6a9714a99e3a38b1c9511a735'
AMENDED={'collectors/okx/liquidity_pilot/public_snapshot.py','tests/liquidity_pilot/test_public_snapshot.py'}


def approved_window_deadline(started_epoch):
    """One owner-approved execution window, never called to renew a running job."""
    return started_epoch+600


def main():
    _require(os.getuid()==1000 and Path.cwd().resolve()==REPO and not sys.argv[1:] and
        os.getenv('PRIMUS_HMD_L_CATALOGUE_FINALIZE_20261111_APPROVED')=='approved' and
        os.getenv('PRIMUS_HMD_L_TEN_MINUTE_WINDOW_20261111_APPROVED')=='approved',
        'new exact catalogue-finalization approval required')
    started=time.monotonic();deadline=approved_window_deadline(time.time())
    signal.alarm(max(1,int(deadline-time.time())-5))
    cgroup=Path('/sys/fs/cgroup')/Path('/proc/self/cgroup').read_text().strip().split('::',1)[1].lstrip('/')
    _require(cgroup.parent.name=='primus-build.slice' and 'liquidity-l' in cgroup.name and
        (cgroup/'memory.max').read_text().strip()=='1073741824' and
        (cgroup/'cpu.max').read_text().split()==['100000','100000'],'exact approved build unit required')
    JOB.mkdir(parents=True,exist_ok=False)
    authority=base.RUNTIME/'storage/_primus_metadata/release_manifest.json'
    published=False;proposed_sha=None;destination=None;last=0
    def cpu():return 192+int(dict(line.split() for line in (cgroup/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    def output_bytes():
        total=0;seen=set()
        for root in [base.OLD_JOB,OLD,JOB]+([destination] if destination and destination.exists() else []):
            for p in root.rglob('*'):
                if p.is_file() and p.suffix!='.parquet':
                    s=p.stat();identity=(s.st_dev,s.st_ino)
                    if identity not in seen:total+=s.st_size;seen.add(identity)
        return total
    def guard(force=False):
        nonlocal last
        _require(time.time()<deadline and cpu()<890,'approved600s window/900TOTAL CPU stop margin')
        if not force and time.monotonic()-last<5:return
        last=time.monotonic()
        _require(base.sha(authority)==(proposed_sha if published else base.PRIOR),'exact prior drift; no latest pin')
        _require(base.sha('/etc/primus-hmd-volume/policy.json')==base.POLICY,'active volume policy changed')
        _require(monitor_health(base.RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy'],
                 'fresh passing monitor required')
        for root,floor in [(base.RUNTIME/'storage',305),(base.RUNTIME/'releases',105)]:
            s=os.statvfs(root);_require(s.f_bavail*s.f_frsize>=floor*1024**3 and s.f_favail>=100000,'disk/inode reserve')
        _require(output_bytes()<256*1024**2,'ALL THREE attempts metadata256MiB cap')
    def record(name,value):atomic(JOB/name,encoded(value))
    def run(command,name,*,cwd=None,timeout=120):
        guard()
        with (JOB/(name+'.log')).open('wb') as log:
            child=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT,cwd=cwd or REPO)
            at=time.monotonic()
            try:
                while child.poll() is None:
                    guard();_require(time.monotonic()-at<timeout,'bounded child timeout '+name);time.sleep(.2)
                _require(child.returncode==0,'child failure; retained '+name+'.log')
            finally:
                if child.poll() is None:
                    child.terminate()
                    try:child.wait(timeout=3)
                    except subprocess.TimeoutExpired:child.kill();child.wait(timeout=2)
        guard();return (JOB/(name+'.log')).read_text()
    try:
        guard(force=True)
        _require(base.sha(OLD/'snapshot-audit.json')==AUDIT_SHA and base.sha(OLD/'failure.json')==FAILURE_SHA,
                 'exact retained full-audit/failure pin changed')
        failure=json.loads((OLD/'failure.json').read_bytes());audit=json.loads((OLD/'snapshot-audit.json').read_bytes())
        _require(failure['published'] is False and failure['cpu_seconds']<192 and
                 audit['exact_all_row_readback'] and audit['source_packet_identity']==base.PACKET,
                 'accepted all-row proof missing or different authority')
        run(['sudo','-n','python3','-I','-B','/etc/primus-hmd-volume/guard.py','--require-active'],'mount-guard',timeout=20)
        previous=json.loads((OLD/'source-pins.json').read_bytes())['files']
        _require({name for name,digest in previous.items() if base.sha(REPO/name)!=digest}==AMENDED,
                 'unapproved source delta beyond catalogue builder/test')
        source=JOB/'source';shutil.copytree(OLD/'source',source)
        for name in AMENDED:shutil.copyfile(REPO/name,source/name)
        extra='tests/liquidity_pilot/test_public_metadata.py'
        shutil.copyfile(REPO/extra,source/extra)
        own=Path(__file__).resolve();target=source/'tools/liquidity_pilot'/own.name;shutil.copyfile(own,target)
        pins={str(p.relative_to(source)):base.sha(p) for p in source.rglob('*.py')}
        # Reader artifact is unchanged: only collector projection/test changed.
        wheel=OLD/'wheel/primus_historical_market_data-0.1.0rc9-py3-none-any.whl'
        _require(base.sha(wheel)==WHEEL_SHA,'accepted wheel changed')
        with zipfile.ZipFile(wheel) as archive:
            for name in archive.namelist():
                if name.endswith('.py'):
                    _require(archive.read(name)==(REPO/name).read_bytes()==(OLD/'installed'/name).read_bytes(),
                             'installed/readers source differs from accepted wheel')
        record('source-amendment.json',dict(prior_audit_sha256=AUDIT_SHA,prior_failure_sha256=FAILURE_SHA,
            wheel_sha256=WHEEL_SHA,amended_files={n:base.sha(REPO/n) for n in AMENDED},
            source_files=pins,deadline_epoch=deadline,conservative_prior_cpu_seconds=192))
        names=['tests.test_data_loader_parquet','tests.test_storage_manifest','tests.test_package_namespace',
            'tests.liquidity_pilot.test_reader_candidate','tests.liquidity_pilot.test_public_snapshot',
            'tests.liquidity_pilot.test_public_release','tests.liquidity_pilot.test_public_metadata']
        code='''import sys,unittest,json
sys.path[:0]=%r
import data_loader
assert data_loader.__file__.startswith(%r)
r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(%r))
print(json.dumps(dict(tests=r.testsRun,failures=len(r.failures),errors=len(r.errors),skipped=len(r.skipped))))
sys.exit(0 if r.wasSuccessful() and not r.skipped else 1)
'''%([str(OLD/'installed'),str(source)],str(OLD/'installed'),names)
        run([base.PYTHON,'-I','-B','-c',code],'installed-tests',cwd=source,timeout=180)
        prefix=audit['index']['path'].rsplit('/',1)[0];shadow=OLD/'shadow';staged=shadow/prefix
        _require(base.sha(staged/'release.json')==AUDIT_SHA and
            base.sha(staged/'locator.sqlite')==audit['index']['sha256'],'accepted shadow metadata changed')
        atomic(JOB/'original-release.json',(staged/'release.json').read_bytes())
        public=write_public_descriptor(staged,audit)
        prior=read_release_manifest(base.RUNTIME/'storage')
        wheel_ref=dict(path=prefix+'/'+wheel.name,sha256=WHEEL_SHA,version='0.1.0rc9')
        ref=dict(path=prefix+'/release.json',sha256=base.sha(staged/'release.json'))
        proposed=base.additive_manifest(prior,reference=ref,wheel=wheel_ref,
            stamp=time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime()))
        _require(proposed['datasets'][:-2]==prior['datasets'] and len(prior['datasets'])==13,'additive13+2 only')
        write_release_manifest(shadow,proposed);proposed_sha=base.sha(shadow/'_primus_metadata/release_manifest.json')
        record('proposed-manifest.json',proposed);record('public-descriptor.json',public)
        cases=[]
        for dataset,bar in [('rfq_package',None),('rfq_leg',None),('nitro_candle','1m'),('nitro_candle','1Dutc'),('nitro_book_l5',None)]:
            cases.append(max((c for c in audit['coverage'] if c['dataset']==dataset and c['bar']==bar),key=lambda c:c['rows']))
        params=dict(artifact=str(OLD/'installed'),storage=str(shadow),cases=cases)
        result=run([base.PYTHON,'-I','-B','-c',base.SMOKE,json.dumps(params)],'shadow-endpoints')
        record('shadow-endpoints.json',json.loads(result.strip().splitlines()[-1]))
        with ExitStack() as stack:
            locks=[base.RUNTIME/'state/okx_historical'/p for p in ('phase_h03_numeric30/pilot.lock',
                'phase_h03_estimate/pilot.lock','phase_h09_raw30/batch.lock','phase_h02/metadata.lock')]
            locks += [base.RUNTIME/'state/locks/maintenance__single_heavy.lock',base.RUNTIME/'state/locks/manifest__storage_release.lock']
            for path in locks:
                fd=stack.enter_context(path.open('a'));fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard(force=True);stats={};count=0;length=0
            with sqlite3.connect((staged/'locator.sqlite').as_uri()+'?mode=ro&immutable=1',uri=True) as index:
                for relative,digest,size in index.execute('SELECT path,sha,bytes FROM parts ORDER BY id'):
                    guard();part=shadow/relative;s=part.stat()
                    _require(s.st_size==size and base.sha(part)==digest,'fresh accepted-part integrity drift')
                    stats[relative]=(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns);count+=1;length+=size
            _require(count==audit['selected_parts'] and length==audit['payload_bytes'],'fresh inventory differs')
            record('fresh-integrity.json',dict(status='PASS',parts=count,bytes=length,index_sha256=audit['index']['sha256']))
            _require(all(base.sha(REPO/n)==base.sha(source/n) for n in previous),'reviewed source drift before publication')
            destination=base.RUNTIME/'storage'/prefix;destination.parent.mkdir(parents=True,exist_ok=True)
            ps=base.PHYSICAL/'state/okx_historical'/shadow.relative_to(base.RUNTIME/'state/okx_historical')
            a,b=publication_rename_paths(shadow,base.RUNTIME/'storage',prefix,namespace=(ps,base.PHYSICAL/'storage'))
            paths=[staged,*staged.rglob('*')]
            for at in range(0,len(paths),100):
                run(['setfacl','-m','g:996:r-X',*[str(p) for p in paths[at:at+100]]],f'acl-{at}',timeout=15)
            for p in (destination.parent,destination.parent.parent):
                run(['setfacl','-m','g:996:r-X',str(p)],'acl-parent-'+p.name.replace('=','-'),timeout=15)
            _require(all((shadow/n).stat().st_dev==s[0] and (shadow/n).stat().st_ino==s[1] and
                (shadow/n).stat().st_size==s[2] and (shadow/n).stat().st_mtime_ns==s[3] for n,s in stats.items()),
                'accepted parts changed across scoped ACL')
            os.rename(a,b);sync_dir(destination.parent)
            files=[str(destination/'release.json'),str(destination/'locator.sqlite'),str(destination/wheel.name),
                   str(next(destination.rglob('*.parquet'))),str(destination/'coverage.jsonl')]
            for user in ('bobby','thanhvuong'):
                code='import os,json,sys;p=json.loads(sys.argv[1]);assert all(os.access(x,os.R_OK) for x in p);'+(
                    'assert all(not os.access(x,os.W_OK) for x in p);assert not os.access('+repr(str(base.PILOT))+',os.R_OK|os.X_OK)' if user=='thanhvuong' else '')
                run(['sudo','-n','-u',user,'--','/usr/bin/python3','-I','-B','-c',code,json.dumps(files)],'acl-user-'+user,timeout=20)
            guard(force=True);_require(base.sha(authority)==base.PRIOR,'canonical final CAS drift')
            write_release_manifest(base.RUNTIME/'storage',proposed);published=True;sync_dir(authority.parent)
            record('publication.json',dict(status='PUBLISHED_PENDING_USER_SMOKE',current_manifest_sha256=proposed_sha))
        for user in ('bobby','thanhvuong'):
            params=dict(artifact=str(destination/wheel.name),artifact_sha256=WHEEL_SHA,storage=str(base.RUNTIME/'storage'),
                cases=cases,readonly=user=='thanhvuong',deny_write=files+[str(authority)],private=str(base.PILOT))
            out=run(['sudo','-n','-u',user,'--',f'/home/{user}/pool_alpha/.venv/bin/python','-I','-B','-c',base.SMOKE,json.dumps(params)],
                'endpoint-'+user,timeout=120)
            record('endpoint-'+user+'.json',json.loads(out.strip().splitlines()[-1]))
        guard(force=True)
        receipt=dict(status='PUBLISHED_RFQ_NITRO',previous_manifest_sha256=base.PRIOR,current_manifest_sha256=proposed_sha,
            datasets=[RFQ_ID,NITRO_ID],prefix=prefix,wheel=wheel_ref,parts=count,rows=audit['rows'],payload_bytes=length,
            metadata_bytes_all_attempts=output_bytes(),cpu_seconds_total_debit=cpu(),wall_seconds_this_attempt=time.monotonic()-started,
            raw_deleted=0,new_parquet_payload_bytes=0,consumer_environments_changed=False,permanent_updater_enabled=False,
            coverage_summary=public['coverage_summary'],pending_source_rows=audit['pending_source_rows'])
        record('publication.json',receipt);print(json.dumps(receipt,sort_keys=True))
    except BaseException as exc:
        record('failure.json',dict(status='STOPPED_RETAINED',error=type(exc).__name__+': '+str(exc),published=published,
            authority_sha256=base.sha(authority),cpu_seconds_total_debit=cpu(),wall_seconds=time.monotonic()-started))
        raise


if __name__=='__main__':
    def stop(*_):raise RuntimeError('original L window ended/interrupted; retain evidence, no auto retry')
    signal.signal(signal.SIGTERM,stop);signal.signal(signal.SIGALRM,stop)
    main()
