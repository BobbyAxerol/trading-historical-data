"""Frozen one-use QR worker: offline code wheel, exact Q audit, scoped CAS."""
from contextlib import ExitStack
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time
import zipfile

SOURCE=Path(__file__).resolve().parents[1];JOB=SOURCE.parent
sys.path.insert(0,str(SOURCE))
from collectors.okx.numeric_archive import atomic_json,sha,sync_dir
from collectors.okx.reference_release import stage_q,additive_manifest,BOOK_SNAPSHOT
from collectors.okx.core30 import monitor_health
from collectors.okx.derivative_publish import publication_rename_paths
from storage_manifest import read_release_manifest,write_release_manifest

RUNTIME=Path('/srv/primus/historical-market-data')
PHYSICAL=Path('/mnt/primus_market_data_01/primus/historical-market-data')
PYTHON='/home/bobby/pool_alpha/.venv/bin/python'
PREFIX='crypto/okx/core_history/version=v1/snapshot=20261112QRv1'
TESTS=['tests.test_okx_reference_reader','tests.test_okx_reference_release','tests.test_okx_history_storage',
    'tests.test_okx_option_contracts','tests.test_okx_option_prefilter','tests.test_okx_continuation',
    'tests.test_okx_derivative_books','tests.test_data_loader_parquet','tests.test_storage_manifest','tests.test_package_namespace']


def verify_network_namespace(registration, readlink=os.readlink):
    """Compare our readable namespace to the recorded launcher namespace.

    Unprivileged workers need not (and must not require permission to) inspect
    PID1's namespace. This check performs no socket/GET or host mutation.
    """
    expected=registration['host_network_namespace']
    assert isinstance(expected,str) and expected.startswith('net:[') and expected.endswith(']')
    assert readlink('/proc/self/ns/net')!=expected,'offline network namespace required'


def optional_memory_peak(cgroup):
    """Telemetry only: older cgroup-v2 kernels do not expose memory.peak.

    Mandatory memory.max/swap/CPU enforcement remains a separate hard gate.
    Absence is unknown, never zero and never a fabricated memory measurement.
    """
    try:
        return int((Path(cgroup)/'memory.peak').read_text())
    except FileNotFoundError:
        return None


def validate_budget(registration):
    """One fixed recovery, debiting the consumed bootstrap, never resetting QR."""
    previous=registration.get('previous',{})
    if previous:
        assert registration['unit']=='primus-hmd-reference-qr-20261112-r1'
        assert previous['job']==str(RUNTIME/'state/okx_historical/phase_reference_release/20261112-QR-v1')
        assert previous['cpu_seconds']==previous['wall_seconds']==1
        assert registration['limits']==dict(wall_seconds=899,cpu_seconds=599,metadata_bytes=256*1024**2)
    else:
        assert registration['unit']=='primus-hmd-reference-qr-20261112'
        assert registration['limits']==dict(wall_seconds=900,cpu_seconds=600,metadata_bytes=256*1024**2)
    return previous


def link_public_metadata(shadow, reference):
    """Use verified physical aliases: bind mounts may reject same-device links.

    Never copy or fall back after EXDEV; both roots and final parent must be
    the exact same inodes as the canonical paths checked by the mount guard.
    """
    root=RUNTIME/'storage';shadow=Path(shadow)
    relative=Path(reference['path'])
    assert not relative.is_absolute() and '..' not in relative.parts
    physical_shadow=PHYSICAL/'state/okx_historical'/shadow.relative_to(RUNTIME/'state/okx_historical')
    physical_root=PHYSICAL/'storage'
    assert not physical_root.is_symlink() and not physical_shadow.is_symlink()
    assert physical_root.samefile(root) and physical_shadow.samefile(shadow),'exact physical root aliases required'
    source=root/relative;physical_source=physical_root/relative
    assert not source.is_symlink() and not physical_source.is_symlink()
    assert source.samefile(physical_source) and sha(source)==reference['sha256']
    destination=shadow/relative;destination.parent.mkdir(parents=True,exist_ok=True)
    physical_destination=physical_shadow/relative
    assert destination.parent.samefile(physical_destination.parent)
    assert not destination.exists() and not physical_destination.exists(),'never overwrite shadow metadata'
    os.link(physical_source,physical_destination)
    assert destination.samefile(source) and sha(destination)==reference['sha256']


def main():
    started=time.monotonic()
    registration=json.loads((JOB/'registration.json').read_text())
    previous=validate_budget(registration)
    deadline=time.time()+registration['limits']['wall_seconds']-10
    cg=Path('/sys/fs/cgroup')/Path('/proc/self/cgroup').read_text().strip().split('::',1)[1].lstrip('/')
    assert cg.parent.name=='primus-build.slice' and cg.name==registration['unit']+'.service'
    assert (cg/'memory.max').read_text().strip()=='1073741824'
    assert (cg/'memory.swap.max').read_text().strip()=='0' and (cg/'cpu.max').read_text().split()==['100000','100000']
    verify_network_namespace(registration)
    signal.alarm(registration['limits']['wall_seconds']-10)
    authority=RUNTIME/'storage/_primus_metadata/release_manifest.json'
    published=False;proposed_sha=None;last=0;destination=None
    def cpu():return previous.get('cpu_seconds',0)+int(dict(line.split() for line in (cg/'cpu.stat').read_text().splitlines())['usage_usec'])/1e6
    def size():
        seen=set();total=0
        for root in [JOB]+([Path(previous['job'])] if previous else [])+([destination] if destination is not None and destination.exists() else []):
            for p in root.rglob('*'):
                if p.is_file() and p.suffix!='.parquet':
                    s=p.stat();key=(s.st_dev,s.st_ino)
                    if key not in seen:seen.add(key);total+=s.st_size
        return total
    def guard(force=False):
        nonlocal last
        assert time.time()<deadline and cpu()<590,'finite offline QR CPU/wall stop reserve'
        if not force and time.monotonic()-last<5:return
        last=time.monotonic()
        assert sha(authority)==(proposed_sha if published else registration['prior_sha256']),'QR manifest drift; no automatic repin'
        assert sha('/etc/primus-hmd-volume/policy.json')==registration['policy_sha256']
        assert monitor_health(RUNTIME/'state/monitoring/discord_monitor.json',time.time())['healthy']
        assert size()<256*1024**2,'all QR metadata cap'
        for p,floor in ((RUNTIME/'storage',305),(RUNTIME/'releases',105)):
            s=os.statvfs(p);assert s.f_bavail*s.f_frsize>=floor*1024**3 and s.f_favail>=100000
    def run(argv,name,*,cwd=None,timeout=180):
        guard();log=JOB/(name+'.log')
        with log.open('wb') as out:
            child=subprocess.Popen(argv,stdout=out,stderr=subprocess.STDOUT,cwd=cwd or SOURCE)
            before=time.monotonic()
            try:
                while child.poll() is None:
                    guard();assert time.monotonic()-before<timeout,'child timeout '+name;time.sleep(.2)
                assert child.returncode==0,'child failed; retained '+name+'.log'
            finally:
                if child.poll() is None:
                    child.terminate()
                    try:child.wait(timeout=3)
                    except subprocess.TimeoutExpired:child.kill();child.wait(timeout=2)
        guard();return log.read_text()
    def smoke(artifact,root,name,**options):
        args=dict(artifact=str(artifact),storage=str(root),**options)
        out=run([PYTHON,'-I','-B',str(SOURCE/'tools/reference_release_smoke.py'),json.dumps(args)],name)
        result=json.loads(out.strip().splitlines()[-1]);assert result['status']=='PASS'
        atomic_json(JOB/(name+'.json'),result);return result
    try:
        guard(force=True)
        if previous:
            old=Path(previous['job'])
            assert sha(old/'bootstrap-failure-attestation.json')==previous['receipt_sha256']
            assert sha(old/'registration.json')==previous['registration_sha256']
        assert all(sha(SOURCE/n)==h for n,h in registration['source_sha256'].items()),'frozen source drift'
        run(['sudo','-n','python3','-I','-B','/etc/primus-hmd-volume/guard.py','--require-active'],'mount-guard',timeout=20)
        q=RUNTIME/'state/okx_historical/phase_reference_q/20261112-v1/resume-r1'
        backend=JOB/'backend';backend.mkdir();lock=(SOURCE/'requirements-build.lock').read_text()
        wheelhouse=RUNTIME/'releases/okx-core30/20261109T055910Z/wheelhouse'
        for name in ('setuptools-80.10.2-py3-none-any.whl','wheel-0.46.3-py3-none-any.whl','packaging-26.3-py3-none-any.whl'):
            path=wheelhouse/name;assert sha(path) in lock
            with zipfile.ZipFile(path) as z:
                assert sum(i.file_size for i in z.infolist())<8*1024**2
                assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in z.namelist())
                z.extractall(backend)
        wheels=JOB/'wheel';wheels.mkdir()
        code='import sys;sys.path.insert(0,'+repr(str(backend))+');import setuptools.build_meta as b;print(b.build_wheel('+repr(str(wheels))+'))'
        run([PYTHON,'-I','-S','-B','-c',code],'wheel-build',timeout=90)
        wheel=wheels/'primus_historical_market_data-0.1.0rc10-py3-none-any.whl'
        assert wheel.is_file() and wheel.stat().st_size<2*1024**2
        installed=JOB/'installed'
        run([PYTHON,'-I','-B','-m','pip','install','--no-index','--no-deps','--no-compile','--target',str(installed),str(wheel)],'private-install',timeout=60)
        code='''import sys,unittest,json
sys.path[:0]=%r
import data_loader,loaders.okx_history,loaders.okx_selection
assert data_loader.__file__.startswith(%r)
assert loaders.okx_history.__file__.startswith(%r) and loaders.okx_selection.__file__.startswith(%r)
r=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(%r))
print(json.dumps(dict(tests=r.testsRun,failures=len(r.failures),errors=len(r.errors),skipped=len(r.skipped))))
sys.exit(0 if r.wasSuccessful() and not r.skipped else 1)
'''%([str(installed),str(SOURCE)],str(installed),str(installed),str(installed),TESTS)
        run([PYTHON,'-I','-B','-c',code],'installed-tests')
        with ExitStack() as stack:
            for name in ('maintenance__single_heavy.lock','manifest__storage_release.lock'):
                fd=stack.enter_context((RUNTIME/'state/locks'/name).open('a'));fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            guard(force=True);prior=read_release_manifest(RUNTIME/'storage');atomic_json(JOB/'prior-manifest.json',prior)
            shadow=JOB/'shadow';shadow.mkdir()
            bundle,proof=stage_q(q,shadow,prefix=PREFIX,guard=guard)
            staged=shadow/PREFIX;shutil.copyfile(wheel,staged/wheel.name)
            ref=dict(path=PREFIX+'/bundle.json',sha256=sha(staged/'bundle.json'))
            wheel_ref=dict(path=PREFIX+'/'+wheel.name,sha256=sha(wheel),version='0.1.0rc10')
            proposed=additive_manifest(prior,reference=ref,wheel=wheel_ref,stamp=dt.datetime.now(dt.timezone.utc).isoformat())
            assert proposed['datasets'][:-1]==prior['datasets'] and len(prior['datasets'])==15
            write_release_manifest(shadow,proposed);proposed_sha=sha(shadow/'_primus_metadata/release_manifest.json')
            atomic_json(JOB/'proposed-manifest.json',proposed);atomic_json(JOB/'audit.json',proof)
            smoke(installed,shadow,'shadow-reference',full_counts=True)
            # Reuse only small required public R indexes for native shadow tests,
            # never copy native payloads or all monthly metadata into RAM.
            book_ref=next(d for d in prior['datasets'] if d['dataset_id']=='okx_eth_coin_derivatives_v1')['release_index_reference']
            assert book_ref['sha256']==BOOK_SNAPSHOT
            original=RUNTIME/'storage'
            book=json.loads((original/book_ref['path']).read_text());proof_ref=book['qualification_reference']
            day_refs={r['path']:r for v in book['instruments'].values() for r in v['segments']
                      if r['path'].endswith('ETH-USD-optionchain-2026-11-01.json')}
            assert len(day_refs)==1
            day_ref=next(iter(day_refs.values()));day=json.loads((original/day_ref['path']).read_text())
            # Fixed accepted source point; choose an actually present, outside-band
            # held leg without hiding it from the public selection response.
            sys.path.insert(0,str(installed))
            from loaders.okx_history import OkxMarketHistory
            from loaders.okx_derivative_books import derivative_identity
            from decimal import Decimal
            index=OkxMarketHistory(storage_root=shadow).index_asof(instrument='ETH-USD',as_of='2026-11-01T00:01:00Z')
            held=next(n for n,v in day['members'].items() if v['status']=='PASS' and v['first_ms']<=1793491260000
                and (i:=derivative_identity(n)) is not None and i['nominal_expiry_ms']>1793491320000
                and not Decimal('.8')*Decimal(index['price'])<=Decimal(i['strike'])<=Decimal('1.2')*Decimal(index['price']))
            for item in (book_ref,proof_ref,day_ref):
                link_public_metadata(shadow,item)
            smoke(installed,shadow,'shadow-native',native=True,held_instrument=held)
            stats={str(p.relative_to(staged)):(p.stat().st_dev,p.stat().st_ino,p.stat().st_size,p.stat().st_mtime_ns)
                for p in staged.rglob('*.parquet')}
            acl_paths=[staged,*staged.rglob('*')]
            for offset in range(0,len(acl_paths),100):
                run(['setfacl','-m','g:996:r-X',*[str(p) for p in acl_paths[offset:offset+100]]],
                    'acl-'+str(offset),timeout=15)
            destination=RUNTIME/'storage'/PREFIX;destination.parent.mkdir(parents=True,exist_ok=True)
            for parent in (destination.parent,destination.parent.parent):
                run(['setfacl','-m','g:996:r-X',str(parent)],'acl-parent',timeout=15)
            assert all((p.stat().st_dev,p.stat().st_ino,p.stat().st_size,p.stat().st_mtime_ns)==stats[str(p.relative_to(staged))]
                       for p in staged.rglob('*.parquet'))
            ps=PHYSICAL/'state/okx_historical'/shadow.relative_to(RUNTIME/'state/okx_historical')
            a,b=publication_rename_paths(shadow,RUNTIME/'storage',PREFIX,namespace=(ps,PHYSICAL/'storage'))
            guard(force=True);os.rename(a,b);sync_dir(destination.parent)
            files=[str(destination/'bundle.json'),str(destination/'qualification.json'),str(destination/wheel.name),str(next(destination.rglob('*.parquet')))]
            for user in ('bobby','thanhvuong'):
                check='import os,json,sys;p=json.loads(sys.argv[1]);assert all(os.access(x,os.R_OK) for x in p);'
                if user=='thanhvuong':check+='assert all(not os.access(x,os.W_OK) for x in p);assert not os.access('+repr(str(JOB))+',os.R_OK|os.X_OK)'
                run(['sudo','-n','-u',user,'--','/usr/bin/python3','-I','-B','-c',check,json.dumps(files)],'acl-'+user,timeout=20)
            guard(force=True);assert sha(authority)==registration['prior_sha256']
            write_release_manifest(RUNTIME/'storage',proposed);published=True;sync_dir(authority.parent)
            atomic_json(JOB/'publication.json',dict(status='PUBLISHED_PENDING_USER_SMOKE',manifest_sha256=proposed_sha))
        for user in ('bobby','thanhvuong'):
            params=dict(artifact=str(destination/wheel.name),artifact_sha256=wheel_ref['sha256'],storage=str(RUNTIME/'storage'),
                native=True,quotes=True,held_instrument=held,readonly=user=='thanhvuong',private=str(JOB),
                deny_write=files+[str(authority)])
            out=run(['sudo','-n','-u',user,'--',f'/home/{user}/pool_alpha/.venv/bin/python','-I','-B','-c',
                (SOURCE/'tools/reference_release_smoke.py').read_text(),json.dumps(params)],'endpoint-'+user)
            atomic_json(JOB/('endpoint-'+user+'.json'),json.loads(out.strip().splitlines()[-1]))
        guard(force=True)
        report=dict(status='PUBLISHED_Q_REFERENCE_NATIVE_SELECTION_PREFLIGHT',previous_manifest_sha256=registration['prior_sha256'],
            current_manifest_sha256=proposed_sha,dataset='okx_core_history_v1',reference=ref,wheel=wheel_ref,
            rows=proof['rows'],parts=proof['parts'],payload_bytes=proof['payload_bytes'],
            new_parquet_payload_bytes=0,metadata_bytes=size(),cpu_seconds=cpu(),
            wall_seconds=time.monotonic()-started,charged_previous_wall_seconds=previous.get('wall_seconds',0),
            previous_evidence_preserved=bool(previous),
            peak_cgroup_bytes=optional_memory_peak(cg),network_requests=0,raw_deleted=0,
            consumer_environments_changed=False,permanent_updater_enabled=False,
            native_selection='NATIVE_ID_METADATA_AND_HELD_INVENTORY_NOT_HISTORICAL_FACTORS_OR_FILLS')
        atomic_json(JOB/'publication.json',report);print(json.dumps(report,sort_keys=True))
    except BaseException as exc:
        atomic_json(JOB/'failure.json',dict(status='STOPPED_RETAINED',error=type(exc).__name__+': '+str(exc),
            published=published,manifest_sha256=sha(authority),cpu_seconds=cpu(),wall_seconds=time.monotonic()-started))
        raise


if __name__=='__main__':
    def stop(*_):raise RuntimeError('finite QR interrupted; retained, no automatic retry')
    signal.signal(signal.SIGALRM,stop);signal.signal(signal.SIGTERM,stop)
    main()
