"""Quiescent delta/hash/bind transaction; frozen pre-copy remains separate.

Requires completed pre-copy, root-protected exact-container registry and tests.
Source retention is recoverable rename on local SSD, never source deletion.
"""
import argparse
import collections
import datetime as dt
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import time

CONTROL=Path('/etc/primus-hmd-volume')
LOCAL=Path('/srv/primus/historical-market-data')
VOLUME=Path('/mnt/primus_market_data_01/primus/historical-market-data')
ART=LOCAL/'state/volume_migration/20261110/checkpoint-first'
RETAINED=LOCAL/'state/volume_migration/20261110/retained-local'
REPO=Path('/srv/primus/src/historical-market-data')
ROOTS=('storage','state/okx_historical')


def module(name,path):
    spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m);return m


def mount_units():
    return [subprocess.check_output(['/usr/bin/systemd-escape','--path','--suffix=mount',
        str(LOCAL/rel)],text=True).strip() for rel in ROOTS]


def prepare_units():
    names=mount_units(); template=(REPO/'configs/systemd/primus-hmd-canonical-bind.mount.in').read_text()
    values={}
    for rel,name in zip(ROOTS,names):values[name]=template.replace('@RELATIVE@',rel)
    values['primus-hmd-volume-services.service']=(REPO/'configs/systemd/primus-hmd-volume-services.service').read_text().replace(
        '@STORAGE_BIND_UNIT@',names[0]).replace('@OKX_BIND_UNIT@',names[1])
    files=[]
    for name,body in values.items():
        p=Path('/etc/systemd/system')/name
        if p.exists() and p.read_text()!=body:raise RuntimeError('unreviewed existing unit: '+name)
        if not p.exists():
            with p.open('x') as f:f.write(body);f.flush();os.fsync(f.fileno())
            os.chown(p,0,0);os.chmod(p,0o644)
        files.append(str(p))
    subprocess.run(['/usr/bin/systemd-analyze','verify',*files],check=True,timeout=30)
    subprocess.run(['/usr/bin/systemctl','daemon-reload'],check=True,timeout=30)
    return names


def changed_paths(snapshot,cache,local=LOCAL,volume=VOLUME):
    changed=set()
    for rel,item in snapshot['files'].items():
        prior=cache.get(rel)
        try:target=list_key((volume/rel).stat())
        except FileNotFoundError:target=None
        if not prior or item['identity']!=prior['source_identity'] or target!=prior['target_identity']:
            changed.add(rel)
    for group in snapshot['links']:
        identities=[]
        for rel in group:
            try:s=(volume/rel).stat();identities.append((s.st_dev,s.st_ino))
            except FileNotFoundError:identities.append(None)
        if any(p in changed for p in group) or None in identities or len(set(identities))!=1:
            changed.update(group)
    return changed


def list_key(s):return [s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns,s.st_nlink]


def unknown_writers(infos,allowed):
    unknown=[]
    for info in infos:
        if info['Name'].lstrip('/') in allowed:continue
        for mount in info.get('Mounts',[]):
            source=Path(mount['Source'])
            if mount.get('RW') and any(source==LOCAL/r or source in (LOCAL/r).parents
                    or LOCAL/r in source.parents for r in ROOTS):
                unknown.append(info['Name']);break
    return unknown


def assert_known_writers(registry):
    names=subprocess.check_output(['/usr/bin/docker','ps','--format','{{.Names}}'],text=True).splitlines()
    # Host mount metadata only; do not read other projects' configuration/env.
    infos=[]
    for name in names:
        body=subprocess.check_output(['/usr/bin/docker','inspect','--format',
            '{"Name":{{json .Name}},"Mounts":{{json .Mounts}}}',name],text=True)
        infos.append(json.loads(body))
    unknown=unknown_writers(infos,registry)
    if unknown:raise RuntimeError('unexpected active canonical writers: '+str(unknown))


def sqlite_checks(snapshot,output,volume=VOLUME):
    # Work on private stopped-set clones; SQLite may create clone SHM, never
    # mutate the exact copied source/target being accepted.
    paths=sorted(p for p in snapshot['files'] if p.endswith(('.sqlite','.sqlite3','.db')))
    if len(paths)>32:raise RuntimeError('SQLite check file cap')
    members=[p+suffix for p in paths for suffix in ('','-wal','-shm')
             if p+suffix in snapshot['files']]
    if sum((volume/p).stat().st_size for p in members)>64*1024**2:
        raise RuntimeError('SQLite clone byte cap')
    output.mkdir();results=[]
    for number,p in enumerate(paths):
        folder=output/str(number);folder.mkdir();clone=folder/'ledger.sqlite'
        for suffix in ('','-wal','-shm'):
            if p+suffix in snapshot['files']:shutil.copyfile(volume/(p+suffix),Path(str(clone)+suffix))
        with sqlite3.connect(str(clone),timeout=2) as db:
            rows=db.execute('PRAGMA quick_check').fetchall()
            if rows!=[('ok',)]:raise RuntimeError('SQLite quick_check failed: '+p)
        results.append(dict(path=p,quick_check='ok'))
    return results


def quarantine_extras(snapshot,t,budget):
    present=set()
    for rel in ROOTS:
        for base,dirs,files in os.walk(VOLUME/rel,followlinks=False):
            budget.guard();p=Path(base);present.add(str(p.relative_to(VOLUME)))
            for n in files:present.add(str((p/n).relative_to(VOLUME)))
            for n in dirs:
                if (p/n).is_symlink():raise RuntimeError('target symlink rejected')
    expected=set(snapshot['files'])|set(snapshot['dirs'])
    extras=sorted(present-expected,key=lambda s:(len(Path(s).parts),s))
    saved=[];retained=VOLUME/'staging/precopy-superseded-20261110'
    for rel in extras:
        p=VOLUME/rel
        if not p.exists():continue  # A retained ancestor already contains it.
        q=retained/rel;q.parent.mkdir(parents=True,exist_ok=True)
        if q.exists():raise RuntimeError('superseded-copy receipt already consumed')
        os.rename(p,q);saved.append(rel)
    return saved


def verify_tree(snapshot,t,budget,cache,volume=VOLUME):
    verified,volatile=t.verify_files(snapshot,budget,cache,strict=True)
    if volatile:raise RuntimeError('strict final verification cannot defer')
    found_files=set();found_dirs=set();groups=collections.defaultdict(list)
    for rel in ROOTS:
        for base,dirs,files in os.walk(volume/rel,followlinks=False):
            budget.guard();p=Path(base);relative=str(p.relative_to(volume));found_dirs.add(relative)
            if p.is_symlink():raise RuntimeError('target symlink')
            if relative not in snapshot['dirs']:raise RuntimeError('extra target directory')
            if relative not in ROOTS and t.metadata(p,p.stat())!=snapshot['dirs'][relative]:
                raise RuntimeError('directory permission/ACL/xattr mismatch: '+relative)
            for n in files:
                child=p/n
                if child.is_symlink():raise RuntimeError('target symlink')
                relative=str(child.relative_to(volume));found_files.add(relative)
                s=child.stat();groups[(s.st_dev,s.st_ino)].append(relative)
    if found_files!=set(snapshot['files']) or found_dirs!=set(snapshot['dirs']):
        raise RuntimeError('exact final file/directory set mismatch')
    links=sorted(sorted(paths) for paths in groups.values() if len(paths)>1)
    if links!=snapshot['links']:raise RuntimeError('cross-root hardlink equivalence mismatch')
    if any((volume/paths[0]).stat().st_nlink!=len(paths) for paths in groups.values()):
        raise RuntimeError('unexpected target hardlink outside joint namespace')
    return verified


def restore_local_services(lifecycle,registry):
    # Only before any bind/rename: return the unchanged original local stack
    # after a bounded pre-commit failure, never start mixed-root containers.
    for rel in ROOTS:
        if os.path.ismount(LOCAL/rel) or (LOCAL/rel).stat().st_dev!=(LOCAL.stat().st_dev):
            raise RuntimeError('cannot restore services into ambiguous/mixed roots')
    for info in lifecycle.inspect_all():
        name=info['Name'].lstrip('/');lifecycle.validate(info,registry[name],True)
        if not info['State']['Running']:lifecycle.docker('start',name)


def finish():
    t=module('transfer',CONTROL/'transfer.py');l=module('lifecycle',CONTROL/'lifecycle.py')
    registry=l.trusted_registry();names=prepare_units()
    test=json.loads((ART/'cutover-source-tests.json').read_text())
    if not test.get('passed') or test['source_sha256']!=t.sha(Path(__file__)):
        raise RuntimeError('matching cutover tests required')
    if test['lifecycle_sha256']!=t.sha(CONTROL/'lifecycle.py'):
        raise RuntimeError('installed lifecycle changed after tests')
    transfer_test=json.loads((ART/'transfer-source-tests.json').read_text())
    if not transfer_test['passed'] or transfer_test['installed_sha256']!=t.sha(CONTROL/'transfer.py'):
        raise RuntimeError('installed transfer changed after tests')
    if json.loads((ART/'precopy-result.json').read_text())['status']!='PRIVATE_PRECOPY_COMPLETE_NOT_CUTOVER':
        raise RuntimeError('completed initial copy required')
    if (ART/'freeze-intent.json').exists():raise RuntimeError('cutover already attempted; investigate')
    budget=t.Budget();base_guard=budget.guard;began=time.monotonic();renamed=[];locks=[]
    def guard():
        base_guard()
        if time.monotonic()-began>480:raise RuntimeError('pre-commit freeze budget; restore local, no cutover')
    budget.guard=guard
    t.record(ART/'freeze-intent.json',dict(at=dt.datetime.now(dt.timezone.utc).isoformat(),
        registry_sha256=l.digest(registry),seconds_cap=600))
    switched=False
    try:
        assert_known_writers(registry);l.stop_all(registry,True);assert_known_writers({});guard()
        # Coordination stays local; all affected writers are already stopped.
        lock_names=[LOCAL/'state/locks/maintenance__single_heavy.lock',
            LOCAL/'state/okx_historical/phase_h03_numeric30/pilot.lock',
            LOCAL/'state/okx_historical/phase_h03_estimate/pilot.lock',
            LOCAL/'state/okx_historical/phase_h09_raw30/batch.lock',
            LOCAL/'state/okx_historical/phase_h02/metadata.lock']
        for p in lock_names:
            f=p.open('a');fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB);locks.append(f)
        snapshot=t.inventory(LOCAL,guard)
        t.gzwrite(ART/'final-inventory.json.gz',snapshot)
        cache=t.gzread(ART/'verified-cache.json.gz')
        extras=quarantine_extras(snapshot,t,budget)
        changed=changed_paths(snapshot,cache)
        result=t.rsync_paths(set(snapshot['dirs'])|changed,'final-copy',budget,force=True)
        if result:raise RuntimeError('no vanished file permitted under quiescence')
        verified=verify_tree(snapshot,t,budget,cache)
        sqlite=sqlite_checks(snapshot,ART/'sqlite-check')
        t.gzwrite(ART/'final-verified-cache.json.gz',verified)
        manifest='storage/_primus_metadata/release_manifest.json'
        manifest_sha=t.sha(LOCAL/manifest)
        if manifest_sha!=t.sha(VOLUME/manifest):raise RuntimeError('authority changed during frozen copy')
        subprocess.run(['/usr/bin/python3','-I','-B',str(CONTROL/'guard.py'),'--check'],check=True,timeout=15)
        if time.monotonic()-began>420:raise RuntimeError('insufficient bounded activation time; keep local')
        t.record(ART/'copy-verified.json',dict(status='COPY_VERIFIED',files=len(verified),
            dirs=len(snapshot['dirs']),unique_bytes=snapshot['unique_bytes'],
            hardlink_groups=len(snapshot['links']),changed_files=len(changed),
            sqlite=sqlite,
            retained_superseded_paths=extras,manifest_sha256=manifest_sha,
            elapsed_freeze_seconds=time.monotonic()-began))
        # Release OLD lock inodes before switching their paths to a new FS.
        for f in locks:f.close()
        locks.clear()
        for rel in ROOTS:
            old=LOCAL/rel; kept=RETAINED/rel
            kept.parent.mkdir(parents=True,exist_ok=True)
            if kept.exists():raise RuntimeError('retained original already exists')
            os.rename(old,kept);renamed.append(rel)
            old.mkdir(mode=0o000);os.chown(old,0,0);os.chmod(old,0o000)
        switched=True
        subprocess.run(['/usr/bin/systemctl','start',*names],check=True,timeout=60)
        subprocess.run(['/usr/bin/python3','-I','-B',str(CONTROL/'guard.py'),'--require-active'],check=True,timeout=15)
        l.disable_restart()
        subprocess.run(['/usr/bin/systemctl','enable',*names,'primus-hmd-volume-services.service'],check=True,timeout=30)
        subprocess.run(['/usr/bin/systemctl','start','primus-hmd-volume-services.service'],check=True,timeout=30)
        receipt=ART/'lifecycle-started.json'
        until=began+590
        while time.monotonic()<until:
            if receipt.exists():break
            time.sleep(1)
        if not receipt.exists():raise RuntimeError('same-container rebind receipt missing')
        if t.sha(LOCAL/manifest)!=manifest_sha:raise RuntimeError('authority changed before reader acceptance')
        t.record(ART/'cutover-mounted.json',dict(status='CANONICAL_BINDS_AND_SAME_CONTAINERS_ACTIVE',
            at=dt.datetime.now(dt.timezone.utc).isoformat(),manifest_sha256=manifest_sha,
            original_sources=str(RETAINED),raw_deleted=0,freeze_seconds=time.monotonic()-began,
            units=names,reader_acceptance='PENDING_REAL_SMOKE'))
        print((ART/'cutover-mounted.json').read_text(),flush=True)
    except BaseException as exc:
        t.record(ART/'cutover-failure.json',dict(error=repr(exc),switched=switched,
            renamed=renamed,elapsed_seconds=time.monotonic()-began,originals_retained=True))
        if not switched and not renamed:restore_local_services(l,registry)
        # After a rename/bind, deliberately leave mixed/uncertain writers
        # stopped for investigated recovery; never force unmount/overwrite.
        raise
    finally:
        for f in locks:f.close()
        budget.finish()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('action',choices=('prepare-units','finish'));args=p.parse_args()
    if os.getuid()!=0 or os.environ.get('PRIMUS_HMD_CHECKPOINT_VOLUME_20261110_APPROVED')!='approved':
        raise SystemExit('exact approved root cutover required')
    os.umask(0o027)
    if args.action=='prepare-units':print(prepare_units())
    else:finish()


if __name__=='__main__':main()
