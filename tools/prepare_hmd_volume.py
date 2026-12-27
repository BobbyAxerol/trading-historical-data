"""Prepare ONLY the exact approved volume; never copy/mount canonical data.

--check is stdlib source testing. --prepare installs a project-only guard and
empty ACL layout while the existing batch/consumers continue untouched.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import pwd
import grp
import subprocess
import sys
import unittest

REPO=Path('/srv/primus/src/historical-market-data')
RUNTIME=Path('/srv/primus/historical-market-data')
EVIDENCE=RUNTIME/'state/volume_migration/20261110'
CONTROL=Path('/etc/primus-hmd-volume')
UNIT=Path('/etc/systemd/system/primus-hmd-volume-guard.service')
SOURCES=['tools/hmd_volume_guard.py','tools/prepare_hmd_volume.py',
         'tests/test_hmd_volume_guard.py','configs/hmd_volume_20261110.json',
         'configs/systemd/primus-hmd-volume-guard.service']
sys.path.insert(0,str(REPO))
from tools.hmd_volume_guard import (GuardError,check,identity,mount_fact,no_symlinks,
                                    validate_mount,validate_policy)


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def record(path,doc):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    body=(json.dumps(doc,indent=2,sort_keys=True)+'\n').encode()
    with path.open('xb') as stream:stream.write(body);stream.flush();os.fsync(stream.fileno())


def run(argv,expected=0):
    result=subprocess.run(argv,capture_output=True,text=True,timeout=30)
    if result.returncode!=expected:
        raise GuardError('finite command failed: '+argv[0]+' '+result.stdout+result.stderr)
    return result.stdout.strip()


def directory(path,uid,gid,mode):
    path=Path(path);no_symlinks(path)
    if not path.exists():path.mkdir()
    if not path.is_dir():raise GuardError('directory target is not a directory')
    os.chown(path,uid,gid);os.chmod(path,mode)


def install(source,target,mode):
    no_symlinks(target)
    if target.exists() and target.read_bytes()!=source.read_bytes():
        raise GuardError('refuse to replace unexpected installed control file: '+str(target))
    run(['/usr/bin/install','-o','0','-g','0','-m',mode,str(source),str(target)])


def acl_smoke(project):
    """Tiny private/public probes; no market data or existing files touched."""
    public=project/'storage/.primus-volume-acl-probe'
    inherited=project/'storage/.primus-volume-inherited-probe'
    private=project/'staging/.primus-volume-acl-probe'
    renamed=project/'storage/.primus-volume-rename-probe'
    for path in (public,inherited,private,renamed):
        if path.exists():raise GuardError('probe path exists; preserve and investigate')
    def user(name,program,*args,expected=0):
        return run(['/usr/bin/sudo','-n','-u',name,'/usr/bin/python3','-I','-B','-c',program,
                    *map(str,args)],expected=expected)
    try:
        user('bobby',"import os,sys;from pathlib import Path;p=Path(sys.argv[1]);f=p.open('xb');f.write(b'primus-volume-probe');f.flush();os.fsync(f.fileno());f.close();os.link(p,sys.argv[2]);os.replace(sys.argv[2],sys.argv[3]);q=Path(sys.argv[4]);q.write_bytes(b'inherited-default-acl')",private,public,renamed,inherited)
        run(['/usr/bin/setfacl','-m','g:996:r--',str(private)])
        user('thanhvuong',"import os,sys;from pathlib import Path;p=Path(sys.argv[1]);assert p.read_bytes()==b'primus-volume-probe';assert Path(sys.argv[2]).read_bytes()==b'inherited-default-acl';assert not os.access(p,os.W_OK);assert not os.access(p.parent,os.W_OK);assert not os.access(sys.argv[3],os.R_OK|os.X_OK)",renamed,inherited,project/'state')
        denial="import sys;from pathlib import Path\ntry:\n Path(sys.argv[1]).open('ab')\nexcept PermissionError:\n sys.exit(0)\nsys.exit(7)"
        user('thanhvuong',denial,renamed)
        creation="import sys;from pathlib import Path\ntry:\n Path(sys.argv[1]).open('xb')\nexcept PermissionError:\n sys.exit(0)\nsys.exit(7)"
        user('thanhvuong',creation,public)
        assert private.stat().st_ino==renamed.stat().st_ino
        assert private.stat().st_dev==renamed.stat().st_dev
        return dict(bobby_create_fsync_hardlink_rename=True,reader_read=True,
            reader_write_denied=True,reader_create_denied=True,private_state_denied=True,
            public_default_acl_inherited=True)
    finally:
        for path in (public,inherited,private,renamed):
            if path.exists():path.unlink()


def prepare(policy):
    if os.getuid()!=0 or os.environ.get('PRIMUS_HMD_VOLUME_PREPARE_20261110_APPROVED')!=policy['volume_uuid']:
        raise GuardError('exact owner-approved root preparation required')
    tests=json.loads((EVIDENCE/'source-tests.json').read_text())
    if not tests['passed'] or tests['hashes']!={name:sha(REPO/name) for name in SOURCES}:
        raise GuardError('matching-source tests required')
    validate_policy(policy);validate_mount(mount_fact(policy['mount_point']),policy)
    if (policy['volume_uuid']!='d6f27697-65af-4e65-8b24-78f735ccd84e'
            or pwd.getpwnam('bobby').pw_uid!=1000
            or grp.getgrnam('primus-market-data-readers').gr_gid!=996
            or 'thanhvuong' not in grp.getgrnam('primus-market-data-readers').gr_mem):
        raise GuardError('approved volume or existing role mapping changed')
    project=Path(policy['project_root']);base=project.parent
    no_symlinks(project)
    if project.exists() and any(project.iterdir()) and not (project/'.volume-identity.json').exists():
        raise GuardError('unrecognized nonempty namespace; do not take over')
    directory(base,0,0,0o755);directory(project,0,0,0o750)
    run(['/usr/bin/setfacl','-m','u:1000:r-x,g:996:--x,m::r-x,o::---',str(project)])
    for rel in ('storage','state','state/okx_historical','staging'):
        path=project/rel;directory(path,1000,1000,0o2750)
        spec='u::rwx,g::r-x,o::---,d:u::rwx,d:g::r-x,d:o::---'
        if rel=='storage':spec+=',g:996:r-x,m::r-x,d:g:996:r-x,d:m::r-x'
        run(['/usr/bin/setfacl','-m',spec,str(path)])
    marker=project/'.volume-identity.json'
    if marker.exists():
        if json.loads(marker.read_text())!=identity(policy):raise GuardError('unexpected volume marker')
    else:record(marker,identity(policy))
    os.chown(marker,0,0);os.chmod(marker,0o644)
    directory(CONTROL,0,0,0o755)
    install(REPO/'tools/hmd_volume_guard.py',CONTROL/'guard.py','0755')
    install(REPO/'configs/hmd_volume_20261110.json',CONTROL/'policy.json','0644')
    install(REPO/'configs/systemd/primus-hmd-volume-guard.service',UNIT,'0644')
    scratch=RUNTIME/'state/volume_migration/duckdb_tmp'
    directory(scratch,1000,1000,0o750)
    result=check(policy);result['acl_smoke']=acl_smoke(project)
    denied=run(['/usr/bin/sudo','-n','-u','bobby','/usr/bin/python3','-I','-B',
        str(CONTROL/'guard.py'),'--require-active'],expected=1)
    result['active_writer_gate_denied_before_cutover']=json.loads(denied)['status']=='BLOCKED'
    if not result['active_writer_gate_denied_before_cutover']:raise GuardError('writer admitted too soon')
    run(['/usr/bin/systemd-analyze','verify',str(UNIT)])
    run(['/usr/bin/systemctl','daemon-reload'])
    run(['/usr/bin/systemctl','enable','--now',UNIT.name])
    result.update(prepared_at=dt.datetime.now(dt.timezone.utc).isoformat(),
        source_hashes=tests['hashes'],guard_unit=UNIT.name,canonical_cutover=False,
        bytes_copied=0,source_deleted=0,collectors_restarted=0)
    record(EVIDENCE/'prepared.json',result)
    os.chown(EVIDENCE/'prepared.json',0,1000);os.chmod(EVIDENCE/'prepared.json',0o640)
    print(json.dumps(result,sort_keys=True))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    mode=parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--check',action='store_true');mode.add_argument('--prepare',action='store_true')
    args=parser.parse_args()
    if Path.cwd().resolve()!=REPO:raise GuardError('exact dedicated checkout required')
    os.umask(0o027)
    if args.check:
        suite=unittest.defaultTestLoader.loadTestsFromName('tests.test_hmd_volume_guard')
        result=unittest.TextTestRunner(verbosity=2).run(suite)
        doc=dict(passed=result.wasSuccessful() and not result.skipped,tests=result.testsRun,
            failures=len(result.failures),errors=len(result.errors),skipped=len(result.skipped),
            hashes={name:sha(REPO/name) for name in SOURCES})
        record(EVIDENCE/'source-tests.json',doc);print(json.dumps(doc))
        if not doc['passed']:raise GuardError('source tests failed')
    else:prepare(json.loads((REPO/'configs/hmd_volume_20261110.json').read_text()))


if __name__=='__main__':main()
