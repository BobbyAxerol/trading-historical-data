"""Standalone, stdlib-only volume identity/capacity and future writer gate.

--check accepts the prepared layout. --require-active and --exec additionally
require the exact canonical bind mounts: preparation alone never admits a writer.
This is not a watchdog or a replacement for source-specific collector approvals.
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys

POLICY = Path('/etc/primus-hmd-volume/policy.json')


class GuardError(RuntimeError):
    pass


def no_symlinks(path):
    path = Path(path)
    if not path.is_absolute() or '..' in path.parts:
        raise GuardError('absolute non-traversing path required')
    for parent in (path, *path.parents):
        if parent.is_symlink():
            raise GuardError('symlink component: '+str(parent))


def trusted_file(path):
    path = Path(path); no_symlinks(path)
    for entry in (path, *path.parents):
        info = entry.stat()
        if info.st_uid != 0 or info.st_mode & 0o022:
            raise GuardError('root-owned non-writable control path required: '+str(entry))
    if not path.is_file() or path.stat().st_size > 65536:
        raise GuardError('bounded regular control file required')


def mount_fact(path):
    result = subprocess.run(['/usr/bin/findmnt','--json','--mountpoint',str(path),
        '--output','TARGET,UUID,FSTYPE,OPTIONS'], capture_output=True, text=True, timeout=10)
    if result.returncode:
        raise GuardError('required mount missing: '+str(path))
    rows = json.loads(result.stdout).get('filesystems', [])
    if len(rows) != 1:
        raise GuardError('one exact mount required')
    return rows[0]


def validate_mount(fact, policy, target=None):
    options = set(fact.get('options', '').split(','))
    if (fact.get('target') != str(target or policy['mount_point'])
            or fact.get('uuid') != policy['volume_uuid']
            or fact.get('fstype') != policy['filesystem']
            or 'rw' not in options or 'ro' in options):
        raise GuardError('mount identity/filesystem/read-write mismatch')


def validate_capacity(free_bytes, free_inodes, minimum_bytes, minimum_inodes):
    if free_bytes < minimum_bytes or free_inodes < minimum_inodes:
        raise GuardError('filesystem free bytes/inodes below reserve')


def identity(policy):
    return {k:policy[k] for k in ('schema_version','project','volume_uuid','project_root')}


def validate_policy(policy):
    mount = Path(policy['mount_point']); project = Path(policy['project_root'])
    if (policy.get('schema_version') != 1 or policy.get('project') != 'historical-market-data'
            or project != mount/'primus/historical-market-data'
            or policy.get('bind_paths') != ['storage','state/okx_historical']
            or policy.get('collector_uid') != 1000 or policy.get('collector_gid') != 1000
            or policy.get('reader_gid') != 996 or policy.get('filesystem') != 'ext4'
            or policy.get('runtime_root') != '/srv/primus/historical-market-data'
            or min(policy['volume_min_free_bytes'],policy['local_min_free_bytes']) < 105*1024**3
            or policy.get('min_free_inodes',0) < 100000):
        raise GuardError('unsupported volume layout/ownership/reserve policy')
    for path in (mount,project,Path(policy['runtime_root'])):
        no_symlinks(path)


def check(policy, require_active=False):
    validate_policy(policy)
    mount = Path(policy['mount_point']); project = Path(policy['project_root'])
    validate_mount(mount_fact(mount),policy)
    # UUID + device number protect against a directory on root disk or a
    # same-named wrong device; no directory is ever created by this guard.
    device = Path(policy['device_by_id']).stat()
    if not stat.S_ISBLK(device.st_mode) or device.st_rdev != mount.stat().st_dev:
        raise GuardError('by-id device does not back this mount')
    marker = project/'.volume-identity.json'; trusted_file(marker)
    if json.loads(marker.read_text()) != identity(policy):
        raise GuardError('project volume identity changed')
    for relative in ('storage','state','state/okx_historical','staging'):
        path = project/relative; no_symlinks(path); info = path.stat()
        if (not path.is_dir() or info.st_dev != mount.stat().st_dev
                or info.st_uid != policy['collector_uid'] or info.st_gid != policy['collector_gid']
                or info.st_mode & 0o007 or info.st_mode & 0o020):
            raise GuardError('layout directory ownership/isolation mismatch: '+relative)
        acl = subprocess.check_output(['/usr/bin/getfacl','-cpn',str(path)],text=True,timeout=10).splitlines()
        if relative == 'storage':
            if (f"group:{policy['reader_gid']}:r-x" not in acl
                    or f"default:group:{policy['reader_gid']}:r-x" not in acl):
                raise GuardError('public reader/default ACL missing')
        elif any(line.startswith((f"group:{policy['reader_gid']}:",
                                  f"default:group:{policy['reader_gid']}:")) for line in acl):
            raise GuardError('reader ACL must not expose private work directories')
    capacities = {}
    for name,path,floor in [('volume',mount,policy['volume_min_free_bytes']),
                           ('local',Path(policy['runtime_root']),policy['local_min_free_bytes'])]:
        free = shutil.disk_usage(path).free; inodes = os.statvfs(path).f_favail
        validate_capacity(free,inodes,floor,policy['min_free_inodes'])
        capacities[name] = dict(free_bytes=free,free_inodes=inodes)
    if require_active:
        for relative in policy['bind_paths']:
            target = Path(policy['runtime_root'])/relative
            no_symlinks(target)
            validate_mount(mount_fact(target),policy,target)
            if not os.path.samefile(target,project/relative):
                raise GuardError('canonical bind points at the wrong subtree: '+relative)
    return dict(status='ACTIVE_BINDINGS_VERIFIED' if require_active else 'PREPARED_LAYOUT_VERIFIED',
        volume_uuid=policy['volume_uuid'],project_root=str(project),capacity=capacities,
        canonical_bindings_checked=require_active)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--policy',type=Path,default=POLICY)
    parser.add_argument('--check',action='store_true')
    parser.add_argument('--require-active',action='store_true')
    parser.add_argument('--exec',dest='command',nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    try:
        trusted_file(args.policy); policy = json.loads(args.policy.read_text())
        command = args.command
        if command is not None and command[:1] == ['--']: command = command[1:]
        if args.command is not None and not command:
            raise GuardError('non-empty writer command required')
        result = check(policy,require_active=args.require_active or command is not None)
        if command is not None:
            if os.getuid() != policy['collector_uid']:
                raise GuardError('writer exec requires the non-root collector UID')
            os.execvp(command[0],command)
        print(json.dumps(result,sort_keys=True)); return 0
    except (OSError,ValueError,KeyError,GuardError,subprocess.SubprocessError) as exc:
        print(json.dumps(dict(status='BLOCKED',reason=str(exc)),sort_keys=True)); return 1


if __name__ == '__main__':
    sys.exit(main())
