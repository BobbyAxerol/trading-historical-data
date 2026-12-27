"""Admitted-host F4 immutable placement/CAS mechanics, NOT an admission grant.

The ORIGINAL finite host controller must authenticate the real worker/native
acceptance, source, BOTH ledgers and whole remaining fit before entering. It
must run real three-environment shadow probes between place() and commit(),
then real post probes before claiming release. No supplied boolean/receipt in
this module grants any of those gates. There is deliberately no CLI/launcher.

Only derived NEW cycle prefixes are inspected/moved/ACL'd. Old payloads stay
at their original inodes/paths. Failed partial placement and all private
capture/shadow/witness evidence are retained, with no overwrite/copy/rollback.
"""
from contextlib import closing
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat

from collectors.okx.numeric_archive import sync_dir
from collectors.okx.venue_bars import require
from storage_manifest import read_release_manifest, release_manifest_path, write_release_manifest
from tools.okx_overnight import f_finish_f4_release as release
from tools.okx_overnight import n03_acl, n03_shadow as original

MIB = 1024**2


def pin(value):
    require(type(value) is str and re.fullmatch('[0-9a-f]{64}', value) is not None,
        'F4_PLACEMENT_EXACT_PIN')
    return value


def prefix(dataset, cycle):
    pin(cycle)
    require(dataset in release.CONTRACTS, 'F4_PLACEMENT_ONLY_QUALIFIED_FAMILIES')
    if dataset == 'okx_core_history_v1': base = 'crypto/okx/core_history/version=v1'
    elif dataset in {release.RFQ_ID, release.NITRO_ID}: base = 'crypto/okx/liquidity/version=v1'
    else:
        family = 'metrics' if dataset == release.METRICS_ID else 'ohlcv'
        base = f'crypto/okx/{family}/dataset={dataset}'
    return base+'/snapshot=f4-'+cycle


def signature(node):
    return [node.st_dev, node.st_ino, node.st_size, node.st_mtime_ns, node.st_ctime_ns,
        node.st_mode, node.st_uid, node.st_gid, node.st_nlink]


def rename_new_directory(source,target):
    """Linux atomic NOREPLACE; no racy check+rename or EXDEV/copy fallback."""
    import ctypes
    library=ctypes.CDLL(None,use_errno=True)
    require(hasattr(library,'renameat2'),'F4_PLACEMENT_LINUX_NOREPLACE_REQUIRED')
    rename=library.renameat2
    rename.argtypes=(ctypes.c_int,ctypes.c_char_p,ctypes.c_int,ctypes.c_char_p,ctypes.c_uint)
    rename.restype=ctypes.c_int
    if rename(-100,os.fsencode(source),-100,os.fsencode(target),1):
        error=ctypes.get_errno();raise OSError(error,os.strerror(error),str(target))


class Placement:
    """Mechanical single-manifest transaction used by an admitted controller.

    commit() does NOT authenticate native/user acceptance. The caller owns
    that independent gate and its actual terminal evidence, not a green JSON
    field. In particular placement/CAS success is never an updater certificate.
    """
    def __init__(self, storage, shadow, work, *, cycle, report, inventory_path,
            inventory_sha256, guard, charge):
        self.storage, self.shadow, self.work = map(Path, (storage, shadow, work))
        require(all(p.is_absolute() and p.resolve() == p and p.is_dir()
            for p in (self.storage, self.shadow, self.work))
            and all(not a.is_relative_to(b) for a in (self.storage,self.shadow,self.work)
                for b in (self.storage,self.shadow,self.work) if a != b)
            and len({self.storage,self.shadow,self.work}) == 3,
            'F4_PLACEMENT_DISTINCT_PHYSICAL_ROOTS')
        require(callable(guard) and callable(charge), 'F4_PLACEMENT_HOST_ADMISSION_AND_METER')
        self.guard, self.charge = guard, charge; self.cycle = pin(cycle)
        require(type(report) is dict and report.get('status') ==
            'F4_SIX_FAMILY_PRIVATE_READER_SHADOW_NOT_NATIVE_USER_OR_CAS_ACCEPTANCE'
            and all(report.get(k) is False for k in ('native_reader_tested','actual_users_tested',
                'manifest_changed','consumer_released','updater_commissioned')),
            'F4_PLACEMENT_PRIVATE_ASSEMBLY_NOT_ACCEPTANCE')
        self.input_pin = pin(report['input_manifest_sha256'])
        self.next_pin = pin(report['manifest_sha256'])
        self.previous = self.document(self.storage, self.input_pin)
        self.proposed = self.document(self.shadow, self.next_pin)
        self.catalogues = report['catalogues']; changes = report['changes']
        require(type(self.catalogues) is type(changes) is list
            and [{k:c[k] for k in ('dataset_id','next_reference')} for c in self.catalogues] == changes
            and release.compose(self.previous,self.catalogues,stamp=self.proposed['updated_at']) == self.proposed,
            'F4_PLACEMENT_EXACT_ORIGINAL_CATALOGUE_PROJECTION')
        self.prefixes = sorted({prefix(c['dataset_id'],cycle) for c in changes})
        self.catalogue_files = {}
        for change in self.catalogues:
            d = change['dataset_id']; root = prefix(d,cycle)
            name = '/bundle.json' if d == 'okx_core_history_v1' else '/release.json'
            require(change['next_reference']['path'] == root+name
                and change['catalog_reference']['path'] == root+f'/snapshots-{d}.jsonl',
                'F4_PLACEMENT_ONLY_FIXED_CYCLE_PREFIXES')
            ref=change['catalog_reference'];self.catalogue_files[ref['path']]=ref
        self.inventory_path = Path(inventory_path)
        self.inventory_pin = pin(inventory_sha256)
        require(self.inventory_path.is_absolute() and self.inventory_path.resolve() == self.inventory_path
            and self.inventory_path.is_file() and not self.inventory_path.is_symlink()
            and not any(self.inventory_path.is_relative_to(p) for p in (self.storage,self.shadow,self.work))
            and not any(Path(str(self.inventory_path)+s).exists() for s in ('-wal','-shm','-journal')),
            'F4_PLACEMENT_FROZEN_SEPARATE_ORIGINAL_INVENTORY')
        self.hash(self.inventory_path,self.inventory_pin,128*MIB)
        self.lock=None;self.witness=None;self.placed=False;self.committed=False;self.entered=False
        self.placement_attempted=False;self.cas_attempted=False

    def hash(self,path,expected,maximum):
        self.guard();node=path.lstat()
        require(path.resolve() == path and not path.is_symlink() and stat.S_ISREG(node.st_mode)
            and 0 < node.st_size <= maximum, 'F4_PLACEMENT_PHYSICAL_BOUNDED_FILE')
        original.content(path,pin(expected),before=node,guard=self.guard,
            charge=lambda n:self.charge('read_bytes',n))
        return node

    def document(self,root,expected):
        path=release_manifest_path(root);node=self.hash(path,expected,4*MIB)
        self.charge('read_bytes',node.st_size);doc=read_release_manifest(root)
        require(signature(path.lstat()) == signature(node), 'F4_PLACEMENT_MANIFEST_DRIFT')
        return doc

    def __enter__(self):
        require(not self.entered, 'F4_PLACEMENT_ENTER_ONCE')
        self.entered=True
        path=self.storage.parent/'state/locks/manifest__storage_release.lock'
        require(path.resolve() == path and path.is_file() and not path.is_symlink(),
            'F4_PLACEMENT_EXISTING_ORIGINAL_MANIFEST_LOCK')
        fd=os.open(path,os.O_RDWR|os.O_NOFOLLOW|os.O_NONBLOCK)
        try:
            node=os.fstat(fd)
            require(stat.S_ISREG(node.st_mode) and original.identity(node) == original.identity(path.lstat()),
                'F4_PLACEMENT_ORIGINAL_LOCK_INODE')
            fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            self.lock=os.fdopen(fd,'r+');fd=None
            require(self.document(self.storage,self.input_pin) == self.previous,
                'F4_PLACEMENT_NO_EXTERNAL_REPIN')
            return self
        except BaseException:
            self.__exit__(None,None,None)
            raise
        finally:
            if fd is not None:os.close(fd)

    def __exit__(self,*args):
        if self.witness is not None:self.witness.commit();self.witness.close();self.witness=None
        if self.lock is not None:self.lock.close();self.lock=None

    def locked(self):
        self.guard()
        require(self.lock is not None and not self.lock.closed,'F4_PLACEMENT_EXCLUSIVE_LOCK_REQUIRED')
        fcntl.flock(self.lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        path=self.storage.parent/'state/locks/manifest__storage_release.lock'
        require(original.identity(os.fstat(self.lock.fileno())) == original.identity(path.lstat()),
            'F4_PLACEMENT_LOCK_NOT_REPLACED')

    def nodes(self,root):
        # ONLY the <=5 explicit NEW prefixes, never the canonical market tree.
        total=0
        for name in self.prefixes:
            base=root/name
            for folder,dirs,files in os.walk(base,followlinks=False):
                self.guard()
                for path in [Path(folder),*[Path(folder)/n for n in sorted(files)]]:
                    node=path.lstat();total+=1
                    require(total <= 400000 and path.resolve() == path and not path.is_symlink()
                        and node.st_uid == os.getuid() == os.geteuid() == 1000
                        and (stat.S_ISREG(node.st_mode) or stat.S_ISDIR(node.st_mode)),
                        'F4_PLACEMENT_ONLY_NEW_BOBBY_REGULAR_NODES')
                    yield str(path.relative_to(root)),path,node
                require(all(not (Path(folder)/d).is_symlink() for d in dirs),
                    'F4_PLACEMENT_NO_SYMLINK_DIRECTORY')

    def place(self):
        self.locked();require(not self.placement_attempted,'F4_PLACEMENT_ONCE_NO_PARTIAL_RETRY')
        self.placement_attempted=True
        require(self.document(self.storage,self.input_pin) == self.previous,
            'F4_PLACEMENT_NO_EXTERNAL_REPIN')
        # Check EVERY target/device before any ACL or rename. No EXDEV fallback.
        for name in self.prefixes:
            source,target=self.shadow/name,self.storage/name
            require(source.resolve() == source and source.is_dir() and not source.is_symlink()
                and target.resolve() == target and not target.exists() and not target.is_symlink()
                and target.parent.is_dir() and target.parent.resolve() == target.parent
                and source.stat().st_dev == target.parent.stat().st_dev,
                'F4_PLACEMENT_NEW_PHYSICAL_SAME_DEVICE_TARGETS')
        self.hash(self.inventory_path,self.inventory_pin,128*MIB)
        witness=self.work/'placement-witness.sqlite'
        require(not witness.exists() and not witness.is_symlink(),'F4_PLACEMENT_NEW_WITNESS_ONLY')
        self.charge('output_bytes',128*1024);self.witness=sqlite3.connect(witness)
        self.witness.executescript('''PRAGMA synchronous=FULL; PRAGMA journal_mode=DELETE;
            PRAGMA cache_size=-2048; PRAGMA max_page_count=32768;
            CREATE TABLE nodes(path TEXT PRIMARY KEY,signature TEXT,acl_sha TEXT);
        ''')
        # Prove every prefix file comes from the ORIGINAL cycle inventory or
        # its exact newly projected catalogue, not an unrelated private file.
        with closing(sqlite3.connect(self.inventory_path.as_uri()+'?mode=ro&immutable=1',uri=True)) as db:
            db.execute('PRAGMA query_only=ON');db.execute('PRAGMA trusted_schema=OFF')
            db.execute('PRAGMA cache_size=-2048')
            db.set_progress_handler(lambda:(self.guard(),0)[1],10000)
            expected_files=len(self.catalogue_files)
            for name in self.prefixes:
                marker=name+'/'
                expected_files+=db.execute('SELECT count(*) FROM files WHERE substr(public,1,?)=?',
                    (len(marker),marker)).fetchone()[0]
            require(expected_files <= 200000,'F4_PLACEMENT_BOUNDED_NEW_FILE_COUNT')
            files=0
            for name,path,node in self.nodes(self.shadow):
                if stat.S_ISREG(node.st_mode):
                    if name in self.catalogue_files:ref=self.catalogue_files[name]
                    else:
                        row=db.execute('SELECT origin,sha,bytes FROM files WHERE public=?',(name,)).fetchall()
                        require(len(row) == 1 and row[0][0] == 'cycle',
                            'F4_PLACEMENT_NO_OLD_CANONICAL_INODE_OR_EXTRA_FILE')
                        ref=dict(sha256=row[0][1],bytes=row[0][2])
                    require(node.st_size == ref['bytes'],'F4_PLACEMENT_EXACT_INVENTORY_LENGTH')
                    self.hash(path,ref['sha256'],256*MIB);files+=1
                self.witness.execute('INSERT INTO nodes VALUES(?,?,NULL)',(name,json.dumps(signature(node))))
            require(files == expected_files and all((self.shadow/name).is_file()
                for name in self.catalogue_files), 'F4_PLACEMENT_ALL_INVENTORY_AND_PROJECTED_CATALOGUES')
        self.hash(self.inventory_path,self.inventory_pin,128*MIB);self.witness.commit()
        # ACLs only on the allowlist just authenticated. Old prefix directories
        # are already public and are NEVER widened or traversed for mutation.
        for name,path,node in self.nodes(self.shadow):
            row=self.witness.execute('SELECT signature FROM nodes WHERE path=?',(name,)).fetchone()
            require(row is not None and row[0] == json.dumps(signature(node)),
                'F4_PLACEMENT_NODE_CHANGED_BEFORE_ACL')
            n03_acl.grant_read(path,guard=self.guard)
            self.witness.execute('UPDATE nodes SET signature=?,acl_sha=? WHERE path=?',
                (json.dumps(signature(path.lstat())),hashlib.sha256(os.getxattr(path,n03_acl.NAME)).hexdigest(),name))
        self.witness.commit()
        for name in self.prefixes:
            self.locked();source,target=self.shadow/name,self.storage/name
            require(not target.exists() and not target.is_symlink(), 'F4_PLACEMENT_NO_TARGET_OVERWRITE')
            before=json.loads(self.witness.execute('SELECT signature FROM nodes WHERE path=?',(name,)).fetchone()[0])
            require(signature(source.lstat()) == before,'F4_PLACEMENT_ROOT_CHANGED_BEFORE_RENAME')
            rename_new_directory(source,target);sync_dir(target.parent);sync_dir(source.parent)
            after=signature(target.lstat())
            require(after[:4]+after[5:] == before[:4]+before[5:],
                'F4_PLACEMENT_RENAME_ONLY_ROOT_CTIME_MAY_CHANGE')
            self.witness.execute('UPDATE nodes SET signature=? WHERE path=?',(json.dumps(after),name))
        self.witness.commit();self.placed=True
        self.unchanged()
        return dict(status='F4_NEW_PREFIXES_INACTIVE_NOT_NATIVE_USER_ACCEPTANCE_OR_RELEASE',
            prefixes=self.prefixes,files=files,payload_copied=False,old_payload_rewritten=False,
            manifest_changed=False,consumer_released=False,updater_commissioned=False)

    def unchanged(self):
        self.locked();require(self.placed and self.witness is not None,'F4_PLACEMENT_COMPLETED_BEFORE_WITNESS')
        count=0
        for name,path,node in self.nodes(self.storage):
            row=self.witness.execute('SELECT signature,acl_sha FROM nodes WHERE path=?',(name,)).fetchone()
            require(row is not None and row[0] == json.dumps(signature(node))
                and row[1] == hashlib.sha256(os.getxattr(path,n03_acl.NAME)).hexdigest(),
                'F4_PLACEMENT_POST_ACL_WITNESS_CHANGED')
            count+=1
        require(count == self.witness.execute('SELECT count(*) FROM nodes').fetchone()[0],
            'F4_PLACEMENT_MISSING_OR_EXTRA_NODE')
        return count

    def commit(self):
        """CAS mechanics ONLY, after host actual-native/three-user shadow PASS.

        No generated document authenticates those caller-owned actual gates.
        Caller retains lock throughout place -> real probes -> commit -> post.
        A post failure retains the actual CAS, NEVER rolls a manifest back.
        """
        self.unchanged();require(not self.cas_attempted,'F4_PLACEMENT_NO_SECOND_CAS')
        require(self.document(self.storage,self.input_pin) == self.previous
            and self.document(self.shadow,self.next_pin) == self.proposed
            and release.compose(self.previous,self.catalogues,stamp=self.proposed['updated_at']) == self.proposed,
            'F4_PLACEMENT_FRESH_ORIGINAL_PROJECTION_BEFORE_CAS')
        self.cas_attempted=True
        if self.catalogues:
            self.charge('output_bytes',64*1024)
            write_release_manifest(self.storage,self.proposed)
            sync_dir(release_manifest_path(self.storage).parent)
        # Set BEFORE readback: a write/readback failure is an actual publication
        # with unknown post-state, never a permission to repeat or roll back.
        self.committed=True
        require(self.document(self.storage,self.next_pin) == self.proposed,
            'F4_PLACEMENT_ACTUAL_CAS_READBACK')
        return dict(status='F4_CAS_READBACK_REQUIRES_REAL_POST_USERS',previous_sha256=self.input_pin,
            manifest_sha256=self.next_pin,changed=bool(self.catalogues),
            real_post_users_required=True,consumer_released=False,updater_commissioned=False)
