"""Six-family PRIVATE release composition, never acceptance or CAS authority.

The admitted host must authenticate terminal/source/ledgers, both real users
and the entire remaining budget independently. Reuse the original catalogue
projector and hash/inode-link primitives; never sequentially project proofs
bound to a different manifest, copy payloads, follow latest or publish private
control paths. Nothing here starts workers, grants ACLs or writes canonical.
"""
from contextlib import closing
from copy import deepcopy
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
import sqlite3

from collectors.okx.catalog import strict_json
from collectors.okx.numeric_archive import sync_dir
from collectors.okx.snapshot_catalog import stage_catalog, project_advance
from collectors.okx.venue_bars import require
from loaders.okx_history import CONTRACT as CORE_CONTRACT
from loaders.okx_liquidity import CONTRACT as LIQUIDITY_CONTRACT, RFQ_ID, NITRO_ID
from loaders.okx_venue import CONTRACT as VENUE_CONTRACT, OHLCV_ID, METRICS_ID, DAILY_ID
from storage_manifest import (read_release_manifest, release_manifest_path,
    validate_accepted_release_manifest)
from tools.okx_overnight import n03_shadow as original

MIB = 1024**2
CONTRACTS = {'okx_core_history_v1': CORE_CONTRACT, OHLCV_ID: VENUE_CONTRACT,
    METRICS_ID: VENUE_CONTRACT, DAILY_ID: VENUE_CONTRACT,
    RFQ_ID: LIQUIDITY_CONTRACT, NITRO_ID: LIQUIDITY_CONTRACT}
HOST_PATH = re.compile(r'(?:^|[\s\"\'=])/(?:home|srv|mnt|root|tmp|proc|run|var|etc|dev|output|canonical|source\.zip)(?:/|$)')


def public_json(raw):
    """Refuse, not silently scrub, private control data before any public link.

    Detailed native receipts stay private. A publisher must deliberately build
    an authenticated public proof if a private receipt contains control paths.
    API paths such as /api/v5/... and canonical relative paths are not host IO.
    """
    require(type(raw) is bytes and 0 < len(raw) <= 16*MIB, 'F4_RELEASE_PUBLIC_JSON_BOUND')
    body = strict_json(raw); stack = [(body, 0)]; seen = 0
    while stack:
        value, depth = stack.pop(); seen += 1
        require(depth <= 32 and seen <= 1000000, 'F4_RELEASE_PUBLIC_JSON_COMPLEXITY')
        if type(value) is dict:
            require(all(type(k) is str and not (k.startswith('private_')
                and k.endswith(('_path', '_root', '_shadow'))) for k in value),
                'F4_RELEASE_PRIVATE_CONTROL_KEY')
            stack.extend((v, depth+1) for v in value.values())
        elif type(value) is list:
            stack.extend((v, depth+1) for v in value)
        elif type(value) is str:
            require(HOST_PATH.search(value) is None and not value.startswith('file:'),
                'F4_RELEASE_PRIVATE_HOST_PATH')
        else:
            require(type(value) in {int, bool, type(None)}, 'F4_RELEASE_EXACT_PUBLIC_JSON_TYPES')
    return body


def _changes(previous, changes):
    validate_accepted_release_manifest(previous)
    require(type(changes) is list and len(changes) <= 6 and all(type(c) is dict for c in changes),
        'F4_RELEASE_BOUNDED_EXPLICIT_CHANGES')
    ids = [c.get('dataset_id') for c in changes]
    require(all(type(i) is str and i in CONTRACTS for i in ids) and len(set(ids)) == len(ids),
        'F4_RELEASE_ONLY_SIX_UNIQUE_QUALIFIED_FAMILIES')
    entries = {v['dataset_id']: v for v in previous['datasets']}
    require(len(entries) == len(previous['datasets']) and set(CONTRACTS) <= set(entries),
        'F4_RELEASE_ALL_SIX_EXISTING_DATASETS_NO_SHRINK')
    selected = {c['dataset_id']: c for c in changes}
    require((RFQ_ID in selected) == (NITRO_ID in selected), 'F4_RELEASE_SHARED_LOCATOR_BOTH_OR_NEITHER')
    if RFQ_ID in selected:
        require(selected[RFQ_ID]['next_reference'] == selected[NITRO_ID]['next_reference']
            and entries[RFQ_ID]['release_index_reference'] == entries[NITRO_ID]['release_index_reference'],
            'F4_RELEASE_ONE_OLD_AND_NEW_SHARED_LIQUIDITY_POINTER')
    return entries


def compose(previous, changes, *, stamp):
    """Pure projection. ALL original proofs bind SAME original manifest.

    Project each entry independently using the ORIGINAL verifier, then merge
    only that validated entry. Dataset order and all unrelated fields survive.
    An all-IDLE cycle is an exact no-op, including updated_at.
    """
    entries = _changes(previous, changes); result = deepcopy(previous)
    require(type(stamp) is str and 0 < len(stamp) <= 64, 'F4_RELEASE_EXPLICIT_UPDATE_STAMP')
    for change in changes:
        require(set(change) == {'dataset_id', 'next_reference', 'catalog_reference', 'catalog_evidence'},
            'F4_RELEASE_EXACT_CATALOGUE_CHANGE')
        dataset = change['dataset_id']
        projected = project_advance(previous, dataset_id=dataset, contract=CONTRACTS[dataset],
            expected_current_sha256=entries[dataset]['release_index_reference']['sha256'],
            next_reference=change['next_reference'], catalog_reference=change['catalog_reference'],
            catalog_evidence=change['catalog_evidence'], stamp=stamp)
        position = next(i for i, v in enumerate(previous['datasets']) if v['dataset_id'] == dataset)
        result['datasets'][position] = deepcopy(projected['datasets'][position])
    if changes: result['updated_at'] = stamp
    return validate_accepted_release_manifest(result)


def stage_catalogues(storage, shadow, scratch, changes, *, manifest_sha256, stamp, guard, charge):
    """Original on-disk catalogues -> private same-device reader shadow.

    The shadow already contains authenticated descriptor/payload/proof files;
    this function neither accepts them nor installs a manifest, ACL or release.
    Each catalogue gets its own path even for a shared liquidity descriptor.
    """
    storage, shadow, scratch = map(Path, (storage, shadow, scratch))
    require(all(p.is_absolute() and p.resolve() == p for p in (storage, shadow, scratch))
        and storage.is_dir() and shadow.is_dir() and not scratch.exists()
        and not shadow.is_relative_to(storage) and not scratch.is_relative_to(storage)
        and not scratch.is_relative_to(shadow) and not shadow.is_relative_to(scratch),
        'F4_RELEASE_DISTINCT_PHYSICAL_SHADOW_AND_SCRATCH')
    manifest = release_manifest_path(storage); before = manifest.stat()
    original.content(manifest, manifest_sha256, before=before, guard=guard,
        charge=lambda n: charge('read_bytes', n))
    previous = read_release_manifest(storage); entries = _changes(previous, changes)
    require(all(set(c) == {'dataset_id', 'next_reference'} for c in changes),
        'F4_RELEASE_EXACT_INPUT_CHANGES')
    guard(); scratch.mkdir(mode=0o700); finished = []
    for change in changes:
        dataset, ref = change['dataset_id'], change['next_reference']
        name = original.relative(ref['path']); path = shadow/name
        require(path.resolve() == path and path.is_file() and not path.is_symlink(),
            'F4_RELEASE_NEW_DESCRIPTOR_ALREADY_IN_SHADOW')
        node = path.stat(); require(0 < node.st_size <= 4*MIB, 'F4_RELEASE_DESCRIPTOR_BOUND')
        original.content(path, ref['sha256'], before=node, guard=guard,
            charge=lambda n: charge('read_bytes', n))
        charge('read_bytes', node.st_size); public_json(path.read_bytes())
        proof = stage_catalog(storage, scratch/dataset, manifest_sha256=manifest_sha256,
            dataset_id=dataset, contract=CONTRACTS[dataset],
            expected_current_sha256=entries[dataset]['release_index_reference']['sha256'],
            next_reference=ref, guard=guard)
        name = str(PurePosixPath(name).parent/f'snapshots-{dataset}.jsonl')
        source = scratch/dataset/proof['path']; node = source.stat()
        original.content(source, proof['sha256'], before=node, guard=guard,
            charge=lambda n: charge('read_bytes', n))
        target = shadow/name
        original.link(source, node, target)
        sync_dir(target.parent)
        charge('output_bytes', proof['bytes'])
        finished.append(dict(dataset_id=dataset, next_reference=ref, catalog_evidence=proof,
            catalog_reference=dict(path=name, **{k: proof[k] for k in ('sha256', 'bytes', 'entries', 'format')})))
    original.content(manifest, manifest_sha256, before=before, guard=guard,
        charge=lambda n: charge('read_bytes', n))
    return compose(previous, finished, stamp=stamp), finished


class Inventory:
    """Bounded on-disk explicit inventory; NOT a source-root authority grant.

    The host supplies already authenticated source roots, file pins and exact
    ownership routes. No rglob, mutable-journal discovery or fallback guessing.
    Even identical bytes at a conflicting origin are refused, not adopted.
    """
    def __init__(self, path, roots, *, guard, charge, maximum=200000):
        self.path = Path(path); self.roots = {k: Path(v) for k, v in roots.items()}
        require(type(maximum) is int and 0 < maximum <= 200000 and self.roots
            and all(type(k) is str and k for k in roots)
            and self.path.is_absolute() and self.path.parent.resolve() == self.path.parent
            and not self.path.exists() and not self.path.is_symlink()
            and all(p.is_absolute() and p.resolve() == p and p.is_dir()
                and not self.path.is_relative_to(p) for p in self.roots.values()),
            'F4_RELEASE_PRIVATE_NEW_BOUNDED_INVENTORY')
        self.guard, self.charge, self.maximum = guard, charge, maximum
        guard(); charge('output_bytes', 64*1024); self.db = sqlite3.connect(self.path)
        self.db.executescript('''PRAGMA page_size=4096; PRAGMA journal_mode=DELETE;
            PRAGMA synchronous=FULL; PRAGMA max_page_count=32768;
            PRAGMA cache_size=-2048; PRAGMA temp_store=FILE;
            CREATE TABLE files(public TEXT PRIMARY KEY,origin TEXT,relative TEXT,
                sha TEXT,bytes INTEGER,role TEXT);
            CREATE TABLE directories(path TEXT PRIMARY KEY);
        ''')
        self.count = 0; self.closed = False; self.staged = False

    def close(self):
        if not self.closed:
            # Preserve even a failed partial inventory, never roll its accepted
            # path/pin evidence back merely because the context is leaving.
            try: self.db.commit()
            finally: self.db.close(); self.closed = True
    def __enter__(self): return self
    def __exit__(self, *args): self.close()

    def add(self, public, *, origin, relative, sha256, length, role):
        self.guard(); require(not self.closed and not self.staged, 'F4_RELEASE_INVENTORY_OPEN')
        original.relative(public); original.relative(relative)
        require(PurePosixPath(public).parts and len(PurePosixPath(public).parts) <= 24
            and PurePosixPath(relative).parts,
            'F4_RELEASE_FILE_NOT_ROOT')
        require(origin in self.roots and role in {'payload', 'index', 'descriptor', 'proof', 'catalogue'}
            and type(sha256) is str and re.fullmatch('[0-9a-f]{64}', sha256) is not None
            and type(length) is int and 0 < length <= (64 if role == 'payload' else 256)*MIB,
            'F4_RELEASE_EXACT_BOUNDED_FILE_REFERENCE')
        require(not public.endswith(('-wal', '-shm', '-journal', '.partial')),
            'F4_RELEASE_NO_MUTABLE_JOURNAL_SIDECAR')
        row = (public, origin, relative, sha256, length, role)
        old = self.db.execute('SELECT * FROM files WHERE public=?', (public,)).fetchone()
        if old is not None:
            require(old == row, 'F4_RELEASE_IMMUTABLE_PUBLIC_PATH_OR_ORIGIN_CONFLICT'); return
        require(self.count < self.maximum, 'F4_RELEASE_INVENTORY_ENTRY_CAP')
        # Reserve conservative SQLite metadata, not imaginary copied payload.
        self.charge('output_bytes', 16*1024)
        self.db.execute('INSERT INTO files VALUES (?,?,?,?,?,?)', row); self.count += 1

    def index_parts(self, ref, *, origin, kind, resolve):
        """Read original immutable index parts, fixed SQL / 64-row batches.

        resolve(public_path) returns the host-frozen (origin, relative) route.
        Source/root authentication remains an independent host obligation.
        """
        self.guard(); require(not self.closed and not self.staged and origin in self.roots
            and kind in {'venue', 'liquidity'}, 'F4_RELEASE_ORIGINAL_INDEX_KIND')
        path, before = original.physical(self.roots[origin], ref['relative'],
            length=ref['bytes'], maximum=256*MIB)
        require(all(not Path(str(path)+suffix).exists() for suffix in ('-wal', '-shm', '-journal')),
            'F4_RELEASE_INDEX_MUST_BE_CLOSED_IMMUTABLE')
        def check():
            original.content(path, ref['sha256'], before=before, guard=self.guard,
                charge=lambda n: self.charge('read_bytes', n))
        check(); total = rows = size = 0
        with closing(sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1', uri=True, timeout=1)) as db:
            db.execute('PRAGMA query_only=ON'); db.execute('PRAGMA trusted_schema=OFF')
            db.execute('PRAGMA cache_size=-2048'); db.execute('PRAGMA temp_store=FILE')
            db.set_progress_handler(lambda: (self.guard(), 0)[1], 10000)
            require(db.execute("SELECT type FROM sqlite_master WHERE name='parts'").fetchall() == [('table',)]
                and {'path', 'sha', 'bytes', 'rows'} <= {r[1] for r in db.execute('PRAGMA table_info(parts)')},
                'F4_RELEASE_ORIGINAL_PARTS_TABLE_NOT_VIEW')
            self.charge('read_bytes', ref['bytes'])
            cursor = db.execute('SELECT path,sha,bytes,rows FROM parts ORDER BY rowid')
            while True:
                batch = cursor.fetchmany(64)
                if not batch: break
                self.guard()
                for name, pin, length, count in batch:
                    require(type(count) is int and count > 0 and total < self.maximum,
                        'F4_RELEASE_EXACT_POSITIVE_PART_ROWS_AND_CAP')
                    source, relative = resolve(original.relative(name))
                    self.add(name, origin=source, relative=relative, sha256=pin, length=length, role='payload')
                    total += 1; rows += count; size += length
        check()
        return dict(parts=total, rows=rows, payload_bytes=size)

    def stage(self, destination):
        """Hash EVERY selected file then link exact inode, no copy/ACL/CAS.

        Intentional ctime changes from links precede final host ACL/witnesses.
        A failed/partial shadow is retained; never rerun or overwrite it here.
        """
        destination = Path(destination); self.guard()
        require(not self.closed and not self.staged and self.count > 0
            and destination.is_absolute() and destination.parent.resolve() == destination.parent
            and not destination.exists() and not destination.is_symlink()
            and not self.path.is_relative_to(destination)
            and all(not destination.is_relative_to(p) and not p.is_relative_to(destination)
                and destination.parent.stat().st_dev == p.stat().st_dev for p in self.roots.values()),
            'F4_RELEASE_NEW_SEPARATE_SAME_DEVICE_SHADOW')
        self.staged = True; self.db.commit(); destination.mkdir(mode=0o700)
        inventory = hashlib.sha256(); files = size = 0
        for name, origin, relative, pin, length, role in self.db.execute('SELECT * FROM files ORDER BY public'):
            self.guard(); path, before = original.physical(self.roots[origin], relative,
                length=length, maximum=256*MIB)
            original.content(path, pin, before=before, guard=self.guard,
                charge=lambda n: self.charge('read_bytes', n))
            if role in {'descriptor', 'proof'}:
                require(length <= (4 if role == 'descriptor' else 16)*MIB, 'F4_RELEASE_PUBLIC_JSON_BOUND')
                self.charge('read_bytes', length); public_json(path.read_bytes())
            target = destination/name; target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            parent = target.parent
            while parent != destination:
                self.db.execute('INSERT OR IGNORE INTO directories VALUES (?)',
                    (str(parent.relative_to(destination)),))
                parent = parent.parent
            original.link(path, before, target); files += 1; size += length
            inventory.update(json.dumps([name, pin, length, role], separators=(',', ':')).encode()+b'\n')
        require(files == self.count, 'F4_RELEASE_FULL_EXACT_INVENTORY_COUNT')
        self.db.commit()
        for (name,) in self.db.execute('SELECT path FROM directories ORDER BY length(path) DESC,path'):
            self.guard(); sync_dir(destination/name)
        sync_dir(destination)
        return dict(status='F4_PRIVATE_HASHED_INODE_SHADOW_NOT_ACCEPTANCE_OR_RELEASE', files=files,
            referenced_bytes=size, inventory_sha256=inventory.hexdigest(), payload_copied=False,
            manifest_changed=False, consumer_released=False, provider_requests=0, raw_deleted=0)
