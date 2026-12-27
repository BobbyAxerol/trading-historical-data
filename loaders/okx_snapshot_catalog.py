"""Read-only retained snapshot identities, authorized by ONE accepted manifest.

No glob/guessed paths, mutable private state, provider IO or alternate authority.
The optional immutable JSONL catalogue is streamed and fully hashed before a
historical reference is returned. Sorting hashes here is identity lookup only,
NOT market event/source chronology. Existing default/current reads are unchanged.
"""
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re

from storage_manifest import StorageCompatibilityError

FORMAT = 'hmd-okx-snapshot-catalog-jsonl-v1'
MAX_BYTES = 16*1024**2
MAX_ENTRIES = 65536
MAX_LINE = 4096


class SnapshotUnavailable(StorageCompatibilityError):
    pass


def require(ok, reason):
    if not ok:
        raise SnapshotUnavailable(reason)


def _json(line):
    def pairs(items):
        result = {}
        for key, value in items:
            require(key not in result, 'SNAPSHOT_CATALOG_DUPLICATE_JSON_KEY')
            result[key] = value
        return result
    try:
        return json.loads(line, object_pairs_hook=pairs)
    except (ValueError, UnicodeError) as exc:
        if isinstance(exc, SnapshotUnavailable):
            raise
        raise SnapshotUnavailable('SNAPSHOT_CATALOG_JSON') from exc


def reference(value):
    require(isinstance(value, dict) and set(value) == {'path','sha256'}
        and isinstance(value['path'], str) and 0 < len(value['path']) <= 512
        and '\\' not in value['path'] and not any(ord(c) < 32 for c in value['path'])
        and isinstance(value['sha256'], str) and re.fullmatch(r'[a-f0-9]{64}',value['sha256']),
        'INVALID_SNAPSHOT_REFERENCE')
    path = PurePosixPath(value['path'])
    require(path.parts and not path.is_absolute() and '..' not in path.parts and str(path) == value['path'],
            'SNAPSHOT_REFERENCE_ESCAPE')
    return dict(value)


def header(dataset_id, contract):
    return dict(schema_version=1, format=FORMAT, dataset_id=dataset_id, loader_contract=contract)


def descriptor(value):
    require(isinstance(value,dict) and set(value) == {'path','sha256','bytes','entries','format'}
        and value['format'] == FORMAT and type(value['bytes']) is int and 0 < value['bytes'] <= MAX_BYTES
        and type(value['entries']) is int and 1 <= value['entries'] <= MAX_ENTRIES,
        'INVALID_SNAPSHOT_CATALOG_DESCRIPTOR')
    reference({k:value[k] for k in ('path','sha256')})
    return dict(value)


def scan_catalog(root, ref, *, dataset_id, contract, visit=lambda item: None):
    """Visit untrusted bounded records; trust them ONLY after full return.

    A builder may stage private metadata from the callback but must not publish
    it before this full SHA/EOF check succeeds. A reader retains at most its
    single matching reference, not the entire catalogue.
    """
    try:
        return _scan_catalog(root,ref,dataset_id=dataset_id,contract=contract,visit=visit)
    except OSError as exc:
        raise SnapshotUnavailable('SNAPSHOT_CATALOG_IO_UNAVAILABLE') from exc


def _scan_catalog(root, ref, *, dataset_id, contract, visit):
    descriptor(ref)
    identity = reference({k:ref[k] for k in ('path','sha256')})
    root = Path(root).resolve(strict=True)
    path = root/identity['path']
    require(path.resolve().is_relative_to(root), 'SNAPSHOT_CATALOG_ESCAPE')
    for node in (path,*path.parents):
        if node == root:
            break
        require(not node.is_symlink(), 'SNAPSHOT_CATALOG_SYMLINK')
    def signature():
        st = path.stat()
        return st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns
    before = signature()
    require(before[2] == ref['bytes'], 'SNAPSHOT_CATALOG_SIZE')
    digest, total, count, previous = hashlib.sha256(),0,0,''
    with path.open('rb') as stream:
        st = os.fstat(stream.fileno())
        require((st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns) == before,
                'SNAPSHOT_CATALOG_OPEN_CHANGED')
        while True:
            line = stream.readline(MAX_LINE+1)
            if not line:
                break
            total += len(line); digest.update(line)
            require(len(line) <= MAX_LINE and total <= ref['bytes'] and line.endswith(b'\n'),
                    'SNAPSHOT_CATALOG_LINE_OR_BYTE_CAP')
            value = _json(line)
            if count == 0:
                require(isinstance(value,dict) and type(value.get('schema_version')) is int
                    and value == header(dataset_id,contract), 'SNAPSHOT_CATALOG_DATASET_OR_CONTRACT')
            else:
                item = reference(value)
                require(item['sha256'] > previous, 'SNAPSHOT_CATALOG_ORDER_OR_DUPLICATE')
                previous = item['sha256']
                require(count <= ref['entries'], 'SNAPSHOT_CATALOG_ENTRY_CAP')
                visit(item)
            count += 1
    require(count == ref['entries']+1 and total == ref['bytes'] and digest.hexdigest() == ref['sha256']
        and signature() == before, 'SNAPSHOT_CATALOG_FULL_HASH_OR_EOF')
    return dict(entries=count-1, bytes=total, sha256=digest.hexdigest())


def select_reference(root, entry, *, contract, snapshot_id=None):
    current = reference(entry.get('release_index_reference'))
    if snapshot_id is None or snapshot_id == current['sha256']:
        return current
    require(isinstance(snapshot_id,str) and re.fullmatch(r'[a-f0-9]{64}',snapshot_id),
            'INVALID_SNAPSHOT_ID')
    require('snapshot_catalog_reference' in entry, 'SNAPSHOT_NOT_RETAINED_BY_ACCEPTED_MANIFEST')
    found = None
    current_seen = False
    def visit(item):
        nonlocal found,current_seen
        if item == current:
            current_seen = True
        if item['sha256'] == snapshot_id:
            found = item
    scan_catalog(root,entry['snapshot_catalog_reference'],dataset_id=entry['dataset_id'],contract=contract,visit=visit)
    require(current_seen, 'SNAPSHOT_CATALOG_MISSING_CURRENT')
    require(found is not None, 'SNAPSHOT_NOT_RETAINED_BY_ACCEPTED_MANIFEST')
    return found
