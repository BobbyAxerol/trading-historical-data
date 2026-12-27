"""Packet R offline primitives. No fetch, source rewrite, pruning or auto-repin.

The host owns locks, volume/health guards and the reviewed worker boundary.
All publication is additive compare-and-swap after actual shadow acceptance.
"""
from __future__ import annotations

import copy
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import zipfile

from storage_manifest import read_release_manifest, write_release_manifest
from .derivative_release import (
    DATASET_ID, MAX_METADATA, MAX_STREAM_PUBLIC, _body, _path, _require,
    additive_manifest, document_pins, public_document, plan_release,
)
from .numeric_archive import atomic_json, sha, sync_dir

GIB = 1024**3
REQUIRED_READER = {'data_loader.py', 'storage_manifest.py',
    'loaders/okx_derivative_books.py', 'loaders/okx_options.py', 'loaders/okx_replay.py'}


def plan_digest(plan):
    return hashlib.sha256(_body(plan)).hexdigest()


def reader_artifact(path, expected_sha256, *, source_root=None):
    """Reuse the accepted rc8 candidate; no package/image rebuild or install."""
    path = Path(path)
    _require(not path.is_symlink() and stat.S_ISREG(path.stat().st_mode)
             and path.stat().st_size <= 2*1024**2, 'invalid reader artifact')
    _require(sha(path) == expected_sha256, 'reader wheel hash changed')
    _require(path.name == 'primus_historical_market_data-0.1.0rc8-py3-none-any.whl', 'wrong reader wheel')
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
        _require(len(names) == len(set(names)) and len(names) <= 128, 'duplicate/unbounded wheel paths')
        modules = {}
        for info in archive.infolist():
            name = info.filename
            _require(not Path(name).is_absolute() and '..' not in Path(name).parts
                     and '\\' not in name and info.file_size <= 1024**2, 'unsafe wheel member')
            if name.endswith('.py'):
                _require(name in {'data_loader.py', 'storage_manifest.py'}
                         or name.startswith(('loaders/', 'primus/')), 'unexpected reader module')
                body = archive.read(name)
                modules[name] = hashlib.sha256(body).hexdigest()
                if source_root is not None:
                    _require(_path(Path(source_root).resolve(), name).read_bytes() == body,
                             'current reader source differs from pinned wheel: '+name)
        _require(REQUIRED_READER <= set(modules), 'native reader modules missing')
        metadata = archive.read('primus_historical_market_data-0.1.0rc8.dist-info/METADATA').decode()
        _require('\nVersion: 0.1.0rc8\n' in '\n'+metadata, 'wheel metadata version mismatch')
    return dict(filename=path.name, sha256=expected_sha256, bytes=path.stat().st_size,
                version='0.1.0rc8', modules=modules,
                module_tree_sha256=hashlib.sha256(_body(modules)).hexdigest(),
                reused_existing_artifact=True, consumer_environment_modified=False)


def prepare_plan(candidate_root, previous, *, release_id, planned_at, artifact,
                 stream_documents=False, guard=lambda: None):
    """Pure plan; refuses incomplete production or synthetic candidates alike."""
    result = plan_release(candidate_root, previous, release_id=release_id, planned_at=planned_at,
                          stream_documents=stream_documents, guard=guard)
    result['artifact'] = copy.deepcopy(artifact)
    prefix = result['entry']['canonical_components'][0]
    result['entry'].update(reader_artifact_reference=dict(path=prefix+'/'+artifact['filename'],
                            sha256=artifact['sha256']), reader_version=artifact['version'],
                            reader_module_tree_sha256=artifact['module_tree_sha256'])
    result['documents'][prefix+'/reader-artifact.json'] = copy.deepcopy(artifact)
    result['proposed_manifest'] = additive_manifest(previous, result['entry'], planned_at=planned_at)
    result['proposed_manifest_sha256'] = hashlib.sha256(_body(result['proposed_manifest'])+b'\n').hexdigest()
    result['metadata_bytes'] = sum(p['bytes'] for p in document_pins(result).values())
    _require(result['metadata_bytes'] <= (MAX_STREAM_PUBLIC if stream_documents else MAX_METADATA), 'public metadata cap')
    return result


def stage_release(candidate_root, shadow, plan, wheel, *, guard):
    """One private same-filesystem shadow, no Parquet copy/re-encoding."""
    guard()
    candidate_root, shadow = Path(candidate_root).resolve(), Path(shadow)
    _require(not shadow.exists() and not shadow.is_symlink(), 'shadow already exists; retain, never overwrite')
    shadow.mkdir(parents=True)
    _require(candidate_root.stat().st_dev == shadow.stat().st_dev, 'same filesystem required')
    for item in plan['part_links']:
        guard()
        source = _path(candidate_root, item['source_relative'])
        _require(stat.S_ISREG(source.stat().st_mode) and source.stat().st_size == item['bytes'], 'source part drift')
        target = _path(shadow.resolve(), item['target_relative'])
        target.parent.mkdir(parents=True, exist_ok=True)
        os.link(source, target)
        _require(source.samefile(target), 'part was copied, not hardlinked')
    for relative in document_pins(plan):
        guard()
        target = _path(shadow.resolve(), relative)
        target.parent.mkdir(parents=True, exist_ok=True)
        doc = public_document(plan, relative, candidate_root=candidate_root)
        atomic_json(target, doc)
        del doc
    prefix = plan['entry']['canonical_components'][0]
    _require(sha(wheel) == plan['artifact']['sha256'], 'reader wheel changed before staging')
    shutil.copyfile(wheel, shadow/prefix/plan['artifact']['filename'])
    write_release_manifest(shadow, plan['proposed_manifest'])
    _require(sha(shadow/'_primus_metadata/release_manifest.json') == plan['proposed_manifest_sha256'], 'shadow manifest drift')
    sync_dir(shadow/prefix)


def verify_stage(shadow, plan, *, guard, hash_budget=64*GIB):
    """Rehash every exact payload; bounded Parquet footer/schema inspection.

    All-group logical readback already belongs to pinned native acceptance.
    Rehashing binds that proof to these exact immutable bytes, without parsing
    raw again or scanning every historic event into Python a second time.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq
    from .numeric_archive import schema_for
    shadow = Path(shadow).resolve()
    # Parquet's compliant nested-list writer stores 'element', whereas the
    # Arrow constructor calls that child 'item'. Preserve every type,
    # nullability and metadata byte; normalize ONLY this physical child name.
    source_schema = schema_for('i64')
    expected_schema = pa.schema([
        pa.field(f.name, pa.list_(pa.field('element', f.type.value_type,
                   nullable=f.type.value_field.nullable)), nullable=f.nullable, metadata=f.metadata)
        if f.name in {'bids','asks'} else f for f in source_schema
    ], metadata=source_schema.metadata)
    hashed = rows = groups = 0
    before_stats = {}
    for item in plan['part_links']:
        path = _path(shadow, item['target_relative'])
        before = path.stat()
        _require(stat.S_ISREG(before.st_mode) and before.st_size == item['bytes'], 'part type/size drift')
        h = hashlib.sha256()
        with path.open('rb') as stream:
            while True:
                guard()
                block = stream.read(1024**2)
                if not block: break
                hashed += len(block)
                _require(hashed <= hash_budget, 'full payload read budget exceeded')
                h.update(block)
        _require(h.hexdigest() == item['sha256'], 'full payload hash mismatch')
        key = Path(item['source_relative']).parts[1]
        prefix = plan['entry']['canonical_components'][0]
        day = public_document(plan, prefix+'/indexes/'+key+'.json', staged_root=shadow)
        with pq.ParquetFile(path) as reader:
            _require(reader.schema_arrow.equals(expected_schema, check_metadata=True), 'Parquet schema mismatch')
            _require(reader.metadata.num_rows == day['rows']
                     and reader.num_row_groups == len(day['groups']), 'footer rows/groups mismatch')
            for index, expected in enumerate(day['groups']):
                _require(reader.metadata.row_group(index).num_rows == expected['rows']
                         and 0 < expected['arrow_bytes'] <= 8*1024**2, 'row-group metadata/bound mismatch')
            rows += reader.metadata.num_rows
            groups += reader.num_row_groups
        after = path.stat()
        signature = lambda s:(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns)
        _require(signature(before) == signature(after), 'part changed during acceptance')
        before_stats[item['target_relative']] = list(signature(after))
        del day
    _require(len(plan['part_links']) == 60 and rows == plan['rows'], 'exact60/footer totals mismatch')
    return dict(status='EXACT60_HASH_FOOTER_SCHEMA_PASS', verified_parts=60,
                hashed_bytes=hashed, footer_rows=rows, row_groups=groups, part_stats=before_stats,
                plan_sha256=plan_digest(plan), wheel_sha256=plan['artifact']['sha256'])


def acceptance_ready(report, plan):
    _require(report.get('status') == 'R_INSTALLED_SHADOW_ACCEPTANCE_PASS'
             and report.get('verified_parts') == 60 and report.get('footer_rows') == plan['rows']
             and report.get('plan_sha256') == plan_digest(plan)
             and report.get('wheel_sha256') == plan['artifact']['sha256']
             and report.get('installed_reader_verified') is True
             and report.get('legacy_tests_passed') is True
             and report.get('skipped') == 0, 'actual R acceptance missing/changed')
    smokes = report.get('public_reader_smokes', [])
    from loaders.okx_derivative_books import derivative_identity
    _require(len(smokes) == 3 and all(s.get('status') == 'PASS_INSTALLED_PUBLIC_READER'
                 and type(s.get('rows')) is int and s['rows'] > 0 for s in smokes), 'R reader smokes missing')
    rights = set()
    for smoke in smokes:
        identity = derivative_identity(smoke['instrument'])
        _require(identity is not None, 'unexpected smoke instrument')
        rights.add(identity['option_right'] or 'DELIVERY')
        if identity['inst_type'] == 'OPTION':
            _require(smoke.get('asof_quote') == 'PASS' and smoke.get('quote_rows') == smoke['rows'], 'observed BBO smoke missing')
    _require(rights == {'C','P','DELIVERY'}, 'missing C/P/delivery smoke')


def publication_rename_paths(shadow, storage_root, prefix, namespace=None):
    """Exact physical aliases only; never a cross-device copy fallback."""
    shadow, storage_root = Path(shadow).resolve(), Path(storage_root).resolve()
    staged, destination = _path(shadow, prefix), _path(storage_root, prefix)
    if namespace is None:
        return staged, destination
    physical_shadow, physical_storage = map(lambda p:Path(p).absolute(), namespace)
    _require(not physical_shadow.is_symlink() and not physical_storage.is_symlink()
             and physical_shadow.samefile(shadow) and physical_storage.samefile(storage_root),
             'rename namespace does not bind exact shadow/storage roots')
    source = _path(physical_shadow.resolve(), prefix)
    target = _path(physical_storage.resolve(), prefix)
    _require(source.samefile(staged) and target.parent.samefile(destination.parent)
             and not target.exists(), 'rename namespace destination drift')
    return source, target


def publish(shadow, candidate_root, storage_root, plan, acceptance, *,
            expected_manifest_sha256, guard, grant_readers, prerelease_reader_check,
            rename_namespace=None):
    """Caller holds heavy AND manifest locks. No rollback/replace on failure.

    A pre-CAS failure may retain an unreferenced immutable destination. Never
    delete it, pretend it was published or overwrite an advancing manifest.
    """
    acceptance_ready(acceptance, plan)
    shadow, candidate_root, storage_root = map(lambda p:Path(p).resolve(), (shadow,candidate_root,storage_root))
    authority = storage_root/'_primus_metadata/release_manifest.json'
    guard()
    _require(sha(authority) == expected_manifest_sha256, 'canonical CAS drift; no overwrite/repin')
    current = read_release_manifest(storage_root)
    planned = copy.deepcopy(plan['proposed_manifest'])
    _require(additive_manifest(current, plan['entry'], planned_at=planned['updated_at']) == planned,
             'proposal would mutate existing datasets/build authority')
    _require(sha(shadow/'_primus_metadata/release_manifest.json') == plan['proposed_manifest_sha256'], 'shadow manifest changed')
    for name, expected in plan['source_pins'].items():
        _require(sha(_path(candidate_root,name)) == expected, 'source evidence changed before publish')
    for relative, pin in document_pins(plan).items():
        guard()
        path = _path(shadow, relative)
        _require(path.stat().st_size == pin['bytes'] and sha(path) == pin['sha256'], 'staged public metadata changed')
    for item in plan['part_links']:
        part = _path(shadow,item['target_relative'])
        s = part.stat()
        _require(part.samefile(_path(candidate_root,item['source_relative']))
                 and [s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns]
                     == acceptance['part_stats'][item['target_relative']], 'accepted part identity/stat changed')
    prefix = plan['entry']['canonical_components'][0]
    staged = _path(shadow,prefix)
    _require(sha(staged/plan['artifact']['filename']) == plan['artifact']['sha256'], 'staged wheel changed')
    destination = _path(storage_root,prefix)
    _require(not destination.exists() and not destination.is_symlink(), 'immutable destination exists')
    guard()
    destination.parent.mkdir(parents=True, exist_ok=True)
    _require(staged.stat().st_dev == destination.parent.stat().st_dev, 'same volume rename required')
    # Separate bind mounts of ONE device reject rename(EXDEV). The guarded
    # backing namespace must prove both inode identities before the move.
    rename_source, rename_destination = publication_rename_paths(shadow, storage_root, prefix, rename_namespace)
    grant_readers(staged, destination.parent)
    # ACLs change ctime on shared parts. Acceptance stats were checked BEFORE
    # this explicitly scoped operation; content/mtime/size/inodes are preserved.
    os.rename(rename_source,rename_destination)
    sync_dir(destination.parent)
    prerelease_reader_check(destination)
    guard()
    _require(sha(authority) == expected_manifest_sha256, 'canonical CAS drift after ACL checks')
    write_release_manifest(storage_root,planned)
    sync_dir(authority.parent)
    _require(sha(authority) == plan['proposed_manifest_sha256'], 'manifest serialization drift')
    return dict(status='PUBLISHED_PENDING_ACTUAL_USER_ENDPOINT_SMOKE', dataset_id=DATASET_ID,
                previous_manifest_sha256=expected_manifest_sha256,
                current_manifest_sha256=plan['proposed_manifest_sha256'], files=60,
                new_parquet_payload_bytes=0, raw_deleted=0, consumer_environments_changed=False)
