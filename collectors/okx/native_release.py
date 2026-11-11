"""Offline CORE30 native-only publication helpers. No provider client/pruning."""
from __future__ import annotations

import copy
import datetime as dt
import hashlib
import json
import os
from pathlib import Path

from loaders.okx_profile import profile_body
from loaders.okx_replay import CONTRACT, DATASET_ID, PRODUCTS
from storage_manifest import read_release_manifest, write_release_manifest
from .numeric_archive import atomic_json, sha, sync_dir

CORE_SHA = '4c88b9e9ba13d07c9fb8d5bc82f182f7fbb4c4d957b5e389d01df60aff8d8d2e'
AUDIT_SHA = '31ae2fcc5ee019c49d413f0b591638496f6e85e261d8499fa28a52668ce7658f'
ACCEPTANCE_SHA = '68fc662c08737eeeff6880c8465b558cbc12166f0bc6564b65342d4f27fa24f7'


def ref(root, path):
    return dict(path=str(path.relative_to(root)), sha256=sha(path))


def accepted_manifest(previous, entry):
    """Add one dataset/contract; never rewrite another source/build identity."""
    result = copy.deepcopy(previous)
    if previous.get('status') != 'pass' or any(x['dataset_id'] == DATASET_ID for x in previous['datasets']):
        raise ValueError('accepted prior authority without OKX required')
    result['datasets'].append(copy.deepcopy(entry))
    contracts = list(result['storage']['supported_loader_contract_versions'])
    if CONTRACT not in contracts:
        contracts.append(CONTRACT)
    result['storage']['supported_loader_contract_versions'] = contracts
    result['updated_at'] = dt.datetime.now(dt.timezone.utc).isoformat()
    return result


def prepare_candidate(*, aggregate_path, policy_path, documentary_path, candidate, release_relative, previous):
    """Hardlink exact existing parts and make consumer-safe relative metadata.

    This view is private acceptance authority, NOT the shared canonical root.
    Full part hashes/footer checks must pass before its directory is published.
    """
    aggregate_path, candidate = Path(aggregate_path), Path(candidate)
    if sha(aggregate_path) != CORE_SHA:
        raise ValueError('CORE30 aggregate identity changed')
    aggregate = json.loads(aggregate_path.read_text())
    policy = json.loads(Path(policy_path).read_text())
    expected = {(p, (dt.date(2026, 10, 5)+dt.timedelta(days=d)).isoformat()) for p in PRODUCTS for d in range(30)}
    actual = {(x['product'], x['day']) for x in aggregate['results']}
    if (policy['status'] != 'OWNER_APPROVED_NATIVE_BOOK_POLICY' or aggregate['completed'] != 120
            or len(aggregate['results']) != 120 or actual != expected
            or aggregate.get('consumer_released') is not False or aggregate.get('raw_deleted') != 0):
        raise ValueError('exact approved scope/policy required')
    base = candidate/release_relative
    base.mkdir(parents=True, exist_ok=False)
    atomic_json(base/'policy.json', policy)
    atomic_json(base/'documentary-evidence.json', json.loads(Path(documentary_path).read_text()))
    documents = {p: [] for p in PRODUCTS}
    parts = []
    for item in sorted(aggregate['results'], key=lambda x: (x['product'], x['day'])):
        receipt = Path(item['result'])
        if receipt.is_symlink() or sha(receipt) != item['result_sha256']:
            raise ValueError('source receipt changed')
        doc = json.loads(receipt.read_text())
        source = Path(doc['part']['path'])
        if (source.is_symlink() or not source.resolve().is_relative_to(aggregate_path.parents[2])
                or source.stat().st_size != doc['part']['bytes']
                or doc['logical_readback'] != 'PASS' or doc['gzip_eof_crc'] != 'PASS'
                or doc['raw']['product'] != item['product'] or doc['raw']['day'] != item['day']):
            raise ValueError('source receipt/part mismatch')
        day = dt.date.fromisoformat(item['day'])
        target_dir = base/f'instrument={item["product"]}'/f'year={day.year}'/f'month={day.month:02}'/f'day={day.day:02}'
        target_dir.mkdir(parents=True)
        target = target_dir/'messages.parquet'
        os.link(source, target)  # No copy, rewrite, symlink or private-state traversal by readers.
        if (target.stat().st_ino, target.stat().st_dev) != (source.stat().st_ino, source.stat().st_dev):
            raise ValueError('same-filesystem hardlink required')
        published = {k: copy.deepcopy(doc[k]) for k in ('rows', 'row_groups', 'snapshots', 'diagnostics', 'gzip_eof_crc', 'logical_readback')}
        published.update(status='ACCEPTED_NATIVE_ARCHIVE_RECEIPT', source_result_sha256=item['result_sha256'],
            raw={k: doc['raw'][k] for k in ('day', 'product', 'inst_type', 'raw_sha256', 'raw_bytes', 'logical_file_key')},
            part=dict(path=str(target.relative_to(candidate)), bytes=doc['part']['bytes'], sha256=doc['part']['sha256']))
        path = target_dir/'receipt.json'
        atomic_json(path, published)
        documents[item['product']].append(ref(candidate, path))
        parts.append(dict(path=str(target.relative_to(candidate)), bytes=doc['part']['bytes'], sha256=doc['part']['sha256'],
                          source_path=str(source), source_result_sha256=item['result_sha256']))
    instruments = {}
    for product in sorted(PRODUCTS):
        body = profile_body(product)
        proof_path = base/f'profile-{product}.json'
        atomic_json(proof_path, dict(status='PROFILE_ACCEPTED', profile=body,
            producer_certified=False, policy_reference=ref(candidate, base/'policy.json'),
            documentary_reference=ref(candidate, base/'documentary-evidence.json'),
            core30_result_sha256=CORE_SHA, full_artifact_acceptance_sha256=ACCEPTANCE_SHA,
            independent_profile_audit_sha256=AUDIT_SHA, independent_audit_rows=159244,
            independent_audit_parts=39, whole_source_numeric_rows=393826385,
            boundary='Owner accepts empirical archive mapping; not vendor certification or no-loss proof'))
        manifest_path = base/f'manifest-{product}.json'
        atomic_json(manifest_path, dict(status='QUALIFIED_RELEASED_CORE30', public_consumer_release=True,
            instrument=product, segments=documents[product], profile=dict(body, evidence_sha256=sha(proof_path))))
        instruments[product] = dict(manifest_reference=ref(candidate, manifest_path),
                                    profile_evidence_reference=ref(candidate, proof_path))
    bundle_path = base/'bundle.json'
    atomic_json(bundle_path, dict(status='PASS', contract_version=CONTRACT, consumer_released=True,
        replay_qualified=True, qualification_scope='NATIVE_PRICE_LEVEL_REPLAY', producer_certified=False,
        instruments=instruments, economic_conversion=False, continuity='UNVERIFIABLE_NO_SEQUENCE',
        raw_deleted=0, source_aggregate_sha256=CORE_SHA))
    entry = dict(dataset_id=DATASET_ID, canonical_schema_version='okx-native-i64-v1',
        partition_layout_version='okx-core-day-v1', supported_loader_contract_versions=[CONTRACT],
        source_report_reference=str((base/'policy.json').relative_to(candidate)),
        release_index_reference=ref(candidate, bundle_path),
        canonical_components=[str(release_relative)], qualification_scope='NATIVE_PRICE_LEVEL_REPLAY')
    write_release_manifest(candidate, accepted_manifest(previous, entry))
    sync_dir(base)
    return dict(entry=entry, parts=parts, bundle_sha256=sha(bundle_path), release_relative=str(release_relative))


def promote(storage_root, *, entry, expected_manifest_sha256):
    """Caller holds manifest/storage_release lock. Fail CAS; do not overwrite."""
    authority = Path(storage_root)/'_primus_metadata/release_manifest.json'
    if sha(authority) != expected_manifest_sha256:
        raise ValueError('canonical authority changed; no overwrite or restore')
    previous = read_release_manifest(storage_root)
    result = accepted_manifest(previous, entry)
    write_release_manifest(storage_root, result)
    sync_dir(authority.parent)
    return dict(previous_sha256=expected_manifest_sha256, current_sha256=sha(authority), datasets=len(result['datasets']))
