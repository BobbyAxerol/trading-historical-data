"""Private immutable catalogue staging/pure manifest projection, NOT publication.

No network, ACL, canonical write, rollback, data qualification or daemon lives
here. A future approved worker must independently qualify the new dataset and
perform exact manifest-lock/CAS after source/user/resource acceptance.
"""
import copy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
from contextlib import closing

from loaders.okx_snapshot_catalog import FORMAT,MAX_BYTES,MAX_ENTRIES,MAX_LINE,header,reference,descriptor,scan_catalog
from storage_manifest import release_manifest_path,read_release_manifest,validate_accepted_release_manifest
from .catalog import QualificationError
from .numeric_archive import sha,sync_dir


def require(ok, reason):
    if not ok:
        raise QualificationError(reason)


def stage_catalog(storage_root, output, *, manifest_sha256, dataset_id, contract,
                  expected_current_sha256, next_reference, guard):
    """New private metadata only; preserves every old authorized identity.

    Source catalogue rows go to disk, not a history-sized Python dictionary.
    An old snapshot cannot be reactivated as the new current pointer here.
    This is catalogue qualification ONLY, not acceptance of market data.
    """
    guard()
    root = Path(storage_root).resolve(strict=True)
    manifest = release_manifest_path(root)
    require(sha(manifest) == manifest_sha256, 'CATALOG_INPUT_MANIFEST_CHANGED')
    prior = validate_accepted_release_manifest(read_release_manifest(root))
    entry = next((d for d in prior['datasets'] if d['dataset_id'] == dataset_id),None)
    require(entry is not None and contract in entry['supported_loader_contract_versions']
        and contract in prior['storage']['supported_loader_contract_versions'], 'CATALOG_DATASET_CONTRACT')
    current,new = reference(entry['release_index_reference']),reference(next_reference)
    require(current['sha256'] == expected_current_sha256 and new['sha256'] != current['sha256']
        and new['path'] != current['path'], 'CATALOG_EXPECTED_POINTER_OR_NEW_IDENTITY')
    target = Path(output)
    require(not target.exists() and not target.is_symlink() and not target.resolve().is_relative_to(root),
            'CATALOG_PRIVATE_NEW_DESTINATION_REQUIRED')
    target.mkdir(parents=True)
    with closing(sqlite3.connect(target/'catalogue.sqlite')) as db:
        db.executescript('''PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
            PRAGMA page_size=4096; PRAGMA max_page_count=8192;
            PRAGMA cache_size=-2048; PRAGMA temp_store=FILE;
            CREATE TABLE snapshots(sha TEXT PRIMARY KEY,path TEXT UNIQUE);
        ''')
        count = 0
        def add(item):
            nonlocal count
            count += 1
            require(count <= MAX_ENTRIES, 'CATALOG_ENTRY_CAP')
            if count % 256 == 0:
                guard()
            try:
                db.execute('INSERT INTO snapshots VALUES (?,?)',(item['sha256'],item['path']))
            except sqlite3.IntegrityError:
                raise QualificationError('CATALOG_IMMUTABLE_PATH_OR_IDENTITY_CONFLICT') from None
        if 'snapshot_catalog_reference' in entry:
            scan_catalog(root,entry['snapshot_catalog_reference'],dataset_id=dataset_id,contract=contract,visit=add)
            require(db.execute('SELECT path FROM snapshots WHERE sha=?',(current['sha256'],)).fetchone()
                == (current['path'],), 'CATALOG_PREVIOUS_CURRENT_NOT_RETAINED')
        else:
            add(current)
        require(db.execute('SELECT count(*) FROM snapshots WHERE sha=? OR path=?',
            (new['sha256'],new['path'])).fetchone()[0] == 0, 'CATALOG_REACTIVATION_OR_PATH_REUSE_FORBIDDEN')
        add(new);db.commit()
        path = target/'snapshots.jsonl'
        digest,total = hashlib.sha256(),0
        with path.open('xb') as stream:
            def emit(value):
                nonlocal total
                raw = json.dumps(value,sort_keys=True,separators=(',',':')).encode()+b'\n'
                total += len(raw)
                require(total <= MAX_BYTES and len(raw) <= MAX_LINE, 'CATALOG_BYTE_OR_LINE_CAP')
                stream.write(raw);digest.update(raw)
            emit(header(dataset_id,contract))
            for ordinal,(digest_id,relative) in enumerate(db.execute('SELECT sha,path FROM snapshots ORDER BY sha')):
                if ordinal % 256 == 0:
                    guard()
                emit(dict(path=relative,sha256=digest_id))
            stream.flush();os.fsync(stream.fileno())
        sync_dir(target)
    guard()
    require(sha(manifest) == manifest_sha256, 'CATALOG_INPUT_MANIFEST_CHANGED')
    return dict(status='PRIVATE_CATALOG_ONLY_NOT_DATA_ACCEPTANCE',path=path.name,
        sha256=digest.hexdigest(),bytes=total,entries=count,format=FORMAT,
        dataset_id=dataset_id,contract=contract,input_manifest_sha256=manifest_sha256,
        input_manifest_semantic_sha256=hashlib.sha256(json.dumps(prior,sort_keys=True,separators=(',',':')).encode()).hexdigest(),
        previous_reference=current,next_reference=new,all_prior_references_retained=True,
        canonical_manifest_changed=False,consumer_released=False,network_requests=0,raw_deleted=0)


def project_advance(previous, *, dataset_id, contract, expected_current_sha256,
                    next_reference, catalog_reference, catalog_evidence, stamp):
    """PURE candidate document, no write/CAS or market-data acceptance claim."""
    result = copy.deepcopy(validate_accepted_release_manifest(previous))
    entry = next((d for d in result['datasets'] if d['dataset_id'] == dataset_id),None)
    require(entry is not None and contract in entry['supported_loader_contract_versions'], 'CATALOG_DATASET_CONTRACT')
    old,new = reference(entry['release_index_reference']),reference(next_reference)
    descriptor(catalog_reference)
    proof = catalog_evidence
    require(old['sha256'] == expected_current_sha256 and old['sha256'] != new['sha256']
        and old['path'] != new['path'], 'CATALOG_EXPECTED_POINTER_OR_NEW_IDENTITY')
    require(proof['status'] == 'PRIVATE_CATALOG_ONLY_NOT_DATA_ACCEPTANCE'
        and proof['input_manifest_semantic_sha256'] == hashlib.sha256(
            json.dumps(previous,sort_keys=True,separators=(',',':')).encode()).hexdigest()
        and proof['previous_reference'] == old and proof['next_reference'] == new
        and proof['dataset_id'] == dataset_id and proof['contract'] == contract
        and proof['all_prior_references_retained'] is True
        and all(catalog_reference[k] == proof[k] for k in ('sha256','bytes','entries','format')),
        'CATALOG_CANDIDATE_PROOF_MISMATCH')
    reference({k:catalog_reference[k] for k in ('path','sha256')})
    entry.update(release_index_reference=new,source_report_reference=new['path'],
                 snapshot_catalog_reference=copy.deepcopy(catalog_reference))
    result['updated_at'] = stamp
    return validate_accepted_release_manifest(result)
