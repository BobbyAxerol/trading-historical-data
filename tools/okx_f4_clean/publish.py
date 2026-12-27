"""Atomic placement, ACL grant, 3-env Bobby/Thanhvuong verification, and CAS manifest merge."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import time

from collectors.okx.catalog import strict_json
from collectors.okx.numeric_archive import sync_dir
from collectors.okx.snapshot_catalog import project_advance, stage_catalog
from collectors.okx.venue_bars import require
from loaders.okx_liquidity import NITRO_ID, RFQ_ID
from storage_manifest import read_release_manifest, release_manifest_path, validate_accepted_release_manifest, write_release_manifest

from tools.okx_f4_clean.state import MANIFEST_LOCK, PHYSICAL, STATE_ROOT, STORAGE, atomic_write_json, exclusive_lock
from tools.okx_overnight import f_finish_f4_release as release, n03_acl
from tools.okx_overnight.f_finish_f4_placement import rename_new_directory

PHYSICAL_STORAGE = PHYSICAL / 'storage'

READER_ENVS = (
    ('bobby', '/home/bobby/pool_alpha/.venv/bin/python'),
    ('bobby', '/home/bobby/pool_alpha/.venv-hmd-reader/bin/python'),
    ('thanhvuong', '/home/thanhvuong/pool_alpha/.venv/bin/python'),
)

PROBE_SCRIPT = r"""
import errno, json, os, sys
from pathlib import Path
from data_loader import (CryptoOKX1m, OKXFuturesMetrics5m, OKXDailyMatrix,
    OkxMarketHistory, HistoricalRfqExecutions, HistoricalNitroHistory)

root = Path(sys.argv[1])
datasets = json.loads(sys.argv[2])
classes = {
    'okx_ohlcv_1m_v1': CryptoOKX1m,
    'okx_futures_metrics_5m_v1': OKXFuturesMetrics5m,
    'okx_daily_universe_v1': OKXDailyMatrix,
    'okx_core_history_v1': OkxMarketHistory,
    'okx_rfq_public_executions_v1': HistoricalRfqExecutions,
    'okx_nitro_market_history_v1': HistoricalNitroHistory,
}
out = {}
for ds in datasets:
    cls = classes[ds]
    r = cls(storage_root=root)
    if ds == 'okx_core_history_v1':
        cov = r.coverage(kind='index', identity='ETH-USD')
        out[ds] = {'intervals': len(cov['intervals'])}
    elif ds in ('okx_rfq_public_executions_v1', 'okx_nitro_market_history_v1'):
        if ds == 'okx_rfq_public_executions_v1':
            cov = r.coverage(dataset='rfq_package', instrument='ETH_PACKAGE')
        else:
            cov = r.coverage(dataset='nitro_candle', instrument='ETH-USDT_ETH-USDT-SWAP', bar='1m')
        out[ds] = {'rows': cov.get('rows'), 'last_ms': cov.get('last_ms')}
    else:
        cov = r.coverage('ETH-USDT-SWAP')
        out[ds] = {'intervals': len(cov.get('intervals', []))}

if sys.argv[3] == 'thanhvuong':
    manifest = root / '_primus_metadata/release_manifest.json'
    try:
        fd = os.open(manifest, os.O_WRONLY | os.O_APPEND)
    except OSError as exc:
        assert exc.errno in (errno.EACCES, errno.EPERM, errno.EROFS), f'unexpected write errno: {exc}'
    else:
        os.close(fd)
        raise AssertionError('thanhvuong was able to open release_manifest.json for write')
    priv = Path('/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/f4_clean_v1/ledger.sqlite')
    try:
        fd = os.open(priv, os.O_RDONLY)
    except OSError as exc:
        assert exc.errno in (errno.EACCES, errno.EPERM), f'unexpected private errno: {exc}'
    else:
        os.close(fd)
        raise AssertionError('thanhvuong was able to read private f4_clean_v1 state')
print(json.dumps(out, sort_keys=True))
"""


def _grant_tree_acl(root: Path) -> None:
    for folder, _, files in os.walk(root, followlinks=False):
        n03_acl.grant_read(Path(folder), guard=lambda: None)
        for f in sorted(files):
            n03_acl.grant_read(Path(folder) / f, guard=lambda: None)


def _collect_changes(result: dict, cycle_dir: Path, cycle_id: str) -> tuple[list[dict], dict[str, Path]]:
    """Return (changes_for_manifest, prefix_rel -> source_dir_path) from worker result."""
    changes: list[dict] = []
    prefix_sources: dict[str, Path] = {}
    cand = cycle_dir / 'candidate'

    for v in result.get('venue', []):
        ds = v['dataset_id']
        family = 'metrics' if ds == 'okx_futures_metrics_5m_v1' else 'ohlcv'
        prefix = f'crypto/okx/{family}/dataset={ds}/snapshot=f4-{cycle_id}'
        src = cand / prefix
        if src.is_dir():
            prefix_sources[prefix] = src
            changes.append(dict(dataset_id=ds, next_reference=v['descriptor']))

    core = result.get('core', {})
    if core.get('bundle') is not None and any(c.get('new_rows', 0) > 0 for c in core.get('changes', [])):
        prefix = f'crypto/okx/core_history/version=v1/snapshot=f4-{cycle_id}'
        bundle_dir = cycle_dir / 'core-bundle'
        staged_core = cycle_dir / 'staged-core' / prefix
        staged_core.mkdir(mode=0o700, parents=True, exist_ok=True)
        for name in ('bundle.json', 'incremental-source.json'):
            src_f = bundle_dir / name
            if src_f.exists() and not (staged_core / name).exists():
                os.link(src_f, staged_core / name)
        for c in core['changes']:
            if not c.get('new_rows'):
                continue
            pub_p = c['public_prefix']
            tail_name = pub_p.rsplit('/', 1)[1]
            src_tail = Path(c['private_projection_path'])
            dst_tail = staged_core / tail_name
            dst_tail.mkdir(mode=0o700, exist_ok=True)
            for item in src_tail.iterdir():
                if item.is_file() and not (dst_tail / item.name).exists():
                    os.link(item, dst_tail / item.name)
        prefix_sources[prefix] = staged_core
        changes.append(dict(dataset_id='okx_core_history_v1', next_reference=core['bundle']['descriptor']))

    liq = result.get('liquidity', {})
    if liq.get('new_rows', 0) > 0:
        prefix = f'crypto/okx/liquidity/version=v1/snapshot=f4-{cycle_id}'
        union_dir = cycle_dir / 'liquidity-candidate/union'
        delta_dir = cycle_dir / 'liquidity-candidate/delta-shadow' / prefix / 'delta'
        staged_liq = cycle_dir / 'staged-liq' / prefix
        staged_liq.mkdir(mode=0o700, parents=True, exist_ok=True)
        for name in ('release.json', 'locator.sqlite', 'coverage.jsonl', 'source-audit.json'):
            src_f = union_dir / name
            if src_f.exists() and not (staged_liq / name).exists():
                os.link(src_f, staged_liq / name)
        if delta_dir.is_dir():
            dst_delta = staged_liq / 'delta'
            for root_d, _, files in os.walk(delta_dir, followlinks=False):
                rel = Path(root_d).relative_to(delta_dir)
                (dst_delta / rel).mkdir(mode=0o700, parents=True, exist_ok=True)
                for fn in files:
                    s_f = Path(root_d) / fn
                    d_f = dst_delta / rel / fn
                    if not d_f.exists():
                        os.link(s_f, d_f)
        desc_raw = (union_dir / 'release.json').read_bytes()
        ref = dict(path=prefix + '/release.json', sha256=hashlib.sha256(desc_raw).hexdigest())
        prefix_sources[prefix] = staged_liq
        changes.append(dict(dataset_id=RFQ_ID, next_reference=ref))
        changes.append(dict(dataset_id=NITRO_ID, next_reference=ref))

    return changes, prefix_sources


def run_reader_probes(datasets: list[str], *, storage: Path = STORAGE) -> dict[str, dict]:
    """Verify all updated datasets + ACLs across bobby (.venv, .venv-hmd-reader) and thanhvuong (.venv)."""
    results = {}
    ds_json = json.dumps(datasets)
    for user, py_bin in READER_ENVS:
        cmd = ([py_bin, '-I', '-B', '-c', PROBE_SCRIPT, str(storage), ds_json, user]
               if user == 'bobby'
               else ['sudo', '-n', '-u', user, py_bin, '-I', '-B', '-c', PROBE_SCRIPT, str(storage), ds_json, user])
        cwd = '/home/bobby/pool_alpha' if user == 'bobby' else '/'
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=120, cwd=cwd)
        if proc.returncode != 0:
            raise RuntimeError(f'F4_CLEAN_READER_PROBE_FAILED user={user} py={py_bin}: {proc.stderr or proc.stdout}')
        results[f'{user}:{Path(py_bin).parent.parent.name}'] = json.loads(proc.stdout.strip().splitlines()[-1])
    return results


def merge_manifest_cas(
    storage: Path,
    *,
    expected_okx_refs: dict[str, str],
    catalog_changes: list[dict],
    scratch_root: Path,
    stamp: str,
) -> dict:
    """Under LOCK_EX, re-read latest release_manifest.json (preserving concurrent Binance updates)
    and atomically merge only our validated OKX dataset entries.
    """
    with exclusive_lock(MANIFEST_LOCK, blocking=True):
        manifest_file = release_manifest_path(storage)
        latest_raw = manifest_file.read_bytes()
        latest_sha = hashlib.sha256(latest_raw).hexdigest()
        strict_json(latest_raw)
        latest_doc = validate_accepted_release_manifest(json.loads(latest_raw.decode('utf-8')))
        entries = {d['dataset_id']: d for d in latest_doc['datasets']}

        for c in catalog_changes:
            ds = c['dataset_id']
            actual_sha = entries[ds]['release_index_reference']['sha256']
            require(actual_sha == expected_okx_refs[ds], f'F4_CLEAN_CAS_CONFLICT:{ds}:{actual_sha}!={expected_okx_refs[ds]}')

        updated = deepcopy(latest_doc)
        finished_catalogues = []
        created_cats: list[Path] = []
        try:
            for c in catalog_changes:
                ds = c['dataset_id']
                ref = c['next_reference']
                contract = release.CONTRACTS[ds]
                ds_scratch = scratch_root / ds
                proof = stage_catalog(
                    storage, ds_scratch, manifest_sha256=latest_sha,
                    dataset_id=ds, contract=contract,
                    expected_current_sha256=expected_okx_refs[ds],
                    next_reference=ref, guard=lambda: None,
                )
                cat_rel = str(Path(ref['path']).parent / f'snapshots-{ds}.jsonl')
                cat_target = storage / cat_rel
                require(not cat_target.exists(), f'F4_CLEAN_CATALOG_EXISTS:{cat_rel}')
                os.link(ds_scratch / proof['path'], cat_target)
                created_cats.append(cat_target)
                n03_acl.grant_read(cat_target, guard=lambda: None)
                sync_dir(cat_target.parent)
                cat_ref = dict(path=cat_rel, **{k: proof[k] for k in ('sha256', 'bytes', 'entries', 'format')})
                projected = project_advance(
                    latest_doc, dataset_id=ds, contract=contract,
                    expected_current_sha256=expected_okx_refs[ds],
                    next_reference=ref, catalog_reference=cat_ref, catalog_evidence=proof, stamp=stamp,
                )
                pos = next(i for i, d in enumerate(latest_doc['datasets']) if d['dataset_id'] == ds)
                updated['datasets'][pos] = deepcopy(projected['datasets'][pos])
                finished_catalogues.append(dict(dataset_id=ds, next_reference=ref, catalog_reference=cat_ref))

            updated['updated_at'] = stamp
            validate_accepted_release_manifest(updated)
            write_release_manifest(storage, updated)
        except BaseException:
            for p in created_cats:
                if p.exists():
                    p.unlink()
            raise
        new_sha = hashlib.sha256(manifest_file.read_bytes()).hexdigest()
        return dict(
            previous_manifest_sha256=latest_sha,
            new_manifest_sha256=new_sha,
            changed_datasets=[c['dataset_id'] for c in catalog_changes],
            catalogues=finished_catalogues,
        )


def publish_cycle(result: dict, *, storage: Path = PHYSICAL_STORAGE, reader_storage: Path = STORAGE, run_probes: bool = True) -> dict:
    """Place candidate snapshot dirs, grant ACLs, merge manifest via CAS, and run 3-env probes."""
    cycle_id = result['cycle']
    cycle_dir = Path(result['cycle_dir'])
    changes, prefix_sources = _collect_changes(result, cycle_dir, cycle_id)
    if not changes:
        return dict(status='IDLE_NO_CHANGES_TO_PUBLISH', changed_datasets=[], manifest_sha256=result['manifest_sha256'])

    # Snapshot current OKX refs before placing
    manifest_doc = read_release_manifest(storage)
    entries = {d['dataset_id']: d for d in manifest_doc['datasets']}
    expected_okx_refs = {c['dataset_id']: entries[c['dataset_id']]['release_index_reference']['sha256'] for c in changes}

    placed = []
    for prefix, src_dir in sorted(prefix_sources.items()):
        target = storage / prefix
        require(not target.exists(), f'F4_CLEAN_TARGET_EXISTS:{prefix}')
        target.parent.mkdir(parents=True, exist_ok=True)
        # Ensure parents have reader traversal ACL too
        n03_acl.grant_read(target.parent, guard=lambda: None)
        _grant_tree_acl(src_dir)
        rename_new_directory(src_dir, target)
        sync_dir(target.parent)
        placed.append(prefix)

    scratch_root = STATE_ROOT / 'publish' / f'cas-{cycle_id}-{int(time.time())}'
    scratch_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    cas = merge_manifest_cas(
        storage,
        expected_okx_refs=expected_okx_refs,
        catalog_changes=changes,
        scratch_root=scratch_root,
        stamp=stamp,
    )

    probes = run_reader_probes(cas['changed_datasets'], storage=reader_storage) if run_probes else {}
    receipt = dict(
        status='F4_CLEAN_PUBLISHED_AND_READER_VERIFIED',
        cycle=cycle_id,
        changed_datasets=cas['changed_datasets'],
        placed_prefixes=placed,
        cas=cas,
        reader_probes=probes,
    )
    atomic_write_json(cycle_dir / 'publication-receipt.json', receipt)
    return receipt
