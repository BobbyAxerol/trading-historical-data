"""Additive placement, ACLs, CAS release_manifest merge, and 3-env probes for clean F5."""
from __future__ import annotations

from contextlib import nullcontext
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time

from collectors.okx.catalog import strict_json
from collectors.okx.derivative_batch import DAY_PASS
from collectors.okx.derivative_release import LIMITATIONS as DERIV_LIMITATIONS
from collectors.okx.numeric_archive import atomic_json, sha, sync_dir
from collectors.okx.snapshot_catalog import project_advance, stage_catalog
from collectors.okx.venue_bars import require
from loaders.okx_derivative_books import DATASET_ID as DERIV_DATASET_ID, derivative_identity, native_profile
from loaders.okx_profile import profile_body
from loaders.okx_replay import CONTRACT as BOOKS_CONTRACT, DATASET_ID as CORE_DATASET_ID, PRODUCTS
from storage_manifest import read_release_manifest, release_manifest_path, validate_accepted_release_manifest, write_release_manifest

from tools.okx_f4_clean.publish import READER_ENVS, _grant_tree_acl
from tools.okx_f4_clean.state import RUN_LOCK_PATH as F4_RUN_LOCK_PATH
from tools.okx_f5_backfill.state import (
    CORE_GROUPS,
    DERIV_GROUPS,
    MANIFEST_LOCK,
    MIB,
    NORM_ROOT,
    PHYSICAL_STORAGE,
    PUBLISH_ROOT,
    RAW_ROOT,
    STORAGE,
    atomic_write_json,
    exclusive_lock,
)
from tools.okx_overnight import n03_acl
from tools.okx_overnight.f_finish_f4_placement import rename_new_directory

MAX_BUNDLE_BYTES = 14 * MIB
READER_MAX_BUNDLE_BYTES = 16 * MIB

F5_PROBE_SCRIPT = r"""
import errno, json, os, sys
from pathlib import Path
from loaders.okx_books import CoreBookReader
from loaders.okx_derivative_books import DerivativeBookReader
from loaders.okx_replay import PRODUCTS

root = Path(sys.argv[1])
cfg = json.loads(sys.argv[2])
user = sys.argv[3]
out = {'core_2025': {}, 'core_2026': {}, 'deriv': {}}

# 1. Verify existing 2026 Oct default core30 release remains readable
with CoreBookReader.from_released(root, 'ETH-USDT') as r26:
    b26 = next(r26.iter_batches(start_ms=1791158460000, end_ms=1791158520000, max_rows=32))
    out['core_2026']['ETH-USDT'] = int(b26.num_rows)

# 2. Verify newly published 2025 core30 snapshot across all 4 products
core_snap = cfg.get('core_snapshot_id')
if core_snap:
    s_ms, e_ms = cfg['core_sample_ms']
    for prod in sorted(PRODUCTS):
        with CoreBookReader.from_released(root, prod, snapshot_id=core_snap) as r25:
            rows = 0
            for b in r25.iter_batches(start_ms=s_ms, end_ms=e_ms, max_rows=64):
                rows += b.num_rows
                if rows >= 1:
                    break
            assert rows > 0, f'no 2025 rows for {prod}'
            out['core_2025'][prod] = int(rows)

# 3. Verify 2025 + 2026 derivatives
deriv_snap = cfg.get('deriv_snapshot_id')
for key, spec in cfg.get('deriv_samples', {}).items():
    if not spec:
        continue
    inst, s_ms, e_ms = spec['instrument'], spec['start_ms'], spec['end_ms']
    with DerivativeBookReader.from_released(root, inst, snapshot_id=deriv_snap) as dr:
        rows = 0
        for b in dr.iter_batches(start_ms=s_ms, end_ms=e_ms, max_rows=64):
            rows += b.num_rows
            if rows >= 1:
                break
        assert rows > 0, f'no deriv rows for {key}:{inst}'
        out['deriv'][key] = {'instrument': inst, 'rows': int(rows)}

if user == 'thanhvuong':
    manifest = root / '_primus_metadata/release_manifest.json'
    try:
        fd = os.open(manifest, os.O_WRONLY | os.O_APPEND)
    except OSError as exc:
        assert exc.errno in (errno.EACCES, errno.EPERM, errno.EROFS)
    else:
        os.close(fd)
        raise AssertionError('thanhvuong writable manifest')
    priv = Path('/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/f5_clean_v1/checkpoint.sqlite')
    try:
        fd = os.open(priv, os.O_RDONLY)
    except OSError as exc:
        assert exc.errno in (errno.EACCES, errno.EPERM)
    else:
        os.close(fd)
        raise AssertionError('thanhvuong readable private f5_clean_v1 checkpoint')

print(json.dumps(out, sort_keys=True))
"""


def _contiguous_core_runs(conn: sqlite3.Connection) -> list[list[str]]:
    """Partition all complete 4-group days ('NORMALIZED' or 'PUBLISHED') into maximal contiguous runs."""
    rows = conn.execute(
        "SELECT day, group_name, norm_dir FROM backfill_items "
        "WHERE dataset_id=? AND status IN ('NORMALIZED','PUBLISHED') ORDER BY day",
        (CORE_DATASET_ID,),
    ).fetchall()
    by_day: dict[str, dict[str, Path]] = {}
    for r in rows:
        if r['norm_dir'] and (Path(r['norm_dir']) / 'messages.parquet').is_file() and (Path(r['norm_dir']) / 'result.json').is_file():
            by_day.setdefault(r['day'], {})[r['group_name']] = Path(r['norm_dir'])
    complete_days = sorted(d for d, gm in by_day.items() if set(CORE_GROUPS) <= set(gm))
    if not complete_days:
        return []
    import datetime as dt
    runs: list[list[str]] = [[complete_days[0]]]
    prev = dt.date.fromisoformat(complete_days[0])
    for d in complete_days[1:]:
        cur = dt.date.fromisoformat(d)
        if cur == prev + dt.timedelta(days=1):
            runs[-1].append(d)
        else:
            runs.append([d])
        prev = cur
    return runs


def _load_core_policy_docs(storage: Path) -> tuple[dict, dict]:
    """Read policy and documentary evidence from existing canonical core30 snapshot if present."""
    manifest = read_release_manifest(storage)
    entry = next((d for d in manifest['datasets'] if d['dataset_id'] == CORE_DATASET_ID), None)
    if entry is not None:
        ref_dir = (storage / entry['release_index_reference']['path']).parent
        pol_p = ref_dir / 'policy.json'
        doc_p = ref_dir / 'documentary-evidence.json'
        if pol_p.is_file() and doc_p.is_file():
            return json.loads(pol_p.read_text()), json.loads(doc_p.read_text())
    return (
        {'status': 'OWNER_APPROVED_NATIVE_BOOK_POLICY', 'scope': 'ETH_CORE30_L400'},
        {'status': 'DOCUMENTARY_ARCHIVE_EVIDENCE_OKX_L400'},
    )


def stage_core30_snapshot(
    days: list[str],
    *,
    snap_id: str,
    storage: Path = PHYSICAL_STORAGE,
    norm_root: Path = NORM_ROOT,
) -> dict:
    """Stage immutable contiguous 2025 okx_orderbook_v1 snapshot by hardlinking verified Parquets."""
    import datetime as dt

    rel_prefix = f'crypto/okx/orderbook_l400/version=v1/snapshot={snap_id}'
    stage_base = PUBLISH_ROOT / snap_id / rel_prefix
    if stage_base.exists():
        import shutil
        shutil.rmtree(PUBLISH_ROOT / snap_id)
    stage_base.mkdir(parents=True, mode=0o755)

    policy_doc, doc_ev = _load_core_policy_docs(storage)
    pol_path = stage_base / 'policy.json'
    ev_path = stage_base / 'documentary-evidence.json'
    atomic_json(pol_path, policy_doc)
    atomic_json(ev_path, doc_ev)
    pol_ref = {'path': f'{rel_prefix}/policy.json', 'sha256': sha(pol_path)}
    ev_ref = {'path': f'{rel_prefix}/documentary-evidence.json', 'sha256': sha(ev_path)}

    segments_by_prod: dict[str, list[dict]] = {p: [] for p in sorted(PRODUCTS)}
    for prod in sorted(PRODUCTS):
        for day_str in days:
            src_dir = norm_root / prod / day_str
            src_pq = src_dir / 'messages.parquet'
            src_res = src_dir / 'result.json'
            res_sha = sha(src_res)
            doc = json.loads(src_res.read_text(encoding='utf-8'))
            require(
                doc.get('logical_readback') == 'PASS' and doc.get('gzip_eof_crc') == 'PASS'
                and src_pq.stat().st_size == doc['part']['bytes'] and sha(src_pq) == doc['part']['sha256'],
                f'F5_CORE_INVALID_SOURCE:{prod}:{day_str}',
            )
            d = dt.date.fromisoformat(day_str)
            part_dir_rel = f'{rel_prefix}/instrument={prod}/year={d.year}/month={d.month:02}/day={d.day:02}'
            part_dir = PUBLISH_ROOT / snap_id / part_dir_rel
            part_dir.mkdir(parents=True, mode=0o755)
            dst_pq = part_dir / 'messages.parquet'
            os.link(src_pq, dst_pq)
            receipt = {
                k: deepcopy(doc[k])
                for k in ('rows', 'row_groups', 'snapshots', 'diagnostics', 'gzip_eof_crc', 'logical_readback')
            }
            receipt.update(
                status='ACCEPTED_NATIVE_ARCHIVE_RECEIPT',
                source_result_sha256=res_sha,
                raw={k: doc['raw'][k] for k in ('day', 'product', 'inst_type', 'raw_sha256', 'raw_bytes', 'logical_file_key')},
                part={
                    'path': f'{part_dir_rel}/messages.parquet',
                    'bytes': doc['part']['bytes'],
                    'sha256': doc['part']['sha256'],
                },
            )
            dst_rec = part_dir / 'receipt.json'
            atomic_json(dst_rec, receipt)
            segments_by_prod[prod].append({'path': f'{part_dir_rel}/receipt.json', 'sha256': sha(dst_rec)})

    instruments = {}
    for prod in sorted(PRODUCTS):
        body = profile_body(prod)
        proof_path = stage_base / f'profile-{prod}.json'
        atomic_json(proof_path, {
            'status': 'PROFILE_ACCEPTED',
            'profile': body,
            'producer_certified': False,
            'policy_reference': pol_ref,
            'documentary_reference': ev_ref,
            'backfill_days': days,
            'boundary': 'F5 ETH-2025 additive native replay backfill; not vendor certification',
        })
        proof_ref = {'path': f'{rel_prefix}/profile-{prod}.json', 'sha256': sha(proof_path)}
        man_path = stage_base / f'manifest-{prod}.json'
        atomic_json(man_path, {
            'status': 'QUALIFIED_RELEASED_CORE30',
            'public_consumer_release': True,
            'instrument': prod,
            'segments': segments_by_prod[prod],
            'profile': dict(body, evidence_sha256=proof_ref['sha256']),
        })
        instruments[prod] = {
            'manifest_reference': {'path': f'{rel_prefix}/manifest-{prod}.json', 'sha256': sha(man_path)},
            'profile_evidence_reference': proof_ref,
        }

    bundle_path = stage_base / 'bundle.json'
    atomic_json(bundle_path, {
        'status': 'PASS',
        'contract_version': BOOKS_CONTRACT,
        'consumer_released': True,
        'replay_qualified': True,
        'qualification_scope': 'NATIVE_PRICE_LEVEL_REPLAY',
        'producer_certified': False,
        'instruments': instruments,
        'economic_conversion': False,
        'continuity': 'UNVERIFIABLE_NO_SEQUENCE',
        'raw_deleted': 0,
        'days': days,
    })
    bundle_ref = {'path': f'{rel_prefix}/bundle.json', 'sha256': sha(bundle_path)}

    target = storage / rel_prefix
    require(not target.exists(), f'F5_CORE_TARGET_EXISTS:{rel_prefix}')
    target.parent.mkdir(parents=True, exist_ok=True)
    n03_acl.grant_read(target.parent, guard=lambda: None)
    _grant_tree_acl(stage_base)
    rename_new_directory(stage_base, target)
    sync_dir(target.parent)
    return {'dataset_id': CORE_DATASET_ID, 'prefix': rel_prefix, 'bundle_ref': bundle_ref, 'days': days, 'advance_default': False}


def stage_deriv_snapshot(
    conn: sqlite3.Connection,
    *,
    snap_id: str,
    storage: Path = PHYSICAL_STORAGE,
    norm_root: Path = NORM_ROOT,
) -> dict | None:
    """Stage additive ETH derivative snapshot, rolling cleanly to a fresh 2025 window before 16 MiB reader cap."""
    import datetime as dt

    rows = conn.execute(
        "SELECT day, group_name, norm_dir FROM backfill_items "
        "WHERE dataset_id=? AND status='NORMALIZED' ORDER BY day, group_name",
        (DERIV_DATASET_ID,),
    ).fetchall()
    if not rows:
        return None

    manifest = read_release_manifest(storage)
    entry = next(d for d in manifest['datasets'] if d['dataset_id'] == DERIV_DATASET_ID)
    curr_bundle_path = storage / entry['release_index_reference']['path']
    curr_bundle = json.loads(curr_bundle_path.read_text(encoding='utf-8'))
    curr_qual = json.loads((storage / curr_bundle['qualification_reference']['path']).read_text(encoding='utf-8'))

    # Track segments per instrument keyed by (start_ms, family) so newest re-normalized day overrides cleanly
    all_inst_segs: dict[str, dict[tuple[int, str], dict]] = {}
    all_day_refs: dict[tuple[str, str], dict] = {}
    active_inst_segs: dict[str, dict[tuple[int, str], dict]] = {}
    active_day_refs: dict[tuple[str, str], dict] = {}
    fresh_inst_segs: dict[str, dict[tuple[int, str], dict]] = {}
    fresh_day_refs: dict[tuple[str, str], dict] = {}
    new_days: list[str] = []

    # Cache existing day metadata (day, start_ms, family) to avoid re-reading segment JSON files repeatedly.
    existing_seg_meta: dict[str, tuple[str, int, str]] = {}

    def _merge_released_snapshot(
        bundle_doc: dict,
        qual_doc: dict,
        inst_target: dict[str, dict[tuple[int, str], dict]],
        day_target: dict[tuple[str, str], dict],
        *,
        max_start_ms: int | None = None,
        day_before: str | None = None,
    ) -> None:
        for seg_ref in qual_doc.get('qualified_days', []):
            p_str = seg_ref['path']
            if p_str not in existing_seg_meta:
                sdoc = json.loads((storage / p_str).read_text(encoding='utf-8'))
                existing_seg_meta[p_str] = (sdoc['day'], sdoc['start_ms'], sdoc['family'])
            d_str, s_ms, fam = existing_seg_meta[p_str]
            if (max_start_ms is not None and s_ms >= max_start_ms) or (day_before is not None and d_str >= day_before):
                continue
            day_target[(d_str, fam)] = seg_ref
        for inst_id, info in bundle_doc.get('instruments', {}).items():
            for seg_ref in info.get('segments', []):
                p_str = seg_ref['path']
                if p_str not in existing_seg_meta:
                    sdoc = json.loads((storage / p_str).read_text(encoding='utf-8'))
                    existing_seg_meta[p_str] = (sdoc['day'], sdoc['start_ms'], sdoc['family'])
                d_str, s_ms, fam = existing_seg_meta[p_str]
                if (max_start_ms is not None and s_ms >= max_start_ms) or (day_before is not None and d_str >= day_before):
                    continue
                day_target.setdefault((d_str, fam), seg_ref)
                inst_target.setdefault(inst_id, {})[(s_ms, fam)] = seg_ref

    _merge_released_snapshot(curr_bundle, curr_qual, all_inst_segs, all_day_refs)

    # Merge latest readable catalog snapshot when distinct from release_index_reference; if it exceeded the 16 MiB
    # reader limit on disk, ignore it so pending NORMALIZED days roll cleanly into a fresh readable 2025 window.
    cat_ref = entry.get('snapshot_catalog_reference')
    latest_bundle_path = (
        (storage / cat_ref['path']).parent / 'bundle.json'
        if isinstance(cat_ref, dict) and cat_ref.get('path')
        else None
    )
    latest_distinct = bool(
        latest_bundle_path is not None
        and latest_bundle_path.is_file()
        and latest_bundle_path.resolve() != curr_bundle_path.resolve()
    )
    latest_bundle_oversized = bool(
        latest_distinct and latest_bundle_path.stat().st_size > READER_MAX_BUNDLE_BYTES
    )
    if latest_distinct and not latest_bundle_oversized:
        latest_bundle = json.loads(latest_bundle_path.read_text(encoding='utf-8'))
        latest_qual = json.loads((storage / latest_bundle['qualification_reference']['path']).read_text(encoding='utf-8'))
        _merge_released_snapshot(latest_bundle, latest_qual, all_inst_segs, all_day_refs)
        _merge_released_snapshot(
            latest_bundle, latest_qual, active_inst_segs, active_day_refs,
            max_start_ms=1767225600000, day_before='2026-01-01',
        )
    elif not latest_bundle_oversized:
        _merge_released_snapshot(
            curr_bundle, curr_qual, active_inst_segs, active_day_refs,
            max_start_ms=1767225600000, day_before='2026-01-01',
        )

    pending_rows = [r for r in rows if r['norm_dir'] and (r['day'], r['group_name']) not in all_day_refs]
    if not pending_rows:
        return None

    rel_prefix = f'crypto/okx/eth_coin_derivatives/version=v1/snapshot={snap_id}'
    stage_base = PUBLISH_ROOT / f'deriv-{snap_id}' / rel_prefix
    if stage_base.exists():
        import shutil
        shutil.rmtree(PUBLISH_ROOT / f'deriv-{snap_id}')
    idx_dir = stage_base / 'indexes'
    idx_dir.mkdir(parents=True, mode=0o755)

    for r in pending_rows:
        day_str, grp, ndir_str = r['day'], r['group_name'], r['norm_dir']
        ndir = Path(ndir_str)
        qual_p = ndir / 'qualified.json'
        if not qual_p.is_file():
            continue
        qdoc = json.loads(qual_p.read_text(encoding='utf-8'))
        src_pq = ndir / qdoc['part']['path']
        if not src_pq.is_file():
            continue
        require(
            qdoc.get('status') == DAY_PASS and qdoc.get('logical_readback') == 'PASS_REHASHED_ALL_NUMERIC_GROUPS'
            and src_pq.stat().st_size == qdoc['part']['bytes'] and sha(src_pq) == qdoc['part']['sha256'],
            f'F5_DERIV_INVALID_SOURCE:{grp}:{day_str}',
        )
        d = dt.date.fromisoformat(day_str)
        part_rel = f'{rel_prefix}/family={grp}/year={d.year}/month={d.month:02}/day={d.day:02}/messages.parquet'
        part_dst = PUBLISH_ROOT / f'deriv-{snap_id}' / part_rel
        part_dst.parent.mkdir(parents=True, exist_ok=True, mode=0o755)
        os.link(src_pq, part_dst)

        pub_day = deepcopy(qdoc)
        pub_day['part'] = {'path': part_rel, 'bytes': qdoc['part']['bytes'], 'sha256': qdoc['part']['sha256']}
        idx_rel = f'{rel_prefix}/indexes/{grp}-{day_str}.json'
        idx_dst = PUBLISH_ROOT / f'deriv-{snap_id}' / idx_rel
        atomic_json(idx_dst, pub_day)
        idx_ref = {'path': idx_rel, 'sha256': sha(idx_dst)}

        for day_target in (all_day_refs, active_day_refs, fresh_day_refs):
            day_target[(day_str, grp)] = idx_ref
        new_days.append(f'{grp}:{day_str}')

        for inst_id, mem in pub_day['members'].items():
            if mem.get('status') == 'PASS':
                seg_key = (pub_day['start_ms'], grp)
                for inst_target in (all_inst_segs, active_inst_segs, fresh_inst_segs):
                    inst_target.setdefault(inst_id, {})[seg_key] = idx_ref

    if not new_days:
        import shutil
        shutil.rmtree(PUBLISH_ROOT / f'deriv-{snap_id}')
        return None

    def _build_bundle_doc(inst_segs_map: dict[str, dict[tuple[int, str], dict]], qual_ref_obj: dict) -> dict:
        instruments_sorted = {
            inst_id: {'segments': [segs[k] for k in sorted(segs)]}
            for inst_id, segs in sorted(inst_segs_map.items())
            if segs
        }
        return {
            'status': 'PASS_NATIVE_ETH_DERIVATIVES',
            'consumer_released': True,
            'acceptance_context': 'SHARED_NATIVE_RELEASE_ONLY_AFTER_OWNER_APPROVED_R',
            'contract_version': BOOKS_CONTRACT,
            'profile': native_profile(),
            'instruments': instruments_sorted,
            'qualification_reference': qual_ref_obj,
            'limitations': deepcopy(DERIV_LIMITATIONS),
        }

    placeholder_qual_ref = {'path': f'{rel_prefix}/indexes/qualification.json', 'sha256': '0' * 64}

    def _encoded_size(doc: dict) -> int:
        return len(json.dumps(doc, sort_keys=True, indent=2, allow_nan=False).encode('utf-8'))

    selected_inst_segs = fresh_inst_segs
    selected_day_refs = fresh_day_refs
    selected_scope = 'F5_ETH_DERIVATIVES_2025_WINDOW'
    advance_default = False

    if _encoded_size(_build_bundle_doc(all_inst_segs, placeholder_qual_ref)) <= MAX_BUNDLE_BYTES:
        selected_inst_segs = all_inst_segs
        selected_day_refs = all_day_refs
        selected_scope = 'F5_ETH_DERIVATIVES_2025_ADDITIVE_PLUS_2026'
        advance_default = True
    elif not latest_bundle_oversized and active_day_refs and (
        _encoded_size(_build_bundle_doc(active_inst_segs, placeholder_qual_ref)) <= MAX_BUNDLE_BYTES
    ):
        selected_inst_segs = active_inst_segs
        selected_day_refs = active_day_refs

    sorted_days = [selected_day_refs[k] for k in sorted(selected_day_refs)]
    qual_dst = idx_dir / 'qualification.json'
    atomic_json(qual_dst, {
        'status': 'NATIVE_ETH_DERIVATIVE_SOURCE_PASS',
        'all_group_readback': True,
        'economic_conversion': False,
        'engine_deployment_required': False,
        'producer_certified': False,
        'source_sequence_available': False,
        'profile': native_profile(),
        'limitations': deepcopy(DERIV_LIMITATIONS),
        'qualified_days': sorted_days,
        'scope': selected_scope,
    })
    qual_ref = {'path': f'{rel_prefix}/indexes/qualification.json', 'sha256': sha(qual_dst)}
    require(qual_dst.stat().st_size < READER_MAX_BUNDLE_BYTES, f'F5_DERIV_QUAL_OVER_READER_CAP:{qual_dst.stat().st_size}')

    bundle_doc = _build_bundle_doc(selected_inst_segs, qual_ref)
    bundle_dst = idx_dir / 'bundle.json'
    atomic_json(bundle_dst, bundle_doc)
    bundle_bytes = bundle_dst.stat().st_size
    require(bundle_bytes < READER_MAX_BUNDLE_BYTES, f'F5_DERIV_BUNDLE_OVER_READER_CAP:{bundle_bytes}')
    bundle_ref = {'path': f'{rel_prefix}/indexes/bundle.json', 'sha256': sha(bundle_dst)}

    target = storage / rel_prefix
    require(not target.exists(), f'F5_DERIV_TARGET_EXISTS:{rel_prefix}')
    target.parent.mkdir(parents=True, exist_ok=True)
    n03_acl.grant_read(target.parent, guard=lambda: None)
    _grant_tree_acl(stage_base)
    rename_new_directory(stage_base, target)
    sync_dir(target.parent)
    return {
        'dataset_id': DERIV_DATASET_ID,
        'prefix': rel_prefix,
        'bundle_ref': bundle_ref,
        'new_days': new_days,
        'advance_default': advance_default,
        'bundle_bytes': bundle_bytes,
    }


def merge_f5_manifest_cas(
    storage: Path,
    *,
    staged: list[dict],
    scratch_root: Path,
    stamp: str,
) -> dict:
    """Under MANIFEST_LOCK, atomically merge staged F5 core30 / derivatives snapshots without overwriting concurrent updates."""
    f4_guard = (
        exclusive_lock(F4_RUN_LOCK_PATH, blocking=True)
        if storage.resolve() == PHYSICAL_STORAGE.resolve()
        else nullcontext()
    )
    with f4_guard, exclusive_lock(MANIFEST_LOCK, blocking=True):
        manifest_file = release_manifest_path(storage)
        latest_raw = manifest_file.read_bytes()
        latest_sha = hashlib.sha256(latest_raw).hexdigest()
        strict_json(latest_raw)
        latest_doc = validate_accepted_release_manifest(json.loads(latest_raw.decode('utf-8')))
        entries = {d['dataset_id']: d for d in latest_doc['datasets']}

        updated = deepcopy(latest_doc)
        created_cats: list[Path] = []
        out_items = []
        try:
            for item in staged:
                ds = item['dataset_id']
                ref = item['bundle_ref']
                expected_sha = entries[ds]['release_index_reference']['sha256']
                ds_scratch = scratch_root / ds
                proof = stage_catalog(
                    storage, ds_scratch, manifest_sha256=latest_sha,
                    dataset_id=ds, contract=BOOKS_CONTRACT,
                    expected_current_sha256=expected_sha,
                    next_reference=ref, guard=lambda: None,
                )
                cat_rel = str(Path(ref['path']).parent / f'snapshots-{ds}.jsonl')
                cat_target = storage / cat_rel
                require(not cat_target.exists(), f'F5_CATALOG_EXISTS:{cat_rel}')
                os.link(ds_scratch / proof['path'], cat_target)
                created_cats.append(cat_target)
                n03_acl.grant_read(cat_target, guard=lambda: None)
                sync_dir(cat_target.parent)
                cat_ref = {'path': cat_rel, **{k: proof[k] for k in ('sha256', 'bytes', 'entries', 'format')}}
                pos = next(i for i, d in enumerate(updated['datasets']) if d['dataset_id'] == ds)

                if item.get('advance_default', False):
                    projected = project_advance(
                        latest_doc, dataset_id=ds, contract=BOOKS_CONTRACT,
                        expected_current_sha256=expected_sha,
                        next_reference=ref, catalog_reference=cat_ref, catalog_evidence=proof, stamp=stamp,
                    )
                    new_entry = deepcopy(projected['datasets'][pos])
                    comps = list(new_entry.get('canonical_components', []))
                    if item['prefix'] not in comps:
                        comps.append(item['prefix'])
                    new_entry['canonical_components'] = comps
                    updated['datasets'][pos] = new_entry
                else:
                    # Keep 2026 default release_index_reference intact; expose additive 2025 snapshot via catalog!
                    new_entry = deepcopy(updated['datasets'][pos])
                    new_entry['snapshot_catalog_reference'] = deepcopy(cat_ref)
                    comps = list(new_entry.get('canonical_components', []))
                    if item['prefix'] not in comps:
                        comps.append(item['prefix'])
                    new_entry['canonical_components'] = comps
                    updated['datasets'][pos] = new_entry

                out_items.append({
                    'dataset_id': ds,
                    'bundle_ref': ref,
                    'catalog_reference': cat_ref,
                    'advance_default': bool(item.get('advance_default')),
                })

            updated['updated_at'] = stamp
            validate_accepted_release_manifest(updated)
            write_release_manifest(storage, updated)
        except BaseException:
            for p in created_cats:
                if p.exists():
                    p.unlink()
            raise

        new_sha = hashlib.sha256(manifest_file.read_bytes()).hexdigest()
        return {
            'previous_manifest_sha256': latest_sha,
            'new_manifest_sha256': new_sha,
            'published': out_items,
        }


def run_f5_reader_probes(
    *,
    core_snapshot_id: str | None,
    core_sample_day: str | None,
    deriv_snapshot_id: str | None,
    deriv_samples: dict,
    storage: Path = STORAGE,
) -> dict[str, dict]:
    import datetime as dt

    cfg: dict = {'core_snapshot_id': core_snapshot_id, 'deriv_snapshot_id': deriv_snapshot_id, 'deriv_samples': deriv_samples}
    if core_sample_day:
        d = dt.date.fromisoformat(core_sample_day)
        s_ms = int(dt.datetime(d.year, d.month, d.day, tzinfo=dt.timezone.utc).timestamp() * 1000)
        # Probe mid-day (12:00..13:00 UTC) so sparse instruments whose first snapshot arrives after 00:01 UTC still have an accepted prior snapshot.
        cfg['core_sample_ms'] = [s_ms + 12 * 3600_000, s_ms + 13 * 3600_000]

    cfg_json = json.dumps(cfg)
    results = {}
    for user, py_bin in READER_ENVS:
        cmd = (
            [py_bin, '-I', '-B', '-c', F5_PROBE_SCRIPT, str(storage), cfg_json, user]
            if user == 'bobby'
            else ['sudo', '-n', '-u', user, py_bin, '-I', '-B', '-c', F5_PROBE_SCRIPT, str(storage), cfg_json, user]
        )
        cwd = '/home/bobby/pool_alpha' if user == 'bobby' else '/'
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=180, cwd=cwd)
        if proc.returncode != 0:
            raise RuntimeError(f'F5_READER_PROBE_FAILED user={user} py={py_bin}: {proc.stderr or proc.stdout}')
        results[f'{user}:{Path(py_bin).parent.parent.name}'] = json.loads(proc.stdout.strip().splitlines()[-1])
    return results


def _sample_deriv_instruments(storage: Path, bundle_ref: dict, *, first_2025_day: str | None) -> dict:
    bundle = json.loads((storage / bundle_ref['path']).read_text(encoding='utf-8'))
    samples: dict[str, dict | None] = {'fut_2025': None, 'opt_2025': None, 'fut_2026': None}
    for inst_id, info in sorted(bundle.get('instruments', {}).items()):
        segs = info.get('segments', [])
        if not segs:
            continue
        first_path = segs[0]['path']
        last_path = segs[-1]['path']
        if samples['fut_2025'] is None and '-C' not in inst_id and '-P' not in inst_id and first_2025_day and first_2025_day in first_path:
            sdoc = json.loads((storage / first_path).read_text(encoding='utf-8'))
            mem = sdoc['members'][inst_id]
            ident = derivative_identity(inst_id)
            admitted_end = min(sdoc['end_ms'], ident['nominal_expiry_ms']) if ident else sdoc['end_ms']
            if mem['first_ms'] < admitted_end:
                samples['fut_2025'] = {'instrument': inst_id, 'start_ms': mem['first_ms'], 'end_ms': min(admitted_end, mem['first_ms'] + 3600_000)}
        if samples['opt_2025'] is None and ('-C' in inst_id or '-P' in inst_id) and first_2025_day and first_2025_day in first_path:
            sdoc = json.loads((storage / first_path).read_text(encoding='utf-8'))
            mem = sdoc['members'][inst_id]
            ident = derivative_identity(inst_id)
            admitted_end = min(sdoc['end_ms'], ident['nominal_expiry_ms']) if ident else sdoc['end_ms']
            if mem['first_ms'] < admitted_end:
                samples['opt_2025'] = {'instrument': inst_id, 'start_ms': mem['first_ms'], 'end_ms': min(admitted_end, mem['first_ms'] + 3600_000)}
        if samples['fut_2026'] is None and '-C' not in inst_id and '-P' not in inst_id and '2026-10-05' in last_path:
            sdoc = json.loads((storage / last_path).read_text(encoding='utf-8'))
            mem = sdoc['members'][inst_id]
            ident = derivative_identity(inst_id)
            admitted_end = min(sdoc['end_ms'], ident['nominal_expiry_ms']) if ident else sdoc['end_ms']
            if mem['first_ms'] < admitted_end:
                samples['fut_2026'] = {'instrument': inst_id, 'start_ms': mem['first_ms'], 'end_ms': min(admitted_end, mem['first_ms'] + 60_000)}
        if all(samples.values()):
            break
    return samples


def publish_backfill(
    conn: sqlite3.Connection,
    *,
    storage: Path = PHYSICAL_STORAGE,
    reader_storage: Path = STORAGE,
    norm_root: Path = NORM_ROOT,
    run_probes: bool = True,
) -> dict:
    """Publish normalized F5 groups additively under CAS lock and verify 3-env readers."""
    stamp_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + f'-{os.getpid()}'
    snap_id = f'f5-2025-{stamp_id}'

    unpublished_core_days = {
        r['day']
        for r in conn.execute(
            "SELECT DISTINCT day FROM backfill_items WHERE dataset_id=? AND status='NORMALIZED'",
            (CORE_DATASET_ID,),
        ).fetchall()
    }
    core_runs = [run for run in _contiguous_core_runs(conn) if any(d in unpublished_core_days for d in run)]

    deriv_staged = stage_deriv_snapshot(conn, snap_id=snap_id, storage=storage, norm_root=norm_root)
    if not core_runs and deriv_staged is None:
        return {'status': 'IDLE_NOTHING_TO_PUBLISH'}

    cas_batches: list[dict] = []
    published_core_runs: list[tuple[list[str], dict]] = []
    deriv_item = None

    first_batch: list[dict] = []
    if core_runs:
        r0 = core_runs[0]
        s0 = f'f5-{r0[0]}-{stamp_id}'
        st0 = stage_core30_snapshot(r0, snap_id=s0, storage=storage, norm_root=norm_root)
        first_batch.append(st0)
        published_core_runs.append((r0, st0))
    if deriv_staged is not None:
        first_batch.append(deriv_staged)

    iso_stamp = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    scratch_0 = PUBLISH_ROOT / f'cas-{snap_id}-{int(time.time())}'
    scratch_0.mkdir(mode=0o700, parents=True, exist_ok=True)
    cas0 = merge_f5_manifest_cas(storage, staged=first_batch, scratch_root=scratch_0, stamp=iso_stamp)
    cas_batches.append(cas0)
    deriv_item = next((x for x in cas0['published'] if x['dataset_id'] == DERIV_DATASET_ID), None)
    core_items = [x for x in cas0['published'] if x['dataset_id'] == CORE_DATASET_ID]

    for idx, run in enumerate(core_runs[1:], start=1):
        sub_id = f'f5-{run[0]}-{stamp_id}-{idx}'
        st_sub = stage_core30_snapshot(run, snap_id=sub_id, storage=storage, norm_root=norm_root)
        published_core_runs.append((run, st_sub))
        sub_scratch = PUBLISH_ROOT / f'cas-{sub_id}-{int(time.time())}'
        sub_scratch.mkdir(mode=0o700, parents=True, exist_ok=True)
        cas_sub = merge_f5_manifest_cas(storage, staged=[st_sub], scratch_root=sub_scratch, stamp=iso_stamp)
        cas_batches.append(cas_sub)
        core_items.extend(x for x in cas_sub['published'] if x['dataset_id'] == CORE_DATASET_ID)

    last_core_item = core_items[-1] if core_items else None
    last_core_run = published_core_runs[-1][0] if published_core_runs else []
    core_snap_id = last_core_item['bundle_ref']['sha256'] if last_core_item else None
    deriv_snap_id = None if (deriv_item and deriv_item['advance_default']) else (deriv_item['bundle_ref']['sha256'] if deriv_item else None)

    deriv_samples = {}
    if deriv_item is not None:
        first_2025_day = min(x.split(':', 1)[1] for x in deriv_staged['new_days'])
        deriv_samples = _sample_deriv_instruments(reader_storage, deriv_item['bundle_ref'], first_2025_day=first_2025_day)

    probes = (
        run_f5_reader_probes(
            core_snapshot_id=core_snap_id,
            core_sample_day=last_core_run[0] if (last_core_item and last_core_run) else None,
            deriv_snapshot_id=deriv_snap_id,
            deriv_samples=deriv_samples,
            storage=reader_storage,
        )
        if run_probes
        else {}
    )

    published_days = [d for run, _ in published_core_runs for d in run]
    with conn:
        for d in published_days:
            conn.execute(
                "UPDATE backfill_items SET status='PUBLISHED', error=NULL WHERE day=? AND dataset_id=?",
                (d, CORE_DATASET_ID),
            )
        if deriv_item and deriv_staged:
            for tag in deriv_staged['new_days']:
                grp, d = tag.split(':', 1)
                conn.execute(
                    "UPDATE backfill_items SET status='PUBLISHED', error=NULL WHERE day=? AND group_name=?",
                    (d, grp),
                )

    newly_published_days = sorted(
        set(published_days)
        | ({tag.split(':', 1)[1] for tag in deriv_staged['new_days']} if (deriv_item and deriv_staged) else set())
    )
    raw_reclaim = (
        reclaim_verified_published_raw(
            conn,
            storage=storage,
            days=newly_published_days,
            dry_run=False,
            verify_parquet_sha=True,
        )
        if newly_published_days
        else {'reclaimed_files': 0, 'reclaimed_bytes': 0, 'already_reclaimed': 0, 'skipped': [], 'dry_run': False}
    )

    return {
        'status': 'F5_PUBLISHED_AND_VERIFIED',
        'cas': cas_batches[-1],
        'cas_batches': cas_batches,
        'core_days': published_days,
        'core_snapshot_id': core_snap_id,
        'deriv_new_days': deriv_staged['new_days'] if deriv_staged else [],
        'deriv_snapshot_id': deriv_item['bundle_ref']['sha256'] if deriv_item else None,
        'probes': probes,
        'raw_reclaim': raw_reclaim,
    }


def _verify_published_norm_artifact(ndir: Path, dataset_id: str, receipt: dict) -> tuple[Path | None, dict | None, str | None]:
    """Verify normalized Parquet + provenance JSON match receipt and are hardlinked into canonical storage."""
    if not ndir.is_dir():
        return None, None, 'missing_norm_dir'
    proof_name = 'result.json' if dataset_id == CORE_DATASET_ID else 'qualified.json'
    proof_path = ndir / proof_name
    if not proof_path.is_file():
        return None, None, f'missing_{proof_name}'
    doc = json.loads(proof_path.read_text(encoding='utf-8'))

    if dataset_id == CORE_DATASET_ID:
        if doc.get('logical_readback') != 'PASS' or doc.get('gzip_eof_crc') != 'PASS':
            return None, None, 'core_proof_not_pass'
        pq_path = ndir / 'messages.parquet'
    elif dataset_id == DERIV_DATASET_ID:
        if (
            doc.get('status') != DAY_PASS
            or doc.get('logical_readback') != 'PASS_REHASHED_ALL_NUMERIC_GROUPS'
            or doc.get('gzip_eof_crc') != 'PASS'
        ):
            return None, None, 'deriv_proof_not_pass'
        part_rel = (doc.get('part') or {}).get('path')
        if not isinstance(part_rel, str) or not part_rel:
            return None, None, 'missing_part_path'
        pq_path = ndir / part_rel
    else:
        return None, None, f'unsupported_dataset:{dataset_id}'

    raw_doc = doc.get('raw') or {}
    if raw_doc.get('raw_sha256') != receipt.get('raw_sha256') or int(raw_doc.get('raw_bytes', -1)) != int(receipt.get('raw_bytes', -2)):
        return None, None, 'norm_raw_provenance_mismatch'

    part_doc = doc.get('part') or {}
    part_bytes = part_doc.get('bytes')
    part_sha = part_doc.get('sha256')
    if not isinstance(part_bytes, int) or not isinstance(part_sha, str) or len(part_sha) != 64:
        return None, None, 'invalid_part_metadata'

    ws_path = ndir / 'worker-summary.json'
    if ws_path.is_file():
        ws = json.loads(ws_path.read_text(encoding='utf-8'))
        if (
            ws.get('status') != 'NORMALIZED_VERIFIED'
            or ws.get('raw_sha256') != receipt.get('raw_sha256')
            or ws.get('parquet_sha256') != part_sha
            or int(ws.get('parquet_bytes', -1)) != part_bytes
        ):
            return None, None, 'worker_summary_mismatch'

    if not pq_path.is_file() or pq_path.is_symlink():
        return None, None, 'missing_parquet'
    st = pq_path.stat()
    if st.st_size != part_bytes:
        return None, None, 'parquet_size_mismatch'
    if st.st_nlink < 2:
        return None, None, 'parquet_not_hardlinked_to_storage'
    return pq_path, part_doc, None


def reclaim_verified_published_raw(
    conn: sqlite3.Connection,
    *,
    storage: Path = PHYSICAL_STORAGE,
    raw_root: Path = RAW_ROOT,
    days: list[str] | None = None,
    dry_run: bool = False,
    verify_parquet_sha: bool = True,
) -> dict:
    """Safely unlink raw .tar.gz archives ONLY after verifying publish status, raw provenance, and canonical hardlink."""
    manifest = validate_accepted_release_manifest(read_release_manifest(storage))
    require(manifest.get('status') == 'pass', f'F5_RECLAIM_MANIFEST_NOT_PASS:{manifest.get("status")}')

    query = (
        'SELECT day, group_name, dataset_id, status, raw_path, raw_bytes, raw_sha256, norm_dir '
        "FROM backfill_items WHERE status='PUBLISHED'"
    )
    params: list[str] = []
    if days is not None:
        if not days:
            return {'reclaimed_files': 0, 'reclaimed_bytes': 0, 'already_reclaimed': 0, 'skipped': [], 'dry_run': dry_run}
        placeholders = ','.join('?' for _ in days)
        query += f' AND day IN ({placeholders})'
        params.extend(days)
    query += ' ORDER BY day, group_name'

    rows = conn.execute(query, params).fetchall()
    raw_root_resolved = raw_root.resolve()
    reclaimed_files = 0
    reclaimed_bytes = 0
    already_reclaimed = 0
    skipped: list[dict] = []

    for r in rows:
        raw_path_str = r['raw_path']
        if not raw_path_str:
            skipped.append({'day': r['day'], 'group_name': r['group_name'], 'reason': 'no_raw_path'})
            continue
        raw_p = Path(raw_path_str)
        if not raw_p.is_absolute() or '..' in raw_p.parts or not raw_p.name.endswith('.tar.gz'):
            skipped.append({'day': r['day'], 'group_name': r['group_name'], 'reason': 'invalid_raw_path'})
            continue
        if not raw_p.parent.is_dir():
            skipped.append({'day': r['day'], 'group_name': r['group_name'], 'reason': 'missing_raw_dir'})
            continue
        if raw_p.is_symlink() or any(p.is_symlink() for p in raw_p.parents if p == raw_root or raw_root in p.parents):
            skipped.append({'day': r['day'], 'group_name': r['group_name'], 'reason': 'symlink_in_raw_path'})
            continue
        if not raw_p.resolve().is_relative_to(raw_root_resolved):
            skipped.append({'day': r['day'], 'group_name': r['group_name'], 'reason': 'raw_outside_raw_root'})
            continue

        reclaim_marker = raw_p.parent / 'raw-reclaimed.json'
        if not raw_p.exists():
            if reclaim_marker.is_file():
                already_reclaimed += 1
            else:
                skipped.append({'day': r['day'], 'group_name': r['group_name'], 'reason': 'raw_missing_without_marker'})
            continue
        if not raw_p.is_file():
            skipped.append({'day': r['day'], 'group_name': r['group_name'], 'reason': 'raw_not_regular_file'})
            continue

        receipt_path = raw_p.parent / 'raw-receipt.json'
        if not receipt_path.is_file():
            skipped.append({'day': r['day'], 'group_name': r['group_name'], 'reason': 'missing_raw_receipt'})
            continue
        receipt = json.loads(receipt_path.read_text(encoding='utf-8'))
        if (
            receipt.get('raw_sha256') != r['raw_sha256']
            or int(receipt.get('raw_bytes', -1)) != int(r['raw_bytes'] if r['raw_bytes'] is not None else -2)
            or raw_p.stat().st_size != int(receipt['raw_bytes'])
        ):
            skipped.append({'day': r['day'], 'group_name': r['group_name'], 'reason': 'receipt_or_size_mismatch'})
            continue

        ndir = Path(r['norm_dir']) if r['norm_dir'] else Path()
        pq_path, part_doc, err = _verify_published_norm_artifact(ndir, r['dataset_id'], receipt)
        if err is not None or pq_path is None or part_doc is None:
            skipped.append({'day': r['day'], 'group_name': r['group_name'], 'reason': err or 'norm_verify_failed'})
            continue
        if verify_parquet_sha and sha(pq_path) != part_doc['sha256']:
            skipped.append({'day': r['day'], 'group_name': r['group_name'], 'reason': 'parquet_sha256_mismatch'})
            continue

        raw_size = raw_p.stat().st_size
        if not dry_run:
            raw_p.unlink()
            atomic_write_json(reclaim_marker, {
                'status': 'RAW_RECLAIMED_AFTER_VERIFIED_PUBLISH',
                'day': r['day'],
                'group_name': r['group_name'],
                'dataset_id': r['dataset_id'],
                'raw_filename': raw_p.name,
                'raw_bytes': raw_size,
                'raw_sha256': receipt['raw_sha256'],
                'parquet_bytes': part_doc['bytes'],
                'parquet_sha256': part_doc['sha256'],
                'reclaimed_at_ms': int(time.time() * 1000),
            })
        reclaimed_files += 1
        reclaimed_bytes += raw_size

    return {
        'reclaimed_files': reclaimed_files,
        'reclaimed_bytes': reclaimed_bytes,
        'already_reclaimed': already_reclaimed,
        'skipped': skipped,
        'dry_run': dry_run,
    }
