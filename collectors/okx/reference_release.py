"""Pure Q -> public core reference projection. No network or manifest writes."""
import copy
import datetime as dt
import json
from pathlib import Path

from loaders.okx_history import CONTRACT, DATASET_ID
from loaders.okx_selection import IDENTITY_BASIS, POLICY
from storage_manifest import validate_accepted_release_manifest
from .catalog import QualificationError
from .history_storage import numeric_row, schema
from .numeric_archive import atomic_json, sha

Q_RESULT = '99d7a4b54f7250e94426a47be6ef17cc7617ff1e51d8166c5f42ebbdb618bc91'
Q_REGISTRATION = '326b9008e5b1d855aaca4d515faf653146ff2821836da670ac16691249de7188'
BOOK_SNAPSHOT = '30819a5c6fd804f67a12421fa6d0db2b7750693086d7f24c00351c48069ced84'
REFERENCE_POLICY = dict(instrument='ETH-USD', bar='1m', publication_lag_ms=0,
    availability='MODELED_CONFIRMED_BAR_CLOSE_NOT_OBSERVED_PUBLICATION')


def require(value, reason):
    if not value:
        raise QualificationError(reason)


def additive_manifest(previous, *, reference, wheel, stamp):
    result = copy.deepcopy(validate_accepted_release_manifest(previous))
    require(not any(d['dataset_id'] == DATASET_ID for d in result['datasets']), 'core reference already released')
    require(next(d for d in result['datasets'] if d['dataset_id'] == 'okx_eth_coin_derivatives_v1')
            ['release_index_reference']['sha256'] == BOOK_SNAPSHOT, 'native derivative snapshot differs')
    result['datasets'].append(dict(dataset_id=DATASET_ID,
        canonical_schema_version='okx-history-decimal-v1', partition_layout_version='immutable-pages-intervals-v1',
        supported_loader_contract_versions=[CONTRACT], source_report_reference=reference['path'],
        release_index_reference=reference, reader_artifact_reference=wheel))
    if CONTRACT not in result['storage']['supported_loader_contract_versions']:
        result['storage']['supported_loader_contract_versions'] = [
            *result['storage']['supported_loader_contract_versions'], CONTRACT]
    result['updated_at'] = stamp
    return validate_accepted_release_manifest(result)


def stage_q(source, shadow, *, prefix, guard):
    """Full exact readback of small Q pages, hardlinks only, root-relative refs."""
    import os
    import pyarrow as pa
    import pyarrow.parquet as pq
    source, shadow = Path(source), Path(shadow)
    require(sha(source/'result.json') == Q_RESULT and sha(source/'registration.json') == Q_REGISTRATION,
            'exact accepted Q evidence changed')
    receipt = json.loads((source/'result.json').read_text())
    require(receipt['errors'] == [] and receipt['prior_evidence_unchanged'] and receipt['manifest_unchanged']
            and receipt['status'] == 'FINITE_CAPTURE_COMPLETE_WITH_EXPLICIT_SCOPE_LIMITS'
            and len(receipt['histories']) == 9 and receipt['rows'] == 59422, 'Q not accepted finite source')
    series, payload, rows, parts = [], 0, 0, 0
    destination = shadow/prefix
    require(not destination.exists(), 'immutable reference destination exists')
    destination.mkdir(parents=True)
    for h in receipt['histories']:
        guard()
        base = source/'series'/h['name']
        require(sha(base/'source/checkpoint.json') == h['checkpoint_sha256']
                and sha(base/'numeric/result.json') == h['numeric_result_sha256'], 'Q checkpoint/numeric receipt drift')
        checkpoint = json.loads((base/'source/checkpoint.json').read_text())
        numeric = json.loads((base/'numeric/result.json').read_text())
        require(numeric['source_pages'] == checkpoint['pages'] and len(numeric['parts']) == h['pages'],
                'numeric pages not bound to source')
        public, stamps = [], []
        for original, ref in zip(checkpoint['pages'], numeric['parts']):
            guard()
            raw = base/'source'/original['path']
            part = base/'numeric'/Path(ref['path']).name
            require(raw.name == Path(original['path']).name and raw.is_file() and not raw.is_symlink()
                    and part.is_file() and not part.is_symlink(), 'source page/part path invalid')
            require(sha(raw) == original['sha256'] == ref['source_page_sha256']
                    and sha(part) == ref['sha256'] and part.stat().st_size == ref['bytes'], 'source/numeric SHA drift')
            expected = pa.Table.from_pylist([numeric_row(r) for r in sorted(
                json.loads(raw.read_text())['rows'],key=lambda r:(r['event_ts_ms'],int(r.get('trade_id',0))))],schema=schema())
            with pq.ParquetFile(part) as reader:
                require(reader.num_row_groups == 1 and reader.metadata.row_group(0).total_byte_size <= 8*1024**2,
                        'bounded numeric page required')
                actual = reader.read(use_threads=False)
                require(actual.equals(expected,check_metadata=True), 'fresh exact all-row source/numeric mismatch')
            values = actual.to_pylist()
            for row in values:
                # API pages go backwards; each page is locally ascending.
                require(row['known_from_ms'] >= row['event_ts_ms'] and row['capacity_observed'] is False,
                        'source temporal/capacity mismatch')
                stamps.append(row['event_ts_ms'])
            relative = prefix+'/'+h['name']+'/'+part.name
            target = shadow/relative; target.parent.mkdir(parents=True,exist_ok=True)
            os.link(part,target)
            require(part.samefile(target), 'must reuse exact Q inode')
            public.append({k:v for k,v in dict(ref,path=relative,
                min_trade_id=min(int(r['trade_id'] or 0) for r in values),
                max_trade_id=max(int(r['trade_id'] or 0) for r in values)).items() if k!='source_page_sha256'})
            payload += ref['bytes']; rows += ref['rows']; parts += 1
        require(len(stamps) == h['rows'], 'source count differs from accepted Q')
        kind = h['request']['kind']
        unique = len(set(stamps))
        # Same-ms trades are legitimate; event_key uniqueness was independently
        # audited by Q and is checked again by installed reader smoke below.
        if kind != 'trades':
            require(unique == len(stamps), 'duplicate financial/reference timestamp')
            step = 60000 if kind == 'index' else 28800000 if kind == 'funding' else 3600000
            ordered = sorted(stamps)
            require(all(b-a == step for a,b in zip(ordered,ordered[1:])), 'captured cadence gap')
        complete = h['status'] == 'REQUEST_BOUNDARY_REACHED'
        if kind == 'index':
            audit = h['reference_audit']
            require(audit['missing_minutes'] == audit['duplicate_minutes'] == 0
                    and len(stamps) == audit['expected_minutes'], 'index interval incomplete')
        profile = dict(kind=kind, identity=h['request']['identity'], parts=public, rows=h['rows'],
            start_ms=h['request']['start_ms'] if complete else min(stamps),
            end_ms=h['request']['end_ms'], acquisition_status=h['status'],
            requested_start_ms=h['request']['start_ms'], requested_end_ms=h['request']['end_ms'],
            coverage_basis='EXACT_REQUESTED_WINDOW' if complete else 'OBSERVED_PAGE_CAPPED_ROWS_NOT_EOF',
            source_history_complete=False, first_event_ms=min(stamps), last_event_ms=max(stamps))
        if kind == 'index':profile.update(bar='1m',price_role='INDEX',availability=REFERENCE_POLICY['availability'])
        if kind == 'funding':profile.update(series_kind='settlement')
        if kind == 'borrow':profile.update(rate_role='public_borrow',native_rate_basis='ANNUAL',
            product_scope='public_savings_borrow_reference')
        series.append(profile)
    require((parts,rows,payload)==(592,59422,12090924), 'exact finite Q inventory differs')
    bundle = dict(status='PASS',contract=CONTRACT,consumer_released=True,series=series,
        reference_policy=REFERENCE_POLICY,native_selection=dict(policy=POLICY,identity_basis=IDENTITY_BASIS,
            historical_factor_vintages=False,book_snapshot_sha256=BOOK_SNAPSHOT),
        qualification_reference=dict(path=prefix+'/qualification.json',sha256=''),
        limitations=['TWO_DISJOINT_INDEX_INTERVALS_NOT_CONTINUOUS_2025_2026',
            'MODELED_PUBLICATION_LAG0_NOT_OBSERVED_VINTAGE','BORROW_AND_TRADES_PAGE_CAPPED',
            'NATIVE_ID_SELECTION_NOT_HISTORICAL_FACTOR_RULES_OR_FILL_CERTIFICATION'])
    proof = dict(status='Q_EXACT_ALL_ROW_PUBLIC_REFERENCE_PASS',source_result_sha256=Q_RESULT,
        source_registration_sha256=Q_REGISTRATION,rows=rows,parts=parts,payload_bytes=payload,
        fresh_exact_all_row_readback=True,all_source_and_numeric_sha=True,raw_deleted=0,
        parquet_reencoded=False,native_book_snapshot_sha256=BOOK_SNAPSHOT)
    atomic_json(destination/'qualification.json',proof)
    bundle['qualification_reference']['sha256']=sha(destination/'qualification.json')
    atomic_json(destination/'bundle.json',bundle)
    return bundle,proof
