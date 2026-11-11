"""H06/H07/H10 shadow candidate acceptance; never shared manifest activation."""
import copy
import datetime as dt
from decimal import Decimal
import hashlib
import json
from pathlib import Path

from loaders.okx_history import (CONTRACT, DATASET_ID, OkxBorrowRates, OkxFundingRates,
                                HistoricalTrades, OkxMarketHistory)
from loaders.okx_options import HistoricalInstrumentRules
from storage_manifest import read_release_manifest, write_release_manifest
from .catalog import exact_decimal, epoch_ms
from .history_storage import materialize
from .numeric_archive import atomic_json, sha


def current_revision(row, observed):
    """Registry vintages start when observed, never at historical listTime."""
    kind, name = row['instType'], row['instId']
    for field in ('tickSz', 'lotSz', 'minSz', 'ctVal', 'ctMult'):
        if row.get(field) not in ('', None):
            exact_decimal(row[field], positive=True)
    revision = dict(instrument=name, inst_type=kind, family=row.get('instFamily'),
        settlement_ccy=row.get('settleCcy') or None, valid_from_ms=observed,
        known_from_ms=observed, valid_to_ms=None, known_to_ms=None,
        revision_sha256=hashlib.sha256(json.dumps(row, sort_keys=True).encode()).hexdigest(),
        historical_known_time='CURRENT_OBSERVATION_NEVER_BACKDATED', raw_metadata=row,
        economic_conversion=False, native_quantity_unit=row.get('baseCcy') if kind == 'SPOT' else 'CONTRACTS')
    if kind in {'FUTURES', 'OPTION'}:
        revision['expiry_ms'] = epoch_ms(row['expTime'])
    if kind == 'OPTION':
        if row.get('optType') not in {'C', 'P'}:
            raise ValueError('invalid actual option right')
        revision.update(strike=str(exact_decimal(row['stk'], positive=True)), option_right=row['optType'],
                        premium_ccy=row.get('settleCcy'))
    return revision


def run(capture, output, storage, *, packet, guard):
    import duckdb
    import pyarrow.parquet as pq
    capture, output, storage = Path(capture), Path(output), Path(storage)
    report_path = capture/'capture-result.json'
    if sha(report_path) != packet['capture_input']['result_sha256']:
        raise RuntimeError('captured public result changed')
    captured = json.loads(report_path.read_text())
    candidate = output/'shadow-storage'
    candidate.mkdir()
    base = candidate/'crypto/okx/core_history/version=v1'
    base.mkdir(parents=True)
    series, numeric, queries = [], [], []
    for history in captured['histories']:
        guard()
        source = capture/history['directory']
        if source.parent != capture or sha(source/'checkpoint.json') != history['checkpoint_sha256']:
            raise RuntimeError('exact captured history checkpoint required')
        normalized = materialize(source, base/history['name'], guard=guard)
        parts = [dict(ref, path=str(Path(ref['path']).relative_to(candidate))) for ref in normalized['parts']]
        if not parts:
            numeric.append(dict(name=history['name'], rows=0, status='NO_SELECTED_ROWS',
                                acquisition_status=history['status']))
            continue
        kind, ident = history['request']['kind'], history['request']['identity']
        item = dict(kind=kind, identity=ident, parts=parts, start_ms=min(p['min_ms'] for p in parts),
                    end_ms=max(p['max_ms'] for p in parts)+1,
                    coverage_kind='OBSERVED_ROWS_WITH_EXPLICIT_ACQUISITION_LIMITS',
                    acquisition_status=history['status'], requested=history['request'])
        if kind == 'funding':
            item.update(series_kind='settlement')
        elif kind == 'borrow':
            item.update(rate_role='public_borrow', native_rate_basis='ANNUAL', product_scope='public_savings_borrow_reference')
        elif kind in {'bars', 'index', 'mark'}:
            item['bar'] = history['request']['bar']
        series.append(item)
        with duckdb.connect() as connection:
            connection.execute("SET memory_limit='128MB'")
            connection.execute('SET threads=1')
            rows, unique_keys, first, last = connection.execute(
                'SELECT count(*), count(DISTINCT event_key), min(event_ts_ms), max(event_ts_ms) FROM read_parquet(?)',
                [[str(candidate/p['path']) for p in parts]]).fetchone()
            if rows != unique_keys or rows != normalized['rows']:
                raise RuntimeError('actual numeric DuckDB key/count mismatch')
            query = dict(name=history['name'], rows=rows, distinct_keys=unique_keys, first_ms=first, last_ms=last,
                         parts=len(parts), bytes=normalized['bytes'], acquisition_status=history['status'])
            if kind == 'borrow':
                query['max_gap_ms'] = connection.execute('SELECT max(gap) FROM (SELECT event_ts_ms-lag(event_ts_ms) OVER (ORDER BY event_ts_ms) AS gap FROM read_parquet(?))',
                    [[str(candidate/p['path']) for p in parts]]).fetchone()[0]
        queries.append(query)
        numeric.append(dict(name=history['name'], rows=normalized['rows'], bytes=normalized['bytes'],
                            parts=len(parts), status='EXACT_NUMERIC_READBACK_PASS'))
    revisions, metadata, lifecycle = [], [], []
    for observation in captured['observations']:
        path = capture/observation['path']
        if path.parent != capture or sha(path) != observation['sha256']:
            raise RuntimeError('registry source observation changed')
        doc = json.loads(path.read_text())
        if doc['path'].endswith('/instruments'):
            revisions.extend(current_revision(row, doc['observed_at_ms']) for row in doc['rows'])
        elif doc['path'].endswith('/delivery-exercise-history'):
            from .lifecycle import normalize_expiries
            lifecycle.extend(normalize_expiries(doc, source_sha256=observation['sha256']))
        metadata.append(dict(name=observation['name'], rows=observation['rows'], sha256=observation['sha256']))
    lifecycle_check = dict(rows=0)
    if lifecycle:
        import pyarrow as pa
        fields = list(lifecycle[0])
        lifecycle_schema = pa.schema([(name, pa.decimal128(38, 18) if name == 'fixing_index_price'
            else pa.int64() if name.endswith('_ms') else pa.bool_() if name in {'economic_conversion','contract_factors_known'}
            else pa.string()) for name in fields])
        for row in lifecycle:
            row['fixing_index_price'] = Decimal(row['fixing_index_price'])
        table = pa.Table.from_pylist(lifecycle, schema=lifecycle_schema)
        lifecycle_path = base/'observed-expiry-facts.parquet'
        pq.write_table(table, lifecycle_path, compression='zstd', compression_level=6,
                       row_group_size=2048, write_statistics=True)
        # Read the exact file, not dataset discovery: version=v1 is a layout
        # directory, not an extra source column to synthesize during readback.
        with pq.ParquetFile(lifecycle_path) as reader:
            readback = reader.read()
            if readback.schema != lifecycle_schema or readback.to_pylist() != lifecycle:
                raise RuntimeError('lifecycle exact numeric readback mismatch')
        with duckdb.connect() as connection:
            connection.execute("SET memory_limit='128MB'")
            counts = connection.execute('SELECT inst_type, count(*), count(DISTINCT instrument), min(event_ts_ms), max(event_ts_ms) FROM read_parquet(?) GROUP BY inst_type',
                                       [str(lifecycle_path)]).fetchall()
        lifecycle_check = dict(rows=len(lifecycle), bytes=lifecycle_path.stat().st_size, sha256=sha(lifecycle_path),
            groups=[dict(inst_type=k,rows=n,instruments=u,first_ms=a,last_ms=b) for k,n,u,a,b in counts],
            status='OBSERVED_FIXING_FACTS_NUMERIC_PASS_NOT_PAYOFF_OR_QUOTE_RELEASE')
    # This shadow root has explicit acceptance-fixture authority only. It is
    # not the shared accepted root; no consumer is pointed at it or bypasses
    # the shared manifest. Old published datasets remain untouched.
    bundle_path = base/'bundle.json'
    atomic_json(bundle_path, dict(status='PASS', contract=CONTRACT, shadow_only=True,
        series=series, instrument_revisions=revisions, economic_conversion=False,
        observed_option_quotes=[], source_capture_sha256=sha(report_path)))
    previous = read_release_manifest(storage)
    shadow = copy.deepcopy(previous)
    if any(d['dataset_id'] == DATASET_ID for d in shadow['datasets']):
        raise RuntimeError('unexpected existing shared core-history release')
    shadow['datasets'].append(dict(dataset_id=DATASET_ID, canonical_schema_version='okx-history-decimal-v1',
        partition_layout_version='immutable-pages-v1', supported_loader_contract_versions=[CONTRACT],
        source_report_reference=str(bundle_path.relative_to(candidate)),
        release_index_reference=dict(path=str(bundle_path.relative_to(candidate)), sha256=sha(bundle_path))))
    shadow['storage']['supported_loader_contract_versions'] = list(shadow['storage']['supported_loader_contract_versions'])+[CONTRACT]
    write_release_manifest(candidate, shadow)
    smokes = []
    def stamp(ms):
        return dt.datetime.fromtimestamp(ms/1000, dt.timezone.utc).isoformat()
    for profile in series:
        guard()
        kind, ident = profile['kind'], profile['identity']
        request = dict(start_date=stamp(profile['start_ms']), end_date=stamp(profile['end_ms']),
                       end_exclusive=True, check_val=True)
        if kind == 'funding':
            frame = OkxFundingRates(storage_root=candidate).load(instruments=[ident], series_kind='settlement', **request)
        elif kind == 'borrow':
            frame = OkxBorrowRates(storage_root=candidate).load(currencies=[ident], rate_role='public_borrow',
                native_rate_basis='annual', product_scope='public_savings_borrow_reference', **request)
        elif kind == 'trades':
            frame = HistoricalTrades(storage_root=candidate).load(venue='OKX', instruments=[ident], **request)
        else:
            frame = OkxMarketHistory(storage_root=candidate).load(instruments=[ident], series_kind=kind, bar=profile['bar'], **request)
        if len(frame) != sum(p['rows'] for p in profile['parts']):
            raise RuntimeError('actual shadow SDK row count mismatch')
        smokes.append(dict(kind=kind, identity=ident, rows=len(frame), public_sdk='PASS_SHADOW_ONLY'))
    actual_rules = 0
    if revisions:
        at = max(r['known_from_ms'] for r in revisions)
        for name in sorted({r['instrument'] for r in revisions}):
            result = HistoricalInstrumentRules(storage_root=candidate).load_asof(
                venue='OKX', instruments=[name], as_of=stamp(at), check_val=True)
            actual_rules += len(result)
    result = dict(status='REAL_NUMERIC_AND_SHADOW_SDK_PASS', series=series, numeric=numeric, queries=queries,
                  metadata=metadata, instrument_revisions=len(revisions), actual_current_rule_smokes=actual_rules,
                  public_sdk_smokes=smokes, rows=sum(q['rows'] for q in queries),
                  parquet_bytes=sum(q['bytes'] for q in queries), raw_response_bytes=captured['response_bytes'],
                  lifecycle=lifecycle_check,
                  shared_manifest_changed=False, consumer_released=False, raw_deleted=0,
                  option_historical_quotes='NOT_QUALIFIED', funding_forecast_vintages='UNAVAILABLE_NOT_RECONSTRUCTED',
                  full_history=False, candidate_relative='shadow-storage')
    atomic_json(output/'core-candidate-result.json', result)
    return result
