"""H06 immutable numeric Parquet page writer; no public promotion here."""
from __future__ import annotations

from decimal import Decimal, InvalidOperation, localcontext
import json
import os
from pathlib import Path

from .catalog import QualificationError
from .numeric_archive import atomic_json, sha, sync_dir

TEXT = ('venue', 'entity', 'instrument', 'currency', 'series_kind', 'rate_role',
        'native_rate_basis', 'product_scope', 'source_rate_field', 'source_endpoint',
        'source_sha256', 'known_time_basis', 'annualization_convention_id', 'raw_json',
        'event_key', 'bar', 'price_role', 'native_quantity_unit', 'trade_id', 'aggressor_side', 'mechanism')
NUMERIC = ('native_rate', 'predicted_rate_retrospective', 'lending_rate', 'open', 'high',
           'low', 'close', 'volume', 'volume_ccy', 'volume_quote', 'price', 'quantity')
LEGACY_NUMERIC_PROFILE = 'decimal128_rates24_prices18'
NONBOOK_NUMERIC_PROFILE = 'decimal128_rates24_prices18_amounts24_v2'
AMOUNT_FIELDS = ('quantity', 'volume', 'volume_ccy', 'volume_quote')


def schema(numeric_profile=LEGACY_NUMERIC_PROFILE):
    if numeric_profile not in (LEGACY_NUMERIC_PROFILE, NONBOOK_NUMERIC_PROFILE):
        raise ValueError('unsupported exact numeric profile')
    import pyarrow as pa
    def scale(key):
        return 24 if 'rate' in key or (numeric_profile == NONBOOK_NUMERIC_PROFILE and key in AMOUNT_FIELDS) else 18
    return pa.schema([(k, pa.string()) for k in TEXT] +
        [(k, pa.int64()) for k in ('event_ts_ms', 'observed_at_ms', 'known_from_ms')] +
        [('capacity_observed', pa.bool_())] + [(k, pa.decimal128(38, scale(k))) for k in NUMERIC],
        metadata={b'contract': b'hmd-okx-core-history-v1' if numeric_profile == LEGACY_NUMERIC_PROFILE else b'hmd-okx-nonbook-history-v1',
                  b'exact_numeric': numeric_profile.encode(),
                  b'knowledge_policy': b'EXPLICIT_HISTORICAL_EVENT_TIME_ASSUMPTION', b'private_data': b'false'})


def numeric_row(row, *, numeric_profile=LEGACY_NUMERIC_PROFILE):
    if numeric_profile not in (LEGACY_NUMERIC_PROFILE, NONBOOK_NUMERIC_PROFILE):
        raise QualificationError('unsupported exact numeric profile')
    result = {k: row.get(k) for k in TEXT + ('event_ts_ms', 'observed_at_ms', 'known_from_ms', 'capacity_observed')}
    for key in NUMERIC:
        value = row.get(key)
        if value is None:
            result[key] = None
            continue
        try:
            if isinstance(value, (float, bool)):
                raise InvalidOperation
            with localcontext() as ctx:
                ctx.prec = 100
                exact = Decimal(value)
                scale = 24 if 'rate' in key or (numeric_profile == NONBOOK_NUMERIC_PROFILE and key in AMOUNT_FIELDS) else 18
                if not exact.is_finite() or abs(exact) >= Decimal(10)**(38-scale) or exact != exact.quantize(Decimal(1).scaleb(-scale)):
                    raise InvalidOperation
        except (InvalidOperation, ValueError, TypeError):
            raise QualificationError('numeric value needs a new exact precision profile') from None
        result[key] = exact
    return result


def materialize(checkpoint_dir, output, *, guard):
    """One immutable output part per validated API page; no monthly rewrite."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    checkpoint_dir, output = Path(checkpoint_dir), Path(output)
    output.mkdir(parents=True, exist_ok=True)
    state = json.loads((checkpoint_dir/'checkpoint.json').read_text())
    parts, previous_keys = [], set()
    for ref in state['pages']:
        guard()
        source = checkpoint_dir/ref['path']
        if sha(source) != ref['sha256']:
            raise QualificationError('history source page changed')
        doc = json.loads(source.read_text())
        rows = sorted(doc['rows'], key=lambda r: (r['event_ts_ms'], int(r.get('trade_id', 0))))
        # Only overlap keys for one previous page are held, never a history-sized set.
        keys = {r['event_key'] for r in rows}
        if keys & previous_keys:
            raise QualificationError('overlapping page boundary requires revision reconciliation')
        previous_keys = keys
        if not rows:
            continue
        table = pa.Table.from_pylist([numeric_row(r) for r in rows], schema=schema())
        if table.get_total_buffer_size() > 8*1024**2:
            raise QualificationError('history page exceeds bounded materialization')
        destination = output/(source.stem+'.parquet')
        if destination.exists():
            raise QualificationError('immutable history destination already exists')
        temp = destination.with_suffix('.partial')
        pq.write_table(table, temp, compression='zstd', compression_level=6, row_group_size=4096,
                       write_statistics=True)
        with temp.open('rb') as handle:
            os.fsync(handle.fileno())
        with pq.ParquetFile(temp) as reader:
            readback = reader.read(use_threads=False)
            if not readback.equals(table, check_metadata=True):
                raise QualificationError('exact numeric history readback mismatch')
        os.replace(temp, destination)
        sync_dir(output)
        parts.append(dict(path=str(destination), sha256=sha(destination), bytes=destination.stat().st_size,
                          rows=len(rows), min_ms=min(r['event_ts_ms'] for r in rows),
                          max_ms=max(r['event_ts_ms'] for r in rows),
                          min_trade_id=min(int(r.get('trade_id',0)) for r in rows),
                          max_trade_id=max(int(r.get('trade_id',0)) for r in rows),
                          source_page_sha256=ref['sha256']))
    result = dict(status='NUMERIC_CANDIDATE_NOT_CONSUMER_RELEASE', acquisition_status=state['status'],
                  request_binding=state['binding'], parts=parts, rows=sum(p['rows'] for p in parts),
                  bytes=sum(p['bytes'] for p in parts), source_pages=len(state['pages']),
                  capacity_observed=False, raw_deleted=0)
    atomic_json(output/'result.json', result)
    return result
