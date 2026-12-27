"""Offline hash/unit/codec audit of the ONE retained source probe; no GET/write."""
import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path

from collectors.okx.catalog import QualificationError
from collectors.okx.client import decode_envelope
from collectors.okx.venue_bars import DAY, MINUTE, Instrument, normalize_candle, require
from collectors.okx.venue_journal import schema
from tools.okx_venue_source_probe import ROOT


def inspect(root=ROOT, *, codec=False):
    root = Path(root)
    require(root.resolve() == root, 'VENUE_PROOF_PHYSICAL_ROOT')
    count = 0
    def read(name):
        nonlocal count
        path = root / name
        require(path.resolve() == path and path.stat().st_size <= 2 * 1024**2,
                'VENUE_PROOF_BOUNDED_REGULAR_INPUT')
        raw = path.read_bytes()
        count += len(raw)
        require(count <= 8 * 1024**2, 'VENUE_PROOF_AUDIT_READ_CAP')
        return raw
    result_raw = read('result.json')
    result = json.loads(result_raw)
    authority = json.loads(read('authority.json'))
    require(result['status'] == 'SOURCE_PROBE_CAPTURED_NOT_HISTORY_ACCEPTANCE'
            and result['failure'] is None and result['attempts'] == len(result['results']) == 24
            and result['unknown_reserved_bytes'] == 0 and result['consumer_released'] is False
            and [r['request'] for r in result['results']] == authority['requests'], 'VENUE_PROOF_EXACT24_TERMINAL')
    registries, native_rows, conflicts = {}, [], Counter()
    for index, ref in enumerate(result['results'], 1):
        raw = read(f'response-{index:02d}.json')
        pin = hashlib.sha256(raw).hexdigest()
        require(len(raw) == ref['bytes'] and pin == ref['response_sha256'], 'VENUE_PROOF_RESPONSE_PIN')
        data = decode_envelope(raw)
        require(len(data) == ref['rows'], 'VENUE_PROOF_ROW_COUNTS')
        request = ref['request']
        attempt = json.loads(read(f'attempt-{index:02d}.json'))
        require(attempt['request'] == request, 'VENUE_PROOF_ATTEMPT_REQUEST')
        observed_ms = int(attempt['at_epoch'] * 1000)
        if request['kind'] == 'registry':
            registries[request['params']['instType']] = {r['instId']: r for r in data}
            continue
        symbol = request['params']['instId']
        market = 'SWAP' if symbol.endswith('-SWAP') else 'FUTURES' if symbol.rsplit('-', 1)[-1].isdigit() else 'SPOT'
        metadata = registries[market][symbol]
        inst = Instrument(symbol, market, *symbol.split('-')[:2],
            expiry_ms=int(metadata['expTime']) if market == 'FUTURES' else None,
            listed_ms=int(metadata['listTime']))
        duration = MINUTE if request['params']['bar'] == '1m' else DAY
        for original in data:
            require(request['target_ms'] <= int(original[0]) < request['target_ms'] + 3 * duration,
                    'VENUE_PROOF_EXACT_TARGET_WINDOW')
            try:
                row = normalize_candle(original, inst, interval=request['params']['bar'],
                    observed_ms=observed_ms, source_sha256=pin)
            except QualificationError as exc:
                if str(exc) != 'OKX_PRE_LISTING_ROW':
                    raise
                conflicts[request['kind']] += 1
                continue  # Diagnostic counter only, NEVER a filtered release.
            require(row is not None, 'VENUE_PROOF_CLOSED_ONLY')
            if duration == MINUTE:
                native_rows.append(row)
    require(len(native_rows) == 33 and dict(conflicts) == {
        'spot_prelisting_daily': 6, 'delivery_prelisting_daily': 12}, 'VENUE_PROOF_EXPECTED_OBSERVATIONS')
    report = dict(status='SOURCE_SAMPLE_HASH_AND_NATIVE_UNITS_PASS_NOT_HISTORY_ACCEPTANCE',
        result_sha256=hashlib.sha256(result_raw).hexdigest(), native_minute_rows=33,
        daily_conflict_rows=dict(conflicts), read_bytes=count, runtime_writes=0,
        network_requests=0, consumer_released=False, historical_pit_proved=False,
        raw_deleted=0, whole_native_bars_required=True, archive_volume_splice_allowed=False)
    if codec:
        import pyarrow as pa
        import pyarrow.parquet as pq
        table = pa.Table.from_pylist(native_rows, schema=schema())
        sink = pa.BufferOutputStream()
        pq.write_table(table, sink, compression='zstd', compression_level=6,
            row_group_size=4096, write_statistics=True)
        raw = sink.getvalue()
        with pq.ParquetFile(pa.BufferReader(raw)) as part:
            require(part.read(use_threads=False).equals(table, check_metadata=True),
                    'VENUE_PROOF_EXACT_NATIVE_CODEC_READBACK')
        report['codec_sample'] = dict(rows=33, arrow_bytes=table.get_total_buffer_size(),
            parquet_bytes=raw.size, exact_readback=True, full_history_forecast=False)
    return report


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--codec', action='store_true', help='Use normal primus-build slot; in-memory only.')
    args = parser.parse_args()
    print(json.dumps(inspect(codec=args.codec), sort_keys=True))
