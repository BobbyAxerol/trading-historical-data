"""Finite operator-only acceptance. Run as Bobby THROUGH primus-build.

All 13 fixtures must pass before bounded real reads. No network, Store,
runtime writes, publication, manifest/ACL edits, SDK install or live service.
"""
from contextlib import contextmanager
import datetime as dt
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import sqlite3
import sys
import time
import unittest

REPO = Path(__file__).resolve().parents[2]
ROOT = Path('/srv/primus/historical-market-data/state/okx_historical/phase_eth_liquidity/20261111-v1')
VOLUME = Path('/mnt/primus_market_data_01/primus/historical-market-data')
QUERIES = (
    ('rfq_package', 'ETH_PACKAGE', None),
    ('rfq_leg', 'ETH-USDT', None),
    ('nitro_candle', 'ETH-USDT_ETH-USDT-SWAP', '1m'),
    ('nitro_candle', 'ETH-USDT_ETH-USDT-SWAP', '1Dutc'),
    ('nitro_book_l5', 'ETH-USD-SWAP_ETH-USD-261127', None),
)


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


@contextmanager
def readonly():
    db = sqlite3.connect((ROOT/'ledger.sqlite').as_uri()+'?mode=ro', uri=True, timeout=2)
    try:
        db.execute('PRAGMA query_only=ON')
        db.set_progress_handler(lambda: time.monotonic() >= STARTED+90, 10000)
        yield db
    finally:
        db.close()


def compare_source(value, source):
    require(source is not None and source[:3] ==
            (value['dataset_check'], value['instrument'], value['event_ts_ms']), 'source index mismatch')
    payload = json.loads(source[3])
    require(json.loads(value['payload_json']) == payload, 'Parquet/source payload mismatch')
    for name in ('price', 'quantity', 'open', 'high', 'low', 'close', 'volume'):
        expected = Decimal(payload[name]) if payload.get(name) is not None else None
        require(value[name] == expected, 'exact Decimal mismatch: '+name)
    for side in ('bids', 'asks'):
        expected, actual = payload.get(side), value[side]
        require((actual is None) == (expected is None), 'missing-side mismatch')
        if expected is not None:
            require(len(actual) == len(expected), 'native depth mismatch')
            for got, native in zip(actual, expected):
                require(got == dict(price=Decimal(native[0]), quantity=Decimal(native[1]),
                    norders=int(native[2]) if native[2] is not None else None), 'native level mismatch')


def check_case(reader, dataset, instrument, bar):
    with readonly() as db:
        sql = 'SELECT min(event_ms),max(event_ms) FROM records WHERE dataset=? AND instrument=? AND part IS NOT NULL'
        params = [dataset, instrument]
        if bar is not None:
            sql += " AND json_extract(payload,'$.bar')=?"
            params.append(bar)
        first, last = db.execute(sql, params).fetchone()
    require(first is not None, 'required materialized series missing: '+dataset)
    end = min(last+1, first+(32*86400000 if bar == '1Dutc' else 3600000))
    request = dict(dataset=dataset, instrument=instrument, bar=bar, start_ms=first,
                   end_ms=end, max_rows=16, max_bytes=256*1024)
    cursor = snapshot = after = None
    seen = set()
    rows = pages = checksums = maximum_arrow = 0
    digest = hashlib.sha256()
    began = time.monotonic()
    for _ in range(4):
        require(time.monotonic() < STARTED+90, 'finite audit wall budget')
        page = reader.page(**request, cursor=cursor)
        snapshot = snapshot or page['snapshot']
        require(page['snapshot'] == snapshot, 'moving query snapshot')
        require(page['rows'] <= 16 and page['bytes'] <= 256*1024, 'output row/byte bound')
        maximum_arrow = max(maximum_arrow, page['table'].get_total_buffer_size())
        checksums += page.get('checksum_bytes', 0)
        require(checksums <= 32*1024**2, 'finite per-case checksum budget')
        values = page['table'].to_pylist()
        with readonly() as db:
            for value in values:
                rowid = value['row_id']
                key = (value['event_ts_ms'], rowid)
                require(rowid not in seen and (after is None or key > after), 'duplicate/unordered page')
                require(first <= key[0] < end, 'half-open range mismatch')
                source = db.execute('SELECT dataset,instrument,event_ms,payload FROM records WHERE id=?', (rowid,)).fetchone()
                compare_source(dict(value, dataset_check=dataset), source)
                digest.update(json.dumps([rowid, key[0], value['record_id']], separators=(',', ':')).encode())
                seen.add(rowid)
                after = key
        rows += len(values)
        pages += 1
        cursor = page['cursor']
        del page, values
        if cursor is None:
            break
    require(rows > 0, 'actual query returned no rows')
    return dict(dataset=dataset, instrument=instrument, bar=bar, start_ms=first, end_ms=end,
        rows=rows, pages=pages, query_exhausted=cursor is None, snapshot=snapshot,
        checksummed_part_bytes=checksums, max_output_arrow_backing_bytes=maximum_arrow,
        seconds=time.monotonic()-began, ordered_key_sha256=digest.hexdigest(),
        source_payload_decimal_levels='PASS', cursor_semantics='fixed_query_double_watermark')


def main():
    global STARTED
    STARTED = time.monotonic()
    require(os.getuid() == 1000 and not sys.argv[1:], 'Bobby/no arguments only')
    require('primus-build.slice/primus-build-' in Path('/proc/self/cgroup').read_text(),
            'run through primus-build; never bypass slot')
    for name in ('OPENBLAS_NUM_THREADS', 'OMP_NUM_THREADS', 'MKL_NUM_THREADS', 'NUMEXPR_NUM_THREADS'):
        os.environ[name] = '1'
    os.sched_setaffinity(0, {min(os.sched_getaffinity(0))})
    resource.setrlimit(resource.RLIMIT_AS, (1536*1024**2, 1536*1024**2))
    resource.setrlimit(resource.RLIMIT_CPU, (60, 60))
    signal.alarm(90)
    sys.path.insert(0, str(REPO))
    suite = unittest.defaultTestLoader.loadTestsFromName('tests.liquidity_pilot.test_reader_candidate')
    require(suite.countTestCases() == 13, 'exact 13-fixture suite required')
    result = unittest.TextTestRunner(verbosity=1).run(suite)
    require(result.wasSuccessful() and not result.skipped, 'fixtures failed; NO real reads performed')
    import pyarrow as pa
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    from collectors.okx.liquidity_pilot.reader_candidate import PrivateLiquidityParquetReader
    require(ROOT.stat().st_dev == VOLUME.stat().st_dev and ROOT.stat().st_dev != REPO.stat().st_dev,
            'private pilot must remain on the accepted separate volume')
    require(json.loads((VOLUME/'.volume-identity.json').read_text())['volume_uuid'] ==
            'd6f27697-65af-4e65-8b24-78f735ccd84e', 'volume identity changed')
    queries = [check_case(PrivateLiquidityParquetReader(ROOT), *case) for case in QUERIES]
    usage = resource.getrusage(resource.RUSAGE_SELF)
    require(usage.ru_maxrss*1024 < 512*1024**2, 'measured process RSS above acceptance ceiling')
    print(json.dumps(dict(status='PRIVATE_READER_FIXTURES_AND_BOUNDED_REAL_READ_PASS',
        at_utc=dt.datetime.now(dt.timezone.utc).isoformat(), fixtures=13, skipped=0,
        pyarrow=pa.__version__, source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        real_queries=queries, peak_process_rss_bytes=usage.ru_maxrss*1024,
        cpu_seconds=usage.ru_utime+usage.ru_stime, total_seconds=time.monotonic()-STARTED,
        limits=dict(affinity_cpus=1, address_space_bytes=1536*1024**2, cpu_seconds=60,
                    wall_seconds=90, measured_rss_acceptance_bytes=512*1024**2,
                    global_checksums_upper_bytes=5*32*1024**2),
        capabilities='PRIVATE_CANDIDATE_NOT_CONSUMER_RELEASE', network_requests=0,
        runtime_writes=0, manifest_changes=0, permanent_updater_started=False), sort_keys=True), flush=True)


if __name__ == '__main__':
    main()
