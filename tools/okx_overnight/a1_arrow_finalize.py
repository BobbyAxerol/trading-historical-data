"""Private Arrow finalizer candidate; no caller/pipeline/worker uses it yet.

Caller MUST already have checked every source row, conflicting revisions,
native units and exact dedupe SQL. This helper is not that proof or a release.
It retains native Decimal buffers, not full-row Python dicts/JSON size copies.
"""
from contextlib import closing
import os
from pathlib import Path, PurePosixPath
import re
import sqlite3

from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE, schema
from collectors.okx.nonbook_archive import BoundedSink
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha, sync_dir
from tools.okx_overnight.a1_pipeline import PUBLIC_DDL

MIB = 1024**2
META = ('series_kind', 'instrument', 'bar', 'native_quantity_unit',
        'event_ts_ms', 'trade_id', 'event_key')


class OrderedKeys:
    """Validate ALL projected ordering/unit keys without storing event history."""
    def __init__(self): self.series = self.previous = self.unit = None

    def check(self, values):
        kind, instrument, bar, unit, stamp, native_trade, event = values
        require(kind in {'bars', 'mark', 'index', 'trades'}
            and type(instrument) is str and instrument
            and (bar is None or type(bar) is str)
            and (unit is None or type(unit) is str)
            and type(stamp) is int and stamp >= 0
            and type(event) is str and re.fullmatch('[a-f0-9]{64}', event),
            'A1_ARROW_METADATA_TYPES')
        require(native_trade is None or type(native_trade) is str
            and re.fullmatch(r'(?:0|[1-9][0-9]{0,127})', native_trade),
            'A1_ARROW_NATIVE_TRADE_ID')
        trade = native_trade or '0'
        key = (kind, instrument, bar or '')
        current = (stamp, len(trade), trade, event)
        actual_unit = unit or 'NO_QUANTITY_FIELD'
        if key != self.series:
            require(self.series is None or key > self.series, 'A1_ARROW_GLOBAL_SERIES_ORDER')
            self.series, self.previous, self.unit = key, None, actual_unit
        require(self.previous is None or current > self.previous, 'A1_CANONICAL_ORDER')
        require(actual_unit == self.unit, 'A1_NATIVE_UNIT_REVISION')
        self.previous = current
        return key, current, actual_unit


def finalize(stream, destination, *, prefix, expected, guard, charge, budget,
             index_cap, payload_cap, max_parts, batch_rows=256):
    """Write ONE private sorted result; never open a reconciliation/source DB.

    Only seven metadata columns become Python scalars. Native numeric/JSON
    columns go Arrow→Parquet unchanged, with exact full-table readback. A TAKE
    copies each kept span so a small slice cannot pin a large parent buffer.
    Caller owns the finite native unit/profile and separately metered SQL sort.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq
    require(type(batch_rows) is int and 1 <= batch_rows <= 1024
        and type(max_parts) is int and 1 <= max_parts <= 262144
        and type(index_cap) is int and 4096 <= index_cap <= 256*MIB
        and type(payload_cap) is int and payload_cap > index_cap+8*MIB,
        'A1_ARROW_FINITE_CAPS')
    relative = PurePosixPath(prefix)
    require(type(prefix) is str and prefix == str(relative) and not relative.is_absolute()
        and '..' not in relative.parts and '\\' not in prefix and prefix not in ('', '.', '..'),
        'A1_ARROW_RELATIVE_PREFIX')
    destination = Path(destination)
    require(destination.resolve() == destination.absolute() and destination.is_dir()
        and not any(destination.iterdir()), 'A1_ARROW_NEW_PRIVATE_DESTINATION')
    # Copy only bounded reference intervals; never reset a partly audited count.
    intervals = {}
    for key, own in expected.items():
        require(type(key) is tuple and len(key) == 3 and key[0] in {'bars', 'mark', 'index'}
            and key[2] == '1m' and len(own) <= 4096, 'A1_ARROW_EXPECTED_SERIES')
        for item in own:
            require(all(type(item[name]) is int for name in ('start_ms', 'end_ms', 'observed'))
                and 0 <= item['start_ms'] < item['end_ms']
                and item['start_ms'] % 60000 == item['end_ms'] % 60000 == 0
                and item['observed'] == 0, 'A1_ARROW_FRESH_EXPECTED_INTERVAL')
        require(all(left['end_ms'] <= right['start_ms'] or left['start_ms'] >= right['end_ms']
            for number, left in enumerate(own) for right in own[:number]),
            'A1_DISJOINT_INTERVALS')
        intervals[key] = [dict(item) for item in own]
    output_schema = schema(NONBOOK_NUMERIC_PROFILE)
    tracker = OrderedKeys()
    pending = []; pending_rows = pending_bytes = 0
    first_key = last_key = None
    parts = written = rows = series_count = 0
    active = stats = None
    observed_series = set()
    index = destination/'index.sqlite'
    guard()
    with closing(sqlite3.connect(index)) as public:
        public.executescript(PUBLIC_DDL)
        public.execute(f'PRAGMA max_page_count={index_cap//4096}')

        def flush():
            nonlocal pending_rows, pending_bytes, parts, written, first_key, last_key
            if not pending: return
            budget(); parts += 1
            require(parts <= max_parts, 'A1_CANONICAL_PART_CAP')
            table = pa.concat_tables(pending)
            require(table.num_rows == pending_rows <= 4096
                and table.get_total_buffer_size() <= 8*MIB, 'A1_CANONICAL_ARROW_CAP')
            path = destination/f'part-{parts:08d}.parquet'
            with path.open('xb') as handle:
                sink = BoundedSink(handle, min(16*MIB, payload_cap-index_cap-8*MIB-written))
                pq.write_table(table, sink, compression='zstd', compression_level=6,
                    row_group_size=4096, write_statistics=True)
                sink.flush(); os.fsync(handle.fileno())
            length = path.stat().st_size
            written += length; charge(2*length)
            with pq.ParquetFile(path) as reader:
                require(reader.read(use_threads=False).equals(table, check_metadata=True),
                    'A1_EXACT_CANONICAL_READBACK')
            public.execute('INSERT INTO parts VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)',
                (series_count, f'{prefix}/{path.name}', sha(path), length, pending_rows,
                 *first_key, *last_key))
            pending.clear(); pending_rows = pending_bytes = 0
            first_key = last_key = None

        def append_span(table, keys, start, count):
            nonlocal pending_rows, pending_bytes, first_key, last_key
            while count:
                guard()
                if pending_rows == 4096: flush()
                take = min(count, 4096-pending_rows)
                while True:
                    # Native TAKE trims buffers, including variable-width raw JSON.
                    piece = table.take(pa.array(range(start, start+take), type=pa.int32()))
                    size = piece.get_total_buffer_size()
                    if size <= 8*MIB: break
                    require(take > 1, 'A1_ARROW_SINGLE_ROW_CAP'); take = max(1, take//2)
                if pending and pending_bytes+size > 8*MIB: flush()
                if not pending: first_key = keys[start]
                pending.append(piece); pending_rows += take; pending_bytes += size
                last_key = keys[start+take-1]
                start += take; count -= take

        def finish_series():
            if active is None: return
            flush()
            public.execute('INSERT INTO series VALUES (?,?,?,?,?,?,?,?,?)',
                (series_count, *active, stats['unit'], stats['rows'], stats['first'], stats['last'], stats['gap']))
            for item in intervals.get(active, ()):
                total = (item['end_ms']-item['start_ms'])//60000
                require(item['observed'] <= total, 'A1_EXPECTED_MINUTES')
                public.execute('INSERT INTO coverage VALUES (?,?,?,?,?,?)',
                    (series_count, item['start_ms'], item['end_ms'], total,
                     item['observed'], total-item['observed']))

        with closing(stream.to_arrow_reader(batch_size=batch_rows)) as reader:
            for batch in reader:
                guard()
                table = pa.Table.from_batches([batch])
                require(table.num_rows <= batch_rows and table.get_total_buffer_size() <= 64*MIB
                    and table.schema.equals(output_schema, check_metadata=False),
                    'A1_ARROW_EXACT_NATIVE_SCHEMA_OR_BATCH_CAP')
                table = table.replace_schema_metadata(output_schema.metadata)
                if not table.num_rows: continue
                metadata = [table[name].to_pylist() for name in META]
                keys = []; start = 0
                for number, values in enumerate(zip(*metadata)):
                    if number % 256 == 0: guard()
                    key, current, unit = tracker.check(values); keys.append(current)
                    if key != active:
                        if number > start: append_span(table, keys, start, number-start)
                        finish_series(); series_count += 1; active = key; start = number
                        observed_series.add(key)
                        stats = dict(unit=unit, rows=0, first=current[0], last=current[0], gap=0)
                    stamp = current[0]
                    stats['rows'] += 1; stats['gap'] = max(stats['gap'], stamp-stats['last']); stats['last'] = stamp
                    for item in intervals.get(key, ()):
                        if item['start_ms'] <= stamp < item['end_ms']:
                            require(stamp % 60000 == 0, 'A1_EXPECTED_MINUTE_GRID'); item['observed'] += 1
                    rows += 1
                append_span(table, keys, start, table.num_rows-start)
                budget()
        finish_series()
        require(rows > 0 and set(intervals) <= observed_series, 'A1_EXPECTED_SERIES_MISSING')
        public.commit()
        require(public.execute('PRAGMA integrity_check').fetchone() == ('ok',), 'A1_PUBLIC_INDEX_INTEGRITY')
    with index.open('rb') as handle: os.fsync(handle.fileno())
    require(index.stat().st_size <= index_cap
        and written+index.stat().st_size+8*MIB <= payload_cap, 'A1_OUTPUT_METADATA_RESERVE')
    sync_dir(destination); budget()
    missing = sum((item['end_ms']-item['start_ms'])//60000-item['observed']
        for own in intervals.values() for item in own)
    return dict(status='PRIVATE_ARROW_FINALIZATION_NOT_ACCEPTANCE', rows=rows, parts=parts,
        canonical_payload_bytes=written, series=series_count, gap_buckets=missing,
        expected_intervals=sum(map(len, intervals.values())),
        expected_intervals_complete=bool(intervals) and missing == 0,
        canonical_order_checked_rows=rows, consumer_released=False, source_proof_verified=False)
