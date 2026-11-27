"""F4 liquidity ID allocation and old-preserving PUBLIC metadata union.

No controller, transport, Parquet IO, acceptance or publication lives here.
The unchanged packet-L builder indexes only its input Store; callers can first
use append_records() instead of Store.commit(), materialize with the original
writer, and build that NEW Store's locator with the original snapshot builder.
union_locators() then combines that locator with the pinned original locator.
Old Parquet row_id values and old public paths are NEVER rewritten or repinned.

Hashes below authenticate caller-selected immutable metadata, NOT the current
manifest, actual source/all-field readback, RFQ package completeness across
captures, overlap/revision qualification, native reader or user acceptance.
All those independent gates, locks, process-rchar/CPU/RSS/deadline accounting,
new-part linking and release remain the admitted caller's responsibility.
"""
from contextlib import contextmanager, closing
from collections import OrderedDict
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import sqlite3
import stat
import sys
import time
from itertools import islice
from tools.okx_overnight.f4_failure_cleanup import finish as cleanup

from collectors.okx.liquidity_pilot.liquidity import digest, encoded
from collectors.okx.liquidity_pilot.public_snapshot import SCHEMA
from loaders.okx_liquidity import CONTRACT, DATASETS, _integer, _require

I64 = 2**63-1
MIB = 1024**2
ALLOCATOR_KEY = 'f4_monotonic_public_row_ids_v1'
PUBLIC_COLUMNS = {
    'parts': ('id', 'path', 'sha', 'bytes', 'rows'),
    'series': ('id', 'dataset', 'instrument', 'bar', 'rows', 'first_ms', 'last_ms'),
    'events': ('row_id', 'series_id', 'event_ms', 'part_id', 'payload_bytes', 'revision'),
}
PUBLIC_TYPES = {
    'parts': ('INTEGER', 'TEXT', 'TEXT', 'INTEGER', 'INTEGER'),
    'series': ('INTEGER', 'TEXT', 'TEXT', 'TEXT', 'INTEGER', 'INTEGER', 'INTEGER'),
    'events': ('INTEGER', 'INTEGER', 'INTEGER', 'INTEGER', 'INTEGER', 'BLOB'),
}
# At most four immutable, fully reconciled public-index summaries. No rows,
# handles, lease/ACK/STOP, admission result or source acceptance are cached.
# A hit is usable only AFTER this invocation rehashes the entire pinned FD.
_METADATA_PROOFS = OrderedDict()


def _sha(value):
    return type(value) is str and len(value) == 64 and all(c in '0123456789abcdef' for c in value)


def _signature(value):
    return (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns)


def _relative(value):
    _require(type(value) is str and len(value) <= 1024 and '\\' not in value,
             'F4_LIQUIDITY_PUBLIC_PATH_BOUND')
    path = PurePosixPath(value)
    _require(value.startswith('crypto/okx/liquidity/') and not path.is_absolute()
             and '..' not in path.parts and str(path) == value,
             'F4_LIQUIDITY_PUBLIC_PATH_NOT_PRIVATE_OR_ESCAPING')


@dataclass(frozen=True)
class Limits:
    index_bytes: int = 256*MIB
    events: int = 10_000_000
    parts: int = 100_000
    series: int = 65_536
    # Use the existing <=256 fence, not a larger universe/RAM allowance.
    # Progress handlers and per-batch live checks remain unchanged.
    batch_rows: int = 256

    def validate(self):
        _require(_integer(self.index_bytes, 4096, 256*MIB)
                 and _integer(self.events, 1, 10_000_000)
                 and _integer(self.parts, 1, 100_000)
                 and _integer(self.series, 1, 65_536)
                 and _integer(self.batch_rows, 1, 256), 'F4_LIQUIDITY_FINITE_METADATA_BOUNDS')


@dataclass(frozen=True)
class LocatorPin:
    """Exact descriptor bytes+SHA and index pins; never an adopt-latest API.

    descriptor_bytes is the bounded original release.json body, not a rebuilt
    projection. Its index SHA/bytes and both original watermarks are checked.
    The admitted caller independently authenticates this descriptor's current
    release reference; supplying a hash is not manifest or source acceptance.
    """
    path: Path
    sha256: str
    bytes: int
    descriptor_sha256: str
    descriptor_bytes: bytes


@dataclass(frozen=True)
class IdBase:
    """Minted from an actually hashed original locator, before new writing."""
    original_index_sha256: str
    original_index_bytes: int
    original_descriptor_sha256: str
    original_max_row_id: int
    original_indexed_max_row_id: int

    def document(self):
        return dict(schema='HMD_F4_LIQUIDITY_ID_BASE_V1', **vars(self))

    def validate(self):
        _require(_sha(self.original_index_sha256) and _sha(self.original_descriptor_sha256)
                 and _integer(self.original_index_bytes, 4096, 256*MIB)
                 and _integer(self.original_max_row_id, 1, I64-1)
                 and _integer(self.original_indexed_max_row_id, 1, self.original_max_row_id),
                 'F4_LIQUIDITY_AUTHENTICATED_NONEXHAUSTED_ORIGINAL_ID_BASE')


def _schema(db):
    objects = db.execute("SELECT type,name FROM sqlite_master WHERE name NOT GLOB 'sqlite_*'").fetchmany(9)
    _require(len(objects) <= 8 and {name for kind, name in objects if kind == 'table'} == set(PUBLIC_COLUMNS)
             and all(kind in {'table', 'index'} for kind, _ in objects),
             'F4_LIQUIDITY_ONLY_ORIGINAL_PUBLIC_TABLES_NO_TRIGGERS_VIEWS')
    for table, names in PUBLIC_COLUMNS.items():
        fields = list(db.execute('PRAGMA table_info('+table+')'))
        _require(tuple(r[1] for r in fields) == names
                 and tuple(r[2] for r in fields) == PUBLIC_TYPES[table]
                 and tuple(r[5] for r in fields) == (1,)+(0,)*(len(names)-1),
                 'F4_LIQUIDITY_EXACT_ORIGINAL_PUBLIC_SCHEMA')
    indexes = {}
    for table in PUBLIC_COLUMNS:
        for _, name, unique, *_ in db.execute('PRAGMA index_list('+table+')'):
            indexes[(table, name)] = (unique, tuple(r[2] for r in db.execute('PRAGMA index_info("'+name.replace('"', '""')+'")')))
    _require(indexes.get(('events', 'event_range')) == (0, ('series_id', 'event_ms', 'row_id'))
             and indexes.get(('events', 'event_part')) == (0, ('part_id', 'row_id'))
             and any(t == 'parts' and v == (1, ('path',)) for (t, _), v in indexes.items())
             and any(t == 'series' and v == (1, ('dataset', 'instrument', 'bar')) for (t, _), v in indexes.items()),
             'F4_LIQUIDITY_ORIGINAL_INDEXED_BOUNDED_QUERIES')


def _stream(db, query, args, *, limits, guard):
    cursor = db.execute(query, args)
    try:
        while True:
            guard()
            values = cursor.fetchmany(limits.batch_rows)
            if not values:
                return
            yield from values
    finally:
        cleanup(sys.exc_info()[1],cursor.close)


class SQLiteProgressGuard:
    """Keep the FIRST original stop: sqlite3 otherwise masks callback errors.

    Once stopped, every subsequent callback still interrupts. Call rethrow()
    outside SQLite before any success return and while handling an interrupt.
    No new identity/lease guard, exception text logging or retry is introduced.
    """
    def __init__(self,guard):
        self.guard=guard
        self.failure=None

    def __call__(self):
        if self.failure is not None:return 1
        try:self.guard()
        except BaseException as error:
            self.failure=error
            return 1
        return 0

    def rethrow(self,interrupted=None):
        if self.failure is not None:
            if interrupted is self.failure:raise self.failure
            raise self.failure from interrupted


def _series(value):
    ident, dataset, instrument, bar, count, first, last = value
    _require(_integer(ident, 1, I64) and dataset in DATASETS
             and type(instrument) is str and 0 < len(instrument) <= 160
             and ((dataset == 'nitro_candle' and bar in {'1m', '1Dutc'})
                  or (dataset != 'nitro_candle' and bar == ''))
             and _integer(count, 1, I64) and _integer(first, 0, I64)
             and _integer(last, first, I64), 'F4_LIQUIDITY_EXPLICIT_NATIVE_SERIES')


def _metadata(db, *, limits, guard):
    """Validate all metadata with bounded Python batches and indexed aggregates."""
    _schema(db)
    counts = {t: db.execute('SELECT count(*) FROM '+t).fetchone()[0] for t in PUBLIC_COLUMNS}
    _require(0 < counts['parts'] <= limits.parts and 0 < counts['series'] <= limits.series
             and 0 < counts['events'] <= limits.events, 'F4_LIQUIDITY_METADATA_CARDINALITY_CAP')
    previous = 0
    for ident, path, sha, size, rows in _stream(db, 'SELECT * FROM parts ORDER BY id', (), limits=limits, guard=guard):
        _relative(path)
        _require(_integer(ident, previous+1, I64) and _sha(sha)
                 and _integer(size, 1, 32*MIB) and _integer(rows, 1, 4096),
                 'F4_LIQUIDITY_ORIGINAL_IMMUTABLE_PART_METADATA')
        previous = ident
        found = db.execute('SELECT count(*) FROM events INDEXED BY event_part WHERE part_id=?', (ident,)).fetchone()[0]
        _require(found == rows, 'F4_LIQUIDITY_PART_ALL_EVENT_COUNT_RECONCILIATION')
        # At most 4096 references per part, not a whole-history GROUP BY spool.
        datasets = db.execute('''SELECT count(DISTINCT s.dataset) FROM events e INDEXED BY event_part
            JOIN series s ON s.id=e.series_id WHERE e.part_id=?''', (ident,)).fetchone()[0]
        _require(datasets == 1, 'F4_LIQUIDITY_ONE_NATIVE_DATASET_PER_PART')
    for value in _stream(db, 'SELECT * FROM series ORDER BY id', (), limits=limits, guard=guard):
        _series(value)
        actual = db.execute('SELECT count(*),min(event_ms),max(event_ms) FROM events INDEXED BY event_range WHERE series_id=?', (value[0],)).fetchone()
        _require(actual == value[4:], 'F4_LIQUIDITY_SERIES_ALL_EVENT_SUMMARY_RECONCILIATION')
    previous = 0
    query = '''SELECT e.row_id,e.series_id,e.event_ms,e.part_id,e.payload_bytes,e.revision,
        s.dataset,s.bar,p.id FROM events e LEFT JOIN series s ON s.id=e.series_id
        LEFT JOIN parts p ON p.id=e.part_id ORDER BY e.row_id'''
    for row in _stream(db, query, (), limits=limits, guard=guard):
        ident, sid, event, pid, size, revision, dataset, bar, bound = row
        _require(_integer(ident, previous+1, I64) and _integer(sid, 1, I64)
                 and _integer(pid, 1, I64) and bound == pid and dataset in DATASETS
                 and _integer(event, 0, I64) and _integer(size, 1, 4*MIB)
                 and type(revision) is bytes and len(revision) == 32,
                 'F4_LIQUIDITY_ALL_EVENT_TYPES_AND_NO_ORPHAN_LOCATORS')
        if dataset == 'nitro_candle':
            _require(event % (60000 if bar == '1m' else 86400000) == 0,
                     'F4_LIQUIDITY_NATIVE_1M_1DUTC_NOT_RESAMPLED')
        previous = ident
    return dict(counts, max_row_id=previous,
                max_part_id=db.execute('SELECT max(id) FROM parts').fetchone()[0],
                max_series_id=db.execute('SELECT max(id) FROM series').fetchone()[0])


def _metadata_proof_key(pin, limits):
    # Sample validator inputs each time. batch_rows changes fetch granularity,
    # not valid contents; its unchanged <=256 fence is checked by _locator.
    return (pin.sha256,pin.bytes,pin.descriptor_sha256,
        (limits.index_bytes,limits.events,limits.parts,limits.series),
        (_metadata,_schema,_series,_stream,_relative,_signature,_sha,_integer,_require,
         I64,MIB,CONTRACT,tuple(sorted(DATASETS)),tuple(PUBLIC_COLUMNS.items()),tuple(PUBLIC_TYPES.items())))


@contextmanager
def _locator(pin, *, limits, guard, charge):
    limits.validate()
    _require(type(pin) is LocatorPin and _sha(pin.sha256) and _sha(pin.descriptor_sha256)
             and _integer(pin.bytes, 4096, limits.index_bytes), 'F4_LIQUIDITY_EXACT_INPUT_PINS')
    _require(type(pin.descriptor_bytes) is bytes and 0 < len(pin.descriptor_bytes) <= MIB,
             'F4_LIQUIDITY_BOUNDED_EXACT_DESCRIPTOR_BYTES')
    guard(); charge('read_bytes', len(pin.descriptor_bytes))
    _require(hashlib.sha256(pin.descriptor_bytes).hexdigest() == pin.descriptor_sha256,
             'F4_LIQUIDITY_ORIGINAL_DESCRIPTOR_SHA256')
    def object_pairs(pairs):
        result = {}
        for key, value in pairs:
            _require(key not in result, 'F4_LIQUIDITY_DESCRIPTOR_DUPLICATE_KEY')
            result[key] = value
        return result
    try:
        descriptor = json.loads(pin.descriptor_bytes, object_pairs_hook=object_pairs,
            parse_constant=lambda _: (_ for _ in ()).throw(ValueError('F4_LIQUIDITY_DESCRIPTOR_NONFINITE')))
    except (ValueError, UnicodeError, RecursionError):
        raise ValueError('F4_LIQUIDITY_INVALID_EXACT_DESCRIPTOR_JSON') from None
    _require(type(descriptor) is dict and descriptor.get('status') == 'ACCEPTED_PUBLIC_SNAPSHOT'
             and descriptor.get('contract') == CONTRACT and type(descriptor.get('index')) is dict
             and descriptor['index'].get('sha256') == pin.sha256
             and type(descriptor['index'].get('bytes')) is int and descriptor['index']['bytes'] == pin.bytes,
             'F4_LIQUIDITY_DESCRIPTOR_EXACT_ORIGINAL_INDEX_BINDING')
    _relative(descriptor['index'].get('path'))
    watermarks = descriptor.get('watermarks')
    _require(type(watermarks) is list and len(watermarks) == 2
             and all(_integer(value, 1, I64) for value in watermarks),
             'F4_LIQUIDITY_ORIGINAL_CAPTURE_AND_MATERIALIZATION_WATERMARKS')
    path = Path(pin.path)
    _require(path.is_absolute() and path.resolve() == path and not path.is_symlink(),
             'F4_LIQUIDITY_PHYSICAL_PINNED_INDEX')

    def check():
        guard()
        _require(not any(Path(str(path)+suffix).exists() or Path(str(path)+suffix).is_symlink()
                         for suffix in ('-wal', '-shm', '-journal')),
                 'F4_LIQUIDITY_IMMUTABLE_INDEX_REFUSES_ALL_SIDECARS')
        if handle is not None:
            _require(_signature(path.stat(follow_symlinks=False)) == identity
                     == _signature(os.fstat(handle)), 'F4_LIQUIDITY_PINNED_INDEX_IDENTITY_CHANGED')

    handle = None
    check()
    handle = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    db = None
    progress = None
    try:
        info = os.fstat(handle); identity = _signature(info)
        _require(stat.S_ISREG(info.st_mode) and info.st_size == pin.bytes,
                 'F4_LIQUIDITY_EXACT_PINNED_INDEX_BYTES')
        charge('read_bytes', pin.bytes)
        hashed = hashlib.sha256()
        while True:
            check(); block = os.read(handle, MIB)
            if not block:
                break
            hashed.update(block)
        _require(hashed.hexdigest() == pin.sha256, 'F4_LIQUIDITY_PINNED_INDEX_SHA256')
        # The open descriptor fixes the inode even if a name is replaced.
        db = sqlite3.connect('file:/proc/self/fd/'+str(handle)+'?mode=ro&immutable=1', uri=True, timeout=2)
        db.execute('PRAGMA query_only=ON'); db.execute('PRAGMA cache_size=-8192')
        db.execute('PRAGMA temp_store=MEMORY'); db.execute('PRAGMA trusted_schema=OFF')
        progress = SQLiteProgressGuard(check)
        db.set_progress_handler(progress, 10000)
        proof_key = _metadata_proof_key(pin,limits)
        proof = _METADATA_PROOFS.get(proof_key)
        metadata = (_metadata(db, limits=limits, guard=check) if proof is None else dict(proof))
        progress.rethrow()
        _require(metadata['max_row_id'] <= watermarks[0] and metadata['max_part_id'] <= watermarks[1],
                 'F4_LIQUIDITY_DESCRIPTOR_WATERMARK_BELOW_ACTUAL_INDEX_MAXIMUM')
        metadata['records_watermark'] = watermarks[0]
        check()
        candidate=tuple(metadata.items())  # Never share the caller's dict.
        yield db, metadata, check
        progress.rethrow()
        check()
        # A failed full validation/identity/live guard never installs a proof.
        # Values are immutable scalars; callers receive a separate dictionary.
        # Every subsequent hit still rehashes all bytes and runs live guards.
        if proof_key not in _METADATA_PROOFS and len(_METADATA_PROOFS)>=4:
            _METADATA_PROOFS.popitem(last=False)
        _METADATA_PROOFS[proof_key]=candidate
        _METADATA_PROOFS.move_to_end(proof_key)
    except BaseException as error:
        if progress is not None:progress.rethrow(error)
        raise
    finally:
        cleanup(sys.exc_info()[1],*([] if db is None else [db.close]),lambda:os.close(handle))


def authenticated_id_base(original, *, guard, charge, limits=Limits()):
    """Hash/schema/reconcile original metadata; no original payload is opened."""
    with _locator(original, limits=limits, guard=guard, charge=charge) as (_, metadata, _):
        result = IdBase(original.sha256, original.bytes, original.descriptor_sha256,
                        metadata['records_watermark'], metadata['max_row_id'])
        result.validate()
        return result


def _store(db):
    _require(type(db) is sqlite3.Connection and not db.in_transaction,
             'F4_LIQUIDITY_OWN_STOPPED_TRANSACTION_REQUIRED')
    fields = tuple(r[1] for r in db.execute('PRAGMA table_info(records)'))
    _require(fields == ('id', 'dataset', 'instrument', 'event_ms', 'record_key', 'revision', 'payload', 'part')
             and tuple(r[1] for r in db.execute('PRAGMA table_info(meta)')) == ('k', 'v'),
             'F4_LIQUIDITY_ORIGINAL_STORE_RECORD_AND_META_SCHEMA')


def prepare_allocator(store, original, *, guard, charge, limits=Limits()):
    """Initialize ONLY a new empty Store, or recheck its exact retained binding.

    Caller owns the original Store's writer lease. Every subsequent insertion
    MUST use append_records(), never the inherited auto-rowid Store.commit().
    A changed base, deleted row or untracked auto-ID insertion fails closed.

    The base is derived from actual pinned descriptor bytes and immutable
    SQLite, not an unauthenticated caller-supplied maximum. The descriptor's
    full records watermark also reserves old pending/excluded rows above the
    public indexed maximum. Returns that authenticated IdBase.
    """
    base = authenticated_id_base(original, guard=guard, charge=charge, limits=limits)
    guard()
    with store.lock:
        _store(store.db)
        row = store.db.execute('SELECT v FROM meta WHERE k=?', (ALLOCATOR_KEY,)).fetchone()
        if row is not None:
            state = json.loads(row[0]); _allocator_state(store.db, base, state)
            return base
        _require(store.db.execute('SELECT count(*) FROM records').fetchone() == (0,)
                 and store.db.execute('SELECT count(*) FROM parts').fetchone() == (0,),
                 'F4_LIQUIDITY_ALLOCATE_BEFORE_FIRST_RECORD_OR_MATERIALIZATION')
        state = dict(base=base.document(), next_id=base.original_max_row_id+1, inserted_rows=0)
        with store.db:
            store.db.execute('INSERT INTO meta VALUES(?,?)', (ALLOCATOR_KEY, encoded(state)))
        return base


def _allocator_state(db, base, state):
    _require(type(state) is dict and set(state) == {'base', 'next_id', 'inserted_rows'}
             and state['base'] == base.document() and _integer(state['inserted_rows'], 0, I64)
             and _integer(state['next_id'], base.original_max_row_id+1, I64)
             and state['next_id'] == base.original_max_row_id+state['inserted_rows']+1,
             'F4_LIQUIDITY_NO_REPIN_OR_ALLOCATOR_RESET')
    count, low, high = db.execute('SELECT count(*),min(id),max(id) FROM records').fetchone()
    _require(count == state['inserted_rows'] and
             ((count == 0 and low is high is None) or
              (low == base.original_max_row_id+1 and high == state['next_id']-1)),
             'F4_LIQUIDITY_NO_UNTRACKED_AUTO_IDS_DELETIONS_OR_RENUMBERING')


def _batch(rows):
    _require(type(rows) in {list, tuple} and 0 < len(rows) <= 16384,
             'F4_LIQUIDITY_BOUNDED_WHOLE_SOURCE_BATCH')
    position = 0; total = 0
    while position < len(rows):
        row = rows[position]
        _require(type(row) is dict and row.get('dataset') in DATASETS
                 and row.get('venue') == 'OKX' and row.get('time_unit') == 'ms'
                 and row.get('timezone') == 'UTC' and type(row.get('instrument')) is str
                 and 0 < len(row['instrument']) <= 160 and type(row.get('record_id')) is str
                 and 0 < len(row['record_id']) <= 512 and _integer(row.get('event_ts_ms'), 0, I64),
                 'F4_LIQUIDITY_ORIGINAL_NORMALIZED_PUBLIC_ROWS_ONLY')
        dataset = row['dataset']
        _require(dataset != 'rfq_leg', 'F4_LIQUIDITY_NO_ORPHAN_OR_SPLIT_RFQ_LEGS')
        width = 1
        if dataset == 'rfq_package':
            count = row.get('legs_count')
            _require(_integer(count, 1, 128) and position+count < len(rows),
                     'F4_LIQUIDITY_WHOLE_RFQ_PACKAGE_REQUIRED')
            width += count
            for index, leg in enumerate(rows[position+1:position+width]):
                _require(type(leg) is dict and leg.get('dataset') == 'rfq_leg'
                         and leg.get('parent_id') == row['record_id']
                         and leg.get('record_id') == row['record_id']+':leg:'+str(index)
                         and leg.get('leg_index') == index and leg.get('legs_count') == count
                         and leg.get('event_ts_ms') == row['event_ts_ms']
                         and leg.get('raw_json') == row.get('raw_json')
                         and leg.get('venue') == 'OKX' and leg.get('time_unit') == 'ms'
                         and leg.get('timezone') == 'UTC' and type(leg.get('instrument')) is str
                         and 0 < len(leg['instrument']) <= 160,
                         'F4_LIQUIDITY_ALL_MIXED_UNDERLYING_RFQ_LEGS_TOGETHER')
        if dataset == 'nitro_candle':
            bar = row.get('bar')
            _require(bar in {'1m', '1Dutc'} and row['event_ts_ms'] % (60000 if bar == '1m' else 86400000) == 0,
                     'F4_LIQUIDITY_EXPLICIT_NATIVE_1M_OR_1DUTC')
        for item in rows[position:position+width]:
            size = len(encoded(item)); total += size
            _require(0 < size <= 4*MIB and total <= 16*MIB, 'F4_LIQUIDITY_SOURCE_BATCH_BYTE_CAP')
        position += width


def append_records(store, base, rows, *, guard, state_key=None, state=None):
    """Original semantic digest/encoding, explicit disjoint IDs, atomic cursor.

    Input must already have original raw-fsync/source/numeric qualification.
    Complete RFQ package groups (including non-ETH legs) are one transaction;
    exact repeats are counted/reported, financial revisions are NEVER replaced.
    Cross-original/new logical overlap cannot be proved from public locators;
    it is deliberately retained and needs the caller's independent source audit.
    """
    _require(type(base) is IdBase, 'F4_LIQUIDITY_EXACT_ID_BASE'); base.validate(); _batch(rows); guard()
    _require(state_key is None or (type(state_key) is str and 0 < len(state_key) <= 256
             and (state_key == 'rfq_history' or state_key.startswith(('candles_history:', 'f4_cursor:')))),
             'F4_LIQUIDITY_CURSOR_CANNOT_RESET_ALLOCATOR_OR_CAPTURE_COUNTERS')
    if state_key is not None:
        _require(len(encoded(state)) <= MIB, 'F4_LIQUIDITY_BOUNDED_SOURCE_CURSOR_STATE')
    with store.lock:
        _store(store.db)
        store.db.execute('BEGIN IMMEDIATE')
        try:
            found = store.db.execute('SELECT v FROM meta WHERE k=?', (ALLOCATOR_KEY,)).fetchone()
            _require(found is not None, 'F4_LIQUIDITY_PREPARE_ALLOCATOR_BEFORE_CAPTURE')
            allocation = json.loads(found[0]); _allocator_state(store.db, base, allocation)
            first = allocation['next_id']; inserted = duplicates = revisions = 0
            for number, row in enumerate(rows):
                if number % 128 == 0:
                    guard()
                semantic = {k: v for k, v in row.items() if k not in
                            {'received_ts_ms', 'ingested_ts_ms', 'source_sha256', 'source_row'}}
                revision = digest(semantic)
                prior = store.db.execute('SELECT id,instrument,event_ms FROM records WHERE dataset=? AND record_key=? AND revision=?',
                    (row['dataset'], row['record_id'], revision)).fetchone()
                if prior is not None:
                    _require(prior[1:] == (row['instrument'], row['event_ts_ms']),
                             'F4_LIQUIDITY_EXACT_REPEAT_IDENTITY')
                    duplicates += 1
                    continue
                revised = store.db.execute('SELECT 1 FROM records WHERE dataset=? AND record_key=? LIMIT 1',
                    (row['dataset'], row['record_id'])).fetchone()
                ident = allocation['next_id']
                _require(ident < I64, 'F4_LIQUIDITY_ID_SPACE_EXHAUSTED_NO_RANDOM_ROWID_FALLBACK')
                store.db.execute('INSERT INTO records(id,dataset,instrument,event_ms,record_key,revision,payload) VALUES(?,?,?,?,?,?,?)',
                    (ident, row['dataset'], row['instrument'], row['event_ts_ms'], row['record_id'], revision, encoded(row)))
                inserted += 1; revisions += revised is not None
                allocation['next_id'] += 1; allocation['inserted_rows'] += 1
            store.db.execute('UPDATE meta SET v=? WHERE k=?', (encoded(allocation), ALLOCATOR_KEY))
            if state_key is not None:
                store.db.execute('INSERT OR REPLACE INTO meta VALUES(?,?)', (state_key, encoded(state)))
            guard(); store.db.commit()
        except BaseException:
            store.db.rollback()
            raise
    return dict(status='F4_PRIVATE_DISJOINT_IDS_NOT_SOURCE_ACCEPTANCE', inserted_rows=inserted,
                exact_repeats_reported=duplicates, financial_revision_rows_retained=revisions,
                first_new_row_id=first if inserted else None,
                last_new_row_id=allocation['next_id']-1 if inserted else None,
                original_id_base=base.document(), source_and_overlap_audit_still_required=True,
                consumer_released=False)


def union_locators(original, incoming, destination, *, base, external_audit_sha256,
                   guard, charge, limits=Limits(), emit=None):
    """New three-table public locator; preserve ALL old events and immutable paths.

    SQL-backed series reconciliation, bounded streaming inserts; no whole-history
    Python map/list. IDs in incoming Parquet must ALREADY be disjoint. A restarted
    Store starting at 1 is rejected, never repaired by metadata-only renumbering.
    Every incoming event/revision survives, including exact logical overlaps;
    metadata lacks record keys so no source-level dedupe/qualification is claimed.

    external_audit_sha256 is an opaque independently supplied evidence pin, NOT
    a verified PASS. The result remains an unaccepted private candidate. No part
    is opened/linked here. The caller must bind/qualify/link incoming paths before
    using its unchanged reader and separately passing actual release gates.
    Failure retains the new incomplete destination for diagnosis, never retries.
    Output reserves the FULL finite index cap before creation; SQL/read/decode
    costs also require the caller's independent process-level metering.
    """
    _require(type(base) is IdBase and type(original) is type(incoming) is LocatorPin
             and _sha(external_audit_sha256), 'F4_LIQUIDITY_EXPLICIT_BASE_AND_AUDIT_EVIDENCE_PIN')
    base.validate(); limits.validate()
    _require(emit is None or callable(emit),'F4_LIQUIDITY_EXPLICIT_BOUNDED_PROGRESS')
    from tools.okx_overnight.a1_meter import process_io
    marks=[];previous=[time.process_time(),time.monotonic(),process_io()['rchar']]
    def mark(name):
        guard();current=[time.process_time(),time.monotonic(),process_io()['rchar']]
        value=dict(phase=name,cpu_seconds=current[0]-previous[0],
            wall_seconds=current[1]-previous[1],rchar_bytes=current[2]-previous[2])
        marks.append(value);previous[:]=current
        _require(len(marks)<=8,'F4_LIQUIDITY_BOUNDED_SUBPHASE_REPORT')
        if emit is not None:emit(dict(liquidity_union_subphase=value))
        guard()
    _require((original.sha256, original.bytes, original.descriptor_sha256) ==
             (base.original_index_sha256, base.original_index_bytes, base.original_descriptor_sha256),
             'F4_LIQUIDITY_EXACT_ORIGINAL_BASE_NO_REPIN')
    target = Path(destination)
    _require(target.is_absolute() and target.parent.is_dir() and target.parent.resolve() == target.parent
             and not target.exists() and not target.is_symlink(), 'F4_LIQUIDITY_NEW_PHYSICAL_DESTINATION_ONLY')
    with _locator(original, limits=limits, guard=guard, charge=charge) as (old, before, check_old), \
            _locator(incoming, limits=limits, guard=guard, charge=charge) as (new, fresh, check_new):
        mark('all_original_and_incoming_input_validation')
        _require(before['max_row_id'] == base.original_indexed_max_row_id
                 and before['records_watermark'] == base.original_max_row_id
                 and new.execute('SELECT min(row_id) FROM events').fetchone()[0] > base.original_max_row_id,
                 'F4_LIQUIDITY_ALLOCATE_DISJOINT_IDS_BEFORE_NEW_PARQUET_NOT_METADATA_RENUMBER')
        _require(before['events']+fresh['events'] <= limits.events
                 and before['parts']+fresh['parts'] <= limits.parts
                 and before['max_part_id'] <= I64-fresh['max_part_id'],
                 'F4_LIQUIDITY_UNION_TOTAL_CARDINALITY_AND_ID_SPACE')
        charge('output_bytes', limits.index_bytes); guard()
        fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600); os.close(fd)
        out = sqlite3.connect(target)
        progress = SQLiteProgressGuard(guard)
        try:
            out.set_progress_handler(progress, 10000)
            out.executescript(SCHEMA); out.execute('PRAGMA temp_store=MEMORY')
            # Only this NEW private output is mutable. A bounded page cache
            # and one bulk index build avoid random page rereads for every old
            # event. Both original indexes are recreated BEFORE reconciliation,
            # integrity checking, hashing or any return to the caller.
            out.execute('PRAGMA cache_size=-32768')
            out.execute('CREATE TEMP TABLE f4_series_map(source_id INTEGER PRIMARY KEY,target_id INTEGER NOT NULL)')
            out.execute('BEGIN')
            out.execute('DROP INDEX event_range');out.execute('DROP INDEX event_part')
            for row in _stream(old, 'SELECT * FROM parts ORDER BY id', (), limits=limits, guard=check_old):
                out.execute('INSERT INTO parts VALUES(?,?,?,?,?)', row)
            for row in _stream(new, 'SELECT * FROM parts ORDER BY id', (), limits=limits, guard=check_new):
                _require(out.execute('SELECT 1 FROM parts WHERE path=?', (row[1],)).fetchone() is None,
                         'F4_LIQUIDITY_NO_DUPLICATE_PATH_DROP_OR_IMMUTABLE_PART_REBIND')
                out.execute('INSERT INTO parts VALUES(?,?,?,?,?)', (before['max_part_id']+row[0], *row[1:]))
            for row in _stream(old, 'SELECT * FROM series ORDER BY id', (), limits=limits, guard=check_old):
                out.execute('INSERT INTO series VALUES(?,?,?,?,?,?,?)', row)
            next_series = before['max_series_id']
            for row in _stream(new, 'SELECT * FROM series ORDER BY id', (), limits=limits, guard=check_new):
                found = out.execute('SELECT id FROM series WHERE dataset=? AND instrument=? AND bar=?', row[1:4]).fetchone()
                if found is None:
                    next_series += 1
                    _require(next_series <= I64, 'F4_LIQUIDITY_SERIES_ID_EXHAUSTION')
                    out.execute('INSERT INTO series VALUES(?,?,?,?,?,?,?)', (next_series, *row[1:]))
                out.execute('INSERT INTO f4_series_map VALUES(?,?)', (row[0], found[0] if found else next_series))
            mark('copy_parts_and_series')
            copied = 0
            for source, check, offset in ((old, check_old, 0), (new, check_new, before['max_part_id'])):
                # Close the suspended generator BEFORE its owning locator DB.
                with closing(_stream(source,'SELECT * FROM events ORDER BY row_id',(),limits=limits,guard=check)) as rows:
                    while True:
                        batch=list(islice(rows,limits.batch_rows))
                        if not batch:break
                        if offset:
                            batch=[(row[0],out.execute('SELECT target_id FROM f4_series_map WHERE source_id=?',
                                (row[1],)).fetchone()[0],row[2],row[3]+offset,*row[4:]) for row in batch]
                        out.executemany('INSERT INTO events VALUES(?,?,?,?,?,?)',batch)
                        copied+=len(batch);check();guard()
                        _require(out.execute('PRAGMA page_count').fetchone()[0]*out.execute('PRAGMA page_size').fetchone()[0]
                                 <= limits.index_bytes, 'F4_LIQUIDITY_NEW_INDEX_OUTPUT_CAP')
            _require(copied == before['events']+fresh['events'], 'F4_LIQUIDITY_ALL_OLD_PLUS_NEW_EVENTS_NO_DEDUPE')
            mark('copy_all_events')
            out.execute('CREATE INDEX event_range ON events(series_id,event_ms,row_id)')
            out.execute('CREATE INDEX event_part ON events(part_id,row_id)')
            mark('rebuild_both_indexes')
            _require(out.execute('PRAGMA page_count').fetchone()[0]*out.execute('PRAGMA page_size').fetchone()[0]
                     <= limits.index_bytes,'F4_LIQUIDITY_NEW_INDEX_OUTPUT_CAP')
            for (sid,) in _stream(out, 'SELECT id FROM series ORDER BY id', (), limits=limits, guard=guard):
                count, low, high = out.execute('SELECT count(*),min(event_ms),max(event_ms) FROM events INDEXED BY event_range WHERE series_id=?', (sid,)).fetchone()
                out.execute('UPDATE series SET rows=?,first_ms=?,last_ms=? WHERE id=?', (count, low, high, sid))
            final = _metadata(out, limits=limits, guard=guard)
            _require(final['events'] == copied and final['parts'] == before['parts']+fresh['parts'],
                     'F4_LIQUIDITY_FINAL_GLOBAL_METADATA_RECONCILIATION')
            mark('full_output_metadata_reconciliation')
            check_old(); check_new(); guard(); out.commit()
            _require(out.execute('PRAGMA integrity_check').fetchone() == ('ok',), 'F4_LIQUIDITY_NEW_INDEX_INTEGRITY')
            progress.rethrow()
            mark('commit_and_integrity_check')
        except BaseException as error:
            # A retained stop must not interrupt rollback or be replaced by it.
            primary=progress.failure if progress.failure is not None else error
            cleanup(primary,lambda:out.set_progress_handler(None,0),out.rollback)
            progress.rethrow(error)
            raise
        finally:
            cleanup(sys.exc_info()[1],out.close)
        _require(0 < target.stat().st_size <= limits.index_bytes, 'F4_LIQUIDITY_FINAL_INDEX_CAP')
        with target.open('rb') as stream:
            os.fsync(stream.fileno()); result_sha = hashlib.sha256()
            while True:
                guard(); block = stream.read(MIB)
                if not block:
                    break
                result_sha.update(block)
        charge('read_bytes', target.stat().st_size)
        directory = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        check_old(); check_new()
        mark('full_hash_fsync_and_final_identity')
    return dict(status='F4_PRIVATE_OLD_PRESERVING_LIQUIDITY_METADATA_UNION_NOT_ACCEPTANCE',
                index=dict(sha256=result_sha.hexdigest(), bytes=target.stat().st_size),
                original_id_base=base.document(), old_events_preserved=before['events'],
                incoming_events_retained=fresh['events'], rows=final['events'], parts=final['parts'],
                series=final['series'], external_audit_sha256=external_audit_sha256,
                external_audit_verified=False, original_parquet_rewritten=False,
                old_part_paths_and_row_ids_preserved=True, source_history_complete=False,
                logical_overlap_and_revisions_not_deduplicated=True,
                rfq_package_and_native_readback_audit_still_required=True,
                native_reader_and_actual_user_qualification_still_required=True,
                new_provider_requests=0, new_parquet_payload_bytes=0,
                accepted_frontier_advanced=False, data_accepted=False, consumer_released=False,
                measured_subphases=marks)
