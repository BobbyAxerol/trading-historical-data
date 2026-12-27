"""Versioned offline transport optimization; no change to native semantics.

Install ONLY in a freshly launched reviewed worker. Original modules/readers
and completed receipts stay immutable. Groups, codec, source ordering and
all-group exact readback are deliberately identical to numeric_archive.
"""
from __future__ import annotations

import collections
from concurrent.futures import ProcessPoolExecutor
import datetime as dt
from functools import lru_cache
import json
import multiprocessing
import os
from pathlib import Path
import re
import resource
import time

from . import numeric_archive as old
from .core30 import BookEvidence, MonitorGate as OriginalMonitorGate


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise old.ArchiveError('duplicate JSON field')
        result[key] = value
    return result


# JSONDecoder is read-only across decode calls; do not construct one per row.
DECODER = json.JSONDecoder(object_pairs_hook=unique_pairs)
TS = re.compile(r'[0-9]{13}')
COUNT = re.compile(r'[0-9]{1,18}')


@lru_cache(maxsize=65536)
def cached_numeric(value, encoding):
    return old.numeric(value, encoding)


def parse_message(raw, instrument, encoding='i64'):
    if isinstance(raw, (bytes, bytearray)):
        # Match json.loads encoding/BOM handling, including unusual JSON input.
        raw = raw.decode('utf-8' if raw[:1] == b'{' else json.detect_encoding(raw), 'surrogatepass')
    row = DECODER.decode(raw)
    if not isinstance(row, dict) or set(row) != old.FIELDS or row['instId'] != instrument:
        raise old.ArchiveError('message identity/schema drift')
    action, stamp = row['action'], row['ts']
    if action not in ('snapshot', 'update'):
        raise old.ArchiveError('unknown action')
    if not isinstance(stamp, str) or not TS.fullmatch(stamp):
        raise old.ArchiveError('timestamp must be canonical milliseconds')
    result = [instrument, int(action == 'update'), int(stamp)]
    limit = 400 if action == 'snapshot' else 4096
    for side in ('bids', 'asks'):
        entries = row[side]
        if not isinstance(entries, list) or len(entries) > limit:
            raise old.ArchiveError('unsupported native snapshot/mutation shape or safety cap')
        levels = []
        for entry in entries:
            if not isinstance(entry, list) or len(entry) != 3:
                raise old.ArchiveError('expected exact three-field native level')
            price, qty, count = entry
            if not isinstance(count, str) or not COUNT.fullmatch(count):
                raise old.ArchiveError('invalid native order count')
            count = int(count)
            if count > 2**63-1:
                raise old.ArchiveError('native order count overflow')
            if not isinstance(price, str) or not isinstance(qty, str):
                raise old.ArchiveError('unsupported/nonfinite/negative native decimal')
            levels.append((cached_numeric(price, encoding), cached_numeric(qty, encoding), count))
        result.append(levels)
    return result


def parse_group(rows):
    """Top-level spawn target: one bounded source group, never an archive."""
    return [(ordinal, offset, *parse_message(raw, ident))
            for ordinal, offset, ident, raw, member in rows]


class FastBookEvidence(BookEvidence):
    """Empty update cannot alter a book; preserve every original metric/state."""
    def accept(self, row, group, local):
        ordinal, offset, ident, action, stamp, bids, asks = row
        if action != 1 or bids or asks or self.sides is None:
            return super().accept(row, group, local)
        cursor = (ordinal, offset)
        if self.last_cursor is not None and cursor <= self.last_cursor:
            raise old.ArchiveError('source cursor regression')
        if self.last_ts is not None and stamp < self.last_ts:
            raise old.ArchiveError('physical timestamp regression: quarantine, never sort')
        self.metrics['rows'] += 1
        self.metrics['updates'] += 1
        self.metrics['empty_updates'] += 1
        self.last_cursor, self.last_ts, self.updated = cursor, stamp, True
        if self.best[0] is not None and self.best[1] is not None and self.best[0] >= self.best[1]:
            self.metrics['crossed_candidate_states'] += 1
            if self.first_failure is None:
                self.first_failure = dict(cursor=list(cursor), ts_ms=stamp, reason='CROSSED_CANDIDATE')


def encode_archive(path, item, output, budget, guard, *, variants=(('i64', 6),),
                   max_group_bytes=8*old.MIB, on_group=None, parallel=True):
    if variants != (('i64', 6),) or not 0 < max_group_bytes <= 32*old.MIB:
        # Preserve generic pilot/decimal semantics; production has one i64 codec.
        return old.encode_archive(path, item, output, budget, guard, variants=variants,
                                  max_group_bytes=max_group_bytes, on_group=on_group)
    import pyarrow.parquet as pq
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    started, cpu = time.monotonic(), time.process_time()
    if old.sha(path) != item['raw_sha256']:
        raise old.ArchiveError('input SHA mismatch')
    rows, source_bytes, row_count = [], 0, 0
    members, last_ts, actions = {}, {}, collections.Counter()
    regressions = outside_day = same_ts = 0
    maxima = {a: {s: 0 for s in ('bids', 'asks')} for a in ('snapshot', 'update')}
    wide = []
    start_ms = int(dt.datetime.fromisoformat(item['day']).replace(tzinfo=dt.timezone.utc).timestamp())*1000
    expanded_before = budget['expanded']
    key = 'i64-zstd6'
    pending = output/(key+'.pending.parquet')
    meta = dict(encoding='i64', codec='zstd6', row_groups=[], table_bytes=0)
    writer = pq.ParquetWriter(pending, old.schema_for('i64'), compression='zstd',
        compression_level=6, use_dictionary=True, write_statistics=True, version='2.6', data_page_size=old.MIB)

    def write_group(values):
        table = old.table_for(values, 'i64')
        size = table.get_total_buffer_size()
        if size > max_group_bytes:
            del table
            if len(values) == 1:
                raise old.ArchiveError('one decoded record exceeds admitted group bound')
            middle = len(values)//2
            write_group(values[:middle]); write_group(values[middle:])
            return
        guard()
        digest = old.table_digest(table)
        if on_group is not None:
            on_group(values, len(meta['row_groups']))
        writer.write_table(table, row_group_size=table.num_rows)
        meta['row_groups'].append(dict(logical_sha256=digest, rows=table.num_rows, arrow_bytes=size,
            first_cursor=list(values[0][:2]), last_cursor=list(values[-1][:2]),
            min_ts_ms=min(r[4] for r in values), max_ts_ms=max(r[4] for r in values),
            instruments=sorted({r[2] for r in values})))
        meta['table_bytes'] += table.nbytes

    def consume(values, source_rows):
        nonlocal row_count, regressions, outside_day, same_ts
        for converted, original in zip(values, source_rows, strict=True):
            ordinal, offset, ident, action, stamp, bids, asks = converted
            member = original[4]
            action_name = 'update' if action else 'snapshot'
            if ordinal in last_ts:
                regressions += stamp < last_ts[ordinal]
                same_ts += stamp == last_ts[ordinal]
            last_ts[ordinal] = stamp
            outside_day += not start_ms <= stamp < start_ms+86400000
            actions[action_name] += 1
            max_side = maxima[action_name]
            max_side['bids'] = max(max_side['bids'], len(bids))
            max_side['asks'] = max(max_side['asks'], len(asks))
            if action and max(len(bids), len(asks)) > 400 and len(wide) < 10:
                wide.append(dict(member_ordinal=ordinal, row_offset=offset, ts_ms=stamp,
                                 bids=len(bids), asks=len(asks)))
            if ordinal not in members:
                members[ordinal] = dict(name=member, instrument=ident, first_action=action_name,
                                       first_ts_ms=stamp, rows=0)
            stats = members[ordinal]
            stats['last_ts_ms'] = stamp
            stats['rows'] += 1
        guard()
        write_group(values)
        row_count += len(values)
        old.atomic_json(output/'progress.json', dict(rows=row_count,
            expanded_bytes=budget['expanded']-expanded_before,
            updated_at=dt.datetime.now(dt.timezone.utc).isoformat()))

    # One parser process + parent audit/Parquet writer. At most TWO source
    # groups outstanding, each <=4MiB source/8192rows, not an unbounded pool.
    # Only the parent reads archives/accounts expanded bytes/writes/audits.
    pool = ProcessPoolExecutor(max_workers=1, mp_context=multiprocessing.get_context('spawn')) if parallel else None
    pending_group = None

    def flush():
        nonlocal rows, source_bytes, pending_group
        if not rows:
            return
        guard()
        group, rows = rows, []
        source_bytes = 0
        if pool is None:
            consume(parse_group(group), group)
        else:
            future = pool.submit(parse_group, group)
            if pending_group is not None:
                previous, originals = pending_group
                consume(previous.result(timeout=60), originals)
            pending_group = (future, group)

    try:
        for ordinal, offset, ident, raw, member in old.messages(path, item, budget):
            # Boundaries depend on EXACT original byte length/8192-row bound.
            if rows and (source_bytes+len(raw) > 4*old.MIB or len(rows) >= 8192):
                flush()
            rows.append((ordinal, offset, ident, raw, member))
            source_bytes += len(raw)
        flush()
        if pending_group is not None:
            future, originals = pending_group
            consume(future.result(timeout=60), originals)
    finally:
        if pool is not None:
            pool.shutdown(wait=True, cancel_futures=True)
        writer.close()
    with pending.open('rb') as stream:
        os.fsync(stream.fileno())
    reader = pq.ParquetFile(pending)
    if reader.schema_arrow != old.schema_for('i64') or reader.num_row_groups != len(meta['row_groups']) or reader.metadata.num_rows != row_count:
        raise old.ArchiveError('Parquet schema/count mismatch')
    for index, expected in enumerate(meta['row_groups']):
        guard()
        if old.table_digest(reader.read_row_group(index, use_threads=False)) != expected['logical_sha256']:
            raise old.ArchiveError('Parquet readback exact digest mismatch')
    reader.close()
    final = pending.with_name(key+'.parquet')
    os.replace(pending, final)
    old.sync_dir(output)
    meta.update(path=final.name, bytes=final.stat().st_size, sha256=old.sha(final),
                rows=row_count, gzip_eof_crc='PASS', logical_readback='PASS')
    result = dict(status='EXACT_NUMERIC_TRANSPORT_VALIDATED_NOT_REPLAY_RELEASED', raw=item,
        rows=row_count, actions=dict(actions), members=list(members.values()),
        timestamp_regressions=regressions, outside_bucket_records=outside_day, same_ts_records=same_ts,
        expanded_bytes=budget['expanded']-expanded_before, native_level_array_maxima=maxima,
        wide_update_examples=wide, seconds=time.monotonic()-started, cpu_seconds=time.process_time()-cpu,
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        variants={key: meta}, replay_qualified=False, consumer_released=False)
    old.atomic_json(output/'result.json', result)
    return result


def install(*, parallel=True):
    from . import derivative_batch, core30
    from functools import partial
    derivative_batch.encode_archive = partial(encode_archive, parallel=parallel)
    derivative_batch.BookEvidence = FastBookEvidence
    # A normal10min alert window outlived the old300s wait. Remain fail-closed
    # for660s (all hard guards/accounting still run), never retry a failed job.
    # run_batch imports this locally from core30. Patch that exact lookup in
    # this NEW process, not an unused derivative_batch module attribute.
    core30.MonitorGate = partial(OriginalMonitorGate, patience=660)
