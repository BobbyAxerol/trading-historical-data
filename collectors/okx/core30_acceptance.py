"""Finite offline artifact and native-message reader acceptance; no release/prune."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import time

from .numeric_archive import ArchiveError, GIB, MIB, atomic_json, schema_for, sha
from loaders.okx_archive import SourceProfileUnqualified
from loaders.okx_books import CoreBookReader
from loaders.okx_messages import CoreMessageReader, STATUS, DAY_MS

PRODUCTS = ('BETH-ETH', 'ETH-USDT', 'ETH-USD-SWAP', 'ETH-USDT-SWAP')


def main(output):
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq
    pa.set_cpu_count(1); pa.set_io_thread_count(1)
    output = Path(output)
    packet = json.loads((output/'packet.json').read_text())
    limits = packet['limits']
    resource.setrlimit(resource.RLIMIT_CPU, (limits['cpu_seconds'], limits['cpu_seconds']+1))
    started = time.monotonic()
    root = Path(packet['input_root']); source = Path(packet['source_result'])
    authority = Path('/canonical/release_manifest.json')
    completed = []; queries = []

    def guard():
        if time.time() > packet['deadline_epoch'] or time.monotonic()-started > limits['wall_seconds']:
            raise ArchiveError('acceptance deadline; retain all inputs')
        if shutil.disk_usage(output).free < limits['free_floor_bytes']:
            raise ArchiveError('disk floor; retain all inputs')
        if sha(authority) != packet['manifest_sha256']:
            raise ArchiveError('canonical authority changed; no restore/bypass')
        monitor = json.loads(Path('/monitor/discord_monitor.json').read_text())
        age = time.time()-dt.datetime.fromisoformat(monitor['updated_at']).timestamp()
        if not 0 <= age <= 180 or monitor.get('status') != 'pass' or monitor.get('blocked_checks'):
            raise ArchiveError('monitor unhealthy/stale; retain inputs')
        size = sum(p.stat().st_size for p in output.rglob('*') if p.is_file())
        if size > limits['output_bytes']:
            raise ArchiveError('acceptance output cap')

    def progress(status):
        atomic_json(output/'progress.json', dict(status=status, verified_files=len(completed),
                    queries=len(queries), updated_at=dt.datetime.now(dt.timezone.utc).isoformat()))

    def scan(index, start_ms, end_ms, target, *, after=None, digest=None, first_only=False):
        digest = digest if digest is not None else hashlib.sha256()
        tick = time.monotonic(); first = None; rows = 0
        with CoreMessageReader(index, expected_sha256=sha(index), allowed_root=root) as reader:
            iterator = reader.iter_messages(start_ms=start_ms, end_ms=end_ms, target_bytes=target, after=after)
            try:
                for batch in iterator:
                    guard()
                    if first is None: first = time.monotonic()-tick
                    if batch.nbytes > target or batch.get_total_buffer_size() > target:
                        raise ArchiveError('emitted/backing bytes exceed requested bound')
                    # Row-wise canonical encoding is independent of batch layout.
                    # to_pylist materializes this one bounded output batch only.
                    for row in batch.to_pylist():
                        if not start_ms <= row['event_ts_ms'] < end_ms:
                            raise ArchiveError('range leakage')
                        digest.update(json.dumps(row, sort_keys=True, separators=(',', ':')).encode()+b'\n')
                    rows += batch.num_rows
                    if first_only: break
            finally:
                iterator.close()
            return dict(rows=rows, seconds=time.monotonic()-tick, first_batch_seconds=first,
                        digest=digest.hexdigest(), continuation=reader.continuation, stats=reader.stats)

    try:
        guard()
        if sha(source) != packet['source_result_sha256']:
            raise ArchiveError('CORE30 aggregate result mutated')
        aggregate = json.loads(source.read_text())
        inventory = json.loads(Path(packet['inventory']).read_text())
        if sha(Path(packet['inventory'])) != packet['inventory_sha256']:
            raise ArchiveError('RAW30 inventory changed')
        raw_pins = {(x['product'], x['day']): x for x in inventory['files'] if x['product'] in PRODUCTS}
        start_day = dt.date(2026, 10, 5)
        exact = {(p, (start_day+dt.timedelta(days=d)).isoformat()) for p in PRODUCTS for d in range(30)}
        actual = {(x['product'], x['day']) for x in aggregate['results']}
        if (aggregate.get('status') != 'CORE30_NUMERIC_COMPLETE_SOURCE_REPLAY_GATES_PENDING'
                or aggregate.get('consumer_released') is not False or aggregate.get('raw_deleted') != 0
                or aggregate['completed'] != 120 or len(aggregate['results']) != 120 or actual != exact or set(raw_pins) != exact):
            raise ArchiveError('exact captured 4x30 scope required')
        docs = {p: [] for p in PRODUCTS}; parts = set()
        for row in sorted(aggregate['results'], key=lambda x: (x['product'], x['day'])):
            guard()
            result = Path(row['result'])
            if (result.is_symlink() or not result.resolve().is_relative_to(root) or sha(result) != row['result_sha256']):
                raise ArchiveError('daily receipt changed/path')
            doc = json.loads(result.read_text()); raw = raw_pins[(row['product'], row['day'])]
            if doc['raw'] != raw or doc['rows'] != row['rows'] or doc['status'] != 'SOURCE_COMPLETE_CORE30_NUMERIC_VALIDATED_NOT_RELEASED':
                raise ArchiveError('daily scope/status/count mismatch')
            if doc['gzip_eof_crc'] != 'PASS' or doc['logical_readback'] != 'PASS' or doc['replay_qualified'] or doc['consumer_released']:
                raise ArchiveError('invalid private numeric receipt')
            part = Path(doc['part']['path'])
            if (part.is_symlink() or not part.resolve().is_relative_to(root) or str(part) in parts
                    or part.stat().st_size != doc['part']['bytes'] or sha(part) != doc['part']['sha256']):
                raise ArchiveError('full part hash/length/path/uniqueness failure')
            parts.add(str(part)); guard()
            checkpoint = json.loads((result.parent/'checkpoint.json').read_text())
            if any(checkpoint.get(k) != v for k, v in dict(result_sha256=row['result_sha256'],
                    part_sha256=doc['part']['sha256'], raw_sha256=raw['raw_sha256']).items()):
                raise ArchiveError('disk-before-checkpoint pin mismatch')
            with pq.ParquetFile(part) as parquet:
                if (not parquet.schema_arrow.equals(schema_for(), check_metadata=False)
                        or parquet.schema_arrow.metadata != schema_for().metadata
                        or parquet.metadata.num_rows != doc['rows'] or parquet.num_row_groups != len(doc['row_groups'])):
                    raise ArchiveError('footer/schema/count mismatch')
                for group, info in enumerate(doc['row_groups']):
                    if (parquet.metadata.row_group(group).num_rows != info['rows'] or info['arrow_bytes'] > 32*MIB
                            or info['min_ts_ms'] > info['max_ts_ms'] or info['instruments'] != [row['product']]):
                        raise ArchiveError('row-group bounds/count mismatch')
            if sum(x['rows'] for x in doc['row_groups']) != doc['rows'] or not doc['snapshots'] or doc['snapshots'][0]['row_offset'] != 0:
                raise ArchiveError('group totals/initial snapshot')
            metrics = doc['diagnostics']['metrics']
            if doc['diagnostics']['first_failure'] or metrics.get('updates_without_bootstrap') or metrics.get('crossed_candidate_states'):
                raise ArchiveError('recorded whole-source candidate anomaly')
            docs[row['product']].append((result, row['result_sha256'], doc))
            completed.append(dict(product=row['product'], day=row['day'], rows=doc['rows'],
                                  result_sha256=row['result_sha256'], part=doc['part']))
            progress('VERIFYING_EXISTING_NUMERIC'); print('VERIFIED', row['product'], row['day'], flush=True)
        indexes = {}
        for product in PRODUCTS:
            index = output/(product+'.native-index.json')
            atomic_json(index, dict(status=STATUS, instrument=product, consumer_released=False, replay_qualified=False,
                        source_result_sha256=packet['source_result_sha256'], continuity='UNVERIFIABLE_NO_SEQUENCE',
                        segments=[dict(path=str(p), sha256=h) for p, h, _ in docs[product]]))
            indexes[product] = index
            # Verify that real data cannot enter stateful/released APIs, even if
            # a caller supplies a made-up profile. No synthetic real-data gate.
            try:
                CoreBookReader(index)
            except SourceProfileUnqualified:
                pass
            else:
                raise ArchiveError('stateful gate unexpectedly opened')
            with CoreMessageReader(index, expected_sha256=sha(index), allowed_root=root) as reader:
                if list(reader.iter_messages(start_ms=reader.segments[0][2], end_ms=reader.segments[0][2]+1,
                                              cancelled=lambda: True)) or reader.stats['files_opened']:
                    raise ArchiveError('cancel triggered read-ahead')
            entries = docs[product]
            cases = []
            for name, offset, edge in [('first', 0, 'min_ts_ms'), ('middle', 15, 'min_ts_ms'), ('last', 29, 'max_ts_ms')]:
                group = entries[offset][2]['row_groups'][0 if edge == 'min_ts_ms' else -1]
                timestamp = group[edge]
                a, b = (timestamp, timestamp+1000) if edge == 'min_ts_ms' else (timestamp-999, timestamp+1)
                cases.append((name, a, b))
            midnight = int(dt.datetime(2026, 10, 20, tzinfo=dt.timezone.utc).timestamp()*1000)
            cases.append(('cross_midnight', midnight-1000, midnight+1000))
            if product == 'BETH-ETH':
                cases.append(('full_30_days', int(dt.datetime(2026, 10, 5, tzinfo=dt.timezone.utc).timestamp()*1000),
                              int(dt.datetime(2026, 11, 4, tzinfo=dt.timezone.utc).timestamp()*1000)))
            for name, a, b in cases:
                guard()
                baseline = scan(index, a, b, MIB)
                split_hash = hashlib.sha256()
                prefix = scan(index, a, b, 128*1024, digest=split_hash, first_only=True)
                suffix = scan(index, a, b, 256*1024, after=prefix['continuation'], digest=split_hash) if prefix['continuation'] else dict(rows=0, digest=split_hash.hexdigest())
                if baseline['rows'] != prefix['rows']+suffix['rows'] or baseline['digest'] != suffix['digest']:
                    raise ArchiveError('batch/resume native-message mismatch')
                paths = [d['part']['path'] for _, _, d in entries if d['row_groups'][-1]['max_ts_ms'] >= a and d['row_groups'][0]['min_ts_ms'] < b]
                con = duckdb.connect(':memory:')
                try:
                    con.execute("SET memory_limit='256MB'"); con.execute('SET threads=1'); con.execute("SET temp_directory='/tmp/duckdb'")
                    tick = time.monotonic()
                    count = con.execute('SELECT count(*) FROM read_parquet(?) WHERE instrument=? AND event_ts_ms>=? AND event_ts_ms<?',
                                        [paths, product, a, b]).fetchone()[0] if paths else 0
                    duck_seconds = time.monotonic()-tick
                finally:
                    con.close()
                if count != baseline['rows']:
                    raise ArchiveError('DuckDB/iterator count mismatch')
                queries.append(dict(product=product, case=name, start_ms=a, end_ms=b, baseline=baseline,
                                    prefix=prefix, suffix=suffix, duckdb_count=count, duckdb_seconds=duck_seconds,
                                    cache_conditions='OS cache not flushed; not certified cold'))
                progress('QUERYING_PRIVATE_NATIVE'); print('QUERY_PASS', product, name, count, flush=True)
        guard()
        report = dict(status='CORE30_ARTIFACT_AND_PRIVATE_NATIVE_READER_PASS_SOURCE_RELEASE_BLOCKED',
            verified_files=len(completed), rows=sum(x['rows'] for x in completed), full_part_sha256='PASS_ALL_120',
            full_crc_and_logical_scan='RECORDED_NORMALIZER_PASS_PINNED_BY_UNCHANGED_FULL_PART_SHA_NOT_REPEATED',
            footer_checkpoint_scope='PASS_ALL_120', parts=completed, queries=queries,
            indexes={p:dict(path=str(v), sha256=sha(v)) for p, v in indexes.items()},
            source_profile='NOT_PASS_ARCHIVE_MUTATION_COMPLETENESS_AND_HISTORICAL_UNITS_UNPROVEN',
            stateful_l100='BLOCKED_REAL_PROFILE_REQUIRED', continuity='UNVERIFIABLE_NO_SEQUENCE',
            release_negative_gate='PASS_ALL_4', raw_retirement=dict(eligible_files=0, deleted_files=0,
                reason='source/replay/release gates not passed; shared/pinned raw retained'),
            consumer_released=False, peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            cpu_seconds=time.process_time(), seconds=time.monotonic()-started,
            completed_at=dt.datetime.now(dt.timezone.utc).isoformat())
        atomic_json(output/'result.json', report); progress('COMPLETE_PRIVATE_NATIVE_SOURCE_RELEASE_BLOCKED')
        print('ACCEPTANCE_COMPLETE', len(completed), len(queries), flush=True)
    except Exception as exc:
        atomic_json(output/'failure.json', dict(status='FAILED_RETAINED', error=type(exc).__name__+': '+str(exc),
                    verified_files=len(completed), queries=len(queries), raw_deleted=0, consumer_released=False))
        raise
