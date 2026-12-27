"""Offline, source-complete CORE30 normalization and bounded replay evidence.

No provider client, canonical promotion, quantity conversion or raw deletion.
Diagnostics are evidence, never an automatic source-profile approval.
"""
from __future__ import annotations

from collections import Counter
import datetime as dt
import json
import math
import os
from pathlib import Path
import resource
import shutil
import time

from .numeric_archive import (ArchiveError, MIB, GIB, atomic_json, messages,
                              parse_message, schema_for, sha, sync_dir,
                              table_digest, table_for, verified_adoption)

PRODUCTS = ("BETH-ETH", "ETH-USDT", "ETH-USD-SWAP", "ETH-USDT-SWAP")
STATUS = "SOURCE_COMPLETE_CORE30_NUMERIC_VALIDATED_NOT_RELEASED"


def extend_resume_authority(original, extension, original_sha, failure_sha, now):
    """One exact owner-reviewed extension, never a new/reset input budget."""
    if (extension.get('status') != 'OWNER_APPROVED_CORE30_RESUME_20261108'
            or extension.get('original_packet_sha256') != original_sha
            or extension.get('failure_sha256') != failure_sha
            or extension.get('inventory_sha256') != original['inventory_sha256']
            or extension.get('manifest_sha256') != original['manifest_sha256']
            or extension.get('cpu_seconds_total') != 48000
            or extension.get('deadline_epoch') != 1794186000
            or original['limits']['cpu_seconds'] != 24000
            or not original['deadline_epoch'] < extension['deadline_epoch']
            or now >= extension['deadline_epoch']):
        raise ArchiveError('unreviewed/expired CORE30 extension or changed evidence')
    return dict(original, limits=dict(original['limits'], cpu_seconds=48000),
                deadline_epoch=extension['deadline_epoch'])


def monitor_health(path, now):
    """Return allowlisted diagnostics only; never copy webhook/secret fields."""
    try:
        state = json.loads(path.read_text())
        updated = dt.datetime.fromisoformat(state['updated_at'])
        if updated.tzinfo is None:
            raise ValueError('naive monitor time')
        age = now - updated.timestamp()
        blocked = state.get('blocked_checks')
        if not isinstance(blocked, list) or not all(isinstance(x, str) for x in blocked):
            raise ValueError('invalid monitor checks')
        reasons = []
        if age < -30 or age > 180:
            reasons.append('MONITOR_TIME_NOT_FRESH')
        if state.get('status') != 'pass':
            reasons.append('MONITOR_STATUS_NOT_PASS')
        if blocked:
            reasons.append('MONITORED_CONTROLS_BLOCKED')
        return dict(healthy=not reasons, reasons=reasons, age_seconds=round(age, 3),
                    updated_at=state['updated_at'], status=state.get('status'),
                    operational_status=state.get('operational_status'), blocked_checks=blocked[:32])
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return dict(healthy=False, reasons=['MONITOR_MISSING_OR_INVALID'])


class MonitorGate:
    """Pause writes on a failed health sample, never continue through it.

    A healthy recovery within five minutes is allowed; hard disk/authority/
    output/deadline limits remain checked on every wait. Persistent failures
    stop with durable diagnostics instead of an ambiguous generic exception.
    """
    def __init__(self, path, emit, *, now=time.time, monotonic=time.monotonic,
                 sleep=time.sleep, patience=300, poll=10):
        self.path, self.emit = path, emit
        self.now, self.monotonic, self.sleep = now, monotonic, sleep
        self.patience, self.poll = patience, poll
        self.last = None

    def wait(self, hard_guard):
        started, previous = None, None
        while True:
            hard_guard()
            self.last = monitor_health(self.path, self.now())
            if self.last['healthy']:
                if started is not None:
                    self.emit(dict(event='MONITOR_RECOVERED', waited_seconds=self.monotonic()-started,
                                   monitor=self.last))
                return
            if started is None:
                started = self.monotonic()
            # Emit changes in status/reasons/checks, not one record per aging tick.
            stable = {k:v for k,v in self.last.items() if k not in ('age_seconds','updated_at')}
            signature = json.dumps(stable, sort_keys=True)
            if signature != previous:
                self.emit(dict(event='MONITOR_PAUSED', monitor=self.last))
                previous = signature
            elapsed = self.monotonic()-started
            if elapsed >= self.patience:
                self.emit(dict(event='MONITOR_TIMEOUT', waited_seconds=elapsed, monitor=self.last))
                raise ArchiveError(f'monitor blocked for{self.patience:g}s: '+','.join(self.last['reasons']))
            self.sleep(min(self.poll, self.patience-elapsed))


def resume_limits(original, failure, history, now):
    """Same absolute job budget; receipt counters are never silently reset."""
    charged=0.0
    for receipt in [*history,failure]:
        cpu=receipt.get('cpu_seconds')
        if type(cpu) not in (int,float) or not math.isfinite(cpu) or cpu<0:
            raise ArchiveError('missing/invalid prior CPU receipt')
        charged+=cpu
    expanded=failure.get('expanded_bytes')
    if (type(expanded) is not int or expanded<0 or expanded>=original['limits']['expanded_bytes']
            or now>=original['deadline_epoch']):
        raise ArchiveError('original expanded/deadline consumed; no reset')
    remaining=original['limits']['cpu_seconds']-math.ceil(charged)
    if remaining<=0:
        raise ArchiveError('original CPU budget consumed; no reset')
    return dict(original['limits'],cpu_seconds=remaining),expanded,charged


class BookEvidence:
    """Diagnostic absolute/delete-zero candidate; not a qualified public book.

    Full source depth is kept. A later snapshot is a new source observation,
    not a checksum. A mismatch is NOT counted as a missing venue update.
    """
    def __init__(self):
        self.sides = None
        self.metrics = Counter()
        self.first_failure = None
        self.last_cursor = None
        self.last_ts = None
        self.snapshots = []
        self.best = [None, None]
        self.maximum_depth = [0, 0]
        self.updated = False

    def accept(self, row, group, local):
        ordinal, offset, ident, action, stamp, bids, asks = row
        cursor = (ordinal, offset)
        self.metrics['rows'] += 1
        self.metrics['snapshots' if action == 0 else 'updates'] += 1
        if self.last_cursor is not None and cursor <= self.last_cursor:
            raise ArchiveError('source cursor regression')
        if self.last_ts is not None and stamp < self.last_ts:
            raise ArchiveError('physical timestamp regression: quarantine, never sort')
        self.last_cursor, self.last_ts = cursor, stamp
        levels = (bids, asks)
        if action == 0:
            target = []
            for side, entries in enumerate(levels):
                values, padding = {}, False
                previous = None
                for price, qty, count in entries:
                    if (price, qty, count) == (0, 0, 0):
                        padding = True
                        self.metrics['padding'] += 1
                        continue
                    if (padding or price <= 0 or qty <= 0 or count <= 0 or price in values
                            or (previous is not None and (price >= previous if side == 0 else price <= previous))):
                        raise ArchiveError('invalid/unsorted native snapshot')
                    values[price] = (qty, count)
                    previous = price
                target.append(values)
            if self.sides is not None and self.updated:
                self.metrics['new_snapshot_barriers_after_updates'] += 1
                self.metrics['prior_candidate_equals_new_snapshot'] += target == self.sides
            self.sides = target
            self.best = [max(target[0], default=None), min(target[1], default=None)]
            self.snapshots.append(dict(group=group, local_row=local, row_offset=offset,
                                       member_ordinal=ordinal, ts_ms=stamp))
            self.updated = False
        elif self.sides is None:
            self.metrics['updates_without_bootstrap'] += 1
            return
        else:
            self.updated = True
            for side, entries in enumerate(levels):
                seen = set()
                values = self.sides[side]
                recompute = False
                for price, qty, count in entries:
                    if price <= 0 or qty < 0 or count < 0 or price in seen or (qty == 0 and count):
                        raise ArchiveError('invalid native mutation')
                    seen.add(price)
                    if qty == 0:
                        self.metrics['zero_delete_entries'] += 1
                        self.metrics['delete_existing_entries'] += price in values
                        values.pop(price, None)
                        recompute |= price == self.best[side]
                    else:
                        self.metrics['replace_existing_entries'] += price in values
                        self.metrics['new_price_entries'] += price not in values
                        values[price] = (qty, count)
                        if self.best[side] is None or (price > self.best[side] if side == 0 else price < self.best[side]):
                            self.best[side] = price
                if recompute:
                    self.best[side] = (max if side == 0 else min)(values, default=None)
                if len(values) > 4096:
                    raise ArchiveError('diagnostic state exceeds4096; no rank trim')
            self.metrics['empty_updates'] += not bids and not asks
        for side in (0, 1):
            self.maximum_depth[side] = max(self.maximum_depth[side], len(self.sides[side]))
        if self.best[0] is not None and self.best[1] is not None and self.best[0] >= self.best[1]:
            self.metrics['crossed_candidate_states'] += 1
            if self.first_failure is None:
                self.first_failure = dict(cursor=list(cursor), ts_ms=stamp, reason='CROSSED_CANDIDATE')

    def report(self):
        return dict(metrics=dict(self.metrics), first_failure=self.first_failure,
                    maximum_native_state_depth=self.maximum_depth,
                    sequence_available=False, continuity='UNVERIFIABLE_NO_SEQUENCE',
                    snapshot_barriers_are_checksums=False,
                    economic_units='NATIVE_UNCONVERTED_NOT_HISTORICALLY_CERTIFIED',
                    replay_qualified=False)


def normalize(path, item, output, budget, guard, *, adopted=None):
    """One immutable daily part, byte-sized groups, exact all-group readback."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    output.mkdir(exist_ok=False)
    started, cpu_start = time.monotonic(), time.process_time()
    audit = BookEvidence()
    groups, expected, rows = [], [], 0
    day_start = int(dt.datetime.fromisoformat(item['day']).replace(tzinfo=dt.timezone.utc).timestamp())*1000
    expanded_start = budget['expanded']
    raw_verified = False

    def index(table):
        nonlocal rows
        if table.nbytes > 32*MIB:
            raise ArchiveError('hard32MiB decode bound')
        # Only one bounded row group is converted, never an interval/history.
        cols = [table.column(i) for i in range(7)]
        for local in range(table.num_rows):
            record = [col[local].as_py() for col in cols]
            for side in (5, 6):
                record[side] = [(v['price'], v['quantity'], v['order_count']) for v in record[side]]
            if not day_start <= record[4] < day_start+86400000 or record[2] != item['product']:
                raise ArchiveError('UTC bucket/instrument drift')
            audit.accept(record, len(groups), local)
        groups.append(dict(rows=table.num_rows, arrow_bytes=table.nbytes,
                           min_ts_ms=table['event_ts_ms'][0].as_py(), max_ts_ms=table['event_ts_ms'][-1].as_py(),
                           instruments=[item['product']], logical_sha256=table_digest(table)))
        rows += table.num_rows

    if adopted:
        result_path, result_sha = adopted
        prior = verified_adoption(result_path, item, result_sha)
        meta = prior['variants']['i64-zstd3']
        part = Path(result_path).parent/meta['path']
        reader = pq.ParquetFile(part)
        try:
            for group in range(reader.num_row_groups):
                guard()
                index(reader.read_row_group(group, use_threads=False))
        finally:
            reader.close()
        part_path = str(part)
        part_hash, part_size = meta['sha256'], meta['bytes']
        raw_verified = True  # exact source SHA + full CRC in adopted receipt
    else:
        if path.is_symlink() or path.stat().st_size != item['raw_bytes'] or sha(path) != item['raw_sha256']:
            raise ArchiveError('raw size/SHA changed')
        pending = output/'messages.pending.parquet'
        writer = pq.ParquetWriter(pending, schema_for(), compression='zstd', compression_level=6,
                                  use_dictionary=['instrument','action'], write_statistics=True,
                                  column_encoding={c:'DELTA_BINARY_PACKED' for c in ('member_ordinal','row_offset','event_ts_ms')})
        buffered, source_bytes = [], 0

        def flush():
            nonlocal buffered, source_bytes
            if not buffered:
                return
            guard()
            table = table_for(buffered)
            # Index already parsed rows: no Arrow→Python decoding in hot ingest.
            nonlocal rows
            if table.nbytes > 32*MIB:
                raise ArchiveError('hard32MiB group bound')
            for local, record in enumerate(buffered):
                if not day_start <= record[4] < day_start+86400000:
                    raise ArchiveError('record outside UTC bucket')
                audit.accept(record, len(groups), local)
            digest = table_digest(table)
            groups.append(dict(rows=table.num_rows, arrow_bytes=table.nbytes,
                               min_ts_ms=buffered[0][4], max_ts_ms=buffered[-1][4],
                               instruments=[item['product']], logical_sha256=digest))
            expected.append(digest)
            writer.write_table(table, row_group_size=table.num_rows)
            rows += table.num_rows
            buffered, source_bytes = [], 0
            atomic_json(output/'progress.json',dict(rows=rows, expanded_bytes=budget['expanded']-expanded_start,
                                                    updated_at=dt.datetime.now(dt.timezone.utc).isoformat()))
        try:
            for ordinal, offset, ident, raw, member in messages(path, item, budget):
                if ordinal != 0:
                    raise ArchiveError('core profile requires exactly one instrument/member')
                if buffered and (source_bytes+len(raw) > 8*MIB or len(buffered) >= 16384):
                    flush()
                record = (ordinal, offset, *parse_message(raw, ident))
                buffered.append(record)
                source_bytes += len(raw)
            flush()
            raw_verified = True
        finally:
            writer.close()
        with pending.open('rb') as handle:
            os.fsync(handle.fileno())
        reader = pq.ParquetFile(pending)
        try:
            if reader.metadata.num_rows != rows or reader.num_row_groups != len(expected):
                raise ArchiveError('footer row count drift')
            for group, digest in enumerate(expected):
                guard()
                if table_digest(reader.read_row_group(group,use_threads=False)) != digest:
                    raise ArchiveError('exact logical readback failed')
        finally:
            reader.close()
        part = output/'messages.parquet'
        os.replace(pending, part)
        sync_dir(output)
        part_path, part_hash, part_size = str(part), sha(part), part.stat().st_size
    if not rows or not audit.snapshots or audit.snapshots[0]['row_offset'] != 0:
        raise ArchiveError('empty archive or missing initial snapshot')
    result = dict(status=STATUS, raw=item, rows=rows, part=dict(path=part_path,sha256=part_hash,bytes=part_size),
                  row_groups=groups, snapshots=audit.snapshots, diagnostics=audit.report(),
                  gzip_eof_crc='PASS' if raw_verified else 'NOT_PASS', logical_readback='PASS',
                  adopted=bool(adopted), expanded_bytes=budget['expanded']-expanded_start,
                  seconds=time.monotonic()-started, cpu_seconds=time.process_time()-cpu_start,
                  peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                  replay_qualified=False,consumer_released=False)
    atomic_json(output/'result.json',result)
    # result.json is the immutable partition manifest. Only then advance the
    # ingest checkpoint. Missing checkpoint after a crash is safely rebuilt
    # from a fully verified result, never used to skip incomplete Parquet.
    atomic_json(output/'checkpoint.json',dict(result_sha256=sha(output/'result.json'),
                raw_sha256=item['raw_sha256'],next_row_offset=audit.last_cursor[1]+1,
                cursor=list(audit.last_cursor),part_sha256=part_hash,
                state=audit.sides, state_semantics='UNQUALIFIED_DIAGNOSTIC_ONLY'))
    return result


def verify_result(path, item):
    result = json.loads(path.read_text())
    if result['status'] != STATUS or result['raw'] != item or result['logical_readback'] != 'PASS' or result['gzip_eof_crc'] != 'PASS':
        raise ArchiveError('resume result identity/validation mismatch')
    part = Path(result['part']['path'])
    if part.is_symlink() or part.stat().st_size != result['part']['bytes'] or sha(part) != result['part']['sha256']:
        raise ArchiveError('resume part hash/size mismatch')
    return result


def main():
    os.umask(0o027)
    import pyarrow as pa
    pa.set_cpu_count(1); pa.set_io_thread_count(1)
    root = Path(os.environ['PRIMUS_HMD_OKX_CORE30_OUTPUT'])
    packet_path=Path(os.environ.get('PRIMUS_HMD_OKX_CORE30_PACKET',str(root/'packet.json')))
    if packet_path.resolve().parent not in (root.resolve(),(root/'attempts').resolve()):
        raise ArchiveError('packet outside approved job')
    packet = json.loads(packet_path.read_text())
    if os.environ.get('PRIMUS_HMD_OKX_CORE30_APPROVED') != 'approved' or packet['mode'] != 'CORE30_EXISTING_ONLY':
        raise ArchiveError('exact core30 approval required')
    limits = packet['limits']
    resource.setrlimit(resource.RLIMIT_CPU,(limits['cpu_seconds'],)*2)
    os.nice(10)
    budget = dict(expanded=packet.get('prior_expanded_bytes',0),expanded_cap=limits['expanded_bytes'])
    def hard_guard():
        if time.time() >= packet['deadline_epoch']:
            raise ArchiveError('persisted wall deadline; no reset')
        if shutil.disk_usage(root).free < 105*GIB:
            raise ArchiveError('105GiB free reserve')
        if sum(p.stat().st_size for p in root.rglob('*') if p.is_file()) > limits['output_bytes']:
            raise ArchiveError('cumulative output cap')
        if sha(Path('/canonical/release_manifest.json')) != packet['manifest_sha256']:
            raise ArchiveError('canonical authority changed; stop without restoring it')
    def health_event(event):
        path = root/'health-events.jsonl'
        if path.exists() and path.stat().st_size > MIB:
            raise ArchiveError('health diagnostic log cap')
        event = dict(event, updated_at=dt.datetime.now(dt.timezone.utc).isoformat())
        with path.open('a') as handle:
            handle.write(json.dumps(event, sort_keys=True)+'\n')
            handle.flush(); os.fsync(handle.fileno())
        print(json.dumps(event, sort_keys=True), flush=True)
    monitor = MonitorGate(Path('/monitor/discord_monitor.json'), health_event)
    last_check = 0
    def guard():
        nonlocal last_check
        if time.monotonic()-last_check < 5:
            return
        monitor.wait(hard_guard)
        last_check = time.monotonic()
    completed = []
    try:
        for item in packet['inputs']:
            guard()
            output = root/(item['product']+'_'+item['day'])
            if (output/'result.json').exists():
                if ('resume_results' in packet
                        and packet['resume_results'].get(output.name) != sha(output/'result.json')):
                    raise ArchiveError('committed resume result pin changed')
                report = verify_result(output/'result.json',item)
            else:
                if output.exists():
                    raise ArchiveError('partial output retained; explicit recovery required')
                adopted = packet['adopted'].get(item['logical_file_key'])
                prior = (Path(adopted['path']),adopted['sha256']) if adopted else None
                report = normalize(Path(item['raw_path']),item,output,budget,guard,adopted=prior)
            completed.append(dict(product=item['product'],day=item['day'],rows=report['rows'],
                                  raw_bytes=item['raw_bytes'],part_bytes=report['part']['bytes'],
                                  result=str(output/'result.json'),result_sha256=sha(output/'result.json'),
                                  adopted=report['adopted'],diagnostics=report['diagnostics']))
            progress = dict(status='RUNNING',completed=len(completed),total=len(packet['inputs']),
                            rows=sum(r['rows'] for r in completed),expanded_bytes=budget['expanded'],
                            results=completed,updated_at=dt.datetime.now(dt.timezone.utc).isoformat(),
                            peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                            raw_deleted=0,consumer_released=False)
            atomic_json(root/'progress.json',progress)
            print(json.dumps({k:progress[k] for k in ('completed','total','rows','expanded_bytes','updated_at')}),flush=True)
        progress['status'] = 'CORE30_NUMERIC_COMPLETE_SOURCE_REPLAY_GATES_PENDING'
        atomic_json(root/'result.json',progress)
    except BaseException as exc:
        atomic_json(root/'failure.json',dict(error=type(exc).__name__+': '+str(exc),completed=len(completed),
                   expanded_bytes=budget['expanded'],cpu_seconds=time.process_time(),raw_deleted=0,
                   monitor=monitor.last,
                   updated_at=dt.datetime.now(dt.timezone.utc).isoformat()))
        progress_path = root/'progress.json'
        progress = json.loads(progress_path.read_text()) if progress_path.exists() else {}
        atomic_json(progress_path,dict(progress,status='FAILED_RETAINED',error=str(exc),
                    updated_at=dt.datetime.now(dt.timezone.utc).isoformat()))
        raise


if __name__ == '__main__':
    main()
