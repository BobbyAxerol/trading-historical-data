"""One approved checkpoint recovery, bounded incremental numeric output.

Original receipts/pages remain immutable. No new request/source/date scope.
"""
import datetime as dt
import json
import os
from pathlib import Path
import resource
import time

from .catalog import QualificationError
from .client import RequestBudget
from .core_history import collect, public_client
from .history_storage import numeric_row, schema
from .numeric_archive import atomic_json, sha, sync_dir
from .reference_q import WireLedger, audit_index, plan, validate_scope

DEBIT = dict(attempts=306, actual_gets=305, response_bytes=1885257,
             cpu_seconds=18, wall_seconds=310)


class NumericPages:
    """One immutable page/part; durable numeric inventory before next GET."""
    def __init__(self, source, output, guard):
        self.source, self.output, self.guard = Path(source), Path(output), guard
        self.output.mkdir(parents=True, exist_ok=True)
        self.pages, self.parts = [], []
        self.previous_keys = set()

    def drain(self, state):
        import pyarrow as pa
        import pyarrow.parquet as pq
        if state['pages'][:len(self.pages)] != self.pages:
            raise QualificationError('numeric source-prefix drift')
        for ref in state['pages'][len(self.pages):]:
            self.guard()
            path = self.source/ref['path']
            if sha(path) != ref['sha256']:
                raise QualificationError('numeric source page changed')
            doc = json.loads(path.read_text())
            rows = sorted(doc['rows'], key=lambda r: (r['event_ts_ms'], int(r.get('trade_id', 0))))
            keys = {r['event_key'] for r in rows}
            if len(keys) != len(rows) or keys & self.previous_keys:
                raise QualificationError('numeric page duplicate/revision')
            self.previous_keys = keys
            if rows:
                table = pa.Table.from_pylist([numeric_row(r) for r in rows], schema=schema())
                if table.get_total_buffer_size() > 8*1024**2:
                    raise QualificationError('numeric page memory cap')
                dest = self.output/(path.stem+'.parquet')
                temp = dest.with_suffix('.partial')
                if dest.exists() or temp.exists():
                    raise QualificationError('never overwrite existing numeric/partial')
                pq.write_table(table, temp, compression='zstd', compression_level=6,
                               row_group_size=4096, write_statistics=True)
                with temp.open('rb') as f:
                    os.fsync(f.fileno())
                with pq.ParquetFile(temp) as reader:
                    if not reader.read(use_threads=False).equals(table, check_metadata=True):
                        raise QualificationError('numeric exact readback mismatch')
                os.replace(temp, dest); sync_dir(self.output)
                self.parts.append(dict(path=str(dest), sha256=sha(dest), bytes=dest.stat().st_size,
                    rows=len(rows), min_ms=rows[0]['event_ts_ms'], max_ms=rows[-1]['event_ts_ms'],
                    source_page_sha256=ref['sha256']))
            self.pages.append(ref)
            atomic_json(self.output/'result.json', self.result(state))
        # Empty source/boundary status is also durable, without inventing rows.
        atomic_json(self.output/'result.json', self.result(state))
        return self.result(state)

    def result(self, state):
        return dict(status='NUMERIC_CANDIDATE_NOT_CONSUMER_RELEASE', parts=self.parts,
            source_pages=self.pages, request_binding=state['binding'], acquisition_status=state['status'],
            rows=sum(p['rows'] for p in self.parts), bytes=sum(p['bytes'] for p in self.parts),
            raw_deleted=0, consumer_released=False)


def remaining_pages(maximum, state):
    used = len(state['pages']) if state else 0
    if used > maximum:
        raise QualificationError('original series page allocation exceeded')
    return maximum-used


def run(output, registration, guard):
    output = Path(output)
    started = time.monotonic()
    wire = WireLedger(output, guard)
    wire.attempts = DEBIT['attempts']
    wire.charged = wire.actual = DEBIT['response_bytes']
    wire.persist()
    histories, errors = [], []
    last_progress = 0
    active = None
    def checked():
        nonlocal last_progress
        guard()
        if time.monotonic()-last_progress >= 10:
            atomic_json(output/'progress.json', dict(status='RESUMING_Q_WITH_PRIOR_DEBITS',
                active_series=active, updated_at=dt.datetime.now(dt.timezone.utc).isoformat(),
                attempts_total=wire.attempts, response_charged_bytes_total=wire.charged,
                completed_series=len(histories), resume_seconds=time.monotonic()-started))
            last_progress = time.monotonic()
    def record(event, raw):
        folder = output/'responses'; folder.mkdir(exist_ok=True)
        if raw is not None:
            with (folder/f'{event["attempt"]:04d}.json').open('xb') as f:
                f.write(raw); f.flush(); os.fsync(f.fileno())
        atomic_json(folder/f'{event["attempt"]:04d}.receipt.json', event)
    client = public_client(budget=RequestBudget(attempts_max=600, attempts=DEBIT['attempts'],
        received_bytes=DEBIT['response_bytes'], total_bytes_max=128*1024**2,
        wall_seconds=565, interval_seconds=1.01, response_bytes_max=256*1024-1),
        transport=wire.get, recorder=record)
    client.validator = validate_scope
    status = 'FINITE_CAPTURE_COMPLETE_WITH_EXPLICIT_SCOPE_LIMITS'
    try:
        for name, request, maximum in plan(registration['end_ms']):
            active = name; checked()
            source = output/'series'/name/'source'; numeric = output/'series'/name/'numeric'
            cp = source/'checkpoint.json'
            state = json.loads(cp.read_text()) if cp.exists() else None
            sink = NumericPages(source, numeric, checked)
            if state:
                sink.drain(state)  # Salvage ALL305 old pages before a new GET.
                atomic_json(output/'adopted-pages.json', dict(pages=len(state['pages']),
                    rows=sum(p['rows'] for p in state['pages']), requests_replayed=0,
                    numeric_parts=len(sink.parts)))
            for _ in range(remaining_pages(maximum, state)):
                if state and state['status'] in {'REQUEST_BOUNDARY_REACHED', 'SOURCE_EMPTY_UNRESOLVED'}:
                    break
                state = collect(client, request, source, observed_clock=lambda: int(time.time()*1000),
                    guard=checked, max_pages=1)
                sink.drain(state)
            if state is None:
                raise QualificationError('missing series state')
            result = sink.result(state)
            entry = dict(name=name, request=request.__dict__, status=state['status'], pages=len(state['pages']),
                rows=result['rows'], bytes=result['bytes'], checkpoint_sha256=sha(cp),
                numeric_result_sha256=sha(numeric/'result.json'))
            # Bounded independent numeric query for every class, not only index.
            if result['parts']:
                import duckdb
                with duckdb.connect() as con:
                    con.execute('SET threads=1'); con.execute("SET memory_limit='128MB'")
                    row = con.execute('SELECT count(*), count(DISTINCT event_key), '
                        'min(event_ts_ms), max(event_ts_ms) FROM read_parquet(?)',
                        [[p['path'] for p in result['parts']]]).fetchone()
                if row[0] != row[1] or row[0] != result['rows']:
                    raise QualificationError('independent numeric unique/count audit')
                entry['query'] = row
            if request.kind == 'index':
                entry['reference_audit'] = audit_index(source, result, request)
            histories.append(entry)
            atomic_json(output/'completed-series.json', histories)
            print(json.dumps(entry, sort_keys=True), flush=True)
    except Exception as exc:
        status = 'STOPPED_RETAINED_NO_AUTOMATIC_RETRY'
        errors.append(dict(type=type(exc).__name__, reason=str(exc)[:512], active_series=active))
    usage = resource.getrusage(resource.RUSAGE_SELF)
    result = dict(status=status, histories=histories, errors=errors,
        attempts_charged_total=wire.attempts, actual_gets_total=DEBIT['actual_gets']+wire.attempts-DEBIT['attempts'],
        response_charged_bytes_total=wire.charged, actual_returned_bytes_total=wire.actual,
        resume_wall_seconds=time.monotonic()-started, wall_seconds_total_debit=310+time.monotonic()-started,
        resume_cpu_seconds=usage.ru_utime+usage.ru_stime, cpu_seconds_total_debit=18+usage.ru_utime+usage.ru_stime,
        peak_rss_kib=usage.ru_maxrss, rows=sum(h['rows'] for h in histories),
        consumer_released=False, fullest_history=False, prior_debit=DEBIT,
        prior_budgets_reset=False, orderbook_requests=0, raw_deleted=0)
    atomic_json(output/'result.json', result)
    print(json.dumps(result, sort_keys=True), flush=True)
    return result
