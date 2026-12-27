"""Bounded offline audit of all 70 R2 quarantines; never recover/fetch/publish.

No Parquet payload scan, full database hash/quick_check, SQLite writes, lock
stealing, cursor advancement or lifecycle overrides. Optional output is a NEW
audit evidence file under the same private runtime, not a source-data rewrite.
"""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import resource
import sqlite3
import time

from collectors.okx.venue_bars import require
from collectors.okx.venue_source_audit import audit_quarantine

ROOT = Path('/srv/primus/historical-market-data/state/okx_historical/phase_venue_compat/20261113-v02-v1')
MIB = 1024**2


def identity(path):
    stat = path.stat()
    return (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns)


def rchar():
    return int(dict(line.split(':', 1) for line in Path('/proc/self/io').read_text().splitlines())['rchar'])


def inspect(root=ROOT):
    root = Path(root)
    require(root.resolve() == root and root.is_dir(), 'VENUE_AUDIT_PHYSICAL_ROOT')
    started, initial_io = time.monotonic(), rchar()
    logical, inputs, identities = 0, {}, {}

    def guard():
        require(time.monotonic() - started < 60 and time.process_time() < 30,
                'VENUE_AUDIT_PREPARATION_TIME_CAP')
        require(logical <= 16 * MIB and rchar() - initial_io <= 64 * MIB,
                'VENUE_AUDIT_PREPARATION_READ_CAP')

    def read(relative, cap=4 * MIB):
        nonlocal logical
        path = root / relative
        require(path.resolve() == path and path.is_file() and 0 < path.stat().st_size <= cap,
                'VENUE_AUDIT_BOUNDED_REGULAR_INPUT')
        before = identity(path)
        logical += before[2]
        guard()
        with path.open('rb') as handle:
            raw = handle.read(cap + 1)
        require(identity(path) == before and len(raw) == before[2], 'VENUE_AUDIT_INPUT_CHANGED')
        inputs[relative] = hashlib.sha256(raw).hexdigest()
        identities[relative] = before
        return raw

    reg = json.loads(read('recovery-r2/registration.json'))
    result = json.loads(read('recovery-r2/result.json'))
    coverage = json.loads(read('recovery-r2/coverage.json'))
    require(result['status'] == 'V02R2_PRIVATE_FINISHED_WITH_EXPLICIT_QUARANTINE'
            and result['failure'] is None and result['consumer_released'] is False
            and coverage['history_complete'] is False and coverage['consumer_released'] is False,
            'VENUE_AUDIT_EXACT_PRIVATE_TERMINAL')
    require(hashlib.sha256(read('recovery-r2/source.zip')).hexdigest() == reg['source_zip_sha256'],
            'VENUE_AUDIT_FROZEN_SOURCE_PIN')
    evidence = coverage['quarantined']
    require(len(evidence) == 70 and result['quarantined'] == evidence
            and len({q['binding'] for q in evidence}) == 70, 'VENUE_AUDIT_EXACT_70_SET')
    files = {p.name for p in (root / 'recovery-r2/quarantine').iterdir()}
    require(files == {q['binding'] + '.json' for q in evidence}, 'VENUE_AUDIT_NO_EXTRA_QUARANTINE')
    database = root / 'journal/journal.sqlite'
    require(database.resolve() == database and database.is_file()
            and not any(Path(str(database) + suffix).exists() for suffix in ('-wal', '-journal')),
            'VENUE_AUDIT_SETTLED_SQLITE')
    before = identity(database)
    db = sqlite3.connect(database.as_uri() + '?mode=ro&immutable=1', uri=True, timeout=0)
    db.row_factory = sqlite3.Row
    reports = []
    try:
        db.execute('PRAGMA query_only=ON')
        require(db.execute('SELECT COUNT(*) FROM windows').fetchone()[0] == 626
                and db.execute('SELECT COUNT(*) FROM pending').fetchone()[0] == 70,
                'VENUE_AUDIT_JOURNAL_CARDINALITY')
        for expected in evidence:
            guard()
            relative = 'recovery-r2/quarantine/' + expected['binding'] + '.json'
            doc = json.loads(read(relative))
            require(doc == expected, 'VENUE_AUDIT_COVERAGE_QUARANTINE_DRIFT')
            state = db.execute('SELECT * FROM windows WHERE binding=?', (doc['binding'],)).fetchone()
            pending = db.execute('SELECT * FROM pending WHERE binding=?', (doc['binding'],)).fetchone()
            require(state is not None and pending is not None, 'VENUE_AUDIT_MISSING_PENDING_STATE')
            reports.append(audit_quarantine(doc, read('journal/' + doc['raw_path']), dict(state), tuple(pending)))
    finally:
        db.close()
    require(identity(database) == before, 'VENUE_AUDIT_DATABASE_CHANGED')
    for relative, before_input in identities.items():
        # No second payload read: immutable file identity fences are enough
        # for this bounded diagnostic, NOT a reusable full-acceptance hash cache.
        require(identity(root / relative) == before_input, 'VENUE_AUDIT_INPUT_CHANGED_AFTER_READ')
    guard()
    return dict(status='ALL70_QUARANTINE_SOURCE_AND_CURSOR_INTEGRITY_PASS_NOT_ACCEPTANCE',
        series_count=70, classes=dict(Counter(r['classification'] for r in reports)),
        source_rows=sum(r['rows'] for r in reports), conflicting_rows=sum(r['conflicting_rows'] for r in reports),
        listing_clusters=dict(Counter(str(r['listed_ms']) for r in reports)), reports=reports,
        accepted_series=0, consumer_released=False, historical_pit_proved=False,
        cursor_advances=0, source_writes=0, network_requests=0, raw_deleted=0,
        source_inputs_sha256=inputs, logical_input_bytes=logical,
        process_rchar_bytes=rchar() - initial_io, elapsed_seconds=time.monotonic() - started,
        cpu_seconds=time.process_time(), peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        database_identity=list(before), database_full_hash_verified=False,
        next_gate='NATIVE_VOLUME_SOURCE_PROBE_AND_VERSIONED_LIFECYCLE_PROOF_BEFORE_RECOVERY')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path)
    args = parser.parse_args()
    report = inspect()
    if args.output:
        from collectors.okx.history_ingest import exclusive_file
        from collectors.okx.venue_journal import encoded
        require(args.output.parent.resolve() == ROOT / 'recovery-r2'
                and args.output.name == 'quarantine-source-audit-v1.json', 'VENUE_AUDIT_EXACT_NEW_OUTPUT')
        exclusive_file(args.output, encoded(report))
    report.pop('reports')
    report.pop('source_inputs_sha256')
    print(json.dumps(report, sort_keys=True))
