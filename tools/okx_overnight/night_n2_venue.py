"""N202 read-only source reconciliation and one private native long table.

Not an executable launcher or a release writer. The finite N2 caller supplies
its frozen activation, physical input/output mounts and metered guard/charge.
Never recovers pending pages, weakens lifecycle gates or writes the old DB.
"""
from collections import Counter
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time

from collectors.okx.catalog import epoch_ms
from collectors.okx.client import decode_envelope
from collectors.okx.numeric_archive import sha, sync_dir
from collectors.okx.venue_daily_v2 import daily_schema, daily_table_for_query
from collectors.okx.venue_journal import Request, digest, encoded, schema
from collectors.okx.venue_source_audit import audit_quarantine
from tools.okx_overnight import night_n2 as n


def intervals(stamps, step):
    """Observed bounds are not a certificate for requested/full history."""
    n.require(stamps == sorted(set(stamps)), 'N202_UNIQUE_SORTED_TIMESTAMPS')
    if not stamps:
        return dict(rows=0, first_ms=None, last_ms=None, missing_internal=None,
                    gaps=[], source_history_complete=False)
    n.require(step is None or type(step) is int and step > 0, 'N202_NATIVE_CADENCE')
    gaps = []
    if step:
        n.require(all(t % step == 0 for t in stamps), 'N202_NATIVE_GRID_ALIGNMENT')
        for previous, current in zip(stamps, stamps[1:]):
            if current > previous+step:
                gaps.append(dict(start_ms=previous+step, end_ms=current,
                                 missing=(current-previous)//step-1))
    return dict(rows=len(stamps), first_ms=stamps[0], last_ms=stamps[-1],
        observed_end_exclusive_ms=stamps[-1]+step if step else None,
        missing_internal=sum(g['missing'] for g in gaps) if step else None,
        gaps=gaps, source_history_complete=False,
        funding_cadence='NATIVE_SETTLEMENT_NO_FORCED_8H' if step is None else None)


def frozen_mask(activation, coverage):
    actual = sorted((q['binding'], q['request']['instrument']['inst_id'])
                    for q in coverage['quarantined'])
    expected = [tuple(pair) for pair in activation['inputs']['mask70']]
    n.require(actual == expected and len(actual) == len({p[0] for p in actual}) == 70
              and n.digest(actual) == activation['inputs']['mask70_sha256'],
              'N202_EXACT_PREDECLARED_WHOLE_SERIES_MASK')
    return dict(actual)


def physical(root, relative, *, maximum):
    relative = Path(relative)
    n.require(not relative.is_absolute() and '..' not in relative.parts, 'N202_RELATIVE_INPUT_PATH')
    path = root/relative
    n.require(path.resolve() == path and path.is_relative_to(root)
              and path.is_file() and path.stat().st_dev == root.stat().st_dev
              and 0 < path.stat().st_size <= maximum, 'N202_PHYSICAL_BOUNDED_INPUT')
    return path


def metadata(path, charge):
    charge(path.stat().st_size)
    n.require(path.stat().st_size <= 4*n.MIB, 'N202_METADATA_CAP')
    return json.loads(path.read_bytes())


def audit_page(journal, window, page, *, guard, charge):
    """Replay ALL native source rows, then every exact written Arrow field."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    guard()
    request = Request(**json.loads(window['request']))
    raw = physical(journal, page['raw_path'], maximum=4*n.MIB)
    charge(2*raw.stat().st_size)
    n.require(sha(raw) == page['raw_sha'], 'N202_RAW_HASH_CHANGED')
    doc = json.loads(raw.read_bytes())
    n.require(doc['binding'] == window['binding'], 'N202_RAW_REQUEST_BINDING')
    response = doc['response'].encode()
    native = decode_envelope(response)
    n.require(len(native) <= {'daily': 300, 'funding': 400}.get(request.kind, 100),
              'N202_NATIVE_PAGE_CAP')
    source_hash = hashlib.sha256(response).hexdigest()
    originals, selected = {}, {}
    for original in native:
        stamp = epoch_ms(original[0] if isinstance(original, list) else original['fundingTime'])
        n.require(stamp not in originals, 'N202_SOURCE_DUPLICATE_WITHIN_PAGE')
        originals[stamp] = original
        row = request.normalize(original, observed_ms=doc['observed_at_ms'], source_sha256=source_hash)
        if row is not None and request.start_ms <= row['time'] < request.end_ms:
            selected[stamp] = row
    n.require(page['selected'] == len(selected) and page['revisions'] == 0
              and page['written']+page['unchanged'] == len(selected),
              'N202_SELECTED_REVISION_COUNTS')
    stamps = list(originals)
    upper = request.end_ms if doc['cursor'] is None else int(doc['cursor'])
    n.require(not stamps or min(stamps) < upper and max(stamps) <= upper,
              'N202_STRICT_OLDER_SOURCE_PROGRESS')
    n.require((min(stamps) if stamps else None) == page['min_ms']
              and (max(stamps) if stamps else None) == page['max_ms'], 'N202_SOURCE_BOUNDS')
    if page['part_path'] is None:
        n.require(page['written'] == 0 and page['part_sha'] is None, 'N202_EMPTY_PART_ACCOUNTING')
        return [], dict(rows=0, source_rows=len(stamps), profile=None)
    part = physical(journal, page['part_path'], maximum=16*n.MIB)
    charge(2*part.stat().st_size)
    n.require(sha(part) == page['part_sha'], 'N202_PART_HASH_CHANGED')
    with pq.ParquetFile(part) as reader:
        n.require(reader.metadata.num_rows == page['written'] <= 400, 'N202_SOURCE_PART_ROW_CAP')
        actual = reader.read(use_threads=False)
    permitted = (schema(), daily_schema()) if request.kind == 'daily' else (schema(),)
    n.require(any(actual.schema.equals(s, check_metadata=True) for s in permitted),
              'N202_EXACT_PRIVATE_SCHEMA')
    rows = actual.to_pylist()
    keys = [r['time'] for r in rows]
    n.require(keys == sorted(set(keys)) and all(t in selected for t in keys), 'N202_WRITTEN_SOURCE_KEYS')
    expected = pa.Table.from_pylist([selected[t] for t in keys], schema=actual.schema)
    n.require(actual.equals(expected, check_metadata=True), 'N202_ALL_NATIVE_VALUES_EXACT')
    for number, row in enumerate(rows):
        current = window['_db'].execute('SELECT digest,binding,page,row_no FROM current_events '
            'WHERE series=? AND event_key=?', (window['series'], str(row['time']))).fetchone()
        n.require(current is not None and tuple(current) ==
                  (digest(selected[row['time']]), window['binding'], page['ordinal'], number),
                  'N202_ROW_OWNERSHIP_AND_DIGEST')
    # The original safe daily adapter rejects scale loss BEFORE any union.
    if request.kind == 'daily':
        rows = daily_table_for_query(actual).to_pylist()
    return rows, dict(rows=len(rows), source_rows=len(stamps),
                     profile=actual.schema.metadata[b'contract'].decode())


def write_series(out, index, number, request, rows, disposition, *, guard, charge):
    """One long native table, not six feature/universe copies."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    n.require(len(rows) <= 20000 and len(encoded(rows)) <= 32*n.MIB, 'N202_ONE_SERIES_RAM_CAP')
    rows.sort(key=lambda r: r['time'])
    step = 86400000 if request.kind == 'daily' else None if request.kind == 'funding' else 300000
    coverage = intervals([r['time'] for r in rows], step)
    inst = request.instrument
    index.execute('INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
        (number, request.kind, inst['inst_id'], inst['inst_type'], inst['base'], inst['quote'],
         inst['expiry_ms'], request.start_ms, request.end_ms, len(rows), coverage['first_ms'],
         coverage['last_ms'], disposition))
    target = daily_schema() if request.kind == 'daily' else schema()
    for ordinal, offset in enumerate(range(0, len(rows), 4096)):
        guard()
        batch = rows[offset:offset+4096]
        table = pa.Table.from_pylist(batch, schema=target)
        n.require(table.get_total_buffer_size() <= 32*n.MIB, 'N202_OWNED_ARROW_CAP')
        relative = f'long/{request.kind}/{number:04d}-{ordinal:04d}.parquet'
        path = out/relative
        path.parent.mkdir(mode=0o750, parents=True, exist_ok=True)
        with path.open('xb') as handle:
            pq.write_table(table, handle, compression='zstd', compression_level=6,
                           row_group_size=4096, write_statistics=True)
            handle.flush(); os.fsync(handle.fileno())
        n.require(path.stat().st_size <= 16*n.MIB, 'N202_COALESCED_PART_BYTE_CAP')
        charge(2*path.stat().st_size)
        with pq.ParquetFile(path) as reader:
            n.require(reader.read(use_threads=False).equals(table, check_metadata=True),
                      'N202_PRIVATE_EXACT_READBACK')
        index.execute('INSERT INTO parts VALUES(?,?,?,?,?,?,?)',
            (number, relative, sha(path), path.stat().st_size, len(batch), batch[0]['time'], batch[-1]['time']))
    return coverage


def audit(root, out, activation, *, guard, charge):
    """Full settled R2 reconciliation; no network/public manifest/ACL changes."""
    root, out = Path(root), Path(out)
    n.require(root.resolve() == root and out.resolve() == out and root != out
              and root.stat().st_dev == out.stat().st_dev, 'N202_PHYSICAL_SAME_VOLUME_ROOTS')
    for key, filename in [('r2_registration', 'registration.json'), ('r2_result', 'result.json'),
                          ('r2_coverage', 'coverage.json'), ('r2_source', 'source.zip')]:
        path = root/'recovery-r2'/filename
        charge(path.stat().st_size)
        n.require(sha(path) == activation['inputs'][key]['sha256'], 'N202_FROZEN_R2_INPUT')
    coverage = metadata(root/'recovery-r2/coverage.json', charge)
    mask = frozen_mask(activation, coverage)
    journal = root/'journal'
    path = journal/'journal.sqlite'
    n.require(not any(Path(str(path)+suffix).exists() for suffix in ('-wal', '-journal')),
              'N202_SETTLED_READONLY_SQLITE')
    charge(path.stat().st_size)
    original_sha = sha(path)
    exclusions, audits, totals, profiles = [], [], Counter(), Counter()
    index_path = out/'private-index.sqlite'
    n.require(not index_path.exists(), 'N202_NEW_PRIVATE_INDEX_NO_OVERWRITE')
    with closing(sqlite3.connect(path.as_uri()+'?mode=ro&immutable=1', uri=True)) as db, \
         closing(sqlite3.connect(index_path)) as index:
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA query_only=ON'); db.execute('PRAGMA cache_size=-4096')
        index.execute('PRAGMA journal_mode=DELETE'); index.execute('PRAGMA synchronous=FULL')
        index.execute('PRAGMA cache_size=-8192'); index.execute('PRAGMA temp_store=FILE')
        index.executescript('''CREATE TABLE series(id INTEGER PRIMARY KEY,kind TEXT,instrument TEXT,
            market TEXT,base TEXT,quote TEXT,expiry_ms INTEGER,requested_start_ms INTEGER,
            requested_end_ms INTEGER,rows INTEGER,first_ms INTEGER,last_ms INTEGER,disposition TEXT);
            CREATE UNIQUE INDEX series_identity ON series(kind,instrument);
            CREATE TABLE parts(series_id INTEGER,path TEXT,sha TEXT,bytes INTEGER,rows INTEGER,
            first_ms INTEGER,last_ms INTEGER);
            CREATE INDEX part_range ON parts(series_id,last_ms,first_ms);''')
        pending = db.execute('SELECT binding,ordinal,raw_sha FROM pending').fetchall()
        n.require({p['binding'] for p in pending} == set(mask), 'N202_ONLY_DECLARED_PENDING_MASK')
        windows = db.execute('SELECT * FROM windows ORDER BY series').fetchall()
        n.require(len(windows) == len(coverage['series']) == 626, 'N202_EXACT_FROZEN_SERIES_COUNT')
        summaries = {s['binding']: s for s in coverage['series']}
        declared = {q['binding']: q for q in coverage['quarantined']}
        for number, original in enumerate(windows, 1):
            guard()
            window = dict(original); window['_db'] = db
            request = Request(**json.loads(window['request'])); request.params()
            n.require(hashlib.sha256(encoded(request.__dict__)).hexdigest() == window['binding'],
                      'N202_EXACT_REQUEST_BINDING')
            rows, pages = [], 0
            for page in db.execute('SELECT * FROM pages WHERE binding=? ORDER BY ordinal', (window['binding'],)):
                n.require(page['ordinal'] == pages, 'N202_NO_PAGE_ORDINAL_HOLE')
                values, report = audit_page(journal, window, page, guard=guard, charge=charge)
                rows.extend(values); pages += 1
                n.require(len(rows) <= 20000, 'N202_BOUNDED_SINGLE_SERIES')
                if report['profile']: profiles[report['profile']] += 1
            summary = summaries[window['binding']]
            n.require(pages == window['pages'] == summary['pages']
                      and len(rows) == (summary['rows'] or 0) and (summary['revisions'] or 0) == 0,
                      'N202_JOURNAL_COVERAGE_RECONCILIATION')
            totals['captured_rows'] += len(rows); totals['pages'] += pages
            if window['binding'] in mask:
                evidence = declared[window['binding']]
                raw = physical(journal, evidence['raw_path'], maximum=4*n.MIB)
                charge(raw.stat().st_size)
                p = db.execute('SELECT * FROM pending WHERE binding=?', (window['binding'],)).fetchone()
                report = audit_quarantine(evidence, raw.read_bytes(), original, tuple(p))
                exclusions.append(dict(report, committed_rows_excluded=len(rows)))
                totals['excluded_committed_rows'] += len(rows)
                continue
            n.require(window['status'] in {'SOURCE_EMPTY_UNRESOLVED', 'PAGE_COMMITTED_NOT_COMPLETE',
                                          'REQUEST_BOUNDARY_REACHED'}, 'N202_SETTLED_KNOWN_DISPOSITION')
            measured = write_series(out, index, number, request, rows, window['status'], guard=guard, charge=charge)
            audits.append(dict(binding=window['binding'], kind=request.kind, symbol=request.instrument['inst_id'],
                market=request.instrument['inst_type'], coverage=measured,
                requested_start_ms=request.start_ms, requested_end_ms=request.end_ms,
                source_disposition=window['status'], pages=pages))
            totals[request.kind+'_accepted_rows'] += len(rows)
            index.commit()
        n.require(totals['captured_rows'] == 669237 and totals['pages'] == 3267
                  and totals['excluded_committed_rows'] == 138600 and len(exclusions) == 70
                  and totals['daily_accepted_rows'] == 500452
                  and sum(totals[k+'_accepted_rows'] for k in ('open_interest', 'account_long_short',
                      'top_account_long_short', 'top_position_long_short')) == 28760
                  and totals['funding_accepted_rows'] == 1425, 'N202_FULL_FINAL_NOT_OLD_CHECKPOINT_COUNTS')
        n.require(index.execute('PRAGMA integrity_check').fetchall() == [('ok',)], 'N202_PRIVATE_INDEX_INTEGRITY')
    charge(path.stat().st_size)
    n.require(sha(path) == original_sha, 'N202_OLD_JOURNAL_READONLY_UNCHANGED')
    sync_dir(out)
    guard()
    return dict(status='ACCEPTED_SUBSET_WITH_DECLARED_EXCLUSIONS',
        totals=dict(totals), profiles=dict(profiles), series=audits, exclusions=exclusions,
        mask70_sha256=activation['inputs']['mask70_sha256'], journal_sha256=original_sha,
        private_index=dict(path=index_path.name, sha256=sha(index_path), bytes=index_path.stat().st_size),
        source_history_complete=False, historical_pit_proved=False,
        benchmark_status='NOT_RUN', consumer_released=False, network_requests=0, raw_deleted=0)


def benchmark(out, *, guard, charge):
    """Actual bounded DuckDB reads; sparse native metrics and six daily views."""
    import duckdb
    from collectors.okx.venue_views import daily_matrix, DAILY_PRESETS, metrics_compatibility
    out = Path(out); queries = []
    with closing(sqlite3.connect((out/'private-index.sqlite').as_uri()+'?mode=ro&immutable=1', uri=True)) as index, \
         closing(duckdb.connect()) as db:
        db.execute("SET threads=1;SET memory_limit='256MB';SET preserve_insertion_order=false")
        scratch = out/'_scratch'; scratch.mkdir(mode=0o750, exist_ok=True)
        db.execute('SET temp_directory=?', [str(scratch)])
        latest = index.execute("SELECT max(last_ms) FROM series WHERE kind='daily'").fetchone()[0]
        n.require(type(latest) is int, 'N202_DAILY_BENCHMARK_REQUIRES_REAL_ROWS')
        start, end = latest-86400000, latest+86400000
        refs = index.execute("SELECT path,bytes FROM parts JOIN series ON series.id=parts.series_id "
            "WHERE kind='daily' AND parts.last_ms>=? AND parts.first_ms<?", (start, end)).fetchall()
        paths = [str(out/p) for p, _ in refs]; charge(2*sum(size for _, size in refs))
        guard(); began = time.monotonic()
        table = db.execute('SELECT * FROM read_parquet(?) WHERE time>=? AND time<? '
            'ORDER BY time,symbol LIMIT 5001', [paths, start, end]).fetch_arrow_table()
        n.require(len(table) <= 5000 and table.get_total_buffer_size() <= 32*n.MIB,
                  'N202_DAILY_BENCHMARK_OWNED_BOUND')
        rows = table.to_pylist(); views = []
        for preset in DAILY_PRESETS:
            for feature in ('open', 'high', 'low', 'close', 'volume', 'quote_volume'):
                guard()
                result = daily_matrix(rows, feature=feature, start_ms=latest, end_ms=end,
                    preset=preset, membership_basis='CURRENT_REGISTRY_IDS_WITH_HISTORICAL_BARS_NOT_PIT')
                n.require(result['historical_universe_proof_verified'] is False,
                          'N202_NO_FAKE_PIT_PROOF')
                views.append(dict(preset=preset, feature=feature, columns=len(result['columns']),
                                  cells=len(result['columns'])*len(result['time'])))
        try:
            daily_matrix(rows, feature='close', start_ms=latest, end_ms=end,
                         preset=DAILY_PRESETS[0], strict_pit=True)
        except ValueError as exc:
            n.require(str(exc) == 'OKX_HISTORICAL_PIT_UNIVERSE_NOT_QUALIFIED', 'N202_STRICT_PIT_EXACT_REFUSAL')
        else: n.require(False, 'N202_STRICT_PIT_MUST_FAIL_CLOSED')
        queries.append(dict(kind='daily', actual_rows=len(rows), views=views,
            seconds=time.monotonic()-began, owned_bytes=table.get_total_buffer_size(), strict_pit_refused=True))
        last = index.execute("SELECT max(last_ms) FROM series WHERE instrument='ETH-USDT-SWAP' "
            "AND kind NOT IN ('daily','funding')").fetchone()[0]
        n.require(type(last) is int, 'N202_NATIVE_METRIC_BENCHMARK_REQUIRES_ROWS')
        for span in (300000, 3600000, 86400000):
            start, end = last+300000-span, last+300000
            refs = index.execute("SELECT path,bytes FROM parts JOIN series ON series.id=parts.series_id "
                "WHERE instrument='ETH-USDT-SWAP' AND kind NOT IN ('daily','funding') "
                "AND parts.last_ms>=? AND parts.first_ms<?", (start, end)).fetchall()
            paths = [str(out/p) for p, _ in refs]; cursor = (start-1, ''); values = []; pages = 0
            owned_peak = 0; began = time.monotonic()
            while True:
                guard(); charge(2*sum(size for _, size in refs))
                page = db.execute('SELECT * FROM read_parquet(?) WHERE time>=? AND time<? '
                    'AND (time>? OR (time=? AND series_kind>?)) '
                    'ORDER BY time,series_kind LIMIT 512',
                    [paths, start, end, cursor[0], cursor[0], cursor[1]]).fetch_arrow_table()
                n.require(len(page) <= 512 and page.get_total_buffer_size() <= 8*n.MIB,
                          'N202_METRICS_OWNED_PAGE_BOUND')
                owned_peak = max(owned_peak, page.get_total_buffer_size()); batch = page.to_pylist()
                if not batch: break
                keys = [(r['time'], r['series_kind']) for r in batch]
                n.require(keys == sorted(set(keys)) and keys[0] > cursor, 'N202_METRIC_KEYSET_EXACT_PROGRESS')
                values.extend(batch); cursor = keys[-1]; pages += 1
                n.require(pages <= 4 and len(values) <= 1152, 'N202_METRICS_QUERY_MATERIALIZATION_CAP')
            merged = metrics_compatibility(values, start_ms=start, end_ms=end)
            n.require(merged and all(r['sum_taker_long_short_vol_ratio'] is None for r in merged),
                      'N202_NO_INVENTED_TAKER_RATIO')
            queries.append(dict(kind='metrics', span_ms=span, native_rows=len(values),
                joined_rows=len(merged), cursor_pages=pages, owned_rows_cap=512,
                owned_bytes_peak=owned_peak, seconds=time.monotonic()-began))
    guard()
    return dict(status='N202_PRIVATE_REAL_QUERY_BENCHMARK_PASS_NOT_PUBLIC_ENDPOINT', queries=queries,
                six_features_and_six_presets=True, exact_native_metrics=True,
                cache_policy='NO_HOST_CACHE_DROP', consumer_released=False)
