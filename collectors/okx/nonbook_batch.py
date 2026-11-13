"""Private batched candidate prototype; NOT a capture/release entry point.

Reuse the authoritative CSV normalizer and exact numeric schema. Batch the
private event ledger and pack bounded Arrow groups into fewer Parquet files.
Legacy candidates/readers are unchanged. A distinct transport profile prevents
accidental admission by the old one-row-group-per-file A1 gate.
"""
from contextlib import closing
from dataclasses import asdict
import csv
import os
from pathlib import Path, PurePosixPath
import sqlite3
import stat
import zipfile
import zlib

from .history_storage import NONBOOK_NUMERIC_PROFILE, schema
from .nonbook_archive import BoundedSink, market_digest, normalize_record, require
from .nonbook_archive_plan import SCOPES
from .numeric_archive import atomic_json, sha, sync_dir
from .nonbook_input import BATCH_TRANSPORT, BATCH_STATUS

MIB = 1024**2
TRANSPORT = BATCH_TRANSPORT
ARCHIVE_LEDGER_MODE = 'archive_eof'
ARCHIVE_LEDGER_CACHE_KIB = 512*1024


class BatchLedger:
    """Same sequential duplicate/revision semantics, bounded staging per group.

    One first/last value per key is staged. Internal transitions remain ordered
    and the previous persisted value is compared with the FIRST incoming value,
    not the last. This is important for A->B->A revisions inside one batch.
    No per-row Python SELECT/INSERT or weakening of FULL synchronization.
    """
    def __init__(self, db):
        self.db = db
        db.executescript('''CREATE TABLE events(event_key BLOB PRIMARY KEY,
            digest BLOB NOT NULL,ordinal INTEGER) WITHOUT ROWID;
            CREATE TABLE revisions(event_key BLOB,old_digest BLOB,new_digest BLOB,ordinal INTEGER);
            CREATE TEMP TABLE incoming(event_key BLOB PRIMARY KEY,first_digest BLOB,
            digest BLOB,first_ordinal INTEGER,ordinal INTEGER) WITHOUT ROWID;''')
        self.duplicates = self.conflicts = self.batches = 0

    def append(self, values):
        require(0 < len(values) <= 4096, 'BATCH_LEDGER_GROUP_CAP')
        states, revisions = {}, []
        for key, digest, ordinal in values:
            require(isinstance(key, bytes) and len(key) == 32 and isinstance(digest, bytes)
                and len(digest) == 32 and type(ordinal) is int and ordinal > 0,
                'BATCH_LEDGER_EXACT_KEY')
            if key in states:
                first, previous, first_at, _ = states[key]
                if previous == digest:
                    self.duplicates += 1
                else:
                    self.conflicts += 1
                    revisions.append((key, previous, digest, ordinal))
                states[key] = first, digest, first_at, ordinal
            else:
                states[key] = digest, digest, ordinal, ordinal
        self.db.execute('DELETE FROM incoming')
        self.db.executemany('INSERT INTO incoming VALUES (?,?,?,?,?)',
            ((key, *value) for key, value in states.items()))
        for key, previous, first, ordinal in self.db.execute('''SELECT i.event_key,
                e.digest,i.first_digest,i.first_ordinal FROM incoming i JOIN events e
                ON e.event_key=i.event_key'''):
            if previous == first:
                self.duplicates += 1
            else:
                self.conflicts += 1
                revisions.append((key, previous, first, ordinal))
        self.db.executemany('INSERT INTO revisions VALUES (?,?,?,?)',
            sorted(revisions, key=lambda row: row[3]))
        self.db.execute('''INSERT OR REPLACE INTO events SELECT event_key,digest,
            ordinal FROM incoming ORDER BY event_key''')
        self.db.execute('DELETE FROM incoming')
        self.batches += 1


class PackedSink:
    """<=32MiB retained Arrow; each row group<=8MiB/4096rows; file<=16MiB.

    Retain bounded expected Arrow tables until the file closes, then compare
    EVERY row group exactly. Do not materialize a full file for readback.
    Each shard retains fsync/rename/hash/exact readback. The explicit optional
    archive transaction defers ONLY ledger commit to source EOF; intermediate
    shards are never adopted after a failure. Default per-shard mode is intact.
    """
    def __init__(self, root, db, *, guard, output_cap, ledger_cap, max_parts=4096,
                 shard_rows=65536, commit_ledger=True, fault=lambda point: None):
        require(type(max_parts) is int and 0 < max_parts <= 4096
            and type(shard_rows) is int and 1 <= shard_rows <= 65536
            and type(commit_ledger) is bool, 'BATCH_PACK_LIMITS')
        self.root, self.db, self.guard = Path(root), db, guard
        self.cap, self.ledger_cap, self.max_parts = output_cap, ledger_cap, max_parts
        self.shard_rows, self.fault = shard_rows, fault
        self.commit_ledger = commit_ledger
        self.writer = self.handle = self.sink = None
        self.tables, self.parts = [], []
        self.retained = self.rows = self.written = self.peak_retained = self.commits = 0
        self.first = self.last = None

    def append(self, table):
        import pyarrow.parquet as pq
        size = table.get_total_buffer_size()
        require(0 < table.num_rows <= min(4096, self.shard_rows) and size <= 8*MIB,
            'BATCH_ARROW_GROUP_CAP')
        if self.tables and (self.retained+size > 32*MIB or
                self.rows+table.num_rows > self.shard_rows or len(self.tables) >= 128
                or self.sink.tell() >= 4*MIB):
            self.finish()
        if self.writer is None:
            require(len(self.parts) < self.max_parts, 'BATCH_PART_CAP')
            self.pending = self.root/f'part-{len(self.parts):06d}.partial'
            self.handle = self.pending.open('xb')
            remaining = self.cap-4*MIB-2*self.ledger_cap-self.written
            require(remaining > MIB, 'BATCH_ALL_OUTPUT_RESERVE')
            self.sink = BoundedSink(self.handle, min(16*MIB, remaining))
            self.writer = pq.ParquetWriter(self.sink, table.schema,
                compression='zstd', compression_level=6, write_statistics=True)
        self.guard()
        self.writer.write_table(table, row_group_size=table.num_rows)
        self.tables.append(table)
        self.retained += size
        self.peak_retained = max(self.peak_retained, self.retained)
        self.rows += table.num_rows
        stamps = table.column('event_ts_ms').to_pylist()
        self.first = min(stamps) if self.first is None else min(self.first, min(stamps))
        self.last = max(stamps) if self.last is None else max(self.last, max(stamps))

    def finish(self):
        if self.writer is None:
            return
        import pyarrow.parquet as pq
        self.guard()
        self.writer.close(); self.writer = None
        self.sink.flush(); os.fsync(self.handle.fileno()); self.handle.close()
        self.handle = None
        with pq.ParquetFile(self.pending) as reader:
            require(reader.schema_arrow.equals(self.tables[0].schema, check_metadata=True)
                and reader.num_row_groups == len(self.tables)
                and reader.metadata.num_rows == self.rows, 'BATCH_PARQUET_FOOTER')
            for index, expected in enumerate(self.tables):
                self.guard()
                require(reader.read_row_group(index, use_threads=False).equals(expected,
                    check_metadata=True), 'BATCH_EXACT_NUMERIC_READBACK')
        final = self.pending.with_suffix('.parquet')
        os.rename(self.pending, final); sync_dir(self.root)
        if self.commit_ledger:
            self.db.commit(); self.commits += 1
        size = final.stat().st_size
        self.written += size
        self.parts.append(dict(path=final.name, sha256=sha(final), bytes=size,
            rows=self.rows, row_groups=len(self.tables),
            row_group_rows=[table.num_rows for table in self.tables], min_ms=self.first, max_ms=self.last))
        self.tables.clear(); self.retained = self.rows = 0
        self.sink = None; self.first = self.last = None
        self.fault('after_part_before_archive_eof')

    def abandon(self):
        # Keep all files, including the incomplete shard; never emit success.
        try:
            if self.writer is not None:
                self.writer.close()
        finally:
            if self.handle is not None:
                self.handle.close()


def encode_zip(path, item, output, profile, *, start_ms, end_ms, observed_ms, guard,
               output_cap, ledger_cap_bytes, group_rows=4096, shard_rows=65536,
               max_records=10000000, max_expanded=2*1024**3, max_parts=4096,
               fault=lambda point: None, ledger_commit_mode='part'):
    """Versioned PRIVATE V2 candidate; no GET, old-cursor edit or publication."""
    import pyarrow as pa
    profile.validate()
    # Explicit opt-in only. Frozen workers and default callers keep their old
    # behaviour. Intermediate shards are NEVER a resumable file checkpoint:
    # archive mode can roll back the ledger while retaining those private files.
    require(ledger_commit_mode in ('part', ARCHIVE_LEDGER_MODE), 'BATCH_LEDGER_COMMIT_MODE')
    archive_ledger = ledger_commit_mode == ARCHIVE_LEDGER_MODE
    ledger_cache_kib = ARCHIVE_LEDGER_CACHE_KIB if archive_ledger else 32768
    require(item['module'] == profile.module and (item['inst_type'], item['scope']) in SCOPES[profile.module],
        'BATCH_SCOPE')
    require(all(type(n) is int and n > 0 for n in (start_ms, end_ms, observed_ms,
        output_cap, ledger_cap_bytes, group_rows, shard_rows, max_records, max_expanded, max_parts))
        and start_ms < end_ms <= observed_ms and 1 <= group_rows <= min(4096, shard_rows)
        and ledger_cap_bytes % 4096 == 0 and 16384 <= ledger_cap_bytes <= 1024*MIB
        and output_cap <= 4096*MIB and output_cap > 2*ledger_cap_bytes+6*MIB
        and max_records <= 10000000 and max_expanded <= 2*1024**3, 'BATCH_EXPLICIT_CAPS')
    import re
    require(type(item['bucket_ms']) is int and item['bucket_ms'] % 86400000 == 57600000
        and all(isinstance(item[k], str) and re.fullmatch('[a-f0-9]{64}', item[k])
            for k in ('logical_file_key', 'content_sha256')), 'BATCH_FILE_IDENTITY')
    source, target = Path(path), Path(output)
    guard()
    require(source.is_file() and source.resolve() == source.absolute() and source.stat().st_size <= 256*MIB
        and not target.exists() and target.resolve() == target.absolute()
        and not source.is_relative_to(target), 'BATCH_IMMUTABLE_SOURCE_NEW_DESTINATION')
    signature = lambda: tuple(getattr(source.stat(), k) for k in
        ('st_dev','st_ino','st_size','st_mtime_ns','st_ctime_ns'))
    before = signature()
    require(sha(source) == item['content_sha256'], 'BATCH_RAW_HASH')
    target.mkdir(parents=True)
    counts = dict(source_rows=0, selected_rows=0, outside_window_rows=0, expanded_bytes=0,
        peak_decoded_group_bytes=0, peak_group_rows=0)
    group, keys, members = [], [], []
    output_schema = schema(NONBOOK_NUMERIC_PROFILE)
    database = target/'events.sqlite'
    previous_limit = csv.field_size_limit(65536)
    sink = None
    try:
        with closing(sqlite3.connect(database)) as db:
            db.executescript(f'''PRAGMA page_size=4096;
                PRAGMA max_page_count={ledger_cap_bytes//4096}; PRAGMA journal_mode=DELETE;
                PRAGMA synchronous=FULL; PRAGMA cache_size=-{ledger_cache_kib}; PRAGMA temp_store=FILE;''')
            ledger = BatchLedger(db)
            sink = PackedSink(target, db, guard=guard, output_cap=output_cap,
                ledger_cap=ledger_cap_bytes, max_parts=max_parts, shard_rows=shard_rows,
                commit_ledger=not archive_ledger, fault=fault)
            weight = 0
            def flush():
                nonlocal weight
                if not group:
                    return
                table = pa.Table.from_pylist(group, schema=output_schema)
                counts['peak_decoded_group_bytes'] = max(counts['peak_decoded_group_bytes'], table.get_total_buffer_size())
                counts['peak_group_rows'] = max(counts['peak_group_rows'], len(group))
                ledger.append(keys); sink.append(table)
                group.clear(); keys.clear(); weight = 0
            with zipfile.ZipFile(source) as archive:
                infos, names = archive.infolist(), set()
                require(1 <= len(infos) <= 4096 and sum(i.file_size for i in infos) <= max_expanded,
                    'BATCH_DECLARED_EXPANSION_CAP')
                for info in infos:
                    guard(); name = PurePosixPath(info.filename)
                    require(not name.is_absolute() and '..' not in name.parts and '\\' not in info.filename
                        and not info.is_dir() and not info.flag_bits & 1 and str(name) not in names
                        and len(info.filename) <= 256 and name.suffix.lower() == '.csv'
                        and stat.S_IFMT(info.external_attr >> 16) in (0, stat.S_IFREG), 'BATCH_UNSAFE_MEMBER')
                    names.add(str(name))
                    with archive.open(info) as stream:
                        def lines():
                            first = True
                            while True:
                                line = stream.readline(65537)
                                if not line:
                                    return
                                counts['expanded_bytes'] += len(line)
                                require(len(line) <= 65536 and counts['expanded_bytes'] <= max_expanded,
                                    'BATCH_LINE_OR_EXPANSION_CAP')
                                yield line.decode('utf-8-sig' if first else 'utf-8'); first = False
                        reader = csv.reader(lines(), delimiter=profile.delimiter, strict=True)
                        require(tuple(next(reader, ())) == profile.header, 'SOURCE_SCHEMA_CHANGED')
                        member_rows = 0
                        while True:
                            expanded_before=counts['expanded_bytes']
                            values=next(reader,None)
                            if values is None:break
                            require(counts['expanded_bytes']-expanded_before<=65536,
                                'BATCH_MULTILINE_RECORD_CAP')
                            counts['source_rows'] += 1; member_rows += 1
                            require(counts['source_rows'] <= max_records, 'BATCH_SOURCE_ROW_CAP')
                            if counts['source_rows'] % 256 == 0:
                                guard()
                            row = normalize_record(values, profile, item, observed_ms=observed_ms,
                                raw_sha256=item['content_sha256'], member_name=info.filename,
                                member_row_ordinal=member_rows, source_row_ordinal=counts['source_rows'],
                                numeric_profile=NONBOOK_NUMERIC_PROFILE)
                            if not start_ms <= row['event_ts_ms'] < end_ms:
                                counts['outside_window_rows'] += 1; continue
                            row_weight = len(row['raw_json'].encode())+2048
                            require(row_weight <= 4*MIB, 'BATCH_SINGLE_ROW_CAP')
                            if group and weight+row_weight > 4*MIB:
                                flush()
                            group.append(row)
                            weight += row_weight
                            keys.append((bytes.fromhex(row['event_key']), bytes.fromhex(market_digest(row)),
                                counts['source_rows']))
                            counts['selected_rows'] += 1
                            if len(group) == group_rows:
                                flush()
                    members.append(dict(name=info.filename, declared_expanded_bytes=info.file_size, crc_eof_checked=True))
            require(counts['source_rows'] > 0, 'BATCH_EMPTY_SOURCE_NOT_COVERAGE_PROOF')
            flush(); sink.finish()
            require(signature() == before and sha(source) == item['content_sha256'], 'BATCH_SOURCE_CHANGED')
            # One FULL-synchronous ledger commit only after all ZIP members
            # reached CRC/EOF, exact Parquet readback and final raw rehash.
            # No candidate/checkpoint exists before this durable transaction.
            fault('before_archive_ledger_commit')
            db.commit()
            fault('after_eof_before_file_commit'); guard()
            report = dict(status=BATCH_STATUS,
                transport_profile=TRANSPORT, numeric_profile=NONBOOK_NUMERIC_PROFILE,
                source={k:item[k] for k in ('logical_file_key','filename','module','inst_type','scope','bucket_ms','content_sha256')},
                profile=asdict(profile), profile_sha256=profile.sha256, members=members, parts=sink.parts,
                window=dict(start_ms=start_ms, end_ms=end_ms), observed_at_ms=observed_ms,
                raw_sha256=item['content_sha256'], raw_bytes=before[2], **counts,
                same_value_duplicate_rows=ledger.duplicates, conflicting_revision_rows=ledger.conflicts,
                private_ledger_sha256=sha(database), private_ledger_bytes=database.stat().st_size,
                private_ledger_cap_bytes=ledger_cap_bytes, ledger_batches=ledger.batches,
                durable_part_commits=sink.commits, peak_retained_arrow_bytes=sink.peak_retained,
                ledger_commit_mode=ledger_commit_mode, ledger_cache_kib=ledger_cache_kib,
                ledger_eof_commits=int(archive_ledger),
                all_source_rows_validated=True, global_order_qualified=False, source_proof_verified=False,
                historical_contract_factors_known=False, economic_conversion=False,
                coverage_basis='SOURCE_FILE_EOF_NOT_ENTIRE_MARKET_OR_MINUTE_PROOF',
                canonical_reconciliation_required=True, consumer_released=False, raw_deleted=0, network_requests=0)
            require(sum(p.stat().st_size for p in target.iterdir() if p.is_file()) < output_cap-4*MIB,
                'BATCH_ALL_OUTPUT_CAP')
            atomic_json(target/'candidate.json', report)
    except sqlite3.Error as exc:
        raise ValueError('BATCH_LEDGER_FAILURE_RETAIN_PARTIALS') from exc
    except (zipfile.BadZipFile, zlib.error, EOFError, UnicodeError, csv.Error) as exc:
        raise ValueError('BATCH_DECODE_CRC_FAILURE_RETAIN_PARTIALS') from exc
    finally:
        if sink is not None:
            sink.abandon()
        csv.field_size_limit(previous_limit)
    return report
