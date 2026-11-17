"""Private H06/H10 page journal: exact Parquet BEFORE cursor, bounded recovery.

No transport, scheduler, release writer or raw-pruning authority lives here.
The caller supplies an already budgeted public response and a guard. Recovery
replays a durable response, never issues another GET or rewrites a checkpoint.
SQLite keeps dedupe/revision state on disk instead of retaining history in RAM.
"""
from __future__ import annotations

import hashlib
import fcntl
import json
import os
from pathlib import Path
import sqlite3

from .catalog import QualificationError, epoch_ms
from .core_history import HistoryRequest, normalize
from .history_storage import numeric_row, schema
from .numeric_archive import sha, sync_dir

MAX_PAGE_BYTES = 2 * 1024**2
MAX_ROWS = 400
MAX_ARROW_BYTES = 8 * 1024**2
TERMINAL = {"REQUEST_BOUNDARY_REACHED", "SOURCE_EMPTY_UNRESOLVED"}
# Acquisition/provenance changes do not constitute a market-value revision.
PROVENANCE = {"observed_at_ms", "source_sha256", "raw_json"}


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def fingerprint(row):
    return hashlib.sha256(encoded({k: v for k, v in row.items() if k not in PROVENANCE})).hexdigest()


def exclusive_file(path, raw):
    """Crash recovery may adopt exact bytes, never silently replace an orphan."""
    if path.exists():
        if path.is_symlink() or path.stat().st_size != len(raw) or path.read_bytes() != raw:
            raise QualificationError("IMMUTABLE_PAGE_CONFLICT")
        return
    with path.open("xb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
    sync_dir(path.parent)


class HistoryJournal:
    """One externally locked private writer. Windows and budgets are separate.

    A window is an exact request binding, not a maximum timestamp watermark.
    SOURCE_EMPTY_UNRESOLVED never means complete, nor does a page cap. An
    overlap records unchanged rows and conflicting revisions independently.
    Publication must select a fixed watermark; these private tables are NOT
    a consumer endpoint or permission to mutate an accepted snapshot.
    """

    def __init__(self, root, *, guard, fault=lambda point: None, strict_trade_boundary=False):
        if type(strict_trade_boundary) is not bool:
            raise QualificationError('EXACT_NATIVE_TRADE_BOUNDARY_POLICY')
        self.strict_trade_boundary = strict_trade_boundary
        self.root = Path(root)
        guard()
        if self.root.is_symlink():
            raise QualificationError("journal root cannot be a symlink")
        self.root.mkdir(parents=True, exist_ok=True)
        self.guard, self.fault = guard, fault
        self.lock = os.fdopen(os.open(self.root / "writer.lock",
            os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o640), "r+")
        try:
            fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException:
            self.lock.close()
            raise
        database = self.root / "journal.sqlite"
        if database.is_symlink():
            raise QualificationError("journal database cannot be a symlink")
        try:
            policy=self.root/'native-trade-boundary.json'
            if strict_trade_boundary and not policy.exists() and not policy.is_symlink():
                if database.exists():
                    raise QualificationError('NATIVE_TRADE_BOUNDARY_NO_LEGACY_JOURNAL_MIGRATION')
                exclusive_file(policy,encoded(dict(policy='STRICT_OLDER_NATIVE_TRADE_TIMESTAMP_V1')))
            HistoryJournal._boundary_policy(self)
        except BaseException:
            self.lock.close()
            raise
        self.db = sqlite3.connect(database, timeout=0)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA cache_size=-4096")
        self.db.execute("PRAGMA temp_store=FILE")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS windows (
                binding TEXT PRIMARY KEY, request TEXT NOT NULL,
                series TEXT NOT NULL, cursor TEXT, pages INTEGER NOT NULL,
                status TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS pages (
                binding TEXT NOT NULL, ordinal INTEGER NOT NULL,
                raw_path TEXT NOT NULL, raw_sha TEXT NOT NULL,
                part_path TEXT, part_sha TEXT, selected INTEGER NOT NULL,
                written INTEGER NOT NULL, unchanged INTEGER NOT NULL,
                revisions INTEGER NOT NULL, min_ms INTEGER, max_ms INTEGER,
                PRIMARY KEY (binding, ordinal));
            CREATE TABLE IF NOT EXISTS current_events (
                series TEXT NOT NULL, event_key TEXT NOT NULL, digest TEXT NOT NULL,
                binding TEXT NOT NULL, page INTEGER NOT NULL, row_no INTEGER NOT NULL,
                PRIMARY KEY (series, event_key));
            CREATE TABLE IF NOT EXISTS revisions (
                series TEXT NOT NULL, event_key TEXT NOT NULL,
                old_digest TEXT NOT NULL, new_digest TEXT NOT NULL,
                old_binding TEXT NOT NULL, old_page INTEGER NOT NULL,
                new_binding TEXT NOT NULL, new_page INTEGER NOT NULL,
                PRIMARY KEY (new_binding, new_page, event_key));
            CREATE TABLE IF NOT EXISTS pending (
                binding TEXT PRIMARY KEY, ordinal INTEGER NOT NULL,
                raw_sha TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS capture_scopes (
                binding TEXT PRIMARY KEY, capture_id TEXT, request_sha TEXT NOT NULL);
        """)
        self.db.commit()

    def _boundary_policy(self):
        """Immutable opt-in on a NEW journal; never retrofit a legacy capture."""
        path=self.root/'native-trade-boundary.json'
        if self.strict_trade_boundary:
            expected=encoded(dict(policy='STRICT_OLDER_NATIVE_TRADE_TIMESTAMP_V1'))
            if (path.is_symlink() or not path.is_file() or path.stat().st_size!=len(expected)
                    or path.read_bytes()!=expected):
                raise QualificationError('IMMUTABLE_NATIVE_TRADE_BOUNDARY_POLICY')
        elif path.exists() or path.is_symlink():
            raise QualificationError('NATIVE_TRADE_BOUNDARY_POLICY_REOPEN_MISMATCH')

    def close(self):
        self.db.close()
        self.lock.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def window(self, request, *, capture_id=None):
        """Stable capture ID resumes; a NEW approved ID may reconcile old dates.

        This is not a budget reset or request authority. Callers bind the ID to
        their separately approved cycle/accounting; legacy callers keep their
        original deterministic binding and terminal checkpoints unchanged.
        """
        request.params()  # Existing allowlist and schema, before any writes.
        HistoryJournal._boundary_policy(self)
        if self.strict_trade_boundary and request.kind!='trades':
            raise QualificationError('STRICT_NATIVE_BOUNDARY_ONLY_TRADES')
        if capture_id is not None and (not isinstance(capture_id, str) or not 1 <= len(capture_id) <= 80
                or any(c not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_" for c in capture_id)):
            raise QualificationError("INVALID_CAPTURE_SCOPE")
        raw = encoded(request.__dict__).decode()
        request_sha = hashlib.sha256(raw.encode()).hexdigest()
        binding = request_sha if capture_id is None else hashlib.sha256(encoded([request_sha, capture_id])).hexdigest()
        series = encoded([request.kind, request.identity,
                          request.bar if request.kind in {"bars", "index", "mark"} else None]).decode()
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO windows VALUES (?, ?, ?, NULL, 0, 'IN_PROGRESS')",
                            (binding, raw, series))
            self.db.execute("INSERT OR IGNORE INTO capture_scopes VALUES (?, ?, ?)",
                            (binding, capture_id, request_sha))
        current = self.state(binding)
        scope = self.db.execute("SELECT capture_id,request_sha FROM capture_scopes WHERE binding=?", (binding,)).fetchone()
        if current["request"] != raw or current["series"] != series or tuple(scope) != (capture_id, request_sha):
            raise QualificationError("WINDOW_BINDING_CONFLICT")
        folder = self.root / binding
        if folder.is_symlink():
            raise QualificationError("window path cannot be a symlink")
        folder.mkdir(exist_ok=True)
        return binding

    def state(self, binding):
        row = self.db.execute("SELECT * FROM windows WHERE binding=?", (binding,)).fetchone()
        if row is None:
            raise QualificationError("UNKNOWN_WINDOW")
        return dict(row)

    def pending_path(self, binding):
        return self.root / binding / f'page-{self.state(binding)["pages"]:06d}.json'

    def next_params(self, binding):
        state = self.state(binding)
        if self.pending_path(binding).exists():
            raise QualificationError("DURABLE_RESPONSE_PENDING_RECOVERY_NO_NEW_GET")
        if state["status"] in TERMINAL:
            return None
        request = HistoryRequest(**json.loads(state["request"]))
        cursor = int(state["cursor"]) if state["cursor"] is not None else None
        return request.params(cursor)

    def ingest(self, binding, data, *, observed_ms):
        self.guard()
        HistoryJournal._boundary_policy(self)
        state = self.state(binding)
        if state["status"] in TERMINAL:
            raise QualificationError("WINDOW_TERMINAL")
        if not isinstance(data, list) or len(data) > MAX_ROWS:
            raise QualificationError("PAGE_ROW_CAP_OR_SHAPE")
        raw = encoded(dict(binding=binding, cursor=state["cursor"],
                           observed_at_ms=epoch_ms(observed_ms), data=data))
        if len(raw) > MAX_PAGE_BYTES:
            raise QualificationError("PAGE_BYTE_CAP")
        exclusive_file(self.pending_path(binding), raw)
        with self.db:
            old = self.db.execute("SELECT * FROM pending WHERE binding=?", (binding,)).fetchone()
            expected = (binding, state["pages"], hashlib.sha256(raw).hexdigest())
            if old is not None and tuple(old) != expected:
                raise QualificationError("PENDING_RESPONSE_AUTHORITY_CONFLICT")
            self.db.execute("INSERT OR IGNORE INTO pending VALUES (?, ?, ?)", expected)
        self.fault("after_raw_fsync")
        return self.recover(binding)

    def recover(self, binding):
        """Reconcile ONE uncommitted response/Parquet; no HTTP or quota reset."""
        self.guard()
        HistoryJournal._boundary_policy(self)
        state = self.state(binding)
        request = HistoryRequest(**json.loads(state["request"]))
        raw_path = self.pending_path(binding)
        if raw_path.is_symlink() or raw_path.stat().st_size > MAX_PAGE_BYTES:
            raise QualificationError("UNSAFE_PENDING_PAGE")
        raw = raw_path.read_bytes()
        pending = self.db.execute("SELECT * FROM pending WHERE binding=?", (binding,)).fetchone()
        if (pending is None or pending["ordinal"] != state["pages"]
                or pending["raw_sha"] != hashlib.sha256(raw).hexdigest()):
            raise QualificationError("PENDING_RAW_HASH_AUTHORITY_MISSING_OR_CHANGED")
        doc = json.loads(raw)
        if (doc["binding"] != binding or doc["cursor"] != state["cursor"]
                or not isinstance(doc["data"], list) or len(doc["data"]) > MAX_ROWS):
            raise QualificationError("PENDING_PAGE_BINDING_OR_SHAPE")
        data = doc["data"]
        raw_sha = hashlib.sha256(encoded(data)).hexdigest()
        rows, stamps, cursor = [], [], state["cursor"]
        status = "SOURCE_EMPTY_UNRESOLVED"
        if data:
            for original in data:
                row = normalize(original, request, observed_ms=doc["observed_at_ms"], source_sha256=raw_sha)
                stamps.append(epoch_ms(original[0] if isinstance(original, list) else
                                       original["fundingTime" if request.kind == "funding" else "ts"]))
                if row is not None and request.start_ms <= row["event_ts_ms"] < request.end_ms:
                    rows.append(row)
            cursor = min(int(r["tradeId"]) for r in data) if request.kind == "trades" else min(stamps)
            if state["cursor"] is not None and cursor >= int(state["cursor"]):
                raise QualificationError("PAGINATION_NO_PROGRESS")
            if request.kind != "trades" and max(stamps) >= int(state["cursor"] or request.end_ms):
                raise QualificationError("NON_EXCLUSIVE_PAGE_BOUNDARY")
            if request.kind == "trades":
                if state["cursor"] is not None and max(int(r["tradeId"]) for r in data) >= int(state["cursor"]):
                    raise QualificationError("NON_EXCLUSIVE_TRADE_ID_BOUNDARY")
                if max(stamps) >= request.end_ms:
                    raise QualificationError("TRADE_TIMESTAMP_SEED_OUTSIDE_WINDOW")
            boundary=(min(stamps)<request.start_ms if self.strict_trade_boundary and request.kind=='trades'
                      else min(stamps)<=request.start_ms)
            status = "REQUEST_BOUNDARY_REACHED" if boundary else "PAGE_COMMITTED_NOT_COMPLETE"
        if len({r["event_key"] for r in rows}) != len(rows):
            raise QualificationError("DUPLICATE_OR_CONFLICTING_KEYS_WITHIN_PAGE")
        rows.sort(key=lambda r: (r["event_ts_ms"], int(r.get("trade_id", 0))))
        selected, unchanged, changed = [], 0, []
        for row in rows:
            digest = fingerprint(row)
            previous = self.db.execute("SELECT * FROM current_events WHERE series=? AND event_key=?",
                                       (state["series"], row["event_key"])).fetchone()
            if previous is not None and previous["digest"] == digest:
                unchanged += 1
                continue
            if previous is not None:
                changed.append((row["event_key"], dict(previous), digest))
            selected.append(row)
        part = self._part(raw_path, selected) if selected else None
        self.fault("after_part_fsync")
        self.guard()
        with self.db:
            # Detect misuse by concurrent writers rather than lose a cursor.
            current = self.state(binding)
            if current != state:
                raise QualificationError("CONCURRENT_WINDOW_CHANGE")
            self.db.execute("INSERT INTO pages VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (binding, state["pages"], str(raw_path.relative_to(self.root)), sha(raw_path),
                 str(part.relative_to(self.root)) if part else None, sha(part) if part else None,
                 len(rows), len(selected), unchanged, len(changed), min(stamps) if stamps else None,
                 max(stamps) if stamps else None))
            for key, old, digest in changed:
                self.db.execute("INSERT INTO revisions VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (state["series"], key, old["digest"], digest, old["binding"], old["page"], binding, state["pages"]))
            for ordinal, row in enumerate(selected):
                self.db.execute("INSERT OR REPLACE INTO current_events VALUES (?, ?, ?, ?, ?, ?)",
                    (state["series"], row["event_key"], fingerprint(row), binding, state["pages"], ordinal))
            self.db.execute("UPDATE windows SET cursor=?, pages=pages+1, status=? WHERE binding=?",
                            (str(cursor) if cursor is not None else None, status, binding))
            self.db.execute("DELETE FROM pending WHERE binding=?", (binding,))
            self.fault("before_cursor_commit")
        self.fault("after_cursor_commit")
        return dict(self.state(binding), written=len(selected), unchanged=unchanged, revisions=len(changed))

    def _part(self, raw_path, rows):
        import pyarrow as pa
        import pyarrow.parquet as pq
        table = pa.Table.from_pylist([numeric_row(r) for r in rows], schema=schema())
        if table.get_total_buffer_size() > MAX_ARROW_BYTES:
            raise QualificationError("ARROW_PAGE_BYTE_CAP")
        part = raw_path.with_suffix(".parquet")
        if part.is_symlink():
            raise QualificationError("UNSAFE_PART")
        if part.exists():
            with pq.ParquetFile(part) as reader:
                if not reader.read(use_threads=False).equals(table, check_metadata=True):
                    raise QualificationError("ORPHAN_PARQUET_CONFLICT")
            return part
        temp = part.with_suffix(".parquet.partial")
        # Do not overwrite a failed partial: keep it and stop for diagnosis.
        with temp.open("xb") as handle:
            pq.write_table(table, handle, compression="zstd", compression_level=6,
                           row_group_size=4096, write_statistics=True)
            handle.flush()
            os.fsync(handle.fileno())
        with pq.ParquetFile(temp) as reader:
            if not reader.read(use_threads=False).equals(table, check_metadata=True):
                raise QualificationError("EXACT_PARQUET_READBACK_FAILED")
        os.rename(temp, part)
        sync_dir(part.parent)
        return part

    def audit(self, binding):
        """Streaming full-page hash/readback; no history-sized Python key set."""
        import pyarrow.parquet as pq
        state = self.state(binding)
        totals = dict(pages=0, written=0, unchanged=0, revisions=0)
        for page in self.db.execute("SELECT * FROM pages WHERE binding=? ORDER BY ordinal", (binding,)):
            self.guard()
            raw = self.root / page["raw_path"]
            if raw.is_symlink() or sha(raw) != page["raw_sha"]:
                raise QualificationError("COMMITTED_RAW_MUTATION")
            document = json.loads(raw.read_bytes())
            response_sha = hashlib.sha256(encoded(document["data"])).hexdigest()
            source_rows = {normalize_key(r): r for r in document["data"]}
            if page["part_path"] is not None:
                part = self.root / page["part_path"]
                if part.is_symlink() or sha(part) != page["part_sha"]:
                    raise QualificationError("COMMITTED_PARQUET_MUTATION")
                with pq.ParquetFile(part) as reader:
                    if (reader.schema_arrow != schema() or reader.metadata.num_rows != page["written"]
                            or reader.num_row_groups != 1
                            or reader.metadata.row_group(0).total_byte_size > MAX_ARROW_BYTES):
                        raise QualificationError("COMMITTED_PARQUET_SCHEMA_OR_ROWS")
                    for row in reader.read(use_threads=False).to_pylist():
                        source = json.loads(row["raw_json"])
                        if (row["source_sha256"] != response_sha
                                or source_rows.get(normalize_key(source)) != source):
                            raise QualificationError("COMMITTED_ROW_SOURCE_BINDING_MISMATCH")
                        expected = normalize(source, HistoryRequest(**json.loads(state["request"])),
                            observed_ms=row["observed_at_ms"], source_sha256=row["source_sha256"])
                        if numeric_row(expected) != row:
                            raise QualificationError("COMMITTED_PARQUET_VALUE_MISMATCH")
            totals["pages"] += 1
            for key in ("written", "unchanged", "revisions"):
                totals[key] += page[key]
        if totals["pages"] != state["pages"]:
            raise QualificationError("CHECKPOINT_PAGE_COUNT_MISMATCH")
        return dict(totals, acquisition_status=state["status"], consumer_released=False,
                    raw_deleted=0, history_complete=False)


def normalize_key(row):
    return (row[0] if isinstance(row, list) else row.get("tradeId", row.get("fundingTime", row.get("ts"))))
