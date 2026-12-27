"""Offline, fixed-revision journal projection. No GET, release, ACL or pruning.

A read transaction fixes the latest event locators. A disk-backed candidate
index sorts them globally, including revisions interleaved with older pages.
Only bounded source pages and one output group are held in memory. The source
transaction ends before projection so a collector can continue appending.
"""
from collections import OrderedDict
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3

from .catalog import QualificationError
from .core_history import HistoryRequest, normalize
from .history_ingest import MAX_ARROW_BYTES, MAX_PAGE_BYTES, MAX_ROWS, encoded, fingerprint
from .history_storage import numeric_row, schema
from .numeric_archive import atomic_json, sha, sync_dir


def require(value, reason):
    if not value:
        raise QualificationError(reason)


def safe(root, relative):
    relative = Path(relative)
    require(not relative.is_absolute() and ".." not in relative.parts, "SNAPSHOT_PATH_ESCAPE")
    result = root / relative
    require(result.resolve().is_relative_to(root), "SNAPSHOT_PATH_ESCAPE")
    for parent in (result, *result.parents):
        if parent == root:
            break
        require(not parent.is_symlink(), "SNAPSHOT_SYMLINK")
    return result


def project_snapshot(source, destination, request: HistoryRequest, *, guard,
                     max_parts=8192, max_rows=5000000, read_cap=1024**3,
                     output_cap=512*1024**2, group_rows=4096,
                     fault=lambda point: None):
    """New PRIVATE candidate only; each existing source revision stays intact.

    This is not a public bundle or permission to mutate a manifest. The caller
    owns authority, locks, CPU/wall/volume guards and later release acceptance.
    Rate schedules are deliberately NOT inferred from a fixed daily count.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    request.params()
    require(all(type(n) is int and n > 0 for n in (max_parts, max_rows, read_cap, output_cap, group_rows))
            and group_rows <= 4096 and max_parts <= 8192, "SNAPSHOT_LIMITS")
    guard()
    source = Path(source).resolve(strict=True)
    target = Path(destination)
    require(not target.exists() and not target.is_symlink(), "NEW_SNAPSHOT_REQUIRED")
    require(not target.resolve().is_relative_to(source), "SNAPSHOT_CANNOT_BE_INSIDE_SOURCE")
    target.mkdir(parents=True)
    target = target.resolve(strict=True)
    series = encoded([request.kind, request.identity,
        request.bar if request.kind in {"bars", "index", "mark"} else None]).decode()
    input_bytes = 0
    source_parts = 0
    selected_count = 0
    audited_locators = 0

    def budget():
        guard()
        require(sum(p.stat().st_size for p in target.rglob("*") if p.is_file()) + 32*1024**2 < output_cap,
                "SNAPSHOT_ALL_OUTPUT_CAP")

    def charge(length):
        nonlocal input_bytes
        input_bytes += length
        require(input_bytes <= read_cap, "SNAPSHOT_READ_CAP")

    with closing(sqlite3.connect(safe(source, "journal.sqlite").as_uri()+"?mode=ro", uri=True, timeout=1)) as src, \
            closing(sqlite3.connect(target / "candidate.sqlite")) as out:
        src.row_factory = sqlite3.Row
        src.execute("PRAGMA query_only=ON")
        src.execute("PRAGMA cache_size=-4096")
        out.executescript("""
            PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
            PRAGMA cache_size=-4096; PRAGMA temp_store=FILE;
            CREATE TABLE parts(id INTEGER PRIMARY KEY,path TEXT NOT NULL,sha TEXT NOT NULL,bytes INTEGER);
            CREATE TABLE selected(event_key TEXT PRIMARY KEY,event_ms INTEGER,trade_len INTEGER,
                trade_id TEXT,part_id INTEGER,row_no INTEGER,digest TEXT,
                UNIQUE(event_ms,trade_len,trade_id));
            CREATE INDEX event_order ON selected(event_ms,trade_len,trade_id);
        """)
        src.execute("BEGIN")
        watermark = dict(source_pages=src.execute("SELECT coalesce(max(rowid),0) FROM pages").fetchone()[0],
            source_revisions=src.execute("SELECT count(*) FROM revisions").fetchone()[0])
        require(src.execute("SELECT count(*) FROM current_events e LEFT JOIN pages p ON "
            "p.binding=e.binding AND p.ordinal=e.page WHERE e.series=? AND "
            "(p.binding IS NULL OR p.part_path IS NULL)", (series,)).fetchone()[0] == 0,
            "SNAPSHOT_DANGLING_CURRENT_LOCATOR")
        require(src.execute("SELECT count(*) FROM pending p JOIN windows w ON p.binding=w.binding "
            "WHERE w.series=?", (series,)).fetchone()[0] == 0, "SNAPSHOT_DURABLE_PENDING_RECOVERY_REQUIRED")
        locator_count = src.execute("SELECT count(*) FROM current_events e JOIN pages p ON "
            "p.binding=e.binding AND p.ordinal=e.page WHERE e.series=? AND p.max_ms>=? AND p.min_ms<?",
            (series, request.start_ms, request.end_ms)).fetchone()[0]
        sources = src.execute("SELECT DISTINCT p.*,w.request FROM pages p JOIN windows w ON w.binding=p.binding "
            "JOIN current_events e ON e.binding=p.binding AND e.page=p.ordinal "
            "WHERE w.series=? AND p.part_path IS NOT NULL AND p.max_ms>=? AND p.min_ms<? ORDER BY p.rowid",
            (series, request.start_ms, request.end_ms))
        for page in sources:
            budget()
            require(source_parts < max_parts, "SNAPSHOT_SOURCE_PART_CAP")
            raw_path, part_path = safe(source, page["raw_path"]), safe(source, page["part_path"])
            raw_size, part_size = raw_path.stat().st_size, part_path.stat().st_size
            require(raw_size <= MAX_PAGE_BYTES and part_size <= 16*1024**2, "SNAPSHOT_SOURCE_PAGE_CAP")
            charge(2*raw_size + 2*part_size)  # SHA + raw/Parquet read, conservative bound.
            require(sha(raw_path) == page["raw_sha"] and sha(part_path) == page["part_sha"], "SNAPSHOT_SOURCE_HASH")
            doc = json.loads(raw_path.read_bytes())
            require(doc["binding"] == page["binding"] and isinstance(doc["data"], list)
                and len(doc["data"]) <= MAX_ROWS, "SNAPSHOT_SOURCE_BINDING")
            response_sha = hashlib.sha256(encoded(doc["data"])).hexdigest()
            source_request = HistoryRequest(**json.loads(page["request"]))
            expected_by_key = {}
            for original in doc["data"]:
                expected = normalize(original, source_request, observed_ms=doc["observed_at_ms"], source_sha256=response_sha)
                if expected is not None:
                    expected_by_key[expected["event_key"]] = expected
            with pq.ParquetFile(part_path) as reader:
                require(reader.schema_arrow.equals(schema(), check_metadata=True) and reader.num_row_groups == 1
                    and reader.metadata.num_rows == page["written"] <= MAX_ROWS
                    and reader.metadata.row_group(0).total_byte_size <= MAX_ARROW_BYTES, "SNAPSHOT_SOURCE_SCHEMA")
                table = reader.read(use_threads=False)
            require(table.get_total_buffer_size() <= MAX_ARROW_BYTES, "SNAPSHOT_SOURCE_ARROW_CAP")
            values = table.to_pylist()
            latest = {r["row_no"]: r for r in src.execute("SELECT * FROM current_events "
                "WHERE series=? AND binding=? AND page=?", (series, page["binding"], page["ordinal"]))}
            require(len(latest) <= len(values) and all(0 <= n < len(values) for n in latest), "SNAPSHOT_LOCATOR_RANGE")
            audited_locators += len(latest)
            source_parts += 1
            out.execute("INSERT INTO parts VALUES (?,?,?,?)", (source_parts, str(part_path.relative_to(source)), page["part_sha"], part_size))
            for ordinal, row in enumerate(values):
                expected = expected_by_key.get(row["event_key"])
                require(expected is not None and numeric_row(expected) == row, "SNAPSHOT_EXACT_SOURCE_ROW")
                if ordinal not in latest:
                    continue
                selected = latest[ordinal]
                require(selected["event_key"] == row["event_key"] and selected["digest"] == fingerprint(expected),
                    "SNAPSHOT_REVISION_LOCATOR")
                event = row["event_ts_ms"]
                if not request.start_ms <= event < request.end_ms:
                    continue
                trade = str(int(row["trade_id"] or "0"))
                require(len(trade) <= 128, "SNAPSHOT_TRADE_KEY_CAP")
                selected_count += 1
                require(selected_count <= max_rows, "SNAPSHOT_ROW_CAP")
                out.execute("INSERT INTO selected VALUES (?,?,?,?,?,?,?)", (row["event_key"], event, len(trade),
                    trade, source_parts, ordinal, selected["digest"]))
            out.commit()
        require(audited_locators == locator_count, "SNAPSHOT_CURRENT_LOCATOR_COUNT")
        require(selected_count == out.execute("SELECT count(*) FROM selected").fetchone()[0] and selected_count > 0,
                "SNAPSHOT_NO_SELECTED_ROWS_OR_LOCATOR_COUNT")
        src.rollback()  # WAL pin ends; frozen locators no longer follow the writer.
        fault("after_snapshot_transaction")
        cache, group, refs = OrderedDict(), [], []
        digest = hashlib.sha256()
        previous, first, last, max_gap, invalid_clock = None, None, None, 0, 0
        rows = 0

        def flush():
            if not group:
                return
            budget()
            require(len(refs) < max_parts, "SNAPSHOT_OUTPUT_PART_CAP")
            table = pa.Table.from_pylist(group, schema=schema())
            require(table.get_total_buffer_size() <= MAX_ARROW_BYTES, "SNAPSHOT_OUTPUT_GROUP_CAP")
            part = target / f"part-{len(refs):06d}.parquet"
            with part.open("xb") as handle:
                pq.write_table(table, handle, compression="zstd", compression_level=6,
                    row_group_size=group_rows, write_statistics=True)
                handle.flush(); os.fsync(handle.fileno())
            with pq.ParquetFile(part) as reader:
                require(reader.read(use_threads=False).equals(table, check_metadata=True), "SNAPSHOT_EXACT_READBACK")
            refs.append(dict(path=part.name, sha256=sha(part), bytes=part.stat().st_size, rows=len(group),
                min_ms=group[0]["event_ts_ms"], max_ms=group[-1]["event_ts_ms"],
                min_trade_id=min(int(r["trade_id"] or 0) for r in group),
                max_trade_id=max(int(r["trade_id"] or 0) for r in group)))
            group.clear()
            sync_dir(target)
            budget()

        for event_key, event, length, trade, part_id, row_no, revision in out.execute(
                "SELECT * FROM selected ORDER BY event_ms,trade_len,trade_id"):
            if part_id not in cache:
                budget()
                relative, expected_sha, size = out.execute("SELECT path,sha,bytes FROM parts WHERE id=?", (part_id,)).fetchone()
                path = safe(source, relative)
                charge(2*size)
                require(path.stat().st_size == size and sha(path) == expected_sha, "SNAPSHOT_PART_CHANGED_AFTER_FREEZE")
                with pq.ParquetFile(path) as reader:
                    cache[part_id] = reader.read(use_threads=False).to_pylist()
                if len(cache) > 2:
                    cache.popitem(last=False)
            else:
                cache.move_to_end(part_id)
            row = cache[part_id][row_no]
            require(row["event_key"] == event_key and row["event_ts_ms"] == event, "SNAPSHOT_FROZEN_ROW_DRIFT")
            key = (event, int(trade))
            require(previous is None or key > previous, "SNAPSHOT_GLOBAL_ORDER")
            if previous is not None:
                max_gap = max(max_gap, event-previous[0])
            if first is None:
                first = event
            previous, last = key, event
            invalid_clock += int(row["known_from_ms"] < event or row["capacity_observed"] is not False)
            digest.update(encoded([event_key, revision, part_id, row_no])+b"\n")
            group.append(row); rows += 1
            if len(group) == group_rows:
                flush()
        flush()
        require(rows == selected_count and invalid_clock == 0, "SNAPSHOT_ROWS_OR_CAUSAL_CLOCK")
        step = (60000 if request.bar == "1m" else 86400000) if request.kind in {"bars", "index", "mark"} else None
        complete = step is not None and request.start_ms % step == request.end_ms % step == 0 and (
            rows == (request.end_ms-request.start_ms)//step and first == request.start_ms
            and last == request.end_ms-step and (rows == 1 or max_gap == step))
        report = dict(status="PRIVATE_FIXED_REVISION_SNAPSHOT_NOT_RELEASED", request=request.__dict__,
            watermark=watermark, selected_revision_watermark_sha256=digest.hexdigest(), parts=refs,
            rows=rows, first_ms=first, last_ms=last, max_observed_gap_ms=max_gap, source_parts_audited=source_parts,
            coverage_status="REQUESTED_MINUTES_COMPLETE" if complete else
                "EXPLICIT_SOURCE_GAPS" if step is not None else "OBSERVED_EVENTS_ONLY_NO_SCHEDULE_PROOF",
            source_history_complete=False, consumer_released=False, permanent_updater=False,
            known_time_basis="MODELED_HISTORICAL_TIME_NOT_OBSERVED_PUBLICATION",
            rate_schedule_inferred=False, raw_deleted=0, read_charged_bytes=input_bytes)
        atomic_json(target / "candidate.json", report)
        budget()
    return report
