"""Owner-approved finite S1 capture. No publication, archive GET or updater.

Transport reservations are durable before IO, including unsuccessful attempts.
All raw envelopes and source pages remain private. Numeric history pages are
committed before their cursor by HistoryJournal; no previous packet is reused.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time

from .catalog import QualificationError, decode_catalog
from .client import BudgetExceeded, PublicMetadataClient, RequestBudget, public_get
from .core_history import HistoryRequest, PATHS
from .history_ingest import HistoryJournal, encoded, exclusive_file
from .lifecycle import normalize_expiries
from .numeric_archive import atomic_json, sha, sync_dir
from .supplement_plan import START, END, supplement_plan, validate_supplement_request


class S1Wire:
    """A one-use transport ledger, not an automatic resume API."""
    def __init__(self, root, *, guard, transport=public_get, clock=time.monotonic, sleep=time.sleep):
        self.root, self.guard, self.transport = Path(root), guard, transport
        self.clock, self.sleep, self.last = clock, sleep, None
        self.limits = supplement_plan()["proposed_limits"]
        self.db = sqlite3.connect(self.root / "network.sqlite", timeout=0)
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("CREATE TABLE attempts (id INTEGER PRIMARY KEY, reserved INTEGER NOT NULL, actual INTEGER, status TEXT NOT NULL)")
        self.db.commit()
        (self.root / "responses").mkdir()

    def summary(self):
        attempts, charged, actual = self.db.execute("SELECT count(*), coalesce(sum(reserved),0), coalesce(sum(actual),0) FROM attempts").fetchone()
        return dict(attempts=attempts, response_charged_bytes=charged, response_actual_bytes=actual)

    def get(self, url, timeout, max_bytes):
        self.guard()
        used = self.summary()
        reserve = min(max_bytes + 1, 2 * 1024**2, self.limits["response_bytes"] - used["response_charged_bytes"])
        if used["attempts"] >= self.limits["attempts"] or reserve < 2:
            raise BudgetExceeded("S1 cumulative HTTP/response cap")
        ident = used["attempts"] + 1
        with self.db:
            self.db.execute("INSERT INTO attempts VALUES (?, ?, NULL, 'RESERVED')", (ident, reserve))
        try:
            if self.last is not None:
                self.sleep(max(0, self.last + 1.01 - self.clock()))
            self.guard()
            self.last = self.clock()
            raw, headers = self.transport(url, min(timeout, 10), reserve - 1)
            if len(raw) >= reserve:
                raise BudgetExceeded("S1 response overflow")
            exclusive_file(self.root / "responses" / f"{ident:04d}.json", raw)
            exclusive_file(self.root / "responses" / f"{ident:04d}.headers.json", encoded(headers))
            with self.db:
                self.db.execute("UPDATE attempts SET reserved=?, actual=?, status='RECEIVED' WHERE id=?", (len(raw), len(raw), ident))
        except BaseException:
            with self.db:
                self.db.execute("UPDATE attempts SET status='FAILED_RESERVATION_RETAINED' WHERE id=?", (ident,))
            raise
        return raw, headers


def numeric_audit(journal, binding, request):
    """Full exact journal audit plus bounded independent DuckDB scalar checks."""
    import duckdb
    exact = journal.audit(binding)
    parts = [str(journal.root / r[0]) for r in journal.db.execute(
        "SELECT part_path FROM pages WHERE binding=? AND part_path IS NOT NULL ORDER BY ordinal", (binding,))]
    if not parts:
        return dict(exact, coverage_status="SOURCE_EMPTY_UNRESOLVED", rows=0)
    with duckdb.connect() as connection:
        connection.execute("SET threads=1")
        connection.execute("SET memory_limit='128MB'")
        count, unique, first, last, bad_clock = connection.execute(
            "SELECT count(*), count(DISTINCT event_ts_ms), min(event_ts_ms), max(event_ts_ms), "
            "count(*) FILTER (WHERE known_from_ms != event_ts_ms+60000) FROM read_parquet(?)", [parts]).fetchone()
        gap = connection.execute("SELECT max(delta) FROM (SELECT event_ts_ms-lag(event_ts_ms) OVER "
            "(ORDER BY event_ts_ms) delta FROM read_parquet(?))", [parts]).fetchone()[0]
    expected = (request.end_ms - request.start_ms) // 60000
    complete = (count == unique == expected and first == request.start_ms and last == request.end_ms - 60000
                and bad_clock == 0 and (count < 2 or gap == 60000)
                and exact["acquisition_status"] == "REQUEST_BOUNDARY_REACHED")
    return dict(exact, rows=count, unique_minutes=unique, expected_minutes=expected,
                missing_minutes=expected - unique, first_ms=first, last_ms=last,
                max_observed_gap_ms=gap, invalid_known_time_rows=bad_clock,
                coverage_status="REQUESTED_MINUTES_COMPLETE" if complete else "EXPLICIT_SOURCE_GAPS_OR_ACQUISITION_CAP",
                source_history_complete=False)


def lifecycle_capture(client, item, root, *, guard):
    """Bounded ten-expiry-group pages; no implicit historical factor defaults."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    from decimal import Decimal
    root.mkdir()
    after = END
    seen = set()
    counts, status, rows = [], "PAGE_BUDGET_REACHED", 0
    for ordinal in range(item["max_pages"]):
        guard()
        params = dict(item["params"], after=str(after))
        data = client.get(item["path"], params)
        doc = dict(path=item["path"], params=params, rows=data, observed_at_ms=int(time.time() * 1000))
        raw = root / f"page-{ordinal:02d}.json"
        exclusive_file(raw, encoded(doc))
        if not data:
            status = "SOURCE_EMPTY_UNRESOLVED"
            break
        stamps = [int(group["ts"]) for group in data]
        if max(stamps) >= after or min(stamps) >= after:
            raise QualificationError("LIFECYCLE_NON_EXCLUSIVE_OR_NO_PROGRESS")
        selected = []
        for row in normalize_expiries(doc, source_sha256=sha(raw)):
            if not START <= row["event_ts_ms"] < END:
                continue
            key = (row["instrument"], row["event_ts_ms"])
            if key in seen:
                raise QualificationError("LIFECYCLE_DUPLICATE_OR_REVISION_NEEDS_RECONCILIATION")
            seen.add(key)
            row["fixing_index_price"] = Decimal(row["fixing_index_price"])
            selected.append(row)
        if selected:
            fields = pa.schema([(name, pa.decimal128(38, 18) if name == "fixing_index_price"
                else pa.int64() if name.endswith("_ms") else pa.bool_() if name in {"economic_conversion", "contract_factors_known"}
                else pa.string()) for name in selected[0]])
            table = pa.Table.from_pylist(selected, schema=fields)
            if table.get_total_buffer_size() > 32 * 1024**2:
                raise QualificationError("LIFECYCLE_PAGE_ARROW_CAP")
            part = raw.with_suffix(".parquet")
            with part.open("xb") as handle:
                pq.write_table(table, handle, compression="zstd", compression_level=6,
                               row_group_size=4096, write_statistics=True)
                handle.flush(); os.fsync(handle.fileno())
            with pq.ParquetFile(part) as reader:
                if not reader.read(use_threads=False).equals(table, check_metadata=True):
                    raise QualificationError("LIFECYCLE_EXACT_READBACK")
            sync_dir(root)
            counts.append(dict(path=part.name, sha256=sha(part), rows=len(selected), bytes=part.stat().st_size))
            rows += len(selected)
        after = min(stamps)
        status = "REQUEST_BOUNDARY_REACHED" if after <= START else "PAGE_BUDGET_REACHED"
        # Disk readback precedes this page cursor, just as in history ingest.
        atomic_json(root / "checkpoint.json", dict(after=after, pages=ordinal + 1, parts=counts, status=status))
        if status == "REQUEST_BOUNDARY_REACHED":
            break
    result = dict(status=status, rows=rows, parts=counts,
        factor_vintages_known=False, payoff_or_account_cashflow=False, historical_publication_observed=False)
    atomic_json(root / "result.json", result)
    return result


def run(output, *, guard):
    output = Path(output)
    plan = supplement_plan()
    wire = S1Wire(output, guard=guard)
    def record(event, raw):
        exclusive_file(output / "responses" / f'{event["attempt"]:04d}.receipt.json', encoded(event))
    client = PublicMetadataClient(budget=RequestBudget(attempts_max=1600, wall_seconds=2100,
        interval_seconds=1.01, response_bytes_max=2*1024**2-1, total_bytes_max=256*1024**2),
        transport=wire.get, recorder=record, validator=validate_supplement_request)
    histories, lifecycle, inventory, errors = [], [], [], []
    try:
        with HistoryJournal(output / "history", guard=guard) as journal:
            for item in plan["histories"]:
                request = HistoryRequest(**item["request"])
                binding = journal.window(request)
                for _ in range(item["max_pages"]):
                    guard()
                    params = journal.next_params(binding)
                    if params is None:
                        break
                    data = client.get(PATHS[request.kind], params)
                    journal.ingest(binding, data, observed_ms=int(time.time() * 1000))
                audit = numeric_audit(journal, binding, request)
                histories.append(dict(name=item["name"], binding=binding, request=request.__dict__, audit=audit))
                atomic_json(output / "histories.json", histories)
                print(json.dumps(dict(series=item["name"], **audit)), flush=True)
        for item in plan["lifecycle"]:
            result = lifecycle_capture(client, item, output / ("lifecycle-" + item["params"]["instType"]), guard=guard)
            lifecycle.append(dict(inst_type=item["params"]["instType"], **result))
        for ordinal, item in enumerate(plan["catalogs"]):
            guard()
            data = client.get(item["path"], item["params"])
            doc = dict(request=item, raw=data, result=decode_catalog(data, item["params"]))
            exclusive_file(output / f"catalog-{ordinal:02d}.json", encoded(doc))
            inventory.append(dict(ordinal=ordinal, module=item["params"]["module"],
                files=len(doc["result"]["files"]), estimated_unique_file_mb=doc["result"]["estimated_unique_file_mb"],
                status=doc["result"]["status"]))
        guard()
    except Exception as exc:
        errors.append(dict(type=type(exc).__name__, reason=str(exc)[:512]))
    result = dict(status="FINITE_S1_CAPTURE_FINISHED_WITH_EXPLICIT_COVERAGE" if not errors else "STOPPED_RETAINED_NO_AUTO_RETRY",
        histories=histories, lifecycle=lifecycle, catalog_inventory=inventory, errors=errors,
        **wire.summary(), consumer_released=False, permanent_updater=False,
        raw_deleted=0, archive_downloads=0, prior_budgets_reset=False)
    atomic_json(output / "result.json", result)
    wire.db.close()
    return result
