"""Bounded public archive capture, NOT a book decoder or consumer release.

SQLite is the private writer ledger; immutable SHA-addressed files precede
completed checkpoints. Only the named reviewed runner admits network access.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import http.client
import json
import os
from pathlib import Path
import random
import re
import sqlite3
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, Request, build_opener

from .client import NoRedirect, retry_after_seconds

GIB = 1024**3
SCOPES = {
    ("SPOT", "ETH-USDT"): "ETH-USDT",
    ("SPOT", "BETH-ETH"): "BETH-ETH",
    ("SWAP", "ETH-USDT"): "ETH-USDT-SWAP",
    ("SWAP", "ETH-USD"): "ETH-USD-SWAP",
    ("FUTURES", "ETH-USD"): "ETH-USD-futureschain",
    ("OPTION", "ETH-USD"): "ETH-USD-optionchain",
}


class CaptureError(RuntimeError):
    pass


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024**2), b""):
            h.update(block)
    return h.hexdigest()


def stamp() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def atomic_json(path: Path, value: dict) -> None:
    """Replace private progress only, never accepted release metadata."""
    temp = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    with temp.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, indent=2, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temp, path)
    sync_dir(path.parent)


def sync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def plan(files: list[dict], start: str, end: str) -> list[dict]:
    first, last = dt.date.fromisoformat(start), dt.date.fromisoformat(end)
    if str(first) != start or str(last) != end or not 1 <= (last-first).days+1 <= 30:
        raise CaptureError("planner requires 1..30 inclusive ISO UTC days")
    tasks = {}
    for entry in files:
        day = dt.datetime.fromtimestamp(entry["bucket_ms"]/1000, dt.timezone.utc).date()
        if not first <= day <= last:
            continue
        key = (entry["inst_type"], entry["scope"])
        if key not in SCOPES or entry["module"] != "4":
            raise CaptureError("unexpected catalog product/module in window")
        if entry["bucket_ms"] != int(dt.datetime.combine(day, dt.time(), dt.timezone.utc).timestamp())*1000:
            raise CaptureError("catalog bucket is not UTC midnight")
        filename = f"{SCOPES[key]}-L2orderbook-400lv-{day}.tar.gz"
        url = entry["url_redacted"]
        expected = {f"https://static.okx.com/cdn/okx/match/orderbook/{profile}L2/400lv/daily/{day:%Y%m%d}/{filename}"
                    for profile in ("pro/", "")}
        if filename != entry["filename"] or url not in expected or urlsplit(url).query:
            raise CaptureError("locator differs from exact catalog host/path/date/profile")
        logical = entry["logical_file_key"]
        if not re.fullmatch(r"[0-9a-f]{64}", logical):
            raise CaptureError("unsafe catalog identity")
        slot = (str(day), *key)
        if slot in tasks:
            raise CaptureError("ambiguous catalog revision; review before capture")
        tasks[slot] = dict(entry, day=str(day), product=SCOPES[key])
    expected_slots = {(str(first+dt.timedelta(days=n)), *key)
                      for n in range((last-first).days+1) for key in SCOPES}
    if set(tasks) != expected_slots or len({x["logical_file_key"] for x in tasks.values()}) != len(tasks):
        raise CaptureError("catalog missing/duplicate bucket; not confirmed empty")
    # Recent-to-old assists first usable overlap; no processing order claim.
    return sorted(tasks.values(), key=lambda x: (x["day"], x["product"]), reverse=True)


class Ledger:
    def __init__(self, root: Path, tasks: list[dict], identity: str, limits: dict):
        self.root, self.limits = root, limits
        root.mkdir(mode=0o750, parents=True, exist_ok=True)
        for folder in ("partial", "blobs", "receipts"):
            (root/folder).mkdir(mode=0o750, exist_ok=True)
        self.db = sqlite3.connect(root/"ledger.sqlite", timeout=5)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
          CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT NOT NULL);
          CREATE TABLE IF NOT EXISTS tasks(k TEXT PRIMARY KEY, task TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'PENDING', attempts INTEGER NOT NULL DEFAULT 0,
            partial TEXT, validator TEXT, total INTEGER, sha256 TEXT, path TEXT,
            bytes INTEGER NOT NULL DEFAULT 0, error TEXT);
          CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, at TEXT NOT NULL,
            k TEXT, event TEXT NOT NULL, detail TEXT NOT NULL);
        """)
        old = self.get("identity")
        if old is not None and old != identity:
            raise CaptureError("job source/config/catalog identity changed; review required")
        if old is None:
            with self.db:
                for key, value in {"identity": identity, "requests": "0", "reserved_bytes": "0",
                                   "deadline": str(time.time()+limits["wall_seconds"])}.items():
                    self.db.execute("INSERT INTO meta VALUES (?,?)", (key, value))
                for task in tasks:
                    self.db.execute("INSERT INTO tasks(k,task) VALUES (?,?)",
                                    (task["logical_file_key"], json.dumps(task, sort_keys=True)))
        if self.db.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] != len(tasks):
            raise CaptureError("task ledger count mismatch")

    def get(self, key):
        row = self.db.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()
        return None if row is None else row[0]

    def event(self, key, name, detail):
        with self.db:
            self.db.execute("INSERT INTO events(at,k,event,detail) VALUES (?,?,?,?)",
                            (stamp(), key, name, json.dumps(detail, sort_keys=True)))

    def row(self, key):
        return self.db.execute("SELECT * FROM tasks WHERE k=?", (key,)).fetchone()

    def change(self, key, **values):
        allowed = {"status", "attempts", "partial", "validator", "total", "sha256", "path", "bytes", "error"}
        if not values or set(values)-allowed:
            raise CaptureError("invalid ledger fields")
        with self.db:
            self.db.execute("UPDATE tasks SET " + ",".join(f"{k}=?" for k in values) + " WHERE k=?",
                            (*values.values(), key))

    def charge(self, counter, amount, cap):
        value = int(self.get(counter))+amount
        if value > cap:
            raise CaptureError(f"cumulative {counter} budget exceeded; no automatic reset")
        with self.db:
            self.db.execute("UPDATE meta SET v=? WHERE k=?", (str(value), counter))

    def summary(self, status: str, detail=None):
        counts = dict(self.db.execute("SELECT status,COUNT(*) FROM tasks GROUP BY status"))
        result = dict(updated_at=stamp(), status=status, tasks_total=sum(counts.values()), counts=counts,
                      captured_bytes=self.db.execute("SELECT COALESCE(SUM(bytes),0) FROM tasks WHERE status='CAPTURED'").fetchone()[0],
                      http_attempts=int(self.get("requests")), reserved_response_bytes=int(self.get("reserved_bytes")),
                      deadline_utc=dt.datetime.fromtimestamp(float(self.get("deadline")), dt.timezone.utc).isoformat(),
                      qualification="TRANSPORT_SHA_ONLY_NOT_REPLAY_QUALIFIED", consumer_released=False, detail=detail)
        atomic_json(self.root/"progress.json", result)
        return result

    def publish(self, key: str, path: Path, expected: str | None = None, reused=False):
        if path.is_symlink() or path.resolve() != path or not path.is_file():
            raise CaptureError("raw file missing/unsafe")
        with path.open("rb") as stream:
            if stream.read(2) != b"\x1f\x8b":
                raise CaptureError("not gzip; HTTP error content is not an archive")
        sha = digest(path)
        if expected and sha != expected:
            raise CaptureError("raw readback SHA mismatch")
        size = path.stat().st_size
        if not 0 < size <= self.limits["file_bytes"]:
            raise CaptureError("raw file cap")
        receipt_path = self.root/"receipts"/f"{key}.{sha}.json"
        receipt = dict(logical_file_key=key, sha256=sha, bytes=size, path=str(path),
                       transport_status="CAPTURED", qualification="NOT_REPLAY_QUALIFIED",
                       full_gzip_crc_checked=False, reused_h02=reused)
        # Receipt is also the crash-reconciliation point after durable raw.
        if receipt_path.exists():
            if json.loads(receipt_path.read_text()) != receipt:
                raise CaptureError("immutable receipt conflict")
        else:
            atomic_json(receipt_path, receipt)
        self.change(key, status="CAPTURED", sha256=sha, path=str(path), bytes=size, error=None)
        self.event(key, "CAPTURED", receipt)

    def reconcile(self, key: str):
        row = self.row(key)
        receipts = list((self.root/"receipts").glob(f"{key}.*.json"))
        if len(receipts) > 1:
            raise CaptureError("multiple raw revisions require explicit selection")
        if receipts:
            saved = json.loads(receipts[0].read_text())
            self.publish(key, Path(saved["path"]), saved["sha256"], saved["reused_h02"])
            return True
        if row["status"] == "CAPTURED":
            raise CaptureError("completed checkpoint without durable receipt")
        # Crash between blob rename and receipt: partial->content identity
        # was committed first; adopt only that exact task-bound SHA.
        if row["sha256"]:
            blob = self.root/"blobs"/(row["sha256"]+".tar.gz")
            if blob.exists():
                self.publish(key, blob, row["sha256"])
                return True
        return False


def response_range(status: int, headers, offset: int, validator: str | None,
                   expected_total: int | None, cap: int) -> tuple[int, int, str | None]:
    if headers.get("Content-Encoding", "identity").lower() != "identity":
        raise CaptureError("unexpected HTTP content encoding")
    if headers.get_content_type() not in {"application/octet-stream", "application/gzip", "application/x-gzip", "binary/octet-stream", "application/x-tar"}:
        raise CaptureError("unexpected archive MIME type")
    length = headers.get("Content-Length", "")
    if not re.fullmatch(r"[0-9]+", length) or not 0 < int(length) <= cap:
        raise CaptureError("missing/unsafe Content-Length")
    length = int(length)
    etag = headers.get("ETag")
    current = etag if etag and re.fullmatch(r'"[^"\r\n]{1,200}"', etag) else None
    if status == 206:
        match = re.fullmatch(r"bytes ([0-9]+)-([0-9]+)/([0-9]+)", headers.get("Content-Range", ""))
        if not offset or not validator or current != validator or not match:
            raise CaptureError("resume lacks matching strong ETag/range")
        begin, end, total = map(int, match.groups())
        if begin != offset or end+1 != total or total-offset != length or total != expected_total or total > cap:
            raise CaptureError("inconsistent Content-Range")
        return offset, total, current
    if status != 200 or headers.get("Content-Range"):
        raise CaptureError("unexpected HTTP status/range")
    # If server ignores range/changes revision, start NEW file, never append.
    return 0, length, current


class Downloader:
    def __init__(self, ledger: Ledger, guard, opener=None, sleeper=time.sleep):
        self.ledger, self.guard = ledger, guard
        self.opener = opener or build_opener(ProxyHandler({}), NoRedirect())
        self.sleep = sleeper
        self.last_request = 0.0

    def one(self, task: dict):
        ledger, key = self.ledger, task["logical_file_key"]
        while ledger.row(key)["attempts"] < ledger.limits["attempts_per_file"]:
            self.guard()
            row = ledger.row(key)
            offset, validator, total = 0, row["validator"], row["total"]
            partial = Path(row["partial"]) if row["partial"] else None
            if partial and partial.parent != ledger.root/"partial":
                raise CaptureError("partial path outside job")
            if partial and partial.exists() and validator:
                if partial.is_symlink():
                    raise CaptureError("unsafe partial")
                offset = partial.stat().st_size
                if total and offset == total:
                    self.finish(key, partial)
                    return
                if not total or offset > total:
                    raise CaptureError("partial exceeds recorded size")
            headers = {"Accept-Encoding": "identity", "Accept": "application/octet-stream",
                       "User-Agent": "primus-hmd-okx-raw30/1"}
            if offset:
                headers.update({"Range": f"bytes={offset}-", "If-Range": validator})
            wait = max(0, 1-(time.monotonic()-self.last_request))
            if wait:
                self.sleep(wait)
            ledger.charge("requests", 1, ledger.limits["http_attempts"])
            ledger.change(key, attempts=row["attempts"]+1, status="DOWNLOADING", error=None)
            self.last_request = time.monotonic()
            try:
                with self.opener.open(Request(task["url_redacted"], headers=headers, method="GET"), timeout=20) as response:
                    start, total, validator = response_range(response.status, response.headers, offset, validator, total,
                                                              ledger.limits["file_bytes"])
                    # Reserve entire response BEFORE reading; crashed/retried requests
                    # never regain their byte or attempt budgets.
                    ledger.charge("reserved_bytes", total-start, ledger.limits["network_bytes"])
                    if not start:
                        partial = ledger.root/"partial"/(key+"."+uuid.uuid4().hex+".part")
                    ledger.change(key, partial=str(partial), validator=validator, total=total)
                    received = start
                    last_check = time.monotonic()
                    with partial.open("ab" if start else "xb") as output:
                        try:
                            while received < total:
                                block = response.read(min(256*1024, total-received))
                                if not block:
                                    raise http.client.IncompleteRead(b"", total-received)
                                output.write(block)
                                received += len(block)
                                if time.monotonic()-last_check >= 5:
                                    output.flush()
                                    os.fsync(output.fileno())
                                    self.guard()
                                    ledger.summary("RUNNING", {"day": task["day"], "product": task["product"],
                                                               "partial_bytes": received, "file_total_bytes": total})
                                    last_check = time.monotonic()
                        finally:
                            output.flush()
                            os.fsync(output.fileno())
                    self.finish(key, partial)
                    return
            except HTTPError as exc:
                code, retry = exc.code, retry_after_seconds(exc.headers.get("Retry-After"))
                exc.close()  # no secret/error body is logged or saved as data
                ledger.event(key, "HTTP_ERROR", {"status": code, "retry_after_seconds": retry})
                if code not in {408, 429, 500, 502, 503, 504}:
                    raise CaptureError(f"source HTTP {code}; not confirmed empty") from None
                if retry > 60:
                    raise CaptureError("Retry-After exceeds approved backoff; stop, do not retry early")
                self.backoff(key, retry, f"HTTP_{code}")
            except (URLError, TimeoutError, ConnectionError, http.client.IncompleteRead, http.client.RemoteDisconnected) as exc:
                self.backoff(key, 0, type(exc).__name__)
        raise CaptureError("per-file attempts exhausted; retain partial and stop")

    def backoff(self, key, retry_after, code):
        self.ledger.change(key, error=code)
        self.ledger.event(key, "RETRYABLE", {"code": code})
        if self.ledger.row(key)["attempts"] < self.ledger.limits["attempts_per_file"]:
            self.sleep(max(retry_after, min(30, 2**self.ledger.row(key)["attempts"]+random.random())))

    def finish(self, key: str, partial: Path):
        self.guard()
        row = self.ledger.row(key)
        if partial.stat().st_size != row["total"]:
            raise CaptureError("incomplete response must not advance checkpoint")
        sha = digest(partial)
        # Commit expected identity before rename to allow crash reconciliation.
        self.ledger.change(key, sha256=sha)
        blob = self.ledger.root/"blobs"/(sha+".tar.gz")
        if blob.exists():
            if digest(blob) != sha:
                raise CaptureError("content-addressed blob conflict")
            # Retain redundant partial as evidence; no deletion by this job.
        else:
            os.rename(partial, blob)
            sync_dir(blob.parent)
            sync_dir(partial.parent)
        self.ledger.publish(key, blob, sha)


def inventory(ledger: Ledger):
    rows = []
    for record in ledger.db.execute("SELECT * FROM tasks ORDER BY k"):
        task = json.loads(record["task"])
        rows.append({"day": task["day"], "product": task["product"], "inst_type": task["inst_type"],
                     "scope": task["scope"], "logical_file_key": record["k"], "status": record["status"],
                     "raw_sha256": record["sha256"], "raw_path": record["path"], "raw_bytes": record["bytes"],
                     "source_catalog_status": "LISTED", "replay_qualified": False, "consumer_released": False})
    atomic_json(ledger.root/"inventory.json", {"files": rows, "updated_at": stamp(), "kind": "PRIVATE_CAPTURE_INVENTORY_NOT_RELEASE_MANIFEST"})
    return rows
