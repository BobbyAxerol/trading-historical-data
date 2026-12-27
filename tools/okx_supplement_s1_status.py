"""Tiny read-only S1 inspection. No GET, resume, build, or publication."""
from contextlib import closing
import datetime as dt
import json
from pathlib import Path
import sqlite3
import subprocess
import time

ROOT = Path("/srv/primus/historical-market-data/state/okx_historical/phase_h06_supplement/20261112-S1-v1")
NAME = "primus-hmd-okx-supplement-s1-20261112-v1"


def read_json(name):
    path = ROOT / name
    return json.loads(path.read_bytes()) if path.exists() else None


def database(name):
    db = sqlite3.connect((ROOT / name).as_uri() + "?mode=ro", uri=True, timeout=1)
    db.execute("PRAGMA query_only=ON")
    return closing(db)


def main():
    registration = read_json("registration.json")
    if registration is None:
        raise SystemExit("NOT_REGISTERED; no job started by this inspector")
    inspected = json.loads(subprocess.check_output(["sudo", "-n", "docker", "inspect", "--format",
        "{{json .State}}", NAME], text=True, timeout=10))
    with database("network.sqlite") as db:
        attempts, charged, actual = db.execute("SELECT count(*), coalesce(sum(reserved),0), coalesce(sum(actual),0) FROM attempts").fetchone()
        statuses = dict(db.execute("SELECT status,count(*) FROM attempts GROUP BY status"))
    windows = []
    if (ROOT / "history/journal.sqlite").exists():
        with database("history/journal.sqlite") as db:
            db.execute("BEGIN")
            for request, binding, cursor, pages, status in db.execute("SELECT request,binding,cursor,pages,status FROM windows ORDER BY rowid"):
                count, unchanged, revisions = db.execute("SELECT coalesce(sum(written),0), coalesce(sum(unchanged),0), coalesce(sum(revisions),0) FROM pages WHERE binding=?", (binding,)).fetchone()
                req = json.loads(request)
                windows.append(dict(kind=req["kind"], identity=req["identity"], pages=pages,
                    durable_rows=count, unchanged_rows=unchanged, revisions=revisions,
                    oldest_committed_cursor_ms=int(cursor) if cursor is not None else None,
                    acquisition_status=status, minute_continuity_not_inferred=True))
            db.rollback()
    result = read_json("result.json")
    progress = read_json("progress.json")
    now = time.time()
    print(json.dumps(dict(observed_at=dt.datetime.now(dt.timezone.utc).isoformat(),
        container_state=inspected, background_not_autorestarting=True,
        deadline_utc=dt.datetime.fromtimestamp(registration["deadline_epoch"], dt.timezone.utc).isoformat(),
        remaining_wall_seconds=max(0, registration["deadline_epoch"]-now),
        attempts=attempts, response_charged_bytes=charged, response_actual_bytes=actual,
        http_statuses=statuses, windows=windows, progress=progress,
        final_status=result.get("status") if result else None,
        errors=result.get("errors") if result else None, consumer_released=False,
        no_actions_performed=True), sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
