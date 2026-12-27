"""Terminal S1 read-only quality report. No GET, repair, publish or runtime writes.

Run through primus-build. All scalar DuckDB scans use one thread/128MiB;
immutable page SHA checks preserve the worker's exact-source audit binding.
"""
from contextlib import closing
import datetime as dt
import json
from pathlib import Path
import resource
import sqlite3
import subprocess
import sys
import time

REPO = Path("/srv/primus/src/historical-market-data")
ROOT = Path("/srv/primus/historical-market-data/state/okx_historical/phase_h06_supplement/20261112-S1-v1")
STORAGE = Path("/srv/primus/historical-market-data/storage")
MANIFEST = "185e9d173ff7c6d411f142ef39bcb108595dcdeef281bcf609d12e362c96064a"
REGISTRATION = "6eaf34686e7cfe0c42d466f2ea78104d9c3aaccab0f7c06c26d33ab9b0d61bd4"
NAME = "primus-hmd-okx-supplement-s1-20261112-v1"


def main():
    sys.path.insert(0, str(REPO))
    import duckdb
    from collectors.okx.numeric_archive import sha
    started = time.monotonic()
    if sha(ROOT / "registration.json") != REGISTRATION or sha(STORAGE / "_primus_metadata/release_manifest.json") != MANIFEST:
        raise RuntimeError("S1 exact authority drift")
    state = json.loads(subprocess.check_output(["sudo", "-n", "docker", "inspect", "--format", "{{json .State}}", NAME], text=True, timeout=10))
    if state["Running"] or not (ROOT / "result.json").exists():
        raise SystemExit("S1_NOT_TERMINAL_WITH_RESULT; no job was stopped or restarted")
    result_sha = sha(ROOT / "result.json")
    result = json.loads((ROOT / "result.json").read_bytes())
    histories, catalogs = [], {}
    with closing(sqlite3.connect((ROOT / "history/journal.sqlite").as_uri()+"?mode=ro", uri=True)) as db, duckdb.connect() as sql:
        db.execute("PRAGMA query_only=ON")
        sql.execute("SET threads=1")
        sql.execute("SET memory_limit='128MB'")
        sql.execute("SET max_temp_directory_size='0B'")
        for item in result["histories"]:
            paths = []
            for relative, digest in db.execute("SELECT part_path,part_sha FROM pages WHERE binding=? AND part_path IS NOT NULL", (item["binding"],)):
                path = ROOT / "history" / relative
                if path.is_symlink() or sha(path) != digest:
                    raise RuntimeError("S1 immutable part changed")
                paths.append(str(path))
            if not paths:
                continue
            count, zero, flat, nulls, low, high, units = sql.execute("SELECT count(*), count(*) FILTER (WHERE volume=0), "
                "count(*) FILTER (WHERE open=high AND high=low AND low=close), "
                "count(*) FILTER (WHERE open IS NULL OR high IS NULL OR low IS NULL OR close IS NULL), "
                "min(close), max(close), list(DISTINCT native_quantity_unit) FROM read_parquet(?)", [paths]).fetchone()
            jumps = sql.execute("SELECT count(*) FROM (SELECT close, lag(close) OVER (ORDER BY event_ts_ms) prev "
                "FROM read_parquet(?)) WHERE abs(close/prev-1)>0.2", [paths]).fetchone()[0]
            expected_unit = ("CONTRACTS" if item["request"]["identity"].endswith("-SWAP") else
                             item["request"]["identity"].split("-")[0]) if item["request"]["kind"] == "bars" else None
            if count != item["audit"]["rows"] or nulls or units != [expected_unit]:
                raise RuntimeError("S1 count/null/native-unit mismatch")
            histories.append(dict(name=item["name"], rows=count, audit=item["audit"], zero_native_volume_minutes=zero,
                flat_ohlc_minutes=flat, null_ohlc_rows=nulls, min_close=str(low), max_close=str(high),
                native_quantity_unit=expected_unit, close_jump_over20pct_minutes=jumps,
                anomaly_threshold_is_heuristic_not_repair_authority=True))
    for path in sorted(ROOT.glob("catalog-*.json")):
        if path.stat().st_size > 2*1024**2:
            raise RuntimeError("S1 catalog file bound")
        doc = json.loads(path.read_bytes())
        request = doc["request"]["params"]
        module = request["module"]
        group = catalogs.setdefault(module, dict(files={}, responses=0, empty_responses=0, out_of_request_bucket_files=0))
        group["responses"] += 1
        group["empty_responses"] += int(not doc["result"]["files"])
        for file in doc["result"]["files"]:
            if not int(request["begin"]) <= file["bucket_ms"] <= int(request["end"]):
                group["out_of_request_bucket_files"] += 1
            group["files"][file["logical_file_key"]] = file
    from decimal import Decimal
    inventory = []
    for module, item in sorted(catalogs.items()):
        groups = {}
        for file in item["files"].values():
            key = file["inst_type"]+":"+file["scope"]
            group = groups.setdefault(key, dict(files=0, estimated_mb=Decimal(0), largest_file_mb=Decimal(0)))
            size = Decimal(file["estimated_size_mb"])
            group["files"] += 1; group["estimated_mb"] += size
            group["largest_file_mb"] = max(group["largest_file_mb"], size)
        inventory.append(dict(module=module, responses=item["responses"], empty_responses=item["empty_responses"],
            out_of_request_bucket_files=item["out_of_request_bucket_files"], groups={k:{field:str(v) if isinstance(v, Decimal) else v
                for field,v in values.items()} for k,values in groups.items()},
            download_performed=False, estimate_is_not_measured_disk=True))
    if sha(ROOT / "result.json") != result_sha or sha(STORAGE / "_primus_metadata/release_manifest.json") != MANIFEST:
        raise RuntimeError("S1 receipt or manifest changed during audit")
    print(json.dumps(dict(status="TERMINAL_S1_READ_ONLY_QUALITY_REPORT", observed_at=dt.datetime.now(dt.timezone.utc).isoformat(),
        container=state, source_result_sha256=result_sha, capture_status=result["status"], errors=result["errors"],
        histories=histories, lifecycle=result["lifecycle"], catalogs=inventory,
        attempts=result["attempts"], response_charged_bytes=result["response_charged_bytes"],
        runtime_writes=0, network_requests=0, consumer_released=False, raw_deleted=0,
        wall_seconds=time.monotonic()-started, peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss),
        sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
