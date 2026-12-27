"""Owner-approved H02 supplementary daily inventory and two raw samples.

Finite single-use packets, not a backfill service. No canonical writes.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import sys
import time

from .catalog import CATALOG_PATH, QualificationError, bucket_ms, decode_catalog, strict_json
from .client import BudgetExceeded, PublicMetadataClient, RequestBudget
from .qualification import REPO, RUNTIME, atomic_evidence, encoded, health_and_headroom, require_unused_capture
from .sampling import download_one

PACKET = REPO / "configs/okx_h02_b3.packet.json"
BASE = RUNTIME / "state/okx_historical/phase_h02"
GROUPS = [("SPOT", "ETH-USDT,BETH-ETH"), ("SWAP", "ETH-USDT,ETH-USD"),
          ("FUTURES", "ETH-USD"), ("OPTION", "ETH-USD")]


def requests_for(packet):
    requests = []
    def window(start, end, canary):
        for kind, scope in GROUPS:
            params = {"module": "4", "instType": kind, "dateAggrType": "daily",
                      "instIdList" if kind == "SPOT" else "instFamilyList": scope,
                      "begin": bucket_ms(start.isoformat(), "4"), "end": bucket_ms(end.isoformat(), "4")}
            requests.append({"name": f"{'canary' if canary else 'inventory'}-{kind}-{start}-{end}",
                             "canary": canary, "path": CATALOG_PATH, "params": params})
    window(date(2026, 11, 1), date(2026, 11, 4), True)
    start, last = date.fromisoformat(packet["start_day"]), date.fromisoformat(packet["end_day_inclusive"])
    while start <= last:
        end = min(start + timedelta(days=9), last)
        window(start, end, False)
        start = end + timedelta(days=1)
    return requests


def identity():
    names = ["b3", "catalog", "client", "qualification", "sampling"]
    paths = [REPO / f"collectors/okx/{name}.py" for name in names] + [PACKET]
    hashes = {str(p.relative_to(REPO)): hashlib.sha256(p.read_bytes()).hexdigest() for p in paths}
    return {"source_sha256": hashes, "review_sha256": hashlib.sha256(encoded(hashes)).hexdigest()}


def validate_packet(packet):
    if (packet.get("packet_id") != "okx_h02_b3_daily_inventory_two_samples_v1"
            or packet.get("approval_status") != "OWNER_APPROVED_ADDITIONAL_H02_BUDGET"
            or packet.get("start_day") != "2025-01-01" or packet.get("end_day_inclusive") != "2026-11-04"
            or packet.get("canonical_writes_allowed") is not False):
        raise QualificationError("unapproved B3 identity/date/write bounds")
    if packet.get("limits") != {"metadata_attempts": 320, "metadata_body_bytes": 4 * 1024**2,
                                 "metadata_total_bytes": 64 * 1024**2, "metadata_wall_seconds": 600,
                                 "archive_gets": 2, "compressed_bytes": 256 * 1024**2,
                                 "expanded_bytes": 2 * 1024**3, "cpu_seconds": 120,
                                 "address_space_bytes": 4 * 1024**3, "cpu_affinity_count": 2}:
        raise QualificationError("B3 budget changed")
    samples = packet.get("samples", [])
    if [(x["scope"], x["day"], x["inst_type"]) for x in samples] != [
            ("BETH-ETH", "2026-11-01", "SPOT"), ("ETH-USD", "2025-01-02", "OPTION")]:
        raise QualificationError("B3 exact samples changed")
    for item in samples:
        expected = item["scope"] + ("-optionchain" if item["inst_type"] == "OPTION" else "")
        expected += "-L2orderbook-400lv-" + item["day"] + ".tar.gz"
        if item["filename"] != expected or item["url"].rsplit("/", 1)[-1] != expected:
            raise QualificationError("B3 exact filename/source locator changed")
        source = Path(item["catalog_response"])
        if source.parent != BASE / "run-20261105T132940395041Z/responses" or source.is_symlink():
            raise QualificationError("unapproved prior catalog path")
        raw = source.read_bytes()
        if hashlib.sha256(raw).hexdigest() != item["catalog_response_sha256"]:
            raise QualificationError("prior catalog changed")
        from .catalog import safe_download_url
        if safe_download_url(item["url"]) != item["url"]:
            raise QualificationError("B3 unsigned static source only")
        files = [f for outer in strict_json(raw)["data"] for group in outer["details"] for f in group["groupDetails"]]
        if not any(f["filename"] == item["filename"] and f["url"] == item["url"] for f in files):
            raise QualificationError("B3 sample not in captured catalog")


def validate_inventory_result(decoded, request):
    params = request["params"]
    scope_field = "instIdList" if params["instType"] == "SPOT" else "instFamilyList"
    for item in decoded["files"]:
        if not int(params["begin"]) <= item["bucket_ms"] <= int(params["end"]) or item["bucket_ms"] % 86_400_000:
            raise QualificationError("catalog file outside requested UTC buckets")
        day = datetime.fromtimestamp(item["bucket_ms"] / 1000, timezone.utc).date().isoformat()
        prefix = item["scope"]
        if params["instType"] == "SWAP":
            prefix += "-SWAP"
        elif params["instType"] in {"FUTURES", "OPTION"}:
            prefix += "-" + ("futureschain" if params["instType"] == "FUTURES" else "optionchain")
        if item["filename"] != f"{prefix}-L2orderbook-400lv-{day}.tar.gz":
            raise QualificationError("catalog filename/profile/day mismatch")
    if request["canary"] and {f["scope"] for f in decoded["files"]} != set(params[scope_field].split(",")):
        raise QualificationError("canary did not prove all grouped scopes")


def inventory_summary(packet, results):
    unique, revisions = {}, []
    queried = defaultdict(set)
    for result in results:
        if "files" not in result:
            continue
        request = result["request"]
        p = request["params"]
        if not request["canary"]:
            for scope in p.get("instIdList", p.get("instFamilyList")).split(","):
                queried[(p["instType"], scope)].update(range(int(p["begin"]), int(p["end"]) + 1, 86_400_000))
        for file in result["files"]:
            key = file["logical_file_key"]
            if key in unique and unique[key] != file:
                revisions.append({"key": key, "prior": unique[key], "observed": file})
            else:
                unique[key] = file
    start, end = int(bucket_ms(packet["start_day"], "4")), int(bucket_ms(packet["end_day_inclusive"], "4"))
    expected = set(range(start, end + 1, 86_400_000))
    scopes = []
    for kind, raw_scopes in GROUPS:
        for scope in raw_scopes.split(","):
            files = [f for f in unique.values() if f["inst_type"] == kind and f["scope"] == scope]
            buckets = {f["bucket_ms"] for f in files}
            missing = sorted(expected - buckets)
            scopes.append({"inst_type": kind, "scope": scope, "expected_days": len(expected),
                           "days_queried_successfully": len(queried[(kind, scope)]), "listed_days": len(buckets),
                           "first_listed_utc_day": datetime.fromtimestamp(min(buckets) / 1000, timezone.utc).date().isoformat() if buckets else None,
                           "last_listed_utc_day": datetime.fromtimestamp(max(buckets) / 1000, timezone.utc).date().isoformat() if buckets else None,
                           "unlisted_days_reason_unresolved": [datetime.fromtimestamp(x/1000, timezone.utc).date().isoformat() for x in missing],
                           "estimated_mb": str(sum((Decimal(f["estimated_size_mb"]) for f in files), Decimal(0)))})
    return {"files": list(unique.values()), "unique_files": len(unique), "scopes": scopes,
            "revisions": revisions, "all_daily_windows_queried": all(x["days_queried_successfully"] == len(expected) for x in scopes),
            "estimated_unique_mb": str(sum((Decimal(f["estimated_size_mb"]) for f in unique.values()), Decimal(0))),
            "size_basis": "CATALOG_MB_ESTIMATES_NOT_MEASURED_BYTES", "source_qualified": False}


def process_limits(wall):
    resource.setrlimit(resource.RLIMIT_AS, (4 * 1024**3, 4 * 1024**3))
    resource.setrlimit(resource.RLIMIT_CPU, (120, 120))
    resource.setrlimit(resource.RLIMIT_NOFILE, (128, 128))
    os.sched_setaffinity(0, set(sorted(os.sched_getaffinity(0))[:2]))
    def deadline(signum, frame):
        raise BudgetExceeded("B3 hard wall deadline")
    signal.signal(signal.SIGALRM, deadline)
    signal.alarm(wall)


def metadata(packet, folder, health_packet):
    plan = requests_for(packet)
    atomic_evidence(folder / "requests.json", encoded(plan))
    def recorder(event, raw):
        if raw is not None:
            atomic_evidence(folder / "responses" / (hashlib.sha256(raw).hexdigest() + ".json"), raw)
        atomic_evidence(folder / f"attempt-{event['attempt']:03}.json", encoded(event))
    client = PublicMetadataClient(budget=RequestBudget(attempts_max=320), recorder=recorder)
    results, terminal = [], None
    process_limits(600)
    try:
        for item in plan:
            health_and_headroom(health_packet)
            data = client.get(item["path"], item["params"])
            decoded = decode_catalog(data, item["params"])
            validate_inventory_result(decoded, item)
            result = {"request": item, **decoded}
            results.append(result)
            atomic_evidence(folder / f"result-{len(results):03}.json", encoded(result))
            if len(results) <= 4 or len(results) % 25 == 0:
                print(json.dumps({"completed": len(results), "planned": len(plan), "attempts": client.budget.attempts}), flush=True)
    except (OSError, ValueError) as exc:
        terminal = type(exc).__name__ + ": " + str(exc)
    finally:
        signal.alarm(0)
    report = {"status": "CATALOG_QUERIED_NOT_DATA_VALIDATED" if len(results) == len(plan) else "INCOMPLETE",
              "planned_requests": len(plan), "completed_requests": len(results),
              "not_completed_requests": plan[len(results):], "http_attempts": client.budget.attempts,
              "cumulative_h02_metadata_attempts": 40 + client.budget.attempts,
              "response_bytes_including_error_bodies": client.budget.received_bytes, "terminal_stop": terminal,
              "inventory": inventory_summary(packet, results), "source_qualified": False}
    atomic_evidence(folder / "report.json", encoded(report))
    return report


def samples(packet, folder, health_packet):
    raw = folder / "raw"; raw.mkdir(mode=0o750)
    results, received, attempts, terminal = [], 0, 0, None
    process_limits(1800)
    def progress(n):
        nonlocal received
        received += n
        if received > packet["limits"]["compressed_bytes"]:
            raise BudgetExceeded("additional compressed-byte cap")
    try:
        for item in packet["samples"]:
            health_and_headroom(health_packet)
            if attempts:
                time.sleep(1)
            attempts += 1
            result = download_one(item, raw / f"sample-{len(results)+1:02}", packet["limits"]["compressed_bytes"] - received, progress=progress)
            results.append(result)
            atomic_evidence(folder / f"result-{len(results):02}.json", encoded(result))
            print(json.dumps({"sample": item["filename"], "received_bytes": received}), flush=True)
    except (OSError, ValueError) as exc:
        terminal = type(exc).__name__ + ": " + str(exc)
    finally:
        signal.alarm(0)
    report = {"status": "CAPTURED_NOT_QUALIFIED" if len(results) == 2 else "INCOMPLETE", "results": results,
              "http_attempts": attempts, "received_bytes": received, "terminal_stop": terminal, "source_qualified": False}
    atomic_evidence(folder / "report.json", encoded(report))
    return report


def run(action):
    packet = strict_json(PACKET.read_bytes()); validate_packet(packet)
    review = identity()
    if action == "check":
        return {"status": "OFFLINE_B3_PACKET_VALID", "planned_metadata_requests": len(requests_for(packet)), **review}
    if action not in {"metadata", "samples"} or os.environ.get("PRIMUS_HMD_OKX_H02_B3_APPROVED") != "approved":
        raise QualificationError("B3 action/owner approval required")
    if os.environ.get("PRIMUS_HMD_OKX_H02_B3_REVIEW_SHA256") != review["review_sha256"]:
        raise QualificationError("B3 source/config identity mismatch")
    health = strict_json((REPO / "configs/okx_h02_metadata.packet.json").read_bytes())
    health_and_headroom(health)
    lockfd = os.open(BASE / "metadata.lock", os.O_RDWR | os.O_NOFOLLOW)
    with os.fdopen(lockfd, "r+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        prefix = "b3-" + action
        require_unused_capture(BASE, prefix)
        folder = BASE / datetime.now(timezone.utc).strftime(prefix + "-%Y%m%dT%H%M%S%fZ")
        folder.mkdir(mode=0o750)
        atomic_evidence(folder / "review.json", encoded({"identity": review, "packet": packet,
                                                       "literal_action": action, "approval": "owner Duyệt nhé / supplemental H02 §10"}))
        report = metadata(packet, folder, health) if action == "metadata" else samples(packet, folder, health)
        return {"status": report["status"], "evidence": str(folder / "report.json"), "terminal_stop": report["terminal_stop"]}


if __name__ == "__main__":
    try:
        if len(sys.argv) != 2:
            raise QualificationError("usage: python -m collectors.okx.b3 check|metadata|samples")
        print(json.dumps(run(sys.argv[1]), indent=2))
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(json.dumps({"status": "BLOCKED", "error": str(exc)})); raise SystemExit(64)
