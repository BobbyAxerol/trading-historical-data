"""H02-B1 metadata runner. `check` is offline; `run` requires exact approval."""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
from pathlib import Path
import resource
import signal
import sys
import tempfile
from datetime import datetime, timezone

from .catalog import CATALOG_PATH, QualificationError, bucket_ms, decode_catalog, strict_json
from .client import BudgetExceeded, PublicMetadataClient, RequestBudget, validate_public_request
from .instruments import FIXED, normalize_instrument

REPO = Path(__file__).resolve().parents[2]
PACKET = REPO / "configs/okx_h02_metadata.packet.json"
RUNTIME = Path("/srv/primus/historical-market-data")
SOURCE_FILES = tuple(f"collectors/okx/{name}.py" for name in
                     ("__init__", "catalog", "client", "instruments", "archive", "qualification")) + (
    "configs/okx_h02_metadata.packet.json", "configs/okx_historical_v1.contract.json")


def review_identity() -> dict:
    files = {name: hashlib.sha256((REPO/name).read_bytes()).hexdigest() for name in SOURCE_FILES}
    return {"source_sha256": files, "review_sha256": hashlib.sha256(
        json.dumps(files, sort_keys=True, separators=(",", ":")).encode()).hexdigest()}


def validate_packet(packet: dict) -> None:
    if (packet.get("packet_id") != "okx_h02_b1_metadata_v1"
            or packet.get("provider_profile") != "OKX_GLOBAL_PUBLIC"
            or packet.get("base_url") != "https://openapi.okx.com"
            or packet.get("runtime_root") != str(RUNTIME)
            or packet.get("write_subtree") != "state/okx_historical/phase_h02"):
        raise QualificationError("unapproved packet identity/roots/entity")
    for key in ("archive_downloads_allowed", "canonical_writes_allowed", "live_activation_allowed"):
        if packet.get(key) is not False:
            raise QualificationError("B1 is metadata only")
    limits = packet["limits"]
    expected = {"http_attempts": 40, "per_request_attempts": 2, "rate_per_second": 1,
                "socket_timeout_seconds": 10, "wall_seconds": 600, "response_bytes": 4*1024**2,
                "total_response_bytes": 64*1024**2, "max_backoff_seconds": 30,
                "process_address_space_bytes": 4*1024**3, "cpu_seconds": 120,
                "cpu_affinity_count": 2, "host_free_reserve_bytes": 100*1024**3,
                "host_growth_allowance_bytes": 5*1024**3}
    if limits != expected or packet.get("allow_existing_health_exceptions") != ["expected_heartbeats"]:
        raise QualificationError("resource/health packet changed; re-review required")
    requests = packet.get("requests")
    if not isinstance(requests, list) or len(requests) != 24 or len({r["name"] for r in requests}) != 24:
        raise QualificationError("expected 24 unique bounded requests")
    for item in requests:
        path, params = item["path"], item["params"]
        validate_public_request(path, params)
        if path == CATALOG_PATH:
            kind, module = params["instType"], params["module"]
            scope = params.get("instIdList", params.get("instFamilyList"))
            if module == "4":
                allowed = {("SPOT", "ETH-USDT"), ("SPOT", "BETH-ETH"),
                           ("SWAP", "ETH-USDT"), ("SWAP", "ETH-USD"),
                           ("FUTURES", "ETH-USD"), ("OPTION", "ETH-USD")}
                if (kind, scope) not in allowed or int(params["begin"]) < int(bucket_ms("2025-01-01", "4")):
                    raise QualificationError("outside approved book scope")
            elif (module, kind, scope) not in {("1", "SPOT", "ETH-USDT"), ("2", "SPOT", "ETH-USDT"),
                                              ("3", "SWAP", "ETH-USDT"), ("11", "SPOT", "ANY")}:
                raise QualificationError("outside B1 non-book grammar samples")
        elif path.endswith("/instruments"):
            fixed = set(params) == {"instType", "instId"} and (params["instType"], params["instId"]) in FIXED
            family = params in [{"instType": k, "instFamily": "ETH-USD"} for k in ("FUTURES", "OPTION")]
            if not fixed and not family:
                raise QualificationError("outside B1 registry scope")


def check() -> tuple[dict, dict]:
    packet = strict_json(PACKET.read_bytes())
    validate_packet(packet)
    return packet, review_identity()


def health_and_headroom(packet: dict) -> dict:
    state = strict_json((RUNTIME/"state/monitoring/discord_monitor.json").read_bytes())
    updated = datetime.fromisoformat(state["updated_at"].replace("Z", "+00:00"))
    age = (datetime.now(timezone.utc) - updated).total_seconds()
    blocked = state.get("blocked_checks")
    if state.get("status") != "pass" or not 0 <= age <= 180 or not isinstance(blocked, list):
        raise QualificationError("monitor control loop stale/unhealthy")
    if set(blocked) - set(packet["allow_existing_health_exceptions"]):
        raise QualificationError("new workload health failure outside reviewed exception")
    operational = state.get("operational_status")
    if operational == "blocked":
        if blocked != ["expected_heartbeats"]:
            raise QualificationError("unexplained operational block")
    elif operational not in {"pass", "pass_with_accepted_waivers"}:
        raise QualificationError("unknown operational health status")
    stat = os.statvfs(RUNTIME)
    free = stat.f_bavail * stat.f_frsize
    if free < packet["limits"]["host_free_reserve_bytes"] + packet["limits"]["host_growth_allowance_bytes"] or stat.f_favail < 100_000:
        raise BudgetExceeded("host disk/inode reserve")
    return {"monitor_age_seconds": age, "monitor_operational_status": state.get("operational_status"),
            "declared_existing_exceptions": blocked, "filesystem_available_bytes": free}


def atomic_evidence(path: Path, raw: bytes) -> None:
    """Operator-private fsync+replace in a new run; no canonical writer reuse."""
    path.parent.mkdir(mode=0o750, parents=True, exist_ok=True)
    if path.exists():
        if path.is_symlink() or path.read_bytes() != raw:
            raise QualificationError("immutable evidence collision")
        return
    fd, tmp = tempfile.mkstemp(prefix=".pending-", dir=path.parent)
    with os.fdopen(fd, "wb") as handle:
        os.fchmod(handle.fileno(), 0o640)
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(tmp, path)
    dirfd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(dirfd)
    finally:
        os.close(dirfd)


def encoded(value) -> bytes:
    return (json.dumps(value, sort_keys=True, indent=2, default=str) + "\n").encode()


def require_unused_capture(base: Path, prefix: str) -> None:
    """A failed/incomplete run still consumes its packet; never reset budgets."""
    if any(base.glob(prefix + "-*")):
        raise QualificationError("capture packet already consumed; no automatic budget reset")


def run(packet: dict, identity: dict) -> dict:
    if os.environ.get("PRIMUS_HMD_OKX_H02_METADATA_APPROVED") != "approved":
        raise QualificationError("B1 requires explicit owner approval; check is offline")
    if os.environ.get("PRIMUS_HMD_OKX_H02_REVIEW_SHA256") != identity["review_sha256"]:
        raise QualificationError("reviewed code/config identity mismatch")
    health_and_headroom(packet)  # Read-only before creating any runtime file.
    base = RUNTIME / packet["write_subtree"]
    if any(p.is_symlink() for p in [RUNTIME, RUNTIME/"state", RUNTIME/"state/okx_historical", base]):
        raise QualificationError("symlink runtime path not allowed")
    base.mkdir(mode=0o750, parents=True, exist_ok=True)
    lockfd = os.open(base/"metadata.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o640)
    with os.fdopen(lockfd, "r+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        require_unused_capture(base, "run")
        run_dir = base / datetime.now(timezone.utc).strftime("run-%Y%m%dT%H%M%S%fZ")
        run_dir.mkdir(mode=0o750)
        attempts, outputs = [], []
        def recorder(event, raw):
            if raw is not None:
                atomic_evidence(run_dir/"responses"/(hashlib.sha256(raw).hexdigest()+".json"), raw)
            atomic_evidence(run_dir/f"attempt-{event['attempt']:02}.json", encoded(event))
            attempts.append(event)
        def deadline(signum, frame):
            raise BudgetExceeded("hard 600-second wall deadline")
        resource.setrlimit(resource.RLIMIT_AS, (4*1024**3, 4*1024**3))
        resource.setrlimit(resource.RLIMIT_CPU, (120, 120))
        resource.setrlimit(resource.RLIMIT_NOFILE, (128, 128))
        os.sched_setaffinity(0, set(sorted(os.sched_getaffinity(0))[:2]))
        signal.signal(signal.SIGALRM, deadline)
        signal.alarm(600)
        client = PublicMetadataClient(budget=RequestBudget(), recorder=recorder)
        terminal = None
        try:
            for item in packet["requests"]:
                health_and_headroom(packet)
                output = {"name": item["name"]}
                try:
                    data = client.get(item["path"], item["params"])
                    if item["path"] == CATALOG_PATH:
                        output.update(decode_catalog(data, item["params"]))
                    elif item["path"].endswith("/instruments"):
                        observed = int(datetime.now(timezone.utc).timestamp()*1000)
                        output.update(status="CURRENT_REGISTRY_NOT_HISTORICAL_UNIVERSE" if data else "NO_REGISTRY_RETURNED_REASON_UNRESOLVED",
                                      instruments=[normalize_instrument(row, observed_at_ms=observed) for row in data])
                    else:
                        output.update(status="RAW_REFERENCE_PAGE_NOT_ASOF_QUALIFIED" if data else "NO_REFERENCE_RETURNED_REASON_UNRESOLVED", rows=len(data),
                                      reference_instrument="ETH-USD", price_role="INDEX_CANDLE_NOT_POINT_TICK")
                except BudgetExceeded:
                    raise
                except QualificationError as exc:
                    output.update(status="ERROR_OR_QUARANTINED", error=str(exc))
                outputs.append(output)
                atomic_evidence(run_dir/f"result-{len(outputs):02}.json", encoded(output))
        except (BudgetExceeded, QualificationError) as exc:
            terminal = str(exc)
        finally:
            signal.alarm(0)
        report = {"packet": packet, "identity": identity, "completed_requests": len(outputs),
                  "not_attempted_requests": [r["name"] for r in packet["requests"][len(outputs):]],
                  "http_attempts": client.budget.attempts, "response_bytes": client.budget.received_bytes,
                  "results": outputs, "terminal_stop": terminal, "source_qualified": False,
                  "status": "METADATA_ONLY_NOT_REPLAY_QUALIFIED" if terminal is None and len(outputs)==24
                            and not any(r["status"]=="ERROR_OR_QUARANTINED" for r in outputs) else "INCOMPLETE_OR_QUARANTINED"}
        atomic_evidence(run_dir/"report.json", encoded(report))
        return {"status": report["status"], "evidence": str(run_dir/"report.json"),
                "completed_requests": len(outputs), "http_attempts": client.budget.attempts,
                "archive_downloads": 0, "source_qualified": False}


def main(argv=None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if args not in (["check"], ["run"]):
        print("usage: python -m collectors.okx.qualification check|run", file=sys.stderr)
        return 64
    try:
        packet, identity = check()
        result = {"status": "OFFLINE_PACKET_VALID", "planned_requests": len(packet["requests"]),
                  "approval": packet["approval_status"], **identity} if args == ["check"] else run(packet, identity)
        print(json.dumps(result, indent=2))
        return 2 if result["status"] == "INCOMPLETE_OR_QUARANTINED" else 0
    except (ValueError, OSError, KeyError, TypeError) as exc:
        print(json.dumps({"status": "BLOCKED", "error": str(exc)}))
        return 64


if __name__ == "__main__":
    raise SystemExit(main())
