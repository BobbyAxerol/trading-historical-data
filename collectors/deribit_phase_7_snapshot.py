"""Exact, offline-only Phase 7 candidate-tape runner.

The Compose entrypoint admits this module only through the dedicated Phase 7
service.  It owns the resource profile and accepts no arguments, so it cannot
be repurposed into an API collector, raw-trade rewrite, or consumer release.
"""

from __future__ import annotations

import gc
import hashlib
import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Final

import pyarrow as pa

from collectors.common.env import data_root, load_environment, logs_root, state_root
from collectors.common.manifest import Heartbeat, utc_now_iso
from collectors.deribit.config import load_deribit_config
from collectors.deribit.snapshot_5m import (
    DEFAULT_MIN_FREE_GIB,
    DeribitSnapshot5mBuilder,
    SnapshotBuildError,
    SnapshotBuildOptions,
)
from collectors.deribit_phase_6_5_release import PHASE_6_5_EVIDENCE_RELATIVE


PHASE_7_CONTAINER_CPUS: Final = 4.0
PHASE_7_CONTAINER_MEMORY_MIB: Final = 4096
PHASE_7_DUCKDB_MEMORY_MB: Final = 2048
PHASE_7_DUCKDB_THREADS: Final = 4
PHASE_7_CONNECTION_RESTART_DAYS: Final = 31
PHASE_7_MIN_FREE_GIB: Final = DEFAULT_MIN_FREE_GIB
PHASE_7_EVIDENCE_RELATIVE: Final = Path("deribit_options/version=v1/phase_7_candidate_tape.json")
SERVICE_NAME: Final = "phase-7-deribit-options-snapshot-5m"


def _runtime_profile() -> dict[str, Any]:
    return {
        "container_cpus": PHASE_7_CONTAINER_CPUS,
        "container_memory_mib": PHASE_7_CONTAINER_MEMORY_MIB,
        "duckdb_memory_limit_mb": PHASE_7_DUCKDB_MEMORY_MB,
        "duckdb_threads": PHASE_7_DUCKDB_THREADS,
        "duckdb_connection_restart_days": PHASE_7_CONNECTION_RESTART_DAYS,
        "minimum_free_disk_gib": PHASE_7_MIN_FREE_GIB,
        "input": "accepted frozen Phase 6.5 raw-trades release only",
        "network": "none",
        "consumer_release_manifest_promotion": False,
    }


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with temporary.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, sort_keys=True, default=str)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def _read_json(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError) as exc:
        raise SnapshotBuildError(f"missing or invalid Phase 6.5 evidence: {path}") from exc
    if not isinstance(payload, dict) or payload.get("status") != "ok":
        raise SnapshotBuildError(f"Phase 6.5 evidence is not accepted: {path}")
    return payload


def _memory_cleanup() -> dict[str, int]:
    collected = int(gc.collect())
    try:
        pa.default_memory_pool().release_unused()
    except Exception:  # pragma: no cover - best effort allocator cleanup
        pass
    try:
        allocated = int(pa.total_allocated_bytes())
    except Exception:  # pragma: no cover
        allocated = -1
    return {"gc_collected_objects": collected, "pyarrow_allocated_bytes_after_release": allocated}


def _configure_logging() -> Path:
    path = logs_root() / "deribit_options" / "phase_7_snapshot.log"
    path.parent.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        handlers=[logging.StreamHandler(sys.stdout), logging.FileHandler(path, encoding="utf-8")],
        force=True,
    )
    return path


def _evidence_path() -> Path:
    return state_root() / PHASE_7_EVIDENCE_RELATIVE


def run_phase_7() -> dict[str, Any]:
    load_environment()
    log_path = _configure_logging()
    heartbeat = Heartbeat(SERVICE_NAME)
    config = load_deribit_config()
    options = SnapshotBuildOptions(
        progress_every=25,
        duckdb_memory_limit_mb=PHASE_7_DUCKDB_MEMORY_MB,
        duckdb_threads=PHASE_7_DUCKDB_THREADS,
        minimum_free_gib=PHASE_7_MIN_FREE_GIB,
        connection_restart_days=PHASE_7_CONNECTION_RESTART_DAYS,
    )
    builder = DeribitSnapshot5mBuilder(config, options=options)
    evidence_path = _evidence_path()
    phase_65_path = state_root().parent / PHASE_6_5_EVIDENCE_RELATIVE
    # ``STATE_ROOT`` is normally <runtime>/state.  The explicit parent makes
    # the evidence reference portable between /app/state and the host root.
    phase_65 = _read_json(phase_65_path)
    start = datetime.now(timezone.utc)
    heartbeat.beat(
        status="running",
        phase="Phase 7",
        source_dataset="deribit_btc_options_v1_compact_liquid",
        log_path=str(log_path),
    )
    payload: dict[str, Any] = {
        "phase": "Phase 7",
        "status": "running",
        "started_at": start.replace(microsecond=0).isoformat(),
        "runtime_profile": _runtime_profile(),
        "source_phase_6_5_evidence": {
            "path": str(phase_65_path),
            "sha256": _sha256(phase_65_path),
            "status": phase_65.get("status"),
        },
        "log_path": str(log_path),
        "consumer_release_manifest_promoted": False,
    }
    _atomic_json(evidence_path, payload)
    try:
        build = builder.run()
        validation = builder.validate()
        cleanup = _memory_cleanup()
        status = "ok" if validation.get("status") == "ok" else "blocked"
        payload.update(
            {
                "status": status,
                "completed_at": utc_now_iso(),
                "build": build,
                "validation": validation,
                "memory_cleanup": cleanup,
                "consumer_release_manifest_promoted": False,
                "next_gate": "Phase 8 only after owner accepts this Phase 7 evidence; snapshot reader remains fail-closed.",
            }
        )
        _atomic_json(evidence_path, payload)
        heartbeat.beat(
            status="ok" if status == "ok" else "error",
            phase="Phase 7",
            evidence_path=str(evidence_path),
            snapshot_rows=((build.get("metrics") or {}).get("output_rows")),
            validation_status=validation.get("status"),
            log_path=str(log_path),
        )
        return payload
    except BaseException as exc:
        cleanup = _memory_cleanup()
        payload.update(
            {
                "status": "blocked",
                "completed_at": utc_now_iso(),
                "error_type": type(exc).__name__,
                "error": str(exc),
                "memory_cleanup": cleanup,
                "consumer_release_manifest_promoted": False,
            }
        )
        _atomic_json(evidence_path, payload)
        heartbeat.beat(
            status="error",
            phase="Phase 7",
            evidence_path=str(evidence_path),
            error_type=type(exc).__name__,
            log_path=str(log_path),
        )
        raise


def main(argv: list[str] | None = None) -> int:
    if argv:
        raise SystemExit("collectors.deribit_phase_7_snapshot accepts no arguments")
    result = run_phase_7()
    print(json.dumps(result, indent=2, sort_keys=True, default=str))
    return 0 if result.get("status") == "ok" else 2


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main(sys.argv[1:]))
