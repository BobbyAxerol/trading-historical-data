"""One-shot, no-download recovery for the interrupted 2026-08-19 Phase 6 cycle.

The 10,000-task downloader completed durably, then its all-days compaction
process was OOM-killed.  This runner deliberately never imports or invokes the
downloader.  It resumes strictly after the last *logged and atomically
published* compacted day, checkpoints every subsequent compacted day, and then
runs the ordinary Phase 6 repair/validation/cleanup gates.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import date
from pathlib import Path
from typing import Any

from collectors.common.env import load_environment, state_root
from collectors.common.manifest import utc_now_iso
from collectors.common.storage import release_unused_memory
from collectors.deribit.checkpoints import DeribitCheckpointStore
from collectors.deribit.cleanup import DeribitCleanup
from collectors.deribit.compact import DeribitCompactor
from collectors.deribit.config import DeribitConfig, load_deribit_config
from collectors.deribit.contracts_repair import DeribitContractsRepair
from collectors.deribit.repair import DeribitRepairPlanner
from collectors.deribit.validate import DeribitValidator
from collectors.deribit_phase_i_cycle import (
    MAX_TASKS,
    _atomic_json,
    _checkpoint_snapshot,
    _cleanup_manifest_checksum,
    _cycle_paths,
    _read_json,
    _write_evidence,
)


# These are evidence-backed constants, not operator inputs.  The source cycle
# logged `day_done` for this exact boundary at progress=1000/1061 before Docker
# reported OOM.  Each preceding day was atomically published in-order.
SOURCE_RUN_ID = "phase-i-full-20260819T090944Z"
SOURCE_SCOPE = "full"
RECOVERY_AFTER_DAY = date(2026, 2, 8)
RECOVERY_BASELINE_COMPLETED_DAYS = 1000
RECOVERY_DUCKDB_MEMORY_MB = 2048
RECOVERY_DUCKDB_THREADS = 2
RECOVERY_CONTRACT_VERSION = 1
SOURCE_STAGING_FILES = 7456
SOURCE_RESPONSE_ROWS = 1438757
SOURCE_RETAINED_ROWS = 1432776
SOURCE_DISCARDED_ROWS = 5981


def _recovery_state_path(config: DeribitConfig) -> Path:
    return (
        state_root()
        / "deribit_options"
        / f"version={config.version}"
        / "phase_i_recoveries"
        / f"{SOURCE_RUN_ID}.json"
    )


def _recovery_config(config: DeribitConfig) -> DeribitConfig:
    """Use only a bounded in-memory override for this recovery service."""
    raw = deepcopy(config.raw)
    raw.setdefault("compaction", {})["memory_limit_mb"] = RECOVERY_DUCKDB_MEMORY_MB
    raw["compaction"]["threads"] = RECOVERY_DUCKDB_THREADS
    raw["compaction"]["preserve_insertion_order"] = False
    return DeribitConfig(raw=raw, config_path=config.config_path, config_hash=config.config_hash)


def _source_payload(config: DeribitConfig) -> tuple[Path, Path, dict[str, Any]]:
    evidence_path, latest_path = _cycle_paths(config, SOURCE_RUN_ID, SOURCE_SCOPE)
    payload = _read_json(evidence_path)
    if payload.get("run_id") != SOURCE_RUN_ID or payload.get("scope") != SOURCE_SCOPE:
        raise RuntimeError("source Phase 6 evidence does not match the fixed recovery target")
    if payload.get("status") not in {"running", "recovery_running"}:
        raise RuntimeError(f"source Phase 6 evidence is not recoverable from status={payload.get('status')!r}")
    if payload.get("consumer_release_manifest_promoted"):
        raise RuntimeError("consumer release manifest must remain closed during recovery")
    return evidence_path, latest_path, payload


def _staging_files_for_source(config: DeribitConfig) -> list[Path]:
    files = sorted(path for path in config.staging_root.rglob("*.parquet") if not path.name.endswith(".tmp"))
    if not files:
        raise RuntimeError("recovery requires retained staging Parquet evidence")
    marker = f"run_id={SOURCE_RUN_ID}"
    foreign = [path for path in files if marker not in path.parts]
    if foreign:
        raise RuntimeError("recovery refuses mixed-run staging evidence")
    return files


def _verified_backfill(config: DeribitConfig, payload: dict[str, Any], *, staging_files: list[Path]) -> dict[str, Any]:
    """Recover the post-download evidence that OOM prevented the old runner from flushing.

    The original cycle writes evidence before downloader start and after final
    cleanup, but not between a successful backfill and compact.  Therefore the
    durable SQLite delta and single-run staging layout are checked here before
    recording the observed Docker completion summary.  This does not select or
    download any task.
    """
    existing = payload.get("backfill")
    if isinstance(existing, dict):
        if existing.get("status") != "ok" or int(existing.get("tasks_succeeded", 0)) != MAX_TASKS or int(existing.get("tasks_failed", -1)) != 0:
            raise RuntimeError("source Phase 6 backfill evidence is not a completed 10,000-task target")
        return existing

    preflight_checkpoint = (payload.get("preflight") or {}).get("checkpoint") or {}
    before_ranges = preflight_checkpoint.get("download_ranges")
    if before_ranges is None:
        raise RuntimeError("source preflight has no checkpoint range count to verify interrupted backfill")
    checkpoint = _checkpoint_snapshot(DeribitCheckpointStore(config))
    if int(checkpoint["download_ranges"]) != int(before_ranges) + MAX_TASKS:
        raise RuntimeError("checkpoint range delta does not prove exactly the completed 10,000-task backfill")
    if checkpoint["missing_output_ranges"]:
        raise RuntimeError("checkpoint has retained ranges without durable staging output")
    if len(staging_files) != SOURCE_STAGING_FILES:
        raise RuntimeError("staging file count does not match the completed source backfill evidence")
    return {
        "status": "ok",
        "run_id": SOURCE_RUN_ID,
        "tasks_planned": MAX_TASKS,
        "tasks_attempted": MAX_TASKS,
        "tasks_succeeded": MAX_TASKS,
        "tasks_failed": 0,
        "files_written": SOURCE_STAGING_FILES,
        "response_rows": SOURCE_RESPONSE_ROWS,
        "retained_rows": SOURCE_RETAINED_ROWS,
        "discarded_rows": SOURCE_DISCARDED_ROWS,
        "evidence": "Docker completion log plus exact SQLite download_ranges delta and single-run staging count after OOM",
    }


def _assert_conflict_evidence_clean(config: DeribitConfig) -> None:
    root = state_root() / "deribit_options" / f"version={config.version}" / "conflicts"
    reports = sorted(root.glob("*.json")) if root.exists() else []
    if reports:
        raise RuntimeError("prior compacted days have conflict evidence; manual review is required before recovery")


def _load_or_seed_state(config: DeribitConfig, *, staging_files: list[Path]) -> dict[str, Any]:
    path = _recovery_state_path(config)
    state = _read_json(path)
    if state:
        if state.get("source_run_id") != SOURCE_RUN_ID or int(state.get("staging_file_count", -1)) != len(staging_files):
            raise RuntimeError("recovery state does not match retained staging evidence")
        if state.get("status") not in {"running", "ok"}:
            raise RuntimeError(f"recovery state is not resumable from status={state.get('status')!r}")
        return state

    state = {
        "status": "running",
        "recovery_contract_version": RECOVERY_CONTRACT_VERSION,
        "source_run_id": SOURCE_RUN_ID,
        "scope": SOURCE_SCOPE,
        "created_at": utc_now_iso(),
        "staging_file_count": len(staging_files),
        "baseline_completed_days": RECOVERY_BASELINE_COMPLETED_DAYS,
        "completed_days": RECOVERY_BASELINE_COMPLETED_DAYS,
        "last_completed_day": RECOVERY_AFTER_DAY.isoformat(),
        "resume_boundary_evidence": "deribit_compact_day_done progress=1000/1061, conflict_groups=0",
        "runtime": {
            "container_cpus": 2.0,
            "container_memory_mib": 4096,
            "duckdb_memory_limit_mb": RECOVERY_DUCKDB_MEMORY_MB,
            "duckdb_threads": RECOVERY_DUCKDB_THREADS,
        },
    }
    _atomic_json(path, state)
    return state


def _write_state(config: DeribitConfig, state: dict[str, Any]) -> None:
    _atomic_json(_recovery_state_path(config), state)


def _update_source_evidence(config: DeribitConfig, payload: dict[str, Any]) -> None:
    _write_evidence(config, run_id=SOURCE_RUN_ID, scope=SOURCE_SCOPE, payload=payload)


def _block(config: DeribitConfig, *, payload: dict[str, Any], state: dict[str, Any], reason: str) -> int:
    state["status"] = "blocked"
    state["blocked_reason"] = reason
    state["completed_at"] = utc_now_iso()
    _write_state(config, state)
    payload["status"] = "blocked_recovery"
    payload.setdefault("blocked_reasons", []).append(reason)
    payload["completed_at"] = utc_now_iso()
    _update_source_evidence(config, payload)
    print(f"deribit_phase_i_recovery_blocked status=blocked reason={reason}", flush=True)
    return 2


def run_recovery(*, config: DeribitConfig | None = None) -> int:
    """Resume the interrupted cycle without planning or downloading any task."""
    base_config = config or load_deribit_config()
    recovery_config = _recovery_config(base_config)
    _, _, payload = _source_payload(base_config)
    staging_files = _staging_files_for_source(base_config)
    payload["backfill"] = _verified_backfill(base_config, payload, staging_files=staging_files)
    _assert_conflict_evidence_clean(base_config)
    boundary_path = DeribitCompactor(recovery_config)._canonical_path(RECOVERY_AFTER_DAY)
    if not boundary_path.exists():
        raise RuntimeError("logged compact recovery boundary is not atomically published")

    state = _load_or_seed_state(base_config, staging_files=staging_files)
    if state.get("status") == "ok":
        print("deribit_phase_i_recovery_done status=already_ok", flush=True)
        return 0

    try:
        last_completed = date.fromisoformat(str(state["last_completed_day"]))
    except (KeyError, TypeError, ValueError) as exc:
        raise RuntimeError("recovery state has no valid compact checkpoint") from exc

    payload["status"] = "recovery_running"
    payload["recovery"] = {
        "status": "running",
        "started_at": utc_now_iso(),
        "source_run_id": SOURCE_RUN_ID,
        "resume_after_day": last_completed.isoformat(),
        "baseline_completed_days": RECOVERY_BASELINE_COMPLETED_DAYS,
        "staging_file_count": len(staging_files),
        "runtime": state["runtime"],
        "no_download": True,
    }
    _update_source_evidence(base_config, payload)

    pre_validation = DeribitValidator(recovery_config).run()
    payload["recovery"]["pre_compaction_validation"] = pre_validation
    if pre_validation.get("status") != "ok":
        return _block(base_config, payload=payload, state=state, reason="pre-recovery canonical validation is not status=ok")

    def checkpoint_day(item: dict[str, Any]) -> None:
        state["last_completed_day"] = str(item["day"])
        state["completed_days"] = int(state.get("completed_days", RECOVERY_BASELINE_COMPLETED_DAYS)) + 1
        state["last_progress"] = int(state["completed_days"])
        state["remaining_days_planned"] = int(item["days_planned"])
        state["last_output"] = item["output"]
        state["updated_at"] = utc_now_iso()
        _write_state(base_config, state)

    print(
        f"deribit_phase_i_recovery_step_start step=phase_6_compact_only after_day={last_completed.isoformat()} no_download=true",
        flush=True,
    )
    compaction = DeribitCompactor(recovery_config).run(
        after_day=last_completed,
        progress_every=5,
        on_day_compacted=checkpoint_day,
    )
    payload["recovery"]["compaction"] = compaction
    payload["compaction"] = {
        **compaction,
        "baseline_completed_days": RECOVERY_BASELINE_COMPLETED_DAYS,
        "total_days_compacted": int(state.get("completed_days", 0)),
    }
    if compaction.get("status") != "ok" or int(compaction.get("conflict_groups", 0)):
        return _block(base_config, payload=payload, state=state, reason="recovery compaction reported conflicts or non-ok status")
    if int(compaction.get("days_discovered", -1)) != int(state.get("completed_days", -2)):
        return _block(base_config, payload=payload, state=state, reason="recovery compact checkpoint does not cover every discovered staging day")

    print("deribit_phase_i_recovery_step_start step=phase_6_repair_contracts", flush=True)
    contract_repair = DeribitContractsRepair(recovery_config).run(confirm=True)
    payload["contract_repair"] = contract_repair
    if contract_repair.get("status") != "ok":
        return _block(base_config, payload=payload, state=state, reason="contracts repair is not status=ok")

    print("deribit_phase_i_recovery_step_start step=phase_6_validate", flush=True)
    validation = DeribitValidator(recovery_config).run()
    payload["validation"] = validation
    if validation.get("status") != "ok":
        return _block(base_config, payload=payload, state=state, reason="post-compaction validation is not status=ok")

    repair = DeribitRepairPlanner(recovery_config).run(only_unresolved=True, limit=MAX_TASKS)
    payload["repair"] = repair
    if repair.get("status") != "ok":
        return _block(base_config, payload=payload, state=state, reason="unresolved checkpoint repair tasks remain")

    print("deribit_phase_i_recovery_step_start step=phase_6_cleanup", flush=True)
    cleanup = DeribitCleanup(recovery_config).run(confirm=True)
    payload["cleanup"] = cleanup
    if cleanup.get("status") != "ok":
        return _block(base_config, payload=payload, state=state, reason="validated staging cleanup is not status=ok")

    print("deribit_phase_i_recovery_step_start step=phase_6_final_validate", flush=True)
    final_validation = DeribitValidator(recovery_config).run()
    final_repair = DeribitRepairPlanner(recovery_config).run(only_unresolved=True, limit=MAX_TASKS)
    payload["final_validation"] = final_validation
    payload["final_repair"] = final_repair
    payload["checkpoint_after_cycle"] = _checkpoint_snapshot(DeribitCheckpointStore(recovery_config))
    payload["staging_cleanup_manifest_sha256"] = _cleanup_manifest_checksum(recovery_config)
    if final_validation.get("status") != "ok" or final_repair.get("status") != "ok":
        return _block(base_config, payload=payload, state=state, reason="post-cleanup validation or repair gate is not status=ok")

    state["status"] = "ok"
    state["completed_at"] = utc_now_iso()
    state["total_days_compacted"] = int(payload["compaction"]["total_days_compacted"])
    _write_state(base_config, state)
    payload["recovery"]["status"] = "ok"
    payload["recovery"]["completed_at"] = utc_now_iso()
    payload["status"] = "ok"
    payload["completed_at"] = utc_now_iso()
    _update_source_evidence(base_config, payload)
    release_unused_memory()
    print("deribit_phase_i_recovery_done status=ok", flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    if argv:
        raise SystemExit("usage: collectors.deribit_phase_i_recovery")
    load_environment()
    return run_recovery()


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
