"""Strict, bounded Deribit Phase 6 cycle runner.

The image entrypoint admits only the two fixed scope arguments below. Each
invocation resumes from SQLite, records an atomic per-cycle evidence manifest,
and refuses to compact or delete staging evidence after a partial downloader
result. Neither variant accepts task counts or arbitrary collector arguments.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Final

from collectors.common.env import load_environment, state_root
from collectors.common.manifest import utc_now_iso
from collectors.common.storage import release_unused_memory
from collectors.deribit.checkpoints import DeribitCheckpointStore
from collectors.deribit.cleanup import DeribitCleanup
from collectors.deribit.compact import DeribitCompactor
from collectors.deribit.config import DeribitConfig, load_deribit_config
from collectors.deribit.contracts_repair import DeribitContractsRepair
from collectors.deribit.engine import DeribitTradeDownloader, DownloaderOptions, date_boundary_ms
from collectors.deribit.instruments import instrument_dimension_path
from collectors.deribit.repair import DeribitRepairPlanner
from collectors.deribit.tasks import DownloadTask, plan_sequence_tasks
from collectors.deribit.validate import DeribitValidator


MAX_TASKS: Final = 10000
PROGRESS_EVERY: Final = 25
SCOPES: Final = ("2022", "full")


def _downloader_options(scope: str, *, run_id: str) -> DownloaderOptions:
    if scope not in SCOPES:
        raise ValueError(f"unsupported Phase 6 scope: {scope}")
    expiry_end_ms = None
    if scope == "2022":
        expiry_end_ms = date_boundary_ms("2022-12-31", end=True)
    return DownloaderOptions(
        mode="backfill",
        max_tasks=MAX_TASKS,
        run_id=run_id,
        require_pilot_pass=True,
        expiry_end_ms=expiry_end_ms,
        progress_every=PROGRESS_EVERY,
    )


def _cycle_run_id(scope: str) -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"phase-i-{scope}-{stamp}"


def _read_json(path: Path) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return {}
    return payload if isinstance(payload, dict) else {}


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True, default=str) + "\n")
    os.replace(tmp, path)


def _cycle_paths(config: DeribitConfig, run_id: str, scope: str) -> tuple[Path, Path]:
    root = state_root() / "deribit_options" / f"version={config.version}" / "phase_i_cycles"
    return root / f"{run_id}.json", root / f"latest_{scope}.json"


def _write_evidence(config: DeribitConfig, *, run_id: str, scope: str, payload: dict[str, Any]) -> str:
    evidence_path, latest_path = _cycle_paths(config, run_id, scope)
    _atomic_json(evidence_path, payload)
    _atomic_json(latest_path, payload)
    return str(evidence_path)


def _checkpoint_snapshot(store: DeribitCheckpointStore) -> dict[str, Any]:
    summary = store.summary()
    with store.connect() as con:
        status_counts = {
            str(row[0]): int(row[1])
            for row in con.execute("SELECT status, COUNT(*) FROM instrument_state GROUP BY status ORDER BY status").fetchall()
        }
        missing_outputs = int(
            con.execute(
                """
                SELECT COUNT(*)
                FROM download_ranges
                WHERE retained_trade_count > 0
                  AND (output_file IS NULL OR output_file = '')
                """
            ).fetchone()[0]
        )
    return {
        "sqlite_schema_version": summary.schema_version,
        "instrument_states": summary.instrument_states,
        "download_ranges": summary.download_ranges,
        "status_counts": status_counts,
        "retryable_instruments": status_counts.get("RETRYABLE_ERROR", 0),
        "dead_letter_instruments": status_counts.get("DEAD_LETTER", 0),
        "missing_output_ranges": missing_outputs,
    }


def _probe_path(config: DeribitConfig) -> Path:
    return state_root() / "deribit_options" / f"version={config.version}" / "api_probe_report.json"


def _pilot_path(config: DeribitConfig) -> Path:
    return state_root() / "deribit_options" / f"version={config.version}" / "pilot_summary.json"


def _selected_page_size(config: DeribitConfig, probe: dict[str, Any]) -> int:
    selected = int(probe.get("selected_page_size") or config.raw["api"].get("chunk_size", 5000))
    maximum = int(config.raw["api"].get("max_supported_chunk_size", selected))
    return max(1, min(selected, maximum))


def _task_preview(tasks: list[DownloadTask]) -> dict[str, Any]:
    by_status: dict[str, int] = {}
    for task in tasks:
        by_status[task.status] = by_status.get(task.status, 0) + 1
    return {
        "planned_tasks": len(tasks),
        "status_counts": dict(sorted(by_status.items())),
        "first_tasks": [
            {
                "instrument_name": task.instrument_name,
                "start_seq": task.start_seq,
                "end_seq": task.end_seq,
                "status": task.status,
            }
            for task in tasks[:25]
        ],
    }


def _preflight(
    config: DeribitConfig,
    store: DeribitCheckpointStore,
    *,
    scope: str,
) -> tuple[dict[str, Any], list[DownloadTask], list[str]]:
    probe = _read_json(_probe_path(config))
    pilot = _read_json(_pilot_path(config))
    validation = DeribitValidator(config).run()
    repair = DeribitRepairPlanner(config).run(only_unresolved=True, limit=MAX_TASKS)
    checkpoint = _checkpoint_snapshot(store)
    options = _downloader_options(scope, run_id="preflight")
    scope_blockers: list[str] = []
    symbols: list[str] | None = None
    if options.expiry_end_ms is not None:
        dimension_path = instrument_dimension_path(config)
        if not dimension_path.exists():
            scope_blockers.append("instrument dimension is missing for expiry-bounded scope")
        else:
            import pyarrow.parquet as pq

            symbols = sorted(
                str(row["instrument_name"]).upper()
                for row in pq.ParquetFile(dimension_path).read().to_pylist()
                if row.get("expiry_timestamp_ms") is not None
                and int(row["expiry_timestamp_ms"]) <= options.expiry_end_ms
            )
    tasks = plan_sequence_tasks(
        config,
        store,
        limit=MAX_TASKS,
        symbols=symbols,
        chunk_size=_selected_page_size(config, probe),
    )

    blockers = scope_blockers
    if probe.get("production_backfill_allowed") is not True:
        blockers.append("api probe does not allow production backfill")
    if pilot.get("status") != "ok":
        blockers.append("Phase 5 pilot is not status=ok")
    if validation.get("status") != "ok":
        blockers.append("pre-batch canonical validation is not status=ok")
    if checkpoint["missing_output_ranges"]:
        blockers.append("checkpoint has retained ranges without durable staging output")
    if checkpoint["dead_letter_instruments"]:
        blockers.append("checkpoint has DEAD_LETTER instruments requiring operator repair")
    return {
        "probe": {
            "status": probe.get("status"),
            "production_backfill_allowed": probe.get("production_backfill_allowed"),
            "selected_page_size": probe.get("selected_page_size"),
            "safe_trade_rps": probe.get("safe_trade_rps"),
        },
        "pilot": {"status": pilot.get("status")},
        "validation": validation,
        "repair": repair,
        "checkpoint": checkpoint,
        "task_selection": _task_preview(tasks),
    }, tasks, blockers


def _cleanup_manifest_checksum(config: DeribitConfig) -> str | None:
    path = config.checkpoint_path.parent / "staging_cleanup_manifest.json"
    if not path.exists():
        return None
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _block(
    config: DeribitConfig,
    *,
    run_id: str,
    scope: str,
    payload: dict[str, Any],
    status: str,
    reason: str,
) -> int:
    payload["status"] = status
    payload.setdefault("blocked_reasons", []).append(reason)
    payload["completed_at"] = utc_now_iso()
    _write_evidence(config, run_id=run_id, scope=scope, payload=payload)
    print(f"deribit_phase_i_cycle_blocked scope={scope} status={status} reason={reason}", flush=True)
    return 2


def run_cycle(scope: str, *, config: DeribitConfig | None = None, run_id: str | None = None) -> int:
    if scope not in SCOPES:
        raise ValueError(f"unsupported Phase 6 scope: {scope}")
    active_config = config or load_deribit_config()
    active_run_id = run_id or _cycle_run_id(scope)
    store = DeribitCheckpointStore(active_config)
    store.initialize()
    payload: dict[str, Any] = {
        "status": "running",
        "phase": "Phase 6",
        "cycle_contract_version": 1,
        "run_id": active_run_id,
        "scope": scope,
        "max_tasks": MAX_TASKS,
        "created_at": utc_now_iso(),
        "config_hash": active_config.config_hash,
        "consumer_release_manifest_promoted": False,
        "trust_scope": "validated_checkpointed_partial_canonical_not_consumer_release",
    }

    preflight, tasks, blockers = _preflight(active_config, store, scope=scope)
    payload["preflight"] = preflight
    payload["evidence_path"] = _write_evidence(active_config, run_id=active_run_id, scope=scope, payload=payload)
    if blockers:
        return _block(
            active_config,
            run_id=active_run_id,
            scope=scope,
            payload=payload,
            status="blocked_preflight",
            reason="; ".join(blockers),
        )
    if not tasks:
        payload["status"] = "complete_no_remaining_tasks"
        payload["completed_at"] = utc_now_iso()
        _write_evidence(active_config, run_id=active_run_id, scope=scope, payload=payload)
        print(f"deribit_phase_i_cycle_done scope={scope} status=complete_no_remaining_tasks", flush=True)
        return 0

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        force=True,
    )
    print(f"deribit_phase_i_step_start scope={scope} step=phase_6_backfill max_tasks={MAX_TASKS}", flush=True)
    backfill = DeribitTradeDownloader(
        active_config,
        store=store,
        options=_downloader_options(scope, run_id=active_run_id),
    ).run()
    payload["backfill"] = backfill
    payload["checkpoint_after_backfill"] = _checkpoint_snapshot(store)
    if backfill.get("status") != "ok":
        # Successful staging files deliberately remain on disk. The next
        # reviewed run reuses the checkpoint and prioritizes RETRYABLE_ERROR;
        # it cannot compact or delete evidence from a partial download.
        return _block(
            active_config,
            run_id=active_run_id,
            scope=scope,
            payload=payload,
            status="blocked_backfill",
            reason=f"backfill status={backfill.get('status')}; staging retained for retry-first resume",
        )

    print(f"deribit_phase_i_step_start scope={scope} step=phase_6_compact", flush=True)
    compaction = DeribitCompactor(active_config).run(progress_every=PROGRESS_EVERY)
    payload["compaction"] = compaction
    if compaction.get("status") != "ok" or int(compaction.get("conflict_groups", 0)):
        return _block(
            active_config,
            run_id=active_run_id,
            scope=scope,
            payload=payload,
            status="blocked_compaction",
            reason="compaction reported conflicts or non-ok status; staging retained",
        )

    print(f"deribit_phase_i_step_start scope={scope} step=phase_6_repair_contracts", flush=True)
    contract_repair = DeribitContractsRepair(active_config).run(confirm=True)
    payload["contract_repair"] = contract_repair
    if contract_repair.get("status") != "ok":
        return _block(
            active_config,
            run_id=active_run_id,
            scope=scope,
            payload=payload,
            status="blocked_contract_repair",
            reason="contracts repair is not status=ok",
        )

    print(f"deribit_phase_i_step_start scope={scope} step=phase_6_validate", flush=True)
    validation = DeribitValidator(active_config).run()
    payload["validation"] = validation
    if validation.get("status") != "ok":
        return _block(
            active_config,
            run_id=active_run_id,
            scope=scope,
            payload=payload,
            status="blocked_validation",
            reason="post-compaction validation is not status=ok",
        )

    repair = DeribitRepairPlanner(active_config).run(only_unresolved=True, limit=MAX_TASKS)
    payload["repair"] = repair
    if repair.get("status") != "ok":
        return _block(
            active_config,
            run_id=active_run_id,
            scope=scope,
            payload=payload,
            status="blocked_repair",
            reason="unresolved checkpoint repair tasks remain; staging retained",
        )

    print(f"deribit_phase_i_step_start scope={scope} step=phase_6_cleanup", flush=True)
    cleanup = DeribitCleanup(active_config).run(confirm=True)
    payload["cleanup"] = cleanup
    if cleanup.get("status") != "ok":
        return _block(
            active_config,
            run_id=active_run_id,
            scope=scope,
            payload=payload,
            status="blocked_cleanup",
            reason="validated staging cleanup is not status=ok",
        )

    print(f"deribit_phase_i_step_start scope={scope} step=phase_6_final_validate", flush=True)
    final_validation = DeribitValidator(active_config).run()
    final_repair = DeribitRepairPlanner(active_config).run(only_unresolved=True, limit=MAX_TASKS)
    payload["final_validation"] = final_validation
    payload["final_repair"] = final_repair
    payload["checkpoint_after_cycle"] = _checkpoint_snapshot(store)
    payload["staging_cleanup_manifest_sha256"] = _cleanup_manifest_checksum(active_config)
    if final_validation.get("status") != "ok" or final_repair.get("status") != "ok":
        return _block(
            active_config,
            run_id=active_run_id,
            scope=scope,
            payload=payload,
            status="blocked_final_validation",
            reason="post-cleanup validation or repair gate is not status=ok",
        )

    payload["status"] = "ok"
    payload["completed_at"] = utc_now_iso()
    _write_evidence(active_config, run_id=active_run_id, scope=scope, payload=payload)
    release_unused_memory()
    print(f"deribit_phase_i_cycle_done scope={scope} status=ok", flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    if not argv or len(argv) != 2 or argv[0] != "--scope" or argv[1] not in SCOPES:
        raise SystemExit("usage: collectors.deribit_phase_i_cycle --scope {2022|full}")
    load_environment()
    return run_cycle(argv[1])


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main(sys.argv[1:]))
