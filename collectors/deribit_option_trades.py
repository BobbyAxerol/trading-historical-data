from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import date
from typing import Any

from collectors.common.env import load_environment
from collectors.deribit.checkpoints import DeribitCheckpointStore
from collectors.deribit.cleanup import DeribitCleanup
from collectors.deribit.compact import DeribitCompactor
from collectors.deribit.config import SUPPORTED_VERSION, load_deribit_config
from collectors.deribit.contracts_repair import DeribitContractsRepair
from collectors.deribit.engine import DeribitTradeDownloader, DownloaderOptions, date_boundary_ms
from collectors.deribit.instruments import DeribitInstrumentDiscovery
from collectors.deribit.operations import DeribitOperationsError, storage_report
from collectors.deribit.pilot import DeribitPilotRunner
from collectors.deribit.probe import DeribitApiProbeRunner, ProbeOptions
from collectors.deribit.repair import DeribitRepairPlanner
from collectors.deribit.snapshot_1m import DeribitSnapshot1mCacheBuilder, Snapshot1mCacheOptions
from collectors.deribit.snapshot_5m import DeribitSnapshot5mBuilder, SnapshotBuildOptions
from collectors.deribit.tasks import plan_sequence_tasks
from collectors.deribit.validate import DeribitValidator

RESERVED_COMMANDS = {
    "fit-execution": "Phase 8",
}


def _add_common_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--version", default=SUPPORTED_VERSION)
    parser.add_argument("--config", default=None)
    parser.add_argument("--json", action="store_true")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Deribit BTC options historical data V1 CLI")
    subparsers = parser.add_subparsers(dest="command", required=True)

    init_parser = subparsers.add_parser("init", help="Initialize Phase 0 config paths and SQLite checkpoint schema.")
    _add_common_args(init_parser)

    probe_parser = subparsers.add_parser("probe", help="Run Phase 1 Deribit API behavior probe.")
    _add_common_args(probe_parser)
    probe_parser.add_argument("--sample-instruments", type=int, default=24)
    probe_parser.add_argument("--rate-ramp", action="store_true")
    probe_parser.add_argument("--max-rps", type=float, default=5.0)
    probe_parser.add_argument("--requests-per-rps", type=int, default=2)

    discover_parser = subparsers.add_parser("discover", help="Discover Deribit BTC option instruments and initialize checkpoint state.")
    _add_common_args(discover_parser)

    for command in ("backfill", "sync-once"):
        ingest_parser = subparsers.add_parser(command, help=f"Run Deribit Phase 3 {command} staging downloader.")
        _add_common_args(ingest_parser)
        ingest_parser.add_argument("--max-tasks", type=int, default=1)
        ingest_parser.add_argument("--symbols", default=None, help="Comma-separated instrument names. Default scans checkpoint order.")
        ingest_parser.add_argument("--expiry-start", default=None, help="Optional inclusive instrument expiry lower bound, e.g. 2020-01-01.")
        ingest_parser.add_argument("--expiry-end", default=None, help="Optional inclusive instrument expiry upper bound, e.g. 2022-12-31.")
        ingest_parser.add_argument("--progress-every", type=int, default=25, help="Log progress every N attempted tasks.")
        ingest_parser.add_argument("--run-id", default=None)
        ingest_parser.add_argument("--discover-first", action="store_true")
        ingest_parser.add_argument("--allow-unprobed", action="store_true")
        ingest_parser.add_argument("--allow-blocked-pilot", action="store_true")
        ingest_parser.add_argument("--log-level", default="INFO")

    compact_parser = subparsers.add_parser("compact", help="Compact Deribit staging trades into canonical daily Parquet.")
    _add_common_args(compact_parser)
    compact_parser.add_argument("--max-days", type=int, default=None)
    compact_parser.add_argument("--progress-every", type=int, default=25)
    compact_parser.add_argument("--log-level", default="INFO")

    validate_parser = subparsers.add_parser("validate", help="Validate Deribit coverage ledger and canonical trades.")
    _add_common_args(validate_parser)

    repair_parser = subparsers.add_parser("repair", help="Plan Deribit exact-range repairs for unresolved state.")
    _add_common_args(repair_parser)
    repair_parser.add_argument("--only-unresolved", action="store_true")
    repair_parser.add_argument("--limit", type=int, default=100)

    contracts_repair_parser = subparsers.add_parser("repair-contracts", help="Fill nullable Deribit trade contracts from amount_base / contract_size.")
    _add_common_args(contracts_repair_parser)
    contracts_repair_parser.add_argument("--confirm", action="store_true")

    cleanup_parser = subparsers.add_parser("cleanup", help="Cleanup Deribit staging files after validation passes.")
    _add_common_args(cleanup_parser)
    cleanup_parser.add_argument("--confirm", action="store_true")

    pilot_parser = subparsers.add_parser("pilot", help="Run Deribit Phase 5 benchmark reports and acceptance gate.")
    _add_common_args(pilot_parser)
    pilot_parser.add_argument("--window-days", type=int, default=30)
    pilot_parser.add_argument("--min-rows-per-window", type=int, default=1)

    snapshot_parser = subparsers.add_parser("build-snapshot-5m", help="Build the Phase 7 compact-liquid 5m candidate tape.")
    _add_common_args(snapshot_parser)
    snapshot_parser.add_argument("--start", default=None, help="Optional inclusive UTC day for an offline bounded build (YYYY-MM-DD).")
    snapshot_parser.add_argument("--end", default=None, help="Optional inclusive UTC day for an offline bounded build (YYYY-MM-DD).")
    snapshot_parser.add_argument("--progress-every", type=int, default=25)

    snapshot_1m_parser = subparsers.add_parser(
        "build-snapshot-1m",
        help="Build one bounded Phase 9 near-ATM experimental cache request; never a permanent dataset.",
    )
    _add_common_args(snapshot_1m_parser)
    snapshot_1m_parser.add_argument("--start", default=None, help="Required inclusive UTC day (YYYY-MM-DD).")
    snapshot_1m_parser.add_argument("--end", default=None, help="Required inclusive UTC day (YYYY-MM-DD).")

    snapshot_1m_cleanup_parser = subparsers.add_parser(
        "cleanup-snapshot-1m-cache",
        help="Apply Phase 9 TTL/LRU cleanup only below the disposable snapshot_1m cache root.",
    )
    _add_common_args(snapshot_1m_cleanup_parser)
    snapshot_1m_cleanup_parser.add_argument("--confirm", action="store_true", help="Actually delete eligible cache files.")
    snapshot_1m_cleanup_parser.add_argument("--purge", action="store_true", help="With --confirm, delete all Phase 9 cache Parquet files.")

    report_parser = subparsers.add_parser(
        "storage-report",
        help="Run the read-only Phase 10 frozen-release inventory and operations report.",
    )
    _add_common_args(report_parser)

    for command, phase in RESERVED_COMMANDS.items():
        sub = subparsers.add_parser(command, help=f"Reserved command for {phase}.")
        _add_common_args(sub)
    return parser


def _config_from_args(args: argparse.Namespace):
    return load_deribit_config(args.config, version=args.version)


def _run_init(args: argparse.Namespace) -> dict[str, Any]:
    config = _config_from_args(args)
    summary = DeribitCheckpointStore(config).initialize()
    return {
        "status": "ok",
        "phase": "Phase 0",
        "config_path": str(config.config_path),
        "config_hash": config.config_hash,
        "dataset_version": config.version,
        "currency": config.currency,
        "checkpoint_path": str(summary.path),
        "sqlite_schema_version": summary.schema_version,
        "instrument_states": summary.instrument_states,
        "download_ranges": summary.download_ranges,
        "staging_root": str(config.staging_root),
        "canonical_trades_root": str(config.canonical_trades_root),
        "snapshot_5m_root": str(config.snapshot_5m_root),
    }


def _run_probe(args: argparse.Namespace) -> dict[str, Any]:
    config = _config_from_args(args)
    options = ProbeOptions(
        sample_instruments=max(1, int(args.sample_instruments)),
        rate_ramp=bool(args.rate_ramp),
        max_rps=max(1.0, float(args.max_rps)),
        requests_per_rps=max(1, int(args.requests_per_rps)),
    )
    return DeribitApiProbeRunner(config, options=options).run()


def _run_discover(args: argparse.Namespace) -> dict[str, Any]:
    config = _config_from_args(args)
    result = DeribitInstrumentDiscovery(config).run()
    store = DeribitCheckpointStore(config)
    import pyarrow.parquet as pq

    table = pq.ParquetFile(result.instrument_path).read()
    instruments = table.to_pylist()
    checkpoint_rows = store.upsert_instruments(instruments)
    planned_tasks = len(plan_sequence_tasks(config, store))
    payload = result.as_payload()
    payload["checkpoint_path"] = str(store.path)
    payload["checkpoint_rows_upserted"] = checkpoint_rows
    payload["planned_initial_tasks"] = planned_tasks
    return payload


def _run_downloader(args: argparse.Namespace) -> dict[str, Any]:
    config = _config_from_args(args)
    symbols = _parse_symbols(args.symbols)
    options = DownloaderOptions(
        mode=str(args.command),
        max_tasks=max(1, int(args.max_tasks)),
        symbols=symbols,
        run_id=args.run_id,
        discover_first=bool(args.discover_first) or str(args.command) == "sync-once",
        allow_unprobed=bool(args.allow_unprobed),
        require_pilot_pass=True,
        allow_blocked_pilot=bool(args.allow_blocked_pilot),
        expiry_start_ms=date_boundary_ms(args.expiry_start, end=False),
        expiry_end_ms=date_boundary_ms(args.expiry_end, end=True),
        progress_every=max(1, int(args.progress_every)),
    )
    _configure_logging(args.log_level)
    return DeribitTradeDownloader(config, options=options).run()


def _run_compact(args: argparse.Namespace) -> dict[str, Any]:
    _configure_logging(args.log_level)
    return DeribitCompactor(_config_from_args(args)).run(max_days=args.max_days, progress_every=max(1, int(args.progress_every)))


def _run_validate(args: argparse.Namespace) -> dict[str, Any]:
    return DeribitValidator(_config_from_args(args)).run()


def _run_repair(args: argparse.Namespace) -> dict[str, Any]:
    return DeribitRepairPlanner(_config_from_args(args)).run(only_unresolved=bool(args.only_unresolved), limit=max(1, int(args.limit)))


def _run_contracts_repair(args: argparse.Namespace) -> dict[str, Any]:
    return DeribitContractsRepair(_config_from_args(args)).run(confirm=bool(args.confirm))


def _run_cleanup(args: argparse.Namespace) -> dict[str, Any]:
    return DeribitCleanup(_config_from_args(args)).run(confirm=bool(args.confirm))


def _run_pilot(args: argparse.Namespace) -> dict[str, Any]:
    return DeribitPilotRunner(
        _config_from_args(args),
        window_days=max(1, int(args.window_days)),
        min_rows_per_window=max(1, int(args.min_rows_per_window)),
    ).run()


def _parse_snapshot_day(value: str | None, *, parameter: str) -> date | None:
    if value is None:
        return None
    try:
        return date.fromisoformat(str(value))
    except ValueError as exc:
        raise ValueError(f"{parameter} must be YYYY-MM-DD, got {value!r}") from exc


def _run_snapshot_5m(args: argparse.Namespace) -> dict[str, Any]:
    options = SnapshotBuildOptions(
        start_day=_parse_snapshot_day(args.start, parameter="--start"),
        end_day=_parse_snapshot_day(args.end, parameter="--end"),
        progress_every=max(1, int(args.progress_every)),
    )
    if options.start_day is not None and options.end_day is not None and options.end_day < options.start_day:
        raise ValueError("--end must not precede --start")
    builder = DeribitSnapshot5mBuilder(_config_from_args(args), options=options)
    payload = builder.run()
    payload["validation"] = builder.validate()
    payload["status"] = "ok" if payload["validation"].get("status") == "ok" else "blocked"
    return payload


def _run_snapshot_1m(args: argparse.Namespace) -> dict[str, Any]:
    start_day = _parse_snapshot_day(args.start, parameter="--start")
    end_day = _parse_snapshot_day(args.end, parameter="--end")
    if start_day is None or end_day is None:
        return {
            "status": "blocked",
            "phase": "Phase 9",
            "reason": "build-snapshot-1m requires explicit --start YYYY-MM-DD and --end YYYY-MM-DD",
        }
    if end_day < start_day:
        return {"status": "blocked", "phase": "Phase 9", "reason": "--end must not precede --start"}
    builder = DeribitSnapshot1mCacheBuilder(
        _config_from_args(args),
        options=Snapshot1mCacheOptions(start_day=start_day, end_day=end_day),
    )
    return builder.run()


def _run_snapshot_1m_cleanup(args: argparse.Namespace) -> dict[str, Any]:
    from collectors.deribit.cleanup import DeribitSnapshot1mCacheLifecycle

    if bool(args.purge) and not bool(args.confirm):
        return {
            "status": "blocked",
            "phase": "Phase 9",
            "reason": "cleanup-snapshot-1m-cache --purge requires --confirm",
        }
    return DeribitSnapshot1mCacheLifecycle(_config_from_args(args)).run(
        confirm=bool(args.confirm),
        purge=bool(args.purge),
    )


def _run_storage_report(args: argparse.Namespace) -> dict[str, Any]:
    return storage_report(_config_from_args(args))


def _parse_symbols(value: str | None) -> list[str] | None:
    if value is None:
        return None
    symbols = [item.strip().upper() for item in value.split(",") if item.strip()]
    return symbols or None


def _configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, str(level).upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        force=True,
    )


def _not_implemented(command: str) -> dict[str, Any]:
    return {
        "status": "blocked",
        "command": command,
        "reason": f"{command} is reserved for {RESERVED_COMMANDS[command]} and is not implemented yet.",
    }


def main(argv: list[str] | None = None) -> int:
    # Exact offline runners set all roots explicitly and must not open a
    # project dotenv file merely to build a cache from already-accepted data.
    if os.getenv("PRIMUS_HMD_SKIP_DOTENV") != "1":
        load_environment()
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "init":
        payload = _run_init(args)
        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True))
        else:
            print(f"Deribit {payload['dataset_version']} initialized")
            print(f"config: {payload['config_path']}")
            print(f"checkpoint: {payload['checkpoint_path']}")
        return 0

    if args.command == "probe":
        payload = _run_probe(args)
        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True))
        else:
            print(f"Deribit API probe status: {payload['status']}")
            print(f"report: {DeribitApiProbeRunner(_config_from_args(args)).report_path}")
            print(f"selected_page_size: {payload.get('selected_page_size')}")
            print(f"safe_trade_rps: {payload.get('safe_trade_rps')}")
        return 0

    if args.command == "discover":
        payload = _run_discover(args)
        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True))
        else:
            print(f"Deribit instrument discovery status: {payload['status']}")
            print(f"instruments: {payload['instrument_path']}")
            print(f"checkpoint: {payload['checkpoint_path']}")
            print(f"total_rows: {payload['total_rows']}")
            print(f"planned_initial_tasks: {payload['planned_initial_tasks']}")
        return 0

    if args.command in {"backfill", "sync-once"}:
        payload = _run_downloader(args)
        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True))
        else:
            print(f"Deribit {args.command} status: {payload['status']}")
            print(f"run_id: {payload.get('run_id')}")
            print(f"tasks_attempted: {payload.get('tasks_attempted')}")
            print(f"files_written: {payload.get('files_written')}")
            print(f"retained_rows: {payload.get('retained_rows')}")
        return 0 if payload.get("status") in {"ok", "partial"} else 2

    if args.command in {"compact", "validate", "repair", "repair-contracts", "cleanup"}:
        runners = {
            "compact": _run_compact,
            "validate": _run_validate,
            "repair": _run_repair,
            "repair-contracts": _run_contracts_repair,
            "cleanup": _run_cleanup,
        }
        payload = runners[args.command](args)
        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True))
        else:
            print(f"Deribit {args.command} status: {payload['status']}")
        return 0 if payload.get("status") in {"ok", "warning", "needs_repair"} else 2

    if args.command == "pilot":
        payload = _run_pilot(args)
        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True))
        else:
            print(f"Deribit pilot status: {payload['status']}")
            print(f"summary: {payload.get('pilot_summary_path')}")
        return 0 if payload.get("status") == "ok" else 2

    if args.command == "build-snapshot-5m":
        payload = _run_snapshot_5m(args)
        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True))
        else:
            metrics = payload.get("metrics") or {}
            print(f"Deribit Phase 7 snapshot status: {payload['status']}")
            print(f"snapshot_rows: {metrics.get('output_rows')}")
            print(f"validation: {(payload.get('validation') or {}).get('status')}")
        return 0 if payload.get("status") == "ok" else 2

    if args.command == "build-snapshot-1m":
        payload = _run_snapshot_1m(args)
        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True))
        else:
            print(f"Deribit Phase 9 cache status: {payload['status']}")
            print(f"request_id: {payload.get('request_id')}")
            print(f"cache_root: {payload.get('request_root')}")
        return 0 if payload.get("status") == "ok" else 2

    if args.command == "cleanup-snapshot-1m-cache":
        payload = _run_snapshot_1m_cleanup(args)
        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True))
        else:
            print(f"Deribit Phase 9 cache cleanup status: {payload['status']}")
            print(f"files_deleted: {payload.get('files_deleted')}")
        return 0 if payload.get("status") == "ok" else 2

    if args.command == "storage-report":
        try:
            payload = _run_storage_report(args)
        except (DeribitOperationsError, OSError, ValueError) as exc:
            payload = {
                "phase": "Phase 10",
                "status": "blocked",
                "error_type": type(exc).__name__,
                "error": str(exc),
            }
        if args.json:
            print(json.dumps(payload, indent=2, sort_keys=True))
        else:
            inventory = payload.get("physical_inventory") or {}
            print(f"Deribit Phase 10 operations status: {payload['status']}")
            print(f"raw_rows: {(inventory.get('raw_trades') or {}).get('rows')}")
            print(f"snapshot_rows: {(inventory.get('snapshot_5m') or {}).get('rows')}")
        return 0 if payload.get("status") in {"ok", "pass_with_accepted_waivers"} else 2

    payload = _not_implemented(args.command)
    if args.json:
        print(json.dumps(payload, indent=2, sort_keys=True))
    else:
        print(payload["reason"])
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
