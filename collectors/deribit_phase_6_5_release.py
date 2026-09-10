"""Strict, offline-only Phase 6.5 release gate for Deribit canonical trades.

This module deliberately has no source API client, collector command, Docker
dependency, or Parquet writer.  It verifies the final Phase 6 evidence and
existing canonical Parquet, then atomically adds the one raw-trades dataset
contract to the accepted storage manifest.
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import re
import sys
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from collectors.deribit.schema import SCHEMA_VERSION, canonical_trade_schema
from storage_manifest import read_release_manifest, release_manifest_path, write_release_manifest


TRADE_DATASET_ID = "deribit_btc_options_v1_compact_liquid"
TRADE_ROOT_RELATIVE = Path("storage/options/deribit/trades/version=v1/currency=BTC")
FINAL_PHASE_6_EVIDENCE_RELATIVE = Path(
    "state/deribit_options/version=v1/phase_i_cycles/phase-i-full-20260901T045910Z.json"
)
PHASE_6_5_EVIDENCE_RELATIVE = Path("state/deribit_options/version=v1/phase_6_5_raw_trades_release.json")
PARTITION_LAYOUT_VERSION = "hive-currency-year-month-day-v1"
LOADER_CONTRACT_VERSION = "hmd-loader-v1"
_COMMIT_RE = re.compile(r"^[0-9a-f]{7,64}$")
_TAG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]*$")


class Phase65ReleaseError(RuntimeError):
    """The raw-trades consumer release cannot be safely promoted."""


@dataclass(frozen=True)
class ReleaseIdentity:
    """Immutable code/wheel identity recorded beside the storage contract."""

    git_commit: str
    git_tag: str
    wheel_path: Path

    def validated(self) -> "ReleaseIdentity":
        if not _COMMIT_RE.fullmatch(self.git_commit):
            raise Phase65ReleaseError("release git commit must be a lowercase hexadecimal commit ID")
        if not _TAG_RE.fullmatch(self.git_tag):
            raise Phase65ReleaseError("release git tag contains unsupported characters")
        wheel_path = self.wheel_path.resolve()
        if wheel_path.suffix != ".whl" or not wheel_path.is_file():
            raise Phase65ReleaseError(f"approved reader wheel is missing or invalid: {wheel_path}")
        return ReleaseIdentity(git_commit=self.git_commit, git_tag=self.git_tag, wheel_path=wheel_path)


def _utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _json_read(path: Path, *, label: str) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise Phase65ReleaseError(f"missing {label}: {path}") from exc
    except json.JSONDecodeError as exc:
        raise Phase65ReleaseError(f"invalid JSON in {label}: {path}: {exc}") from exc
    if not isinstance(payload, dict):
        raise Phase65ReleaseError(f"{label} must contain a JSON object: {path}")
    return payload


def _require_ok(payload: dict[str, Any], key: str) -> dict[str, Any]:
    item = payload.get(key)
    if not isinstance(item, dict) or item.get("status") != "ok":
        raise Phase65ReleaseError(f"Phase 6 evidence {key!r} is not status=ok")
    return item


def _validate_final_phase_6_evidence(payload: dict[str, Any]) -> dict[str, Any]:
    if payload.get("phase") != "Phase 6" or payload.get("status") != "ok":
        raise Phase65ReleaseError("selected final evidence is not a successful Phase 6 cycle")
    for key in ("backfill", "compaction", "contract_repair", "repair", "cleanup", "final_validation"):
        _require_ok(payload, key)

    final_validation = _require_ok(payload, "final_validation")
    if int(final_validation.get("canonical_rows", 0)) <= 0:
        raise Phase65ReleaseError("Phase 6 final validation has no canonical rows")
    if int(final_validation.get("canonical_files", 0)) <= 0:
        raise Phase65ReleaseError("Phase 6 final validation has no canonical files")
    if int(final_validation.get("duplicate_keys", -1)) != 0:
        raise Phase65ReleaseError("Phase 6 final validation reports duplicate canonical trade keys")
    for key in ("acquisition_errors", "canonical_errors", "warnings"):
        value = final_validation.get(key)
        if not isinstance(value, list) or value:
            raise Phase65ReleaseError(f"Phase 6 final validation {key} is not an empty list")

    checkpoint = payload.get("checkpoint_after_cycle")
    if not isinstance(checkpoint, dict):
        raise Phase65ReleaseError("Phase 6 evidence lacks checkpoint_after_cycle")
    for key in ("dead_letter_instruments", "missing_output_ranges", "retryable_instruments"):
        if int(checkpoint.get(key, -1)) != 0:
            raise Phase65ReleaseError(f"Phase 6 checkpoint reports {key}={checkpoint.get(key)!r}")
    return final_validation


def _canonical_trade_schema_types() -> list[tuple[str, str]]:
    return [(field.name, str(field.type)) for field in canonical_trade_schema()]


def _parquet_files(trade_root: Path) -> list[Path]:
    files = sorted(path for path in trade_root.rglob("*.parquet") if path.is_file() and not path.name.endswith(".tmp"))
    if not files:
        raise Phase65ReleaseError(f"no canonical trade Parquet files found under {trade_root}")
    return files


def _verify_parquet_schemas(files: list[Path]) -> None:
    expected = _canonical_trade_schema_types()
    for path in files:
        actual = [(field.name, str(field.type)) for field in pq.ParquetFile(path).schema_arrow]
        if actual != expected:
            raise Phase65ReleaseError(f"canonical schema mismatch in {path}: expected {expected!r}, got {actual!r}")


def _scan_canonical_trade_stats(files: list[Path]) -> dict[str, Any]:
    con = duckdb.connect(database=":memory:")
    try:
        con.execute("SET threads = 8")
        con.execute("SET memory_limit = '2GB'")
        con.execute("SET preserve_insertion_order = false")
        con.execute("SET TimeZone = 'UTC'")
        row = con.execute(
            """
            WITH raw AS (
              SELECT
                timestamp_ms,
                instrument_id,
                trade_seq,
                CAST(to_timestamp(timestamp_ms / 1000.0) AS DATE) AS trade_date,
                make_date(CAST(year AS BIGINT), CAST(month AS BIGINT), CAST(day AS BIGINT)) AS partition_date
              FROM read_parquet(?, hive_partitioning=true)
            )
            SELECT
              count(*) AS rows,
              count(*) - count(DISTINCT (instrument_id, trade_seq)) AS duplicate_keys,
              min(timestamp_ms) AS min_timestamp_ms,
              max(timestamp_ms) AS max_timestamp_ms,
              min(partition_date) AS min_partition_date,
              max(partition_date) AS max_partition_date,
              count(*) FILTER (WHERE trade_date != partition_date) AS partition_timestamp_mismatches
            FROM raw
            """,
            [[str(path) for path in files]],
        ).fetchone()
    finally:
        con.close()
    if row is None or row[0] is None:
        raise Phase65ReleaseError("canonical trade statistics query returned no rows")
    return {
        "rows": int(row[0]),
        "duplicate_keys": int(row[1]),
        "min_timestamp_ms": int(row[2]),
        "max_timestamp_ms": int(row[3]),
        "min_timestamp_utc": datetime.fromtimestamp(int(row[2]) / 1000, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
        "max_timestamp_utc": datetime.fromtimestamp(int(row[3]) / 1000, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
        "min_partition_date": str(row[4]),
        "max_partition_date": str(row[5]),
        "partition_timestamp_mismatches": int(row[6]),
        "duckdb": {
            "threads": 8,
            "memory_limit": "2GB",
            "preserve_insertion_order": False,
            "hive_partitioning": True,
        },
    }


def preflight_raw_trades_release(runtime_root: str | Path) -> dict[str, Any]:
    """Read-only integrity gate for the exact frozen Phase 6 trade tape."""

    runtime = Path(runtime_root).resolve()
    evidence_path = runtime / FINAL_PHASE_6_EVIDENCE_RELATIVE
    final_evidence = _json_read(evidence_path, label="final Phase 6 evidence")
    final_validation = _validate_final_phase_6_evidence(final_evidence)

    files = _parquet_files(runtime / TRADE_ROOT_RELATIVE)
    _verify_parquet_schemas(files)
    stats = _scan_canonical_trade_stats(files)
    if len(files) != int(final_validation["canonical_files"]):
        raise Phase65ReleaseError(
            f"canonical file count differs from final Phase 6 evidence: {len(files)} != {final_validation['canonical_files']}"
        )
    if stats["rows"] != int(final_validation["canonical_rows"]):
        raise Phase65ReleaseError(
            f"canonical row count differs from final Phase 6 evidence: {stats['rows']} != {final_validation['canonical_rows']}"
        )
    if stats["duplicate_keys"] != 0 or stats["partition_timestamp_mismatches"] != 0:
        raise Phase65ReleaseError(
            "canonical trade preflight found duplicate keys or timestamp/partition mismatches: "
            f"duplicates={stats['duplicate_keys']}, partition_mismatches={stats['partition_timestamp_mismatches']}"
        )

    return {
        "phase": "Phase 6.5",
        "status": "ok",
        "checked_at": _utc_now(),
        "runtime_root": str(runtime),
        "source_phase_6": {
            "evidence_relative_path": str(FINAL_PHASE_6_EVIDENCE_RELATIVE),
            "evidence_sha256": _sha256(evidence_path),
            "run_id": final_evidence.get("run_id"),
            "completed_at": final_evidence.get("completed_at"),
            "final_validation": {
                "canonical_rows": int(final_validation["canonical_rows"]),
                "canonical_files": int(final_validation["canonical_files"]),
                "duplicate_keys": int(final_validation["duplicate_keys"]),
            },
        },
        "raw_trades": {
            "dataset_id": TRADE_DATASET_ID,
            "canonical_components": ["options/deribit/trades/version=v1/currency=BTC"],
            "canonical_schema_version": SCHEMA_VERSION,
            "partition_layout_version": PARTITION_LAYOUT_VERSION,
            "schema_files_verified": len(files),
            **stats,
        },
    }


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.stem}-", suffix=".json", dir=path.parent)
    try:
        os.fchmod(descriptor, 0o640)
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise


def _raw_trade_dataset(preflight: dict[str, Any], identity: ReleaseIdentity) -> dict[str, Any]:
    raw = preflight["raw_trades"]
    return {
        "dataset_id": TRADE_DATASET_ID,
        "canonical_components": list(raw["canonical_components"]),
        "canonical_schema_version": SCHEMA_VERSION,
        "partition_layout_version": PARTITION_LAYOUT_VERSION,
        "supported_loader_contract_versions": [LOADER_CONTRACT_VERSION],
        "source_report_reference": str(FINAL_PHASE_6_EVIDENCE_RELATIVE),
        "availability": "frozen_canonical_raw_trade_events",
        "coverage": {
            "min_timestamp_utc": raw["min_timestamp_utc"],
            "max_timestamp_utc": raw["max_timestamp_utc"],
            "min_partition_date": raw["min_partition_date"],
            "max_partition_date": raw["max_partition_date"],
            "live_tail": False,
        },
        "query_contract": {
            "currency": "BTC",
            "version": "v1",
            "requires_start_date": True,
            "requires_end_date": True,
            "default_max_query_days": 31,
            "hard_max_query_days": 366,
            "instrument_filter": "numeric instrument_id only",
            "unsupported_filters": ["option_type", "dte_min", "dte_max"],
        },
        "reader_release": {
            "git_commit": identity.git_commit,
            "git_tag": identity.git_tag,
            "wheel_filename": identity.wheel_path.name,
            "wheel_sha256": _sha256(identity.wheel_path),
        },
    }


def _same_raw_dataset(existing: dict[str, Any], expected: dict[str, Any]) -> bool:
    compared_keys = (
        "dataset_id",
        "canonical_components",
        "canonical_schema_version",
        "partition_layout_version",
        "supported_loader_contract_versions",
        "source_report_reference",
        "availability",
        "coverage",
        "query_contract",
        "reader_release",
    )
    return all(existing.get(key) == expected.get(key) for key in compared_keys)


def promote_raw_trades_release(runtime_root: str | Path, identity: ReleaseIdentity) -> dict[str, Any]:
    """Run the preflight and atomically promote precisely one raw dataset."""

    identity = identity.validated()
    runtime = Path(runtime_root).resolve()
    preflight = preflight_raw_trades_release(runtime)
    storage_root = runtime / "storage"
    manifest_path = release_manifest_path(storage_root)
    if not manifest_path.is_file():
        raise Phase65ReleaseError(f"cannot promote raw trades without an existing accepted manifest: {manifest_path}")
    prior_manifest = read_release_manifest(storage_root)
    if prior_manifest.get("status") != "pass":
        raise Phase65ReleaseError(f"cannot promote into a non-accepted manifest: status={prior_manifest.get('status')!r}")
    prior_manifest_sha256 = _sha256(manifest_path)
    expected_dataset = _raw_trade_dataset(preflight, identity)
    existing = next((item for item in prior_manifest["datasets"] if item["dataset_id"] == TRADE_DATASET_ID), None)

    idempotent = False
    if existing is not None:
        if not _same_raw_dataset(existing, expected_dataset):
            raise Phase65ReleaseError("raw-trades dataset is already declared with a different release identity or contract")
        idempotent = True
        final_manifest_sha256 = prior_manifest_sha256
    else:
        promoted = copy.deepcopy(prior_manifest)
        promoted["git"] = {"commit": identity.git_commit, "tag": identity.git_tag}
        promoted["updated_at"] = _utc_now()
        promoted["status_reason"] = (
            "Accepted non-Deribit datasets plus the frozen, validated Deribit BTC canonical raw-trade release; "
            "Deribit snapshots, overlay, live tail, and derived data remain excluded."
        )
        artifacts = promoted.setdefault("artifacts", {})
        if not isinstance(artifacts, dict):
            raise Phase65ReleaseError("existing release manifest artifacts field must be an object")
        artifacts.update(
            {
                "reader_package": "primus-historical-market-data==0.1.0rc4",
                "reader_source_commit": identity.git_commit,
                "reader_wheel": identity.wheel_path.name,
                "reader_wheel_sha256": _sha256(identity.wheel_path),
                "release_tag": identity.git_tag,
                "deribit_phase_6_final_evidence_sha256": preflight["source_phase_6"]["evidence_sha256"],
            }
        )
        exclusions = promoted.setdefault("exclusions", {})
        if not isinstance(exclusions, dict):
            raise Phase65ReleaseError("existing release manifest exclusions field must be an object")
        exclusions["deribit"] = (
            "Only frozen canonical BTC raw trade events are released. Snapshot_5m, overlay, execution proxy, "
            "experimental 1m cache, live tail, and all future Deribit versions remain excluded."
        )
        promoted["phase_6_5_deribit_raw_trades"] = {
            "accepted_at": _utc_now(),
            "source_phase_6_evidence": str(FINAL_PHASE_6_EVIDENCE_RELATIVE),
            "source_phase_6_evidence_sha256": preflight["source_phase_6"]["evidence_sha256"],
            "previous_manifest_sha256": prior_manifest_sha256,
            "release_evidence": str(PHASE_6_5_EVIDENCE_RELATIVE),
            "scope": "Frozen canonical BTC compact-liquid raw trade events only; no live tail or derived option dataset.",
        }
        promoted["datasets"].append(expected_dataset)
        write_release_manifest(storage_root, promoted)
        final_manifest_sha256 = _sha256(manifest_path)
        verified = read_release_manifest(storage_root)
        verified_dataset = next((item for item in verified["datasets"] if item["dataset_id"] == TRADE_DATASET_ID), None)
        if not isinstance(verified_dataset, dict) or not _same_raw_dataset(verified_dataset, expected_dataset):
            raise Phase65ReleaseError("atomic manifest write completed but the raw-trades contract did not verify")

    release_evidence = {
        **preflight,
        "status": "ok",
        "promoted_at": _utc_now(),
        "manifest": {
            "relative_path": "storage/_primus_metadata/release_manifest.json",
            "previous_sha256": prior_manifest_sha256,
            "current_sha256": final_manifest_sha256,
            "atomic_writer": "storage_manifest.write_release_manifest",
            "idempotent": idempotent,
        },
        "reader_release": expected_dataset["reader_release"],
        "non_goals": [
            "No Deribit API call",
            "No canonical/staging Parquet write",
            "No snapshot, overlay, execution proxy, cache, or live-tail release",
        ],
    }
    _atomic_json(runtime / PHASE_6_5_EVIDENCE_RELATIVE, release_evidence)
    return release_evidence


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-root", required=True, help="Dedicated /srv/primus/historical-market-data runtime root")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("check", help="Read-only Phase 6.5 preflight; prints JSON and writes nothing")
    promote = subparsers.add_parser("promote", help="Atomically publish the approved raw-trades release")
    promote.add_argument("--git-commit", required=True)
    promote.add_argument("--git-tag", required=True)
    promote.add_argument("--wheel", required=True, type=Path)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "check":
            result = preflight_raw_trades_release(args.runtime_root)
        else:
            result = promote_raw_trades_release(
                args.runtime_root,
                ReleaseIdentity(git_commit=args.git_commit, git_tag=args.git_tag, wheel_path=args.wheel),
            )
    except (Phase65ReleaseError, OSError, ValueError, duckdb.Error) as exc:
        print(f"Phase 6.5 raw-trades release: blocked: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
