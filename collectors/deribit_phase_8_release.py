"""Exact offline release gate for the accepted Deribit Phase 8 reader surface.

It does not collect, compact, repair, cache, or rewrite market data.  After
verifying the frozen Phase 7 evidence plus immutable snapshot/dimension
inventory, it atomically adds only the Phase 8 snapshot, held-overlay, and
on-load execution-proxy contracts to the existing accepted manifest.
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

import pyarrow.parquet as pq

from collectors.deribit.schema import instrument_schema, snapshot_5m_schema
from storage_manifest import assert_loader_compatible, read_release_manifest, release_manifest_path, write_release_manifest


RAW_DATASET_ID = "deribit_btc_options_v1_compact_liquid"
SNAPSHOT_DATASET_ID = "deribit_btc_options_v1_snapshot_5m"
OVERLAY_DATASET_ID = "deribit_btc_options_v1_overlay_5m"
EXECUTION_PROXY_DATASET_ID = "deribit_btc_options_v1_execution_proxy_5m"
LOADER_CONTRACT_VERSION = "hmd-loader-v1"
SNAPSHOT_ROOT_RELATIVE = Path("storage/options/deribit/snapshot_5m/version=v1/currency=BTC")
DIMENSION_RELATIVE = Path("storage/options/deribit/instruments/version=v1/instruments.parquet")
PHASE_7_EVIDENCE_RELATIVE = Path("state/deribit_options/version=v1/phase_7_candidate_tape.json")
PHASE_8_EVIDENCE_RELATIVE = Path("state/deribit_options/version=v1/phase_8_quantbt_adapter_release.json")
PARTITION_LAYOUT_VERSION = "hive-currency-year-month-day-v1"
_COMMIT_RE = re.compile(r"^[0-9a-f]{7,64}$")
_TAG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]*$")


class Phase8ReleaseError(RuntimeError):
    """The Phase 8 reader release cannot safely be published."""


@dataclass(frozen=True)
class Phase8ReleaseIdentity:
    git_commit: str
    git_tag: str
    wheel_path: Path

    def validated(self) -> "Phase8ReleaseIdentity":
        if not _COMMIT_RE.fullmatch(self.git_commit):
            raise Phase8ReleaseError("release git commit must be a lowercase hexadecimal commit ID")
        if not _TAG_RE.fullmatch(self.git_tag):
            raise Phase8ReleaseError("release git tag contains unsupported characters")
        wheel = self.wheel_path.resolve()
        if wheel.suffix != ".whl" or not wheel.is_file():
            raise Phase8ReleaseError(f"approved Phase 8 reader wheel is missing or invalid: {wheel}")
        return Phase8ReleaseIdentity(git_commit=self.git_commit, git_tag=self.git_tag, wheel_path=wheel)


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
        raise Phase8ReleaseError(f"missing {label}: {path}") from exc
    except json.JSONDecodeError as exc:
        raise Phase8ReleaseError(f"invalid JSON in {label}: {path}: {exc}") from exc
    if not isinstance(payload, dict):
        raise Phase8ReleaseError(f"{label} must contain a JSON object: {path}")
    return payload


def _schema_types(schema) -> list[tuple[str, str]]:
    return [(field.name, str(field.type)) for field in schema]


def _iso_ms(value: int) -> str:
    return datetime.fromtimestamp(int(value) / 1000.0, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def _validate_phase_7_evidence(payload: dict[str, Any]) -> dict[str, Any]:
    if payload.get("phase") != "Phase 7" or payload.get("status") != "ok":
        raise Phase8ReleaseError("source evidence is not an accepted Phase 7 result")
    build = payload.get("build")
    validation = payload.get("validation")
    if not isinstance(build, dict) or build.get("status") != "ok":
        raise Phase8ReleaseError("Phase 7 build evidence is not status=ok")
    if not isinstance(validation, dict) or validation.get("status") != "ok":
        raise Phase8ReleaseError("Phase 7 validation evidence is not status=ok")
    if validation.get("errors") not in ([], None):
        raise Phase8ReleaseError("Phase 7 validation contains errors")
    stats = validation.get("stats")
    if not isinstance(stats, dict):
        raise Phase8ReleaseError("Phase 7 validation lacks snapshot statistics")
    if int(stats.get("rows", 0)) <= 0 or int(validation.get("snapshot_files", 0)) <= 0:
        raise Phase8ReleaseError("Phase 7 validation reports no snapshot rows/files")
    for key in (
        "duplicate_keys",
        "missing_dimension_rows",
        "post_expiry_rows",
        "off_grid_rows",
        "ambiguous_mark_source_rows",
        "invalid_entry_eligible_rows",
        "invalid_iv_rows",
        "negative_activity_rows",
        "negative_mark_rows",
    ):
        if int(stats.get(key, -1)) != 0:
            raise Phase8ReleaseError(f"Phase 7 validation {key} is not zero")
    if int(stats.get("max_rows_per_timestamp", 65)) > 64 or int(stats.get("max_expiries_per_timestamp", 8)) > 7:
        raise Phase8ReleaseError("Phase 7 validation exceeds hard candidate-tape caps")
    return stats


def _snapshot_files(root: Path) -> list[Path]:
    files = sorted(path for path in root.rglob("*.parquet") if path.is_file() and not path.name.endswith(".tmp"))
    if not files:
        raise Phase8ReleaseError(f"no Phase 7 snapshot Parquet files under {root}")
    return files


def _verify_snapshot_inventory(files: list[Path], *, expected_rows: int, expected_bytes: int, expected_files: int) -> dict[str, int]:
    expected_schema = _schema_types(snapshot_5m_schema())
    rows = 0
    bytes_total = 0
    for path in files:
        parquet = pq.ParquetFile(path)
        actual_schema = _schema_types(parquet.schema_arrow)
        if actual_schema != expected_schema:
            raise Phase8ReleaseError(f"Phase 7 snapshot schema mismatch in {path}")
        rows += int(parquet.metadata.num_rows)
        bytes_total += int(path.stat().st_size)
    if len(files) != int(expected_files):
        raise Phase8ReleaseError(f"snapshot file count differs from Phase 7 evidence: {len(files)} != {expected_files}")
    if rows != int(expected_rows):
        raise Phase8ReleaseError(f"snapshot row count differs from Phase 7 evidence: {rows} != {expected_rows}")
    if bytes_total != int(expected_bytes):
        raise Phase8ReleaseError(f"snapshot byte count differs from Phase 7 evidence: {bytes_total} != {expected_bytes}")
    return {"files": len(files), "rows": rows, "bytes": bytes_total}


def _verify_dimension(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise Phase8ReleaseError(f"missing Deribit instrument dimension: {path}")
    parquet = pq.ParquetFile(path)
    if _schema_types(parquet.schema_arrow) != _schema_types(instrument_schema()):
        raise Phase8ReleaseError(f"Deribit instrument dimension schema mismatch: {path}")
    if int(parquet.metadata.num_rows) <= 0:
        raise Phase8ReleaseError("Deribit instrument dimension has no rows")
    return {"relative_path": str(DIMENSION_RELATIVE), "rows": int(parquet.metadata.num_rows), "bytes": int(path.stat().st_size)}


def preflight_phase8_release(runtime_root: str | Path) -> dict[str, Any]:
    """Read-only gate proving the physical tape still matches Phase 7 evidence."""

    runtime = Path(runtime_root).resolve()
    storage = runtime / "storage"
    phase7_path = runtime / PHASE_7_EVIDENCE_RELATIVE
    evidence = _json_read(phase7_path, label="Phase 7 candidate-tape evidence")
    stats = _validate_phase_7_evidence(evidence)
    manifest = read_release_manifest(storage)
    if manifest.get("status") != "pass":
        raise Phase8ReleaseError(f"cannot release Phase 8 from non-accepted manifest: {manifest.get('status')!r}")
    assert_loader_compatible(storage, dataset_id=RAW_DATASET_ID, loader_contract_version=LOADER_CONTRACT_VERSION)

    validation = evidence["validation"]
    root = runtime / SNAPSHOT_ROOT_RELATIVE
    inventory = _verify_snapshot_inventory(
        _snapshot_files(root),
        expected_rows=int(stats["rows"]),
        expected_bytes=int(validation["snapshot_bytes"]),
        expected_files=int(validation["snapshot_files"]),
    )
    dimension = _verify_dimension(runtime / DIMENSION_RELATIVE)
    return {
        "phase": "Phase 8",
        "status": "ok",
        "checked_at": _utc_now(),
        "runtime_root": str(runtime),
        "source_phase_7": {
            "evidence_relative_path": str(PHASE_7_EVIDENCE_RELATIVE),
            "evidence_sha256": _sha256(phase7_path),
            "completed_at": evidence.get("completed_at"),
            "config_hash": validation.get("config_hash"),
            "snapshot_validation_stats": stats,
        },
        "snapshot_5m": {
            "dataset_id": SNAPSHOT_DATASET_ID,
            "canonical_components": [
                "options/deribit/snapshot_5m/version=v1/currency=BTC",
                "options/deribit/instruments/version=v1/instruments.parquet",
            ],
            "canonical_schema_version": "snapshot_5m_schema_v1",
            "partition_layout_version": PARTITION_LAYOUT_VERSION,
            "inventory": inventory,
            "coverage": {
                "min_timestamp_utc": _iso_ms(int(stats["min_timestamp_ms"])),
                "max_timestamp_utc": _iso_ms(int(stats["max_timestamp_ms"])),
                "live_tail": False,
            },
        },
        "instrument_dimension": dimension,
    }


def _reader_release(identity: Phase8ReleaseIdentity) -> dict[str, str]:
    return {
        "git_commit": identity.git_commit,
        "git_tag": identity.git_tag,
        "wheel_filename": identity.wheel_path.name,
        "wheel_sha256": _sha256(identity.wheel_path),
    }


def _snapshot_dataset(preflight: dict[str, Any], identity: Phase8ReleaseIdentity) -> dict[str, Any]:
    snapshot = preflight["snapshot_5m"]
    return {
        "dataset_id": SNAPSHOT_DATASET_ID,
        "canonical_components": list(snapshot["canonical_components"]),
        "canonical_schema_version": snapshot["canonical_schema_version"],
        "partition_layout_version": snapshot["partition_layout_version"],
        "supported_loader_contract_versions": [LOADER_CONTRACT_VERSION],
        "source_report_reference": str(PHASE_7_EVIDENCE_RELATIVE),
        "availability": "frozen_derived_candidate_tape",
        "coverage": dict(snapshot["coverage"]),
        "query_contract": {
            "currency": "BTC",
            "version": "v1",
            "resolution": "5m",
            "requires_start_date": True,
            "requires_end_date": True,
            "default_max_query_days": 31,
            "hard_max_query_days": 366,
            "long_ragged": True,
            "entry_eligible_filter": True,
            "dimension_filters": ["numeric instrument_id", "option_type", "dte_min", "dte_max"],
            "no_raw_trade_fallback": True,
        },
        "reader_release": _reader_release(identity),
    }


def _overlay_dataset(preflight: dict[str, Any], identity: Phase8ReleaseIdentity) -> dict[str, Any]:
    return {
        "dataset_id": OVERLAY_DATASET_ID,
        "canonical_schema_version": "held_overlay_on_demand_v1",
        "partition_layout_version": "ephemeral-cache-v1",
        "supported_loader_contract_versions": [LOADER_CONTRACT_VERSION],
        "source_report_reference": str(PHASE_7_EVIDENCE_RELATIVE),
        "availability": "on_demand_held_position_valuation_only",
        "canonical_components": [
            "options/deribit/trades/version=v1/currency=BTC",
            "options/deribit/instruments/version=v1/instruments.parquet",
        ],
        "query_contract": {
            "currency": "BTC",
            "version": "v1",
            "resolution": "5m",
            "requires_start_date": True,
            "requires_end_date": True,
            "default_max_query_days": 31,
            "hard_max_query_days": 366,
            "max_pinned_instruments": 32,
            "entry_discovery": False,
            "cache": "ephemeral_ttl_lru_512_mib_30_days",
            "no_raw_trade_endpoint_fallback": True,
        },
        "reader_release": _reader_release(identity),
    }


def _execution_proxy_dataset(preflight: dict[str, Any], identity: Phase8ReleaseIdentity) -> dict[str, Any]:
    return {
        "dataset_id": EXECUTION_PROXY_DATASET_ID,
        "canonical_schema_version": "execution_proxy_on_load_v1",
        "partition_layout_version": "daily_refit_on_load_v1",
        "supported_loader_contract_versions": [LOADER_CONTRACT_VERSION],
        "source_report_reference": str(PHASE_7_EVIDENCE_RELATIVE),
        "availability": "on_load_synthetic_nonobserved_execution_proxy",
        "canonical_components": [
            "options/deribit/snapshot_5m/version=v1/currency=BTC",
            "options/deribit/trades/version=v1/currency=BTC",
            "options/deribit/instruments/version=v1/instruments.parquet",
        ],
        "query_contract": {
            "currency": "BTC",
            "version": "v1",
            "resolution": "5m",
            "fit": "daily_strictly_past_90_day_rolling",
            "minimum_bucket_samples": 100,
            "default_quantile": 0.75,
            "supported_quantiles": [0.50, 0.60, 0.75, 0.90, 0.95],
            "observed_bid_ask": False,
            "same_timestamp_fit_allowed": False,
            "no_raw_trade_price_fallback": True,
        },
        "reader_release": _reader_release(identity),
    }


def _same_dataset(existing: dict[str, Any], expected: dict[str, Any]) -> bool:
    return existing == expected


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


def promote_phase8_release(runtime_root: str | Path, identity: Phase8ReleaseIdentity) -> dict[str, Any]:
    """Atomically publish exactly the accepted Phase 8 reader contracts."""

    identity = identity.validated()
    runtime = Path(runtime_root).resolve()
    preflight = preflight_phase8_release(runtime)
    storage = runtime / "storage"
    manifest_path = release_manifest_path(storage)
    if not manifest_path.is_file():
        raise Phase8ReleaseError(f"cannot promote Phase 8 without an existing accepted manifest: {manifest_path}")
    prior = read_release_manifest(storage)
    if prior.get("status") != "pass":
        raise Phase8ReleaseError(f"cannot promote into a non-accepted manifest: status={prior.get('status')!r}")
    prior_sha256 = _sha256(manifest_path)
    expected = [
        _snapshot_dataset(preflight, identity),
        _overlay_dataset(preflight, identity),
        _execution_proxy_dataset(preflight, identity),
    ]
    existing = {item.get("dataset_id"): item for item in prior["datasets"] if isinstance(item, dict)}
    declared = [existing.get(item["dataset_id"]) for item in expected]
    if any(item is not None for item in declared) and not all(item is not None for item in declared):
        raise Phase8ReleaseError("manifest has a partial Phase 8 dataset declaration; refusing mixed release state")
    idempotent = False
    if all(item is not None for item in declared):
        if not all(_same_dataset(found, wanted) for found, wanted in zip(declared, expected, strict=True)):
            raise Phase8ReleaseError("Phase 8 datasets are already declared with a different release identity or contract")
        idempotent = True
        current_sha256 = prior_sha256
    else:
        promoted = copy.deepcopy(prior)
        promoted["git"] = {"commit": identity.git_commit, "tag": identity.git_tag}
        promoted["updated_at"] = _utc_now()
        promoted["status_reason"] = (
            "Accepted non-Deribit datasets, frozen Deribit BTC raw trades, and the validated Phase 8 Deribit 5m "
            "candidate/held-overlay/execution-proxy reader surface; no live tail or experimental 1m cache."
        )
        artifacts = promoted.setdefault("artifacts", {})
        if not isinstance(artifacts, dict):
            raise Phase8ReleaseError("existing release manifest artifacts field must be an object")
        artifacts.update(
            {
                "reader_package": "primus-historical-market-data==0.1.0rc5",
                "reader_source_commit": identity.git_commit,
                "reader_wheel": identity.wheel_path.name,
                "reader_wheel_sha256": _sha256(identity.wheel_path),
                "release_tag": identity.git_tag,
                "deribit_phase_7_evidence_sha256": preflight["source_phase_7"]["evidence_sha256"],
            }
        )
        exclusions = promoted.setdefault("exclusions", {})
        if not isinstance(exclusions, dict):
            raise Phase8ReleaseError("existing release manifest exclusions field must be an object")
        exclusions["deribit"] = (
            "BTC/V1 frozen raw trades, validated 5m candidate tape, on-demand held overlay, and clearly labelled "
            "past-only execution proxy are released. Experimental 1m cache, live tail, API collection, and future "
            "Deribit versions remain excluded."
        )
        promoted["phase_8_deribit_quantbt_adapter"] = {
            "accepted_at": _utc_now(),
            "source_phase_7_evidence": str(PHASE_7_EVIDENCE_RELATIVE),
            "source_phase_7_evidence_sha256": preflight["source_phase_7"]["evidence_sha256"],
            "previous_manifest_sha256": prior_sha256,
            "release_evidence": str(PHASE_8_EVIDENCE_RELATIVE),
            "scope": "Frozen BTC/V1 5m candidate reader plus on-demand held overlay and strictly-past synthetic proxy; no writer authority.",
        }
        promoted["datasets"].extend(expected)
        write_release_manifest(storage, promoted)
        current_sha256 = _sha256(manifest_path)
        verified = read_release_manifest(storage)
        verified_items = {item.get("dataset_id"): item for item in verified["datasets"] if isinstance(item, dict)}
        if not all(_same_dataset(verified_items.get(item["dataset_id"]), item) for item in expected):
            raise Phase8ReleaseError("atomic manifest write completed but a Phase 8 contract did not verify")

    evidence = {
        **preflight,
        "status": "ok",
        "promoted_at": _utc_now(),
        "manifest": {
            "relative_path": "storage/_primus_metadata/release_manifest.json",
            "previous_sha256": prior_sha256,
            "current_sha256": current_sha256,
            "atomic_writer": "storage_manifest.write_release_manifest",
            "idempotent": idempotent,
        },
        "reader_release": _reader_release(identity),
        "non_goals": [
            "No Deribit API call",
            "No canonical/staging/snapshot Parquet write",
            "No raw-trade rewrite or fallback",
            "No held-overlay cache prebuild",
            "No persistent 1m cache or live tail",
        ],
    }
    _atomic_json(runtime / PHASE_8_EVIDENCE_RELATIVE, evidence)
    return evidence


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-root", required=True, help="Dedicated /srv/primus/historical-market-data runtime root")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check", help="Read-only Phase 8 preflight; prints JSON and writes nothing")
    promote = commands.add_parser("promote", help="Atomically publish approved Phase 8 reader contracts")
    promote.add_argument("--git-commit", required=True)
    promote.add_argument("--git-tag", required=True)
    promote.add_argument("--wheel", required=True, type=Path)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "check":
            result = preflight_phase8_release(args.runtime_root)
        else:
            result = promote_phase8_release(
                args.runtime_root,
                Phase8ReleaseIdentity(git_commit=args.git_commit, git_tag=args.git_tag, wheel_path=args.wheel),
            )
    except (Phase8ReleaseError, OSError, ValueError) as exc:
        print(f"Phase 8 QuantBT reader release: blocked: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
