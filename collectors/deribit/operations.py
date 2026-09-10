"""Read-only Phase 10 operations report for the accepted Deribit V1 release.

The report is deliberately not a collector scheduler.  It verifies the frozen
Phase 6.5/7/8 artifacts using Parquet footer metadata only, reports the
disposable Phase 9 cache lifecycle in dry-run mode, and writes operational
evidence beneath the dedicated runtime ``state/`` and ``logs/`` roots.  It
does not call Deribit, invoke DuckDB, mutate a release manifest, or write
canonical/cache Parquet.
"""

from __future__ import annotations

import concurrent.futures
import gc
import hashlib
import json
import logging
import os
import shutil
import tempfile
from dataclasses import dataclass
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from collectors.b0_operational_status import operational_status
from collectors.common.env import data_root, logs_root, state_root
from collectors.common.manifest import Heartbeat, utc_now_iso
from collectors.deribit.cleanup import DeribitSnapshot1mCacheLifecycle
from collectors.deribit.config import DeribitConfig
from collectors.deribit.schema import canonical_trade_schema, instrument_schema, snapshot_1m_schema, snapshot_5m_schema
from collectors.deribit_phase_6_5_release import (
    LOADER_CONTRACT_VERSION,
    PHASE_6_5_EVIDENCE_RELATIVE,
    TRADE_DATASET_ID,
    TRADE_ROOT_RELATIVE,
)
from collectors.deribit_phase_8_release import (
    DIMENSION_RELATIVE,
    EXECUTION_PROXY_DATASET_ID,
    OVERLAY_DATASET_ID,
    PHASE_7_EVIDENCE_RELATIVE,
    PHASE_8_EVIDENCE_RELATIVE,
    SNAPSHOT_DATASET_ID,
    SNAPSHOT_ROOT_RELATIVE,
)
from collectors.production_preflight import POLICY_PATH, _load_policy
from storage_manifest import assert_loader_compatible, read_release_manifest, release_manifest_path


PHASE_10_EVIDENCE_RELATIVE = Path("deribit_options/version=v1/phase_10_operations.json")
SERVICE_NAME = "phase-10-deribit-options-report"
REQUIRED_DATASET_IDS = (
    TRADE_DATASET_ID,
    SNAPSHOT_DATASET_ID,
    OVERLAY_DATASET_ID,
    EXECUTION_PROXY_DATASET_ID,
)
_PHASE_7_ZERO_COUNTERS = (
    "duplicate_keys",
    "missing_dimension_rows",
    "post_expiry_rows",
    "off_grid_rows",
    "ambiguous_mark_source_rows",
    "invalid_entry_eligible_rows",
    "invalid_iv_rows",
    "negative_activity_rows",
    "negative_mark_rows",
)


class DeribitOperationsError(RuntimeError):
    """The frozen V1 release cannot be verified safely."""


@dataclass(frozen=True)
class FooterInventory:
    files: int
    rows: int
    bytes: int

    def as_payload(self) -> dict[str, int]:
        return {"files": self.files, "rows": self.rows, "bytes": self.bytes}


def _schema_types(schema: pa.Schema) -> list[tuple[str, str]]:
    return [(field.name, str(field.type)) for field in schema]


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.stem}-", suffix=".json", dir=path.parent)
    try:
        os.fchmod(descriptor, 0o640)
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, sort_keys=True, default=str)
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


def _runtime_root() -> Path:
    """Require all writable runtime roots to resolve beneath one runtime tree."""

    roots = {data_root().resolve().parent, state_root().resolve().parent, logs_root().resolve().parent}
    if len(roots) != 1:
        raise DeribitOperationsError(f"Phase 10 requires one runtime root, got {sorted(str(path) for path in roots)!r}")
    return next(iter(roots))


def _storage_path(relative: Path) -> Path:
    """Resolve a portable ``storage/...`` reference under the active data root."""

    if not relative.parts or relative.parts[0] != "storage":
        raise DeribitOperationsError(f"expected a storage-relative path, got {relative}")
    return data_root().joinpath(*relative.parts[1:])


def _read_evidence(path: Path, *, phase: str) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise DeribitOperationsError(f"missing {phase} evidence: {path}") from exc
    except json.JSONDecodeError as exc:
        raise DeribitOperationsError(f"invalid {phase} evidence JSON: {path}") from exc
    if not isinstance(payload, dict) or payload.get("phase") != phase or payload.get("status") != "ok":
        raise DeribitOperationsError(f"{phase} evidence is not an accepted status=ok record: {path}")
    return payload


def _required_int(payload: dict[str, Any], key: str, *, context: str, positive: bool = True) -> int:
    try:
        value = int(payload[key])
    except (KeyError, TypeError, ValueError) as exc:
        raise DeribitOperationsError(f"{context}.{key} must be an integer") from exc
    if positive and value <= 0:
        raise DeribitOperationsError(f"{context}.{key} must be positive")
    return value


def _expected_phase_evidence() -> dict[str, Any]:
    # Phase 6.5--8 constants are runtime-root-relative (``state/...``), while
    # this module's own report path is state-root-relative.  Resolve them from
    # the common parent so the exact host and /app container mounts agree.
    runtime_root = _runtime_root()
    phase65_path = runtime_root / PHASE_6_5_EVIDENCE_RELATIVE
    phase7_path = runtime_root / PHASE_7_EVIDENCE_RELATIVE
    phase8_path = runtime_root / PHASE_8_EVIDENCE_RELATIVE
    phase65 = _read_evidence(phase65_path, phase="Phase 6.5")
    phase7 = _read_evidence(phase7_path, phase="Phase 7")
    phase8 = _read_evidence(phase8_path, phase="Phase 8")

    raw = phase65.get("raw_trades")
    if not isinstance(raw, dict) or raw.get("dataset_id") != TRADE_DATASET_ID:
        raise DeribitOperationsError("Phase 6.5 evidence does not identify the accepted raw-trades dataset")
    raw_expected = {
        "files": _required_int(raw, "schema_files_verified", context="phase_6_5.raw_trades"),
        "rows": _required_int(raw, "rows", context="phase_6_5.raw_trades"),
    }

    build = phase7.get("build")
    if not isinstance(build, dict) or build.get("status") != "ok":
        raise DeribitOperationsError("Phase 7 build evidence is not accepted")
    validation = phase7.get("validation")
    if not isinstance(validation, dict) or validation.get("status") != "ok" or validation.get("errors") not in (None, []):
        raise DeribitOperationsError("Phase 7 validation evidence is not accepted")
    stats = validation.get("stats")
    if not isinstance(stats, dict):
        raise DeribitOperationsError("Phase 7 validation evidence lacks statistics")
    for counter in _PHASE_7_ZERO_COUNTERS:
        if int(stats.get(counter, -1)) != 0:
            raise DeribitOperationsError(f"Phase 7 validation {counter} is not zero")
    snapshot_expected = {
        "files": _required_int(validation, "snapshot_files", context="phase_7.validation"),
        "rows": _required_int(stats, "rows", context="phase_7.validation.stats"),
        "bytes": _required_int(validation, "snapshot_bytes", context="phase_7.validation"),
    }

    phase8_snapshot = phase8.get("snapshot_5m")
    phase8_dimension = phase8.get("instrument_dimension")
    phase8_manifest = phase8.get("manifest")
    if not isinstance(phase8_snapshot, dict) or not isinstance(phase8_snapshot.get("inventory"), dict):
        raise DeribitOperationsError("Phase 8 evidence lacks snapshot inventory")
    if not isinstance(phase8_dimension, dict):
        raise DeribitOperationsError("Phase 8 evidence lacks instrument dimension inventory")
    if not isinstance(phase8_manifest, dict) or not isinstance(phase8_manifest.get("current_sha256"), str):
        raise DeribitOperationsError("Phase 8 evidence lacks manifest identity")
    phase8_snapshot_expected = {
        key: _required_int(phase8_snapshot["inventory"], key, context="phase_8.snapshot_5m.inventory")
        for key in ("files", "rows", "bytes")
    }
    if phase8_snapshot_expected != snapshot_expected:
        raise DeribitOperationsError(
            "Phase 7 and Phase 8 snapshot inventories disagree: "
            f"phase7={snapshot_expected!r}, phase8={phase8_snapshot_expected!r}"
        )
    dimension_expected = {
        "rows": _required_int(phase8_dimension, "rows", context="phase_8.instrument_dimension"),
        "bytes": _required_int(phase8_dimension, "bytes", context="phase_8.instrument_dimension"),
    }
    return {
        "phase_6_5": {"path": phase65_path, "sha256": _sha256(phase65_path), "raw": raw_expected},
        "phase_7": {"path": phase7_path, "sha256": _sha256(phase7_path), "snapshot": snapshot_expected},
        "phase_8": {
            "path": phase8_path,
            "sha256": _sha256(phase8_path),
            "snapshot": phase8_snapshot_expected,
            "dimension": dimension_expected,
            "manifest_sha256": str(phase8_manifest["current_sha256"]),
        },
    }


def _parquet_files(root: Path, *, label: str, required: bool = True) -> list[Path]:
    if not root.is_dir():
        if required:
            raise DeribitOperationsError(f"missing {label} directory: {root}")
        return []
    files = sorted(path for path in root.rglob("*.parquet") if path.is_file() and not path.name.endswith(".tmp"))
    if required and not files:
        raise DeribitOperationsError(f"no {label} Parquet files under {root}")
    return files


def _footer(path: Path, expected_schema: list[tuple[str, str]], *, label: str) -> tuple[int, int]:
    try:
        parquet = pq.ParquetFile(path, memory_map=True)
        actual_schema = _schema_types(parquet.schema_arrow)
        rows = int(parquet.metadata.num_rows)
        bytes_total = int(path.stat().st_size)
    except (OSError, pa.ArrowException) as exc:
        raise DeribitOperationsError(f"cannot read {label} Parquet footer: {path}: {type(exc).__name__}: {exc}") from exc
    if actual_schema != expected_schema:
        raise DeribitOperationsError(f"{label} Parquet schema mismatch: {path}")
    if rows < 0 or bytes_total <= 0:
        raise DeribitOperationsError(f"invalid {label} Parquet footer values: {path}")
    return rows, bytes_total


def _footer_inventory(
    files: list[Path],
    *,
    schema: pa.Schema,
    label: str,
    max_workers: int,
) -> FooterInventory:
    expected_schema = _schema_types(schema)
    if not files:
        return FooterInventory(files=0, rows=0, bytes=0)

    def inspect(path: Path) -> tuple[int, int]:
        return _footer(path, expected_schema, label=label)

    workers = min(max(1, int(max_workers)), len(files))
    if workers == 1:
        values = [inspect(path) for path in files]
    else:
        # Footer reads avoid data-column materialization; four bounded workers
        # use the host's parallel I/O without competing with live collectors.
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers, thread_name_prefix="hmd-footer") as executor:
            values = list(executor.map(inspect, files))
    return FooterInventory(
        files=len(files),
        rows=sum(value[0] for value in values),
        bytes=sum(value[1] for value in values),
    )


def _memory_cleanup() -> dict[str, int]:
    collected = int(gc.collect())
    try:
        pa.default_memory_pool().release_unused()
    except Exception:  # pragma: no cover - allocator cleanup is best effort
        pass
    try:
        allocated = int(pa.total_allocated_bytes())
    except Exception:  # pragma: no cover
        allocated = -1
    return {"gc_collected_objects": collected, "pyarrow_allocated_bytes_after_release": allocated}


class DeribitOperationsReporter:
    """Build a durable, low-memory status report for the frozen V1 release."""

    def __init__(self, config: DeribitConfig):
        self.config = config
        operations = config.raw.get("operations")
        if not isinstance(operations, dict):
            raise DeribitOperationsError("Deribit config lacks operations settings")
        self.operations = operations

    @property
    def evidence_path(self) -> Path:
        return state_root() / PHASE_10_EVIDENCE_RELATIVE

    @property
    def log_path(self) -> Path:
        return logs_root() / "deribit_options" / "phase_10_operations.log"

    @property
    def footer_workers(self) -> int:
        return int(self.operations["max_footer_workers"])

    @property
    def min_free_disk_gib(self) -> int:
        return int(self.operations["minimum_free_disk_gib"])

    def _logger(self) -> logging.Logger:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        logger = logging.getLogger("collectors.deribit.operations")
        logger.setLevel(logging.INFO)
        logger.propagate = False
        for handler in list(logger.handlers):
            logger.removeHandler(handler)
            handler.close()
        logger.addHandler(
            RotatingFileHandler(
                self.log_path,
                maxBytes=int(self.operations["log_max_bytes"]),
                backupCount=int(self.operations["log_backup_count"]),
                encoding="utf-8",
            )
        )
        for handler in logger.handlers:
            handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
        return logger

    def _filesystem(self) -> dict[str, Any]:
        storage = data_root()
        usage = shutil.disk_usage(storage)
        stats = os.statvfs(storage)
        free_gib = usage.free / (1024**3)
        inode_free_pct = (stats.f_favail / stats.f_files * 100.0) if stats.f_files else 0.0
        if free_gib < self.min_free_disk_gib:
            raise DeribitOperationsError(
                f"Phase 10 requires at least {self.min_free_disk_gib} GiB free, found {free_gib:.2f} GiB"
            )
        return {
            "storage_root": str(storage),
            "free_bytes": int(usage.free),
            "free_gib": round(free_gib, 2),
            "minimum_free_gib": self.min_free_disk_gib,
            "free_inode_pct": round(inode_free_pct, 4),
        }

    def _release_contracts(self) -> dict[str, Any]:
        storage = data_root()
        manifest_path = release_manifest_path(storage)
        manifest = read_release_manifest(storage)
        if manifest.get("status") != "pass":
            raise DeribitOperationsError(f"release manifest is not accepted: {manifest.get('status')!r}")
        contracts: dict[str, Any] = {}
        for dataset_id in REQUIRED_DATASET_IDS:
            contracts[dataset_id] = assert_loader_compatible(
                storage,
                dataset_id=dataset_id,
                loader_contract_version=LOADER_CONTRACT_VERSION,
            )
        return {
            "path": str(manifest_path),
            "sha256": _sha256(manifest_path),
            "status": manifest.get("status"),
            "datasets_verified": list(contracts),
        }

    @staticmethod
    def _assert_inventory(actual: FooterInventory, expected: dict[str, int], *, label: str) -> None:
        observed = actual.as_payload()
        wanted = {key: int(value) for key, value in expected.items()}
        if any(observed[key] != wanted[key] for key in wanted):
            raise DeribitOperationsError(f"{label} inventory differs from accepted evidence: observed={observed!r}, expected={wanted!r}")

    def _physical_inventory(self, expected: dict[str, Any]) -> dict[str, Any]:
        runtime = _runtime_root()
        raw_files = _parquet_files(_storage_path(TRADE_ROOT_RELATIVE), label="Phase 6.5 raw trades")
        snapshot_files = _parquet_files(_storage_path(SNAPSHOT_ROOT_RELATIVE), label="Phase 7 snapshot")
        dimension_path = _storage_path(DIMENSION_RELATIVE)
        if not dimension_path.is_file():
            raise DeribitOperationsError(f"missing Phase 8 instrument dimension: {dimension_path}")
        raw = _footer_inventory(raw_files, schema=canonical_trade_schema(), label="Phase 6.5 raw", max_workers=self.footer_workers)
        snapshot = _footer_inventory(snapshot_files, schema=snapshot_5m_schema(), label="Phase 7 snapshot", max_workers=self.footer_workers)
        dimension = _footer_inventory([dimension_path], schema=instrument_schema(), label="Phase 8 instrument dimension", max_workers=1)
        self._assert_inventory(raw, expected["phase_6_5"]["raw"], label="Phase 6.5 raw")
        self._assert_inventory(snapshot, expected["phase_7"]["snapshot"], label="Phase 7 snapshot")
        self._assert_inventory(dimension, expected["phase_8"]["dimension"], label="Phase 8 instrument dimension")

        cache_files = _parquet_files(self.config.snapshot_1m_root, label="Phase 9 cache", required=False)
        cache = _footer_inventory(cache_files, schema=snapshot_1m_schema(), label="Phase 9 cache", max_workers=self.footer_workers)
        lifecycle = DeribitSnapshot1mCacheLifecycle(self.config).run(confirm=False, purge=False)
        return {
            "raw_trades": raw.as_payload(),
            "snapshot_5m": snapshot.as_payload(),
            "instrument_dimension": dimension.as_payload(),
            "phase_9_cache": {
                "inventory": cache.as_payload(),
                "lifecycle_dry_run": lifecycle,
                "canonical_write_performed": False,
            },
            "runtime_root": str(runtime),
        }

    def _b0_status(self) -> dict[str, Any]:
        payload = operational_status(_load_policy(POLICY_PATH))
        if payload.get("status") not in {"pass", "pass_with_accepted_waivers"}:
            raise DeribitOperationsError("B0 operational status is blocked; repair active runtime health before accepting Phase 10")
        return payload

    def run(self) -> dict[str, Any]:
        """Write one durable report while preserving every canonical artifact."""

        logger = self._logger()
        heartbeat = Heartbeat(SERVICE_NAME)
        started_at = utc_now_iso()
        payload: dict[str, Any] = {
            "phase": "Phase 10",
            "status": "running",
            "started_at": started_at,
            "service": SERVICE_NAME,
            "config_hash": self.config.config_hash,
            "runtime_profile": {
                "container_cpus": 1.0,
                "container_memory_mib": 1024,
                "footer_workers": self.footer_workers,
                "parquet_scan": "footer_only",
                "duckdb": "not used; data-column scans are unnecessary for inventory/schema verification",
                "network": "none",
                "storage_mount": "read_only",
            },
            "evidence_path": str(self.evidence_path),
            "log_path": str(self.log_path),
            "writer_authority": {
                "enabled": False,
                "reason": "Phase 10 report is read-only; a Deribit writer requires separate source-specific approval and acceptance evidence.",
            },
        }
        _atomic_json(self.evidence_path, payload)
        heartbeat.beat(status="running", phase="Phase 10", evidence_path=str(self.evidence_path), log_path=str(self.log_path))
        try:
            expected = _expected_phase_evidence()
            release = self._release_contracts()
            inventory = self._physical_inventory(expected)
            filesystem = self._filesystem()
            b0 = self._b0_status()
            phase8_manifest_matches = release["sha256"] == expected["phase_8"]["manifest_sha256"]
            status = "pass_with_accepted_waivers" if b0.get("status") == "pass_with_accepted_waivers" else "ok"
            payload.update(
                {
                    "status": status,
                    "completed_at": utc_now_iso(),
                    "release": {
                        **release,
                        "matches_phase_8_manifest_identity": phase8_manifest_matches,
                        "phase_8_manifest_sha256": expected["phase_8"]["manifest_sha256"],
                    },
                    "source_evidence": {
                        phase: {
                            "path": str(value["path"]),
                            "sha256": value["sha256"],
                        }
                        for phase, value in expected.items()
                    },
                    "physical_inventory": inventory,
                    "filesystem": filesystem,
                    "b0_operational_status": b0,
                    "daily_workflow": {
                        "01:00_utc": "discover + sync-once — not authorized by this report; needs its own source acceptance gate",
                        "02:00_utc": "compact — not authorized by this report; needs its own source acceptance gate",
                        "02:30_utc": "validate/repair — not authorized by this report; needs its own source acceptance gate",
                        "03:00_utc": "build latest 5m partitions — frozen release; needs a derived-data acceptance gate",
                        "03:30_utc": "fit/update execution stats — on-load past-only proxy; no scheduled writer in V1",
                        "04:00_utc": "run this read-only storage report through tools/run_phase_10_deribit_operations.sh",
                    },
                }
            )
            payload["memory_cleanup"] = _memory_cleanup()
            _atomic_json(self.evidence_path, payload)
            heartbeat.beat(
                status="ok",
                phase="Phase 10",
                evidence_path=str(self.evidence_path),
                raw_rows=inventory["raw_trades"]["rows"],
                snapshot_rows=inventory["snapshot_5m"]["rows"],
                log_path=str(self.log_path),
            )
            logger.info(
                "phase10_operations_complete status=%s raw_rows=%s snapshot_rows=%s footer_workers=%s",
                status,
                inventory["raw_trades"]["rows"],
                inventory["snapshot_5m"]["rows"],
                self.footer_workers,
            )
            return payload
        except BaseException as exc:
            payload.update(
                {
                    "status": "blocked",
                    "completed_at": utc_now_iso(),
                    "error_type": type(exc).__name__,
                    "error": str(exc),
                    "memory_cleanup": _memory_cleanup(),
                }
            )
            _atomic_json(self.evidence_path, payload)
            heartbeat.beat(
                status="error",
                phase="Phase 10",
                evidence_path=str(self.evidence_path),
                error_type=type(exc).__name__,
                error=str(exc),
                log_path=str(self.log_path),
            )
            logger.error("phase10_operations_blocked error_type=%s error=%s", type(exc).__name__, exc)
            raise


def storage_report(config: DeribitConfig) -> dict[str, Any]:
    """CLI-facing helper kept separate from writer commands."""

    return DeribitOperationsReporter(config).run()
