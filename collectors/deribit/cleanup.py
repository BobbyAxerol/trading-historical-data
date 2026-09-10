from __future__ import annotations

import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from collectors.common.env import data_root
from collectors.common.manifest import utc_now_iso
from collectors.common.storage import release_unused_memory
from collectors.deribit.config import DeribitConfig
from collectors.deribit.parquet_parts import file_checksum
from collectors.deribit.validate import DeribitValidator


@dataclass(frozen=True)
class CleanupReport:
    status: str
    phase: str
    dry_run: bool
    files_seen: int
    files_deleted: int
    bytes_seen: int
    validation_status: str

    def as_payload(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "phase": self.phase,
            "dry_run": self.dry_run,
            "files_seen": self.files_seen,
            "files_deleted": self.files_deleted,
            "bytes_seen": self.bytes_seen,
            "validation_status": self.validation_status,
        }


class DeribitCleanup:
    def __init__(self, config: DeribitConfig):
        self.config = config

    def run(self, *, confirm: bool = False) -> dict[str, Any]:
        validation = DeribitValidator(self.config).run()
        files = self._staging_files()
        bytes_seen = sum(path.stat().st_size for path in files if path.exists())
        if validation["status"] != "ok":
            return CleanupReport("blocked", "Phase 4", not confirm, len(files), 0, bytes_seen, str(validation["status"])).as_payload()
        deleted = 0
        if confirm:
            manifest_files = self._load_manifest_files()
            deleted_at = utc_now_iso()
            for path in files:
                key = self.config.to_storage_reference(path) or str(path)
                manifest_files[key] = {
                    "path": key,
                    "resolved_path": str(path),
                    "checksum": file_checksum(path),
                    "bytes": path.stat().st_size,
                    "deleted_at": deleted_at,
                }
            self._write_manifest(status="pending", files=manifest_files)
            for path in files:
                path.unlink()
                deleted += 1
            self._write_manifest(status="ok", files=manifest_files)
            release_unused_memory()
        return CleanupReport("ok", "Phase 4", not confirm, len(files), deleted, bytes_seen, str(validation["status"])).as_payload()

    def _staging_files(self) -> list[Path]:
        if not self.config.staging_root.exists():
            return []
        return sorted(path for path in self.config.staging_root.rglob("*.parquet") if not path.name.endswith(".tmp"))

    def _manifest_path(self) -> Path:
        return self.config.checkpoint_path.parent / "staging_cleanup_manifest.json"

    def _load_manifest_files(self) -> dict[str, Any]:
        path = self._manifest_path()
        if not path.exists():
            return {}
        try:
            payload = json.loads(path.read_text())
        except json.JSONDecodeError:
            return {}
        files = payload.get("files")
        return dict(files) if isinstance(files, dict) else {}

    def _write_manifest(self, *, status: str, files: dict[str, Any]) -> None:
        path = self._manifest_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "status": status,
            "phase": "Phase 4",
            "updated_at": utc_now_iso(),
            "staging_root": self.config.to_storage_reference(self.config.staging_root) or str(self.config.staging_root),
            "files_deleted": len(files),
            "files": files,
        }
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(json.dumps(payload, indent=2, sort_keys=True))
        tmp.replace(path)


@dataclass(frozen=True)
class Snapshot1mCacheCleanupReport:
    """Audit record for the disposable Phase 9 cache lifecycle."""

    status: str
    dry_run: bool
    purge: bool
    root: str
    files_seen: int
    files_deleted: int
    expired_files: int
    lru_files: int
    bytes_before: int
    bytes_after: int
    projected_bytes_after: int

    def as_payload(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "phase": "Phase 9",
            "dry_run": self.dry_run,
            "purge": self.purge,
            "root": self.root,
            "files_seen": self.files_seen,
            "files_deleted": self.files_deleted,
            "expired_files": self.expired_files,
            "lru_files": self.lru_files,
            "bytes_before": self.bytes_before,
            "bytes_after": self.bytes_after,
            "projected_bytes_after": self.projected_bytes_after,
        }


class DeribitSnapshot1mCacheLifecycle:
    """TTL/LRU lifecycle for Phase 9 only; canonical data is unreachable.

    The class deliberately owns just the configured subtree under
    ``storage/_cache/deribit_options/snapshot_1m``.  It never walks a broader
    storage root and deletion requires an explicit ``confirm`` flag.
    """

    def __init__(self, config: DeribitConfig):
        self.config = config
        self.cache_cfg = dict(config.raw["snapshot_1m"].get("cache") or {})

    @property
    def root(self) -> Path:
        root = self.config.snapshot_1m_root.resolve()
        allowed = (data_root() / "_cache" / "deribit_options" / "snapshot_1m").resolve()
        try:
            root.relative_to(allowed)
        except ValueError as exc:
            raise RuntimeError(f"Phase 9 cache root escapes its dedicated cache subtree: {root}") from exc
        return root

    def run(self, *, confirm: bool = False, purge: bool = False) -> dict[str, Any]:
        root = self.root
        files = self._files(root)
        now = time.time()
        ttl_seconds = int(self.cache_cfg["ttl_days"]) * 24 * 60 * 60
        max_bytes = int(self.cache_cfg["max_size_mib"]) * 1024 * 1024
        bytes_before = sum(self._size(path) for path in files)

        to_delete: set[Path] = set()
        expired_files = 0
        lru_files = 0
        if purge:
            to_delete.update(files)
        else:
            for path in files:
                if now - self._mtime(path) > ttl_seconds:
                    to_delete.add(path)
                    expired_files += 1

            retained = [path for path in files if path not in to_delete]
            retained_bytes = sum(self._size(path) for path in retained)
            for path in sorted(retained, key=lambda item: (self._mtime(item), str(item))):
                if retained_bytes <= max_bytes:
                    break
                to_delete.add(path)
                retained_bytes -= self._size(path)
                lru_files += 1

        deleted = 0
        if confirm:
            for path in sorted(to_delete):
                self._assert_owned(path, root)
                try:
                    path.unlink()
                    deleted += 1
                except FileNotFoundError:
                    continue
            if deleted:
                release_unused_memory()

        projected_remaining = [path for path in files if path not in to_delete]
        projected_bytes_after = sum(self._size(path) for path in projected_remaining)
        remaining = projected_remaining if confirm else files
        bytes_after = sum(self._size(path) for path in remaining)
        return Snapshot1mCacheCleanupReport(
            status="ok",
            dry_run=not confirm,
            purge=bool(purge),
            root=str(root),
            files_seen=len(files),
            files_deleted=deleted,
            expired_files=expired_files,
            lru_files=lru_files,
            bytes_before=bytes_before,
            bytes_after=bytes_after,
            projected_bytes_after=projected_bytes_after,
        ).as_payload()

    @staticmethod
    def _size(path: Path) -> int:
        try:
            return int(path.stat().st_size)
        except FileNotFoundError:
            return 0

    @staticmethod
    def _mtime(path: Path) -> float:
        try:
            return float(path.stat().st_mtime)
        except FileNotFoundError:
            return 0.0

    def _files(self, root: Path) -> list[Path]:
        if not root.is_dir():
            return []
        files = sorted(path for path in root.rglob("*.parquet") if path.is_file() and not path.name.endswith(".tmp"))
        for path in files:
            self._assert_owned(path, root)
        return files

    @staticmethod
    def _assert_owned(path: Path, root: Path) -> None:
        try:
            path.resolve().relative_to(root)
        except ValueError as exc:
            raise RuntimeError(f"Phase 9 cleanup refused a path outside its cache root: {path}") from exc
