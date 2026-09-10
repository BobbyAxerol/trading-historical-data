"""Bounded, optional cache for reader-side Deribit held-position overlays.

The cache is intentionally outside canonical storage semantics.  It is safe to
delete, has a short TTL/LRU budget, and silently disables itself when a
read-only consumer mount cannot create the configured cache directory.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any

import pandas as pd


CACHE_SCHEMA_VERSION = "deribit-held-overlay-cache-v1"


class OverlayCacheManager:
    """Atomic Parquet cache with TTL and size-bound eviction.

    It owns only files whose names begin with ``overlay-`` beneath the exact
    configured root.  Canonical data, state, logs, and an inaccessible shared
    reader mount are never modified.
    """

    def __init__(self, root: str | Path | None, *, max_mib: int = 512, ttl_days: int = 30):
        self.root = Path(root).expanduser().resolve() if root else None
        self.max_bytes = max(1, int(max_mib)) * 1024 * 1024
        self.ttl_seconds = max(1, int(ttl_days)) * 24 * 60 * 60

    def key_path(self, payload: dict[str, Any]) -> Path | None:
        if self.root is None:
            return None
        encoded = json.dumps(
            {"schema": CACHE_SCHEMA_VERSION, **payload}, sort_keys=True, separators=(",", ":"), default=str
        ).encode("utf-8")
        return self.root / f"overlay-{hashlib.sha256(encoded).hexdigest()}.parquet"

    def read(self, payload: dict[str, Any]) -> pd.DataFrame | None:
        path = self.key_path(payload)
        if path is None or not path.is_file() or self._expired(path):
            return None
        try:
            return pd.read_parquet(path, engine="pyarrow")
        except Exception:
            # A partial/corrupt experiment cache must never block the canonical
            # reader; the producer will recompute it.  Do not attempt removal
            # on a read-only mount.
            return None

    def write(self, payload: dict[str, Any], frame: pd.DataFrame) -> bool:
        path = self.key_path(payload)
        if path is None:
            return False
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            descriptor, temporary = tempfile.mkstemp(prefix=f".{path.stem}-", suffix=".parquet", dir=path.parent)
            os.close(descriptor)
            temp_path = Path(temporary)
            try:
                frame.to_parquet(temp_path, engine="pyarrow", compression="zstd", compression_level=6, index=False)
                with temp_path.open("rb") as handle:
                    os.fsync(handle.fileno())
                os.replace(temp_path, path)
            except BaseException:
                temp_path.unlink(missing_ok=True)
                raise
            self.cleanup()
            return True
        except OSError:
            # Reader installs are deliberately storage-read-only.  An overlay
            # remains usable in-memory when their optional cache path cannot
            # be created.
            return False

    def cleanup(self) -> dict[str, int]:
        """Delete only expired/old cache artifacts within this cache root."""

        if self.root is None or not self.root.is_dir():
            return {"expired_files": 0, "lru_files": 0, "remaining_bytes": 0}
        now = time.time()
        files = sorted(path for path in self.root.glob("overlay-*.parquet") if path.is_file())
        expired_files = 0
        retained: list[Path] = []
        for path in files:
            if now - path.stat().st_mtime > self.ttl_seconds:
                try:
                    path.unlink()
                    expired_files += 1
                except OSError:
                    retained.append(path)
            else:
                retained.append(path)
        total = sum(path.stat().st_size for path in retained if path.is_file())
        lru_files = 0
        for path in sorted(retained, key=lambda item: item.stat().st_mtime):
            if total <= self.max_bytes:
                break
            try:
                size = path.stat().st_size
                path.unlink()
                total -= size
                lru_files += 1
            except OSError:
                continue
        return {"expired_files": expired_files, "lru_files": lru_files, "remaining_bytes": max(0, total)}

    def _expired(self, path: Path) -> bool:
        try:
            return time.time() - path.stat().st_mtime > self.ttl_seconds
        except OSError:
            return True


__all__ = ["CACHE_SCHEMA_VERSION", "OverlayCacheManager"]
