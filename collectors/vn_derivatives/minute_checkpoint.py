"""Bounded hot checkpoint; immutable archives retain all older window evidence."""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
from pathlib import Path

from collectors.common.manifest import JsonState


class MinuteCheckpoint(JsonState):
    KEEP_WINDOWS = 256
    MAX_ACTIVE_BYTES = 4 * 1024 * 1024

    def read(self):
        if not self.path.exists():
            return {}
        if self.path.stat().st_size > self.MAX_ACTIVE_BYTES:
            raise RuntimeError("minute checkpoint requires approved offline compaction")
        # Fail closed: corrupt checkpoint evidence must never silently reset.
        payload = json.loads(self.path.read_text())
        self._validate(payload)
        return payload

    @staticmethod
    def _validate(payload):
        if not isinstance(payload, dict) or not isinstance(payload.get("windows", {}), dict):
            raise ValueError("invalid minute checkpoint/window mapping")

    def _archive(self, writer, prefix):
        directory = self.path.parent / "vndirect_dchart_1m_archives"
        directory.mkdir(parents=True, exist_ok=True)
        tmp_path = None
        try:
            with tempfile.NamedTemporaryFile(dir=directory, prefix=".pending-", delete=False) as handle:
                tmp_path = Path(handle.name)
                writer(handle)
                handle.flush()
                os.fsync(handle.fileno())
            with tmp_path.open("rb") as handle:
                digest = hashlib.file_digest(handle, "sha256").hexdigest()
            target = directory / f"{prefix}-{digest}.json"
            try:
                os.link(tmp_path, target)  # No replacement of immutable evidence.
            except FileExistsError:
                with target.open("rb") as handle:
                    if hashlib.file_digest(handle, "sha256").hexdigest() != digest:
                        raise RuntimeError("checkpoint archive SHA mismatch")
            self._fsync_dir(directory)
            return str(target.relative_to(self.path.parent)), digest
        finally:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)

    @staticmethod
    def _fsync_dir(directory):
        descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    def _atomic_write(self, payload):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", dir=self.path.parent, prefix=".minute-", delete=False) as handle:
                tmp_path = Path(handle.name)
                json.dump(payload, handle, sort_keys=True, indent=2)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, self.path)
            self._fsync_dir(self.path.parent)
        finally:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)

    def write(self, payload):
        self._validate(payload)
        windows = payload.get("windows", {})
        bounded = dict(payload)
        if len(windows) > self.KEEP_WINDOWS:
            ordered = sorted(windows, key=lambda key: (str(windows[key].get("updated_at", "")), key))
            evicted = ordered[:-self.KEEP_WINDOWS]
            # Archive BEFORE dropping anything from the hot checkpoint.
            content = json.dumps({"windows": {key: windows[key] for key in evicted}}, sort_keys=True).encode()
            self._archive(lambda handle: handle.write(content), "windows")
            bounded["windows"] = {key: windows[key] for key in ordered[-self.KEEP_WINDOWS:]}
            bounded["archived_window_count"] = int(payload.get("archived_window_count", 0)) + len(evicted)
            bounded["window_archive_directory"] = "vndirect_dchart_1m_archives"
        self._atomic_write(bounded)
        payload.clear()
        payload.update(bounded)

    def compact_existing(self):
        if self.path.stat().st_size > 96 * 1024 * 1024:
            raise RuntimeError("legacy checkpoint exceeds reviewed migration size")
        with self.path.open() as handle:
            payload = json.load(handle)
        self._validate(payload)
        before = self.path.stat().st_size
        windows = payload.get("windows", {})
        if len(windows) <= self.KEEP_WINDOWS:
            return {"status": "already_bounded", "bytes": before, "windows": len(windows)}

        def preserve_original(handle):
            with self.path.open("rb") as original:
                shutil.copyfileobj(original, handle, length=1024 * 1024)

        original, digest = self._archive(preserve_original, "original")
        ordered = sorted(windows, key=lambda key: (str(windows[key].get("updated_at", "")), key))
        kept = {key: windows[key] for key in ordered[-self.KEEP_WINDOWS:]}
        payload.update({
            "windows": kept,
            "original_checkpoint_archive": original,
            "original_checkpoint_sha256": digest,
            "archived_window_count": int(payload.get("archived_window_count", 0)) + len(windows) - len(kept),
            "window_archive_directory": "vndirect_dchart_1m_archives",
        })
        self._atomic_write(payload)
        return {"status": "compacted", "before_bytes": before, "after_bytes": self.path.stat().st_size,
                "before_windows": len(windows), "active_windows": len(kept), "original_sha256": digest,
                "original_archive": original, "latest_time": payload.get("latest_time")}


def main():
    import sys
    if sys.argv[1:] != ["--compact-approved"] or os.environ.get("PRIMUS_HMD_VNDIRECT_OOM_FIX_APPROVED") != "approved":
        raise SystemExit("approved fixed-path migration only")
    state = MinuteCheckpoint("vn_derivatives/vndirect_dchart_1m.json")
    print(json.dumps(state.compact_existing(), sort_keys=True))


if __name__ == "__main__":
    main()
