"""Small, dependency-light Phase 7 metrics helpers."""

from __future__ import annotations

import os
import resource
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


def bytes_under(path: Path) -> int:
    if not path.exists():
        return 0
    return sum(item.stat().st_size for item in path.rglob("*") if item.is_file())


def process_peak_rss_mb() -> float:
    # Linux reports ru_maxrss in KiB.  The collector image is Linux-only.
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 2)


def pyarrow_allocated_bytes() -> int | None:
    try:
        import pyarrow as pa

        return int(pa.total_allocated_bytes())
    except Exception:  # pragma: no cover - best-effort observability only
        return None


@dataclass
class SnapshotMetrics:
    """Incrementally accumulated metrics, avoiding a full output reload."""

    days_processed: int = 0
    days_skipped: int = 0
    output_files: int = 0
    output_rows: int = 0
    timestamps: int = 0
    eligible_rows: int = 0
    unavailable_rows: int = 0
    stale_anchor_rows: int = 0
    activity_rejected_rows: int = 0
    max_rows_per_timestamp: int = 0
    max_expiries_per_timestamp: int = 0
    peak_rss_mb: float = 0.0
    day_row_counts: list[int] = field(default_factory=list)

    def record_day(self, rows: list[dict[str, Any]], *, expiries_by_timestamp: dict[int, set[int]]) -> None:
        self.days_processed += 1
        self.output_files += 1
        self.output_rows += len(rows)
        self.day_row_counts.append(len(rows))
        counts: dict[int, int] = {}
        for row in rows:
            timestamp = int(row["timestamp_ms"])
            counts[timestamp] = counts.get(timestamp, 0) + 1
            if bool(row["entry_eligible"]):
                self.eligible_rows += 1
            flags = int(row["quality_flags"])
            if flags & (1 << 2):
                self.unavailable_rows += 1
            if flags & (1 << 4):
                self.stale_anchor_rows += 1
            if flags & (1 << 5):
                self.activity_rejected_rows += 1
        self.timestamps += len(counts)
        if counts:
            self.max_rows_per_timestamp = max(self.max_rows_per_timestamp, max(counts.values()))
        if expiries_by_timestamp:
            self.max_expiries_per_timestamp = max(
                self.max_expiries_per_timestamp,
                max(len(values) for values in expiries_by_timestamp.values()),
            )
        self.peak_rss_mb = max(self.peak_rss_mb, process_peak_rss_mb())

    def as_payload(self) -> dict[str, Any]:
        return {
            "days_processed": self.days_processed,
            "days_skipped": self.days_skipped,
            "output_files": self.output_files,
            "output_rows": self.output_rows,
            "timestamps": self.timestamps,
            "entry_eligible_rows": self.eligible_rows,
            "entry_eligible_ratio": round(self.eligible_rows / self.output_rows, 8) if self.output_rows else 0.0,
            "snapshot_unavailable_rows": self.unavailable_rows,
            "stale_anchor_rows": self.stale_anchor_rows,
            "activity_rejected_rows": self.activity_rejected_rows,
            "rows_per_timestamp_max": self.max_rows_per_timestamp,
            "expiries_per_timestamp_max": self.max_expiries_per_timestamp,
            "peak_rss_mb": self.peak_rss_mb,
            "pyarrow_allocated_bytes": pyarrow_allocated_bytes(),
            "day_rows_min": min(self.day_row_counts) if self.day_row_counts else 0,
            "day_rows_max": max(self.day_row_counts) if self.day_row_counts else 0,
        }


def disk_usage_payload(path: Path) -> dict[str, float | int | str]:
    usage = os.statvfs(path)
    block_size = int(usage.f_frsize or usage.f_bsize)
    return {
        "path": str(path),
        "total_bytes": int(usage.f_blocks * block_size),
        "free_bytes": int(usage.f_bavail * block_size),
        "free_gib": round((usage.f_bavail * block_size) / (1024**3), 3),
    }


__all__ = ["SnapshotMetrics", "bytes_under", "disk_usage_payload", "process_peak_rss_mb", "pyarrow_allocated_bytes"]
