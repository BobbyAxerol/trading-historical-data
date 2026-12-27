"""Private CORE30 native-message inspection, NOT qualified L100 book states.

No provider/network, eager history, economic conversion, public endpoint or
release bypass. The immutable index is operator evidence, not consumer authority.
"""
from __future__ import annotations

import base64
import datetime as dt
import hashlib
import json
from pathlib import Path

from .okx_archive import CandidateArchiveReader, OkxArchiveError, SourceProfileUnqualified, _sha

DAY_MS = 86400000
STATUS = "CORE30_NATIVE_MESSAGES_VALIDATED_PRIVATE"


class CoreDayMessageReader(CandidateArchiveReader):
    def __init__(self, result_path, *, expected_sha256, allowed_root):
        self.path = Path(result_path)
        root = Path(allowed_root).resolve()
        if (self.path.is_symlink() or not self.path.resolve().is_relative_to(root)
                or self.path.stat().st_size > 32*1024**2 or _sha(self.path) != expected_sha256):
            raise OkxArchiveError("pinned daily result identity/path")
        self.snapshot_id = expected_sha256
        self.result = json.loads(self.path.read_text())
        if (self.result.get("status") != "SOURCE_COMPLETE_CORE30_NUMERIC_VALIDATED_NOT_RELEASED"
                or self.result.get("gzip_eof_crc") != "PASS" or self.result.get("logical_readback") != "PASS"
                or self.result.get("consumer_released") is not False or self.result.get("replay_qualified") is not False):
            raise OkxArchiveError("not a validated private numeric segment")
        self.meta = dict(self.result["part"], row_groups=self.result["row_groups"])
        self.file = Path(self.meta["path"])
        if (self.file.is_symlink() or not self.file.resolve().is_relative_to(root)
                or self.file.stat().st_size != self.meta["bytes"] or _sha(self.file) != self.meta["sha256"]):
            raise OkxArchiveError("pinned numeric part identity/path")
        stat = self.file.stat()
        self._identity = (stat.st_ino, stat.st_size, stat.st_mtime_ns)
        self.stats = dict(files_opened=0, groups_read=0, groups_pruned=0, max_input_bytes=0,
                          max_batch_bytes=0, max_backing_bytes=0, rows=0)
        self.continuation = None
        self.closed = False
        self._open_reader = None


class CoreMessageReader:
    """Half-open, cross-day native messages with byte bounds and bound cursor.

    Opening each touched daily part rehashes that part. No prefetch or full-history
    concatenation. Physical order is preserved, including timestamp ties.
    """
    def __init__(self, index_path, *, expected_sha256, allowed_root):
        self.path = Path(index_path)
        if self.path.is_symlink() or self.path.stat().st_size > 1024**2 or _sha(self.path) != expected_sha256:
            raise OkxArchiveError("pinned private index changed")
        self.snapshot_id = expected_sha256
        self.index = json.loads(self.path.read_text())
        if (self.index.get("status") != STATUS or self.index.get("consumer_released") is not False
                or self.index.get("replay_qualified") is not False):
            raise SourceProfileUnqualified("not a private native-message index")
        self.instrument = self.index["instrument"]
        self.root = Path(allowed_root).resolve()
        self.segments = []
        prior_day = None
        for ref in self.index["segments"]:
            path = Path(ref["path"])
            if (path.is_symlink() or not path.resolve().is_relative_to(self.root)
                    or path.stat().st_size > 32*1024**2 or _sha(path) != ref["sha256"]):
                raise OkxArchiveError("pinned result changed/path")
            doc = json.loads(path.read_text())
            day = dt.date.fromisoformat(doc["raw"]["day"])
            if doc["raw"]["product"] != self.instrument or (prior_day and day != prior_day+dt.timedelta(days=1)):
                raise OkxArchiveError("missing/out-of-order/foreign segment")
            self.segments.append((ref, doc, int(dt.datetime.combine(day, dt.time(), dt.timezone.utc).timestamp()*1000)))
            prior_day = day
        if not self.segments:
            raise OkxArchiveError("empty private index")
        self.closed = False
        self.reader = None
        self.continuation = None
        self.stats = dict(files_opened=0, groups_read=0, groups_pruned=0, max_input_bytes=0,
                          max_batch_bytes=0, max_backing_bytes=0, rows=0)

    def iter_messages(self, *, start_ms, end_ms, columns=None, target_bytes=8*1024**2, after=None, cancelled=None):
        columns = list(columns if columns is not None else sorted(CandidateArchiveReader.COLUMNS))
        if (self.closed or type(start_ms) is not int or type(end_ms) is not int or start_ms >= end_ms
                or not columns or len(set(columns)) != len(columns) or not set(columns) <= CandidateArchiveReader.COLUMNS
                or type(target_bytes) is not int or not 1024 <= target_bytes <= 8*1024**2):
            raise OkxArchiveError("invalid/closed half-open request")
        if start_ms < self.segments[0][2] or end_ms > self.segments[-1][2]+DAY_MS:
            raise OkxArchiveError("OUTSIDE_ACCEPTED_COVERAGE; never silently truncate")
        binding = hashlib.sha256(json.dumps([self.snapshot_id, self.instrument, start_ms, end_ms, columns]).encode()).hexdigest()
        resume_segment, inner = -1, None
        if after is not None:
            try:
                if not isinstance(after, str) or len(after) > 8192:
                    raise ValueError("token size/type")
                token = json.loads(base64.b64decode(after, altchars=b'-_', validate=True))
                if (set(token) != {"version", "binding", "segment", "inner"} or token["version"] != 1
                        or token["binding"] != binding or type(token["segment"]) is not int
                        or not 0 <= token["segment"] < len(self.segments) or not isinstance(token["inner"], str)):
                    raise ValueError("cursor binding/shape")
                resume_segment, inner = token["segment"], token["inner"]
                day = self.segments[resume_segment][2]
                if day >= end_ms or day+DAY_MS <= start_ms:
                    raise ValueError("cursor outside selected days")
            except Exception as exc:
                raise OkxArchiveError("invalid continuation") from exc
        try:
            for ordinal, (ref, doc, day) in enumerate(self.segments):
                if self.closed or (cancelled is not None and cancelled()):
                    return
                if ordinal < resume_segment or day >= end_ms or day+DAY_MS <= start_ms:
                    continue
                if _sha(self.path) != self.snapshot_id:
                    raise OkxArchiveError("pinned private index changed")
                with CoreDayMessageReader(ref["path"], expected_sha256=ref["sha256"], allowed_root=self.root) as reader:
                    self.reader = reader
                    try:
                        for batch in reader.iter_messages(instrument=self.instrument, start_ms=max(day, start_ms),
                                end_ms=min(day+DAY_MS, end_ms), columns=columns, target_bytes=target_bytes,
                                after=inner if ordinal == resume_segment else None, cancelled=cancelled):
                            self.continuation = base64.urlsafe_b64encode(json.dumps(dict(version=1, binding=binding,
                                segment=ordinal, inner=reader.continuation)).encode()).decode()
                            yield batch.replace_schema_metadata(dict(batch.schema.metadata or {},
                                output_kind=b'NATIVE_MESSAGES_NOT_BOOK_STATES', replay_qualified=b'false',
                                consumer_released=b'false', continuity=b'UNVERIFIABLE_NO_SEQUENCE'))
                    finally:
                        for key, value in reader.stats.items():
                            self.stats[key] = max(self.stats[key], value) if key.startswith("max_") else self.stats[key]+value
                        self.reader = None
        finally:
            if self.reader is not None:
                self.reader.close()
                self.reader = None

    def open_stateful_archive(self, profile=None):
        raise SourceProfileUnqualified("ARCHIVE_PROFILE_UNQUALIFIED / DATASET_NOT_RELEASED")

    def close(self):
        self.closed = True
        if self.reader is not None:
            self.reader.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
