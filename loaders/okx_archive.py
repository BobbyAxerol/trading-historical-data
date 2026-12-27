"""Private candidate numeric archive inspector; NOT a released book endpoint.

The transport iterator is usable by operator pilots only. Stateful replay
requires an independently qualified archive profile. Never infer that profile
from a current WebSocket or from a successful numeric roundtrip.
"""
from __future__ import annotations

import base64
import hashlib
import json
import re
from pathlib import Path


class OkxArchiveError(RuntimeError):
    pass


class SourceProfileUnqualified(OkxArchiveError):
    pass


def _sha(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024**2), b""):
            digest.update(block)
    return digest.hexdigest()


class QualifiedBookState:
    """One current full source book, never an interval of historical states."""
    def __init__(self, profile):
        if (profile.get("status") != "REPLAY_QUALIFIED"
                or profile.get("quantity_semantics") != "ABSOLUTE_DELETE_ZERO"
                or profile.get("snapshot_complete") is not True
                or not profile.get("evidence_sha256")):
            raise SourceProfileUnqualified("ARCHIVE_PROFILE_UNQUALIFIED: no inferred WS semantics")
        self.bids, self.asks = {}, {}
        self.profile_sha256 = hashlib.sha256(json.dumps(profile,sort_keys=True,separators=(',',':')).encode()).hexdigest()
        self.valid = False
        self.previous_cursor = None

    def apply(self, *, action, bids, asks, cursor, depth=100):
        if type(depth) is not int or not 1 <= depth <= 100:
            raise OkxArchiveError("unsupported served depth")
        if (not isinstance(cursor,tuple) or not cursor
                or any(type(v) is not int or v<0 for v in cursor)):
            raise OkxArchiveError("invalid physical source cursor")
        if self.previous_cursor is not None and (len(cursor)!=len(self.previous_cursor) or cursor <= self.previous_cursor):
            raise OkxArchiveError("non-increasing physical source cursor")
        if type(action) is not int or action not in (0, 1):
            raise OkxArchiveError("unknown archive action")
        if action == 1 and not self.valid:
            raise OkxArchiveError("MISSING_BOOTSTRAP")
        target = ({}, {}) if action == 0 else (dict(self.bids), dict(self.asks))
        for state, levels in zip(target, (bids, asks)):
            seen = set()
            for price, qty, count in levels:
                if any(type(value) is not int for value in (price,qty,count)):
                    raise OkxArchiveError("native state requires exact scaled integers")
                if (price, qty, count) == (0, 0, 0) and action == 0:
                    continue
                if price <= 0 or qty < 0 or count < 0 or price in seen or (qty == 0 and count != 0):
                    raise OkxArchiveError("invalid native level")
                if action == 0 and (qty == 0 or count == 0):
                    raise OkxArchiveError("invalid snapshot liquidity")
                seen.add(price)
                if qty == 0:
                    state.pop(price, None)
                else:
                    state[price] = (qty, count)
            if len(state) > 4096:
                raise OkxArchiveError("source state exceeds admitted bound")
        if target[0] and target[1] and max(target[0]) >= min(target[1]):
            raise OkxArchiveError("INVALID_CROSSED_BOOK")
        self.bids, self.asks = target
        self.previous_cursor, self.valid = cursor, True
        # New immutable tuples: a later update never mutates a previous output.
        return (tuple((p, *target[0][p]) for p in sorted(target[0], reverse=True)[:depth]),
                tuple((p, *target[1][p]) for p in sorted(target[1])[:depth]))

    def checkpoint(self, *, binding):
        """Bounded state payload; caller must durably commit parts/manifest FIRST.

        Binding must hash the pinned manifest, instrument and request/profile
        context. This helper neither writes a checkpoint nor authorizes replay.
        """
        if not isinstance(binding,str) or not re.fullmatch('[0-9a-f]{64}',binding) or not self.valid:
            raise OkxArchiveError('invalid checkpoint binding/state')
        payload=dict(version=1,binding=binding,profile_sha256=self.profile_sha256,
                     cursor=list(self.previous_cursor),
                     bids=[[p,*self.bids[p]] for p in sorted(self.bids,reverse=True)],
                     asks=[[p,*self.asks[p]] for p in sorted(self.asks)])
        encoded=json.dumps(payload,sort_keys=True,separators=(',',':')).encode()
        return dict(payload,state_sha256=hashlib.sha256(encoded).hexdigest())

    def restore(self, checkpoint, *, binding):
        """Validate complete checkpoint atomically; never restore top100 alone."""
        if (not isinstance(binding,str) or not re.fullmatch('[0-9a-f]{64}',binding)
                or not isinstance(checkpoint,dict) or len(json.dumps(checkpoint))>1024**2
                or set(checkpoint)!={'version','binding','profile_sha256','cursor','bids','asks','state_sha256'}):
            raise OkxArchiveError('invalid checkpoint shape/size')
        payload={k:v for k,v in checkpoint.items() if k!='state_sha256'}
        expected=hashlib.sha256(json.dumps(payload,sort_keys=True,separators=(',',':')).encode()).hexdigest()
        if (checkpoint['version']!=1 or checkpoint['binding']!=binding
                or checkpoint['profile_sha256']!=self.profile_sha256 or checkpoint['state_sha256']!=expected):
            raise OkxArchiveError('checkpoint integrity/profile/binding mismatch')
        # Reuse transition validation on a temporary instance. Failed restore
        # must not destroy an already valid book/cursor.
        temporary=object.__new__(QualifiedBookState)
        temporary.bids,temporary.asks={},{}
        temporary.valid=False;temporary.previous_cursor=None
        temporary.apply(action=0,bids=checkpoint['bids'],asks=checkpoint['asks'],cursor=tuple(checkpoint['cursor']))
        if temporary.checkpoint_payload_order()!=(checkpoint['bids'],checkpoint['asks']):
            raise OkxArchiveError('checkpoint side order is not canonical')
        self.bids,self.asks=temporary.bids,temporary.asks
        self.valid,self.previous_cursor=True,temporary.previous_cursor

    def checkpoint_payload_order(self):
        return ([[p,*self.bids[p]] for p in sorted(self.bids,reverse=True)],
                [[p,*self.asks[p]] for p in sorted(self.asks)])


class CandidateArchiveReader:
    """Manifest-pinned, pull-based transport inspection. No public gate bypass."""
    COLUMNS = {"member_ordinal", "row_offset", "instrument", "action", "event_ts_ms", "bids", "asks"}

    def __init__(self, result_path, *, variant="i64-zstd3"):
        self.path = Path(result_path).resolve()
        self.snapshot_id = _sha(self.path)
        payload = json.loads(self.path.read_text())
        if payload.get("status") != "EXACT_NUMERIC_TRANSPORT_VALIDATED_NOT_REPLAY_RELEASED":
            raise OkxArchiveError("candidate transport is not validated")
        self.result = payload
        self.meta = payload["variants"][variant]
        candidate = self.path.parent/self.meta["path"]
        if candidate.is_symlink() or candidate.resolve().parent != self.path.parent:
            raise OkxArchiveError("manifest file escapes candidate root")
        self.file = candidate
        if candidate.stat().st_size != self.meta["bytes"] or _sha(candidate) != self.meta["sha256"]:
            raise OkxArchiveError("manifest file hash/length mismatch")
        self._identity = (candidate.stat().st_ino, candidate.stat().st_size, candidate.stat().st_mtime_ns)
        self.stats = {"files_opened": 0, "groups_read": 0, "groups_pruned": 0,
                      "max_input_bytes": 0, "max_batch_bytes": 0, "max_backing_bytes": 0, "rows": 0}
        self.continuation = None
        self.closed = False
        self._open_reader = None

    def _unchanged(self):
        stat = self.file.stat()
        if (stat.st_ino, stat.st_size, stat.st_mtime_ns) != self._identity or _sha(self.path) != self.snapshot_id:
            raise OkxArchiveError("pinned candidate mutated")

    def iter_messages(self, *, instrument, start_ms, end_ms, columns=None, target_bytes=8*1024**2,
                      after=None, cancelled=None):
        import pyarrow.compute as pc
        import pyarrow.parquet as pq
        if self.closed or type(start_ms) is not int or type(end_ms) is not int or start_ms >= end_ms:
            raise OkxArchiveError("invalid/closed half-open request")
        columns = list(columns if columns is not None else ["member_ordinal", "row_offset", "instrument", "action", "event_ts_ms", "bids", "asks"])
        if (not columns or len(set(columns)) != len(columns) or not set(columns) <= self.COLUMNS
                or type(target_bytes) is not int or not 1024 <= target_bytes <= 8*1024**2):
            raise OkxArchiveError("unsupported columns/byte budget")
        binding = hashlib.sha256(json.dumps([self.snapshot_id, instrument, start_ms, end_ms, columns], sort_keys=True).encode()).hexdigest()
        resume_group, resume_row = -1, -1
        if after is not None:
            try:
                if not isinstance(after, str) or len(after) > 8192:
                    raise ValueError("token size/type")
                token = json.loads(base64.b64decode(after, altchars=b'-_', validate=True))
                if set(token) != {"binding", "group", "source_row"} or token["binding"] != binding:
                    raise ValueError("cursor binding mismatch")
                resume_group, resume_row = token["group"], token["source_row"]
                if type(resume_group) is not int or type(resume_row) is not int or resume_group < 0 or resume_row < 0:
                    raise ValueError("invalid cursor")
                if resume_group >= len(self.meta["row_groups"]) or resume_row >= self.meta["row_groups"][resume_group]["rows"]:
                    raise ValueError("cursor outside source")
            except Exception as exc:
                raise OkxArchiveError("invalid continuation") from exc
        source_columns = list(dict.fromkeys(columns+["instrument", "event_ts_ms"]))
        self._unchanged()
        reader = pq.ParquetFile(self.file)
        self._open_reader = reader
        self.stats["files_opened"] += 1
        try:
            for group, info in enumerate(self.meta["row_groups"]):
                if self.closed or (cancelled is not None and cancelled()):
                    return
                if (group < resume_group or info["max_ts_ms"] < start_ms or info["min_ts_ms"] >= end_ms
                        or instrument not in info["instruments"]):
                    self.stats["groups_pruned"] += 1
                    continue
                if info["arrow_bytes"] > 32*1024**2:
                    raise OkxArchiveError("input group exceeds admitted decode budget")
                self._unchanged()
                table = reader.read_row_group(group, columns=source_columns, use_threads=False)
                self.stats["groups_read"] += 1
                self.stats["max_input_bytes"] = max(self.stats["max_input_bytes"], table.get_total_buffer_size())
                if table.get_total_buffer_size() > 32*1024**2:
                    raise OkxArchiveError("decoded input exceeds hard bound")
                begin = resume_row+1 if group == resume_group else 0
                while begin < table.num_rows:
                    if self.closed or (cancelled is not None and cancelled()):
                        return
                    end = min(table.num_rows, begin+256)
                    while True:
                        candidate = table.slice(begin, end-begin)
                        mask = pc.and_(pc.equal(candidate["instrument"], instrument), pc.and_(
                            pc.greater_equal(candidate["event_ts_ms"], start_ms), pc.less(candidate["event_ts_ms"], end_ms)))
                        output = candidate.filter(mask).select(columns).combine_chunks()
                        if output.nbytes <= target_bytes and output.get_total_buffer_size() <= target_bytes:
                            break
                        if end-begin == 1:
                            raise OkxArchiveError("STATE_FRAME_TOO_LARGE")
                        end = begin+max(1, (end-begin)//2)
                    self.continuation = base64.urlsafe_b64encode(json.dumps({"binding":binding,"group":group,"source_row":end-1}).encode()).decode()
                    begin = end
                    if output.num_rows:
                        self.stats["rows"] += output.num_rows
                        self.stats["max_batch_bytes"] = max(self.stats["max_batch_bytes"], output.nbytes)
                        self.stats["max_backing_bytes"] = max(self.stats["max_backing_bytes"], output.get_total_buffer_size())
                        # One independently owned filtered result, not all history.
                        yield output.to_batches(max_chunksize=output.num_rows)[0]
        finally:
            reader.close()
            self._open_reader = None

    def open_stateful_archive(self, profile=None):
        # No operator numeric inspection is implicitly a public consumer release.
        if not self.result.get("replay_qualified") or not self.result.get("consumer_released"):
            raise SourceProfileUnqualified("DATASET_NOT_RELEASED / ARCHIVE_PROFILE_UNQUALIFIED")
        return QualifiedBookState(profile or {})

    def close(self):
        self.closed = True
        if self._open_reader is not None:
            self._open_reader.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
