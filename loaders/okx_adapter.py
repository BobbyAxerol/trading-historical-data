"""Incremental, native-unit OKX data-side adapter. No QuantBT dependency.

The protocol is documented in OKX_INCREMENTAL_CONSUMER_CONTRACT.md. An ACK
commits input, engine and output together; fetched input is never an ACK.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import heapq
import json

from .okx_archive import OkxArchiveError
from .okx_replay import (_ADMISSION, HistoricalDataCoverage, ReaderResourceBusy,
                         _request, _root)

CONTRACT = 'hmd-okx-incremental-v1'
TIE_POLICY = 'KNOWN_TIME_THEN_EVENT_TIME_THEN_DECLARED_STREAM_ORDER_V1'


def _is_sha256(value):
    return isinstance(value, str) and len(value) == 64 and all(c in '0123456789abcdef' for c in value)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


class IncrementalContractError(OkxArchiveError):
    pass


@dataclass(frozen=True)
class TapeEvent:
    stream: str
    event_ms: int
    known_ms: int
    cursor: str
    kind: str
    bids: tuple = ()
    asks: tuple = ()
    payload: tuple = ()

    def __post_init__(self):
        if (not self.stream or not self.cursor or type(self.event_ms) is not int
                or type(self.known_ms) is not int or self.known_ms < self.event_ms
                or self.kind not in {'book', 'trade', 'funding', 'borrow', 'expiry', 'reference'}
                or not all(isinstance(v, tuple) for v in (self.bids, self.asks, self.payload))):
            raise IncrementalContractError('invalid event identity/time/immutable payload')

    def document(self):
        return dict(stream=self.stream, event_ms=self.event_ms, known_ms=self.known_ms,
                    cursor=self.cursor, kind=self.kind, bids=self.bids,
                    asks=self.asks, payload=self.payload)

    @classmethod
    def restore(cls, doc):
        return cls(**dict(doc, bids=tuple(map(tuple, doc['bids'])),
                          asks=tuple(map(tuple, doc['asks'])), payload=tuple(map(tuple, doc['payload']))))


@dataclass(frozen=True)
class CausalFrame:
    event: TapeEvent
    books: tuple[TapeEvent, ...]
    valid: bool
    issues: tuple[str, ...]


@dataclass(frozen=True)
class IncrementalBatch:
    batch_id: str
    sequence: int
    frames: tuple[CausalFrame, ...]
    accounted_bytes: int


class CausalMerge:
    """Bounded k-way merge: one lookahead/stream, no provider IO or retries.

    Equal-time ordering is a simulation convention, NOT venue global order.
    Each input must be ordered by (known_ms,event_ms); same-time records retain
    physical source order. No synthetic simultaneous grid is manufactured.
    """
    def __init__(self, sources, *, required_books, max_age_ms, max_skew_ms,
                 missing_policy, initial_books=()):
        if (not 1 <= len(sources) <= 12 or len(set(sources)) != len(sources)
                or type(max_age_ms) is not int or max_age_ms <= 0
                or type(max_skew_ms) is not int or max_skew_ms < 0
                or missing_policy not in {'raise', 'mark_invalid'}
                or not required_books or set(required_books) - set(sources)):
            raise IncrementalContractError('explicit bounded streams/freshness/skew policy required')
        self.sources = {name: iter(value) for name, value in sources.items()}
        self.order = {name: i for i, name in enumerate(sources)}
        self.required = tuple(required_books)
        self.max_age_ms, self.max_skew_ms, self.policy = max_age_ms, max_skew_ms, missing_policy
        self.books = {event.stream: event for event in initial_books}
        self.heap, self.last, self.pending_source = [], {}, None
        for name in self.sources:
            self._advance(name)

    def _advance(self, name):
        event = next(self.sources[name], None)
        if event is None:
            return
        if not isinstance(event, TapeEvent) or event.stream != name:
            raise IncrementalContractError('source identity mismatch')
        key = (event.known_ms, event.event_ms)
        if name in self.last and key < self.last[name]:
            raise IncrementalContractError('SOURCE_TIME_REGRESSION; never sort/reorder source history silently')
        self.last[name] = key
        heapq.heappush(self.heap, (*key, self.order[name], event))

    def __iter__(self):
        return self

    def __next__(self):
        if self.pending_source is not None:
            self._advance(self.pending_source)
            self.pending_source = None
        if not self.heap:
            raise StopIteration
        _, _, _, event = heapq.heappop(self.heap)
        self.pending_source = event.stream
        if event.kind == 'book':
            self.books[event.stream] = event
        issues = []
        view = tuple(self.books[name] for name in self.required if name in self.books)
        if len(view) != len(self.required):
            issues.append('MISSING_LEG_CONTEXT')
        for book in view:
            if book.known_ms > event.known_ms or book.event_ms > event.known_ms:
                issues.append('FUTURE_LEG_CONTEXT')
            if event.known_ms - book.event_ms > self.max_age_ms:
                issues.append('STALE_CROSS_LEG_VIEW')
            if not book.bids or not book.asks:
                issues.append('EMPTY_EXECUTABLE_SIDE')
        if view and max(b.event_ms for b in view) - min(b.event_ms for b in view) > self.max_skew_ms:
            issues.append('CROSS_LEG_SKEW')
        issues = tuple(sorted(set(issues)))
        if issues and self.policy == 'raise':
            raise IncrementalContractError(','.join(issues))
        return CausalFrame(event, view, not issues, issues)

    def close(self):
        for source in self.sources.values():
            close = getattr(source, 'close', None)
            if close:
                close()
        self.heap.clear()


class _BookSource:
    def __init__(self, root, name, request, *, after, target_bytes, depth):
        from .okx_books import CoreBookReader
        params = _request(instruments=[name], **request)
        coverage = HistoricalDataCoverage(storage_root=root).check(dict(request, instruments=[name]))
        coverage.require('book_replay').require('native_quantity')
        self.reader = CoreBookReader.from_released(root, name, snapshot_id=coverage.details['snapshot_id'])
        self.name, self.depth = name, depth
        self.iterator = self.reader.iter_batches(start_ms=params['start_ms'], end_ms=params['end_ms'],
            depth=depth, after=after, target_bytes=target_bytes, max_rows=256, include_cursors=True)
        try:
            self.batch = next(self.iterator, None)  # At most one bounded batch; no background prefetch.
        except BaseException:
            self.iterator.close()
            self.reader.close()
            raise
        self.index = 0

    def context(self):
        state = self.reader.initial_checkpoint
        stamp = self.reader.initial_checkpoint_time_ms
        if state is None or stamp is None:
            return None
        return TapeEvent(self.name, stamp, stamp, 'CONTEXT_NOT_CONSUMED', 'book',
            tuple(map(tuple, state['bids'][:self.depth])), tuple(map(tuple, state['asks'][:self.depth])))

    def __iter__(self):
        return self

    def __next__(self):
        if self.batch is None:
            raise StopIteration
        if self.index == self.batch.num_rows:
            self.batch = None
            self.batch = next(self.iterator, None)
            self.index = 0
            if self.batch is None:
                raise StopIteration
        row = self.index
        self.index += 1
        def levels(name):
            values = self.batch.column(name)[row].values
            return tuple(zip(*(values.field(k).to_pylist() for k in ('price', 'quantity', 'order_count'))))
        stamp = self.batch.column('event_ts_ms')[row].as_py()
        return TapeEvent(self.name, stamp, stamp, self.batch.column('source_continuation')[row].as_py(),
                         'book', levels('bids'), levels('asks'))

    def close(self):
        self.batch = None
        self.iterator.close()
        self.reader.close()


class IncrementalReplay:
    """Data-side ACK protocol, not certification of external engine recovery.

    Caller must durably commit engine+outputs and the returned checkpoint in
    its run-local transaction. No storage writes or QuantBT import occur here.
    """
    def __init__(self, sources, *, config, initial_books=(), checkpoint=None, owned=False):
        self.config, self.binding = json.loads(canonical(config)), digest(config)
        self.closed, self.owned = False, owned
        self.sequence, self.committed, self.last_checkpoint = 0, {}, None
        self.ack_books = {b.stream: b for b in initial_books}
        self.pending, self.staged = None, None
        self.max_bytes = config['target_bytes']
        if checkpoint is not None:
            body = dict(checkpoint)
            identity = body.pop('sha256', None)
            if (identity != digest(body) or body.get('binding') != self.binding
                    or body.get('contract') != CONTRACT or body.get('config') != config
                    or type(body.get('sequence')) is not int or body['sequence'] < 1):
                raise IncrementalContractError('checkpoint integrity/config/version mismatch')
            self.sequence, self.committed = body['sequence'], dict(body['consumed'])
            if set(self.committed) - set(sources):
                raise IncrementalContractError('checkpoint unknown stream')
            self.ack_books = {b['stream']: TapeEvent.restore(b) for b in body['books']}
            self.last_checkpoint = json.loads(canonical(checkpoint))
        self.merge = CausalMerge(sources, required_books=config['instruments'],
            max_age_ms=config['max_age_ms'], max_skew_ms=config['max_skew_ms'],
            missing_policy=config['missing_policy'], initial_books=tuple(self.ack_books.values()))

    def __iter__(self):
        return self

    def __next__(self):
        if self.closed:
            raise IncrementalContractError('session closed')
        if self.pending is not None:
            raise IncrementalContractError('ACK_REQUIRED_BEFORE_NEXT_BATCH')
        frames, size = [], 0
        while len(frames) < 4096:
            frame = self.staged
            self.staged = None
            if frame is None:
                frame = next(self.merge, None)
            if frame is None:
                break
            # Count each logical view even where immutable objects share memory;
            # conservative Python-object allowance, not a claim about engine RSS.
            width = 2048 + sum(2048 + 160*(len(b.bids)+len(b.asks)) for b in frame.books)
            width += len(canonical(frame.event.document())) * 2
            if width > self.max_bytes:
                raise IncrementalContractError('STATE_FRAME_TOO_LARGE')
            if frames and size + width > self.max_bytes:
                self.staged = frame
                break
            frames.append(frame)
            size += width
        if not frames:
            self.close()
            raise StopIteration
        payload = dict(binding=self.binding, sequence=self.sequence+1,
                       events=[f.event.document() for f in frames])
        self.pending = IncrementalBatch(digest(payload), self.sequence+1, tuple(frames), size)
        return self.pending

    def ack(self, batch_id, *, engine_checkpoint, output_commit):
        if self.pending is None or batch_id != self.pending.batch_id:
            raise IncrementalContractError('ACK_UNKNOWN_OR_OUT_OF_ORDER_BATCH')
        required = {'engine_version', 'config_sha256', 'portfolio', 'orders', 'rolling',
                    'timers', 'financial', 'rng'}
        if (not isinstance(engine_checkpoint, dict) or required - set(engine_checkpoint)
                or engine_checkpoint['engine_version'] != self.config['engine_version']
                or engine_checkpoint['config_sha256'] != self.config['engine_config_sha256']
                or not isinstance(output_commit, dict)
                or set(output_commit) != {'run_id', 'sequence', 'sha256'}
                or output_commit['run_id'] != self.config['run_id']
                or type(output_commit['sequence']) is not int or output_commit['sequence'] != self.pending.sequence
                or not _is_sha256(output_commit['sha256'])
                or len(canonical(engine_checkpoint)) > 4*1024**2):
            raise IncrementalContractError('ENGINE_INPUT_OUTPUT_COMMIT_MISMATCH')
        committed = dict(self.committed)
        books = dict(self.ack_books)
        for frame in self.pending.frames:
            committed[frame.event.stream] = frame.event.cursor
            for book in frame.books:
                books[book.stream] = book
        body = dict(contract=CONTRACT, binding=self.binding, config=self.config,
                    sequence=self.pending.sequence, consumed=committed,
                    books=[books[name].document() for name in sorted(books)],
                    engine=engine_checkpoint, output=output_commit,
                    previous_sha256=None if self.last_checkpoint is None else self.last_checkpoint['sha256'],
                    durability='CONSUMER_MUST_ATOMICALLY_PERSIST_ENGINE_OUTPUT_AND_THIS_CHECKPOINT')
        result = dict(body, sha256=digest(body))
        self.committed, self.ack_books, self.sequence = committed, books, self.pending.sequence
        self.last_checkpoint, self.pending = json.loads(canonical(result)), None
        return json.loads(canonical(self.last_checkpoint))

    def close(self):
        if self.closed:
            return
        self.closed = True
        self.merge.close()
        self.staged = self.pending = None
        if self.owned:
            _ADMISSION.release()
            self.owned = False

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class OkxIncrementalAdapter:
    def __init__(self, *, storage_root=None):
        self.storage_root = _root(storage_root)

    def open_replay(self, *, instruments, run_id, engine_version, engine_config_sha256,
                    max_age_ms, max_skew_ms, missing_policy='raise', target_bytes=8*1024**2,
                    checkpoint=None, **request):
        if (not isinstance(instruments, (list, tuple)) or not 2 <= len(instruments) <= 4
                or len(set(instruments)) != len(instruments)
                or type(target_bytes) is not int or not 256*1024 <= target_bytes <= 8*1024**2
                or not all(isinstance(v, str) and v for v in (run_id, engine_version, engine_config_sha256))
                or not _is_sha256(engine_config_sha256)):
            raise IncrementalContractError('explicit bounded multi-leg/engine identity required')
        request = dict(request, depth=request.get('depth', 100))
        releases = {name: HistoricalDataCoverage(storage_root=self.storage_root).check(
            dict(request, instruments=[name])).require('book_replay').as_dict()['snapshot_id'] for name in instruments}
        config = dict(contract=CONTRACT, instruments=list(instruments), request=request, snapshots=releases,
                      run_id=run_id, engine_version=engine_version, engine_config_sha256=engine_config_sha256,
                      max_age_ms=max_age_ms, max_skew_ms=max_skew_ms, missing_policy=missing_policy,
                      target_bytes=target_bytes, tie_policy=TIE_POLICY, time_policy='ARCHIVE_PUSH_TIME_ASSUMPTION',
                      external_engine_certified=False, economic_conversion=False)
        # Verify resume identity before reading its cursors or allocating streams.
        if checkpoint is not None:
            body = dict(checkpoint); claimed = body.pop('sha256', None)
            if claimed != digest(body) or body.get('binding') != digest(config):
                raise IncrementalContractError('checkpoint identity mismatch')
        if not _ADMISSION.acquire(blocking=False):
            raise ReaderResourceBusy('READER_RESOURCE_BUSY: one grouped replay per process')
        sources = {}
        try:
            for name in instruments:
                sources[name] = _BookSource(self.storage_root, name, request,
                    after=None if checkpoint is None else checkpoint['consumed'].get(name),
                    target_bytes=max(64*1024, target_bytes//len(instruments)), depth=request['depth'])
            initial = tuple(v for source in sources.values() if (v := source.context()) is not None)
            return IncrementalReplay(sources, config=config, initial_books=initial, checkpoint=checkpoint, owned=True)
        except BaseException:
            for source in sources.values():
                source.close()
            _ADMISSION.release()
            raise
