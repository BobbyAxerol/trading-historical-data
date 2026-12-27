"""Additive, read-only public SDK contract for accepted OKX L100 releases.

No direct private-state paths, provider fallback, pandas history, writes or
caller-supplied qualification profiles. Not a release/promote implementation.
"""
from __future__ import annotations

import copy
from dataclasses import dataclass
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import threading

from storage_manifest import (StorageCompatibilityError, StorageManifestError,
                              assert_loader_compatible, read_release_manifest,
                              validate_accepted_release_manifest)
from .okx_archive import OkxArchiveError, QualifiedBookState, SourceProfileUnqualified, _sha
from .okx_profile import validate_profile
from .okx_snapshot_catalog import select_reference, SnapshotUnavailable

DATASET_ID = 'okx_orderbook_v1'
CONTRACT = 'hmd-okx-books-v1'
PRODUCTS = {'BETH-ETH', 'ETH-USDT', 'ETH-USD-SWAP', 'ETH-USDT-SWAP'}
_ADMISSION = threading.BoundedSemaphore(1)  # Process-local, NOT a host scheduler.


class BookReplayUnavailable(StorageCompatibilityError):
    pass


class ReaderResourceBusy(OkxArchiveError):
    pass


def _root(storage_root):
    value = storage_root or os.environ.get('HISTORICAL_MARKET_DATA_ROOT')
    return Path(value or Path(__file__).resolve().parent.parent/'storage').resolve()


def _utc_ms(value):
    if isinstance(value, dt.datetime):
        stamp = value
    elif isinstance(value, str):
        try:
            stamp = dt.datetime.fromisoformat(value.replace('Z', '+00:00'))
        except ValueError as exc:
            raise OkxArchiveError('ISO8601 datetime required') from exc
    else:
        raise OkxArchiveError('timezone-aware datetime or ISO8601 string required')
    if stamp.tzinfo is None or stamp.utcoffset() is None or stamp.microsecond % 1000:
        raise OkxArchiveError('explicit timezone and millisecond-or-coarser precision required')
    delta = stamp.astimezone(dt.timezone.utc)-dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
    return (delta.days*86400+delta.seconds)*1000+delta.microseconds//1000


def _request(*, venue, instruments, start_date, end_date, end_exclusive, depth=100,
             snapshot_id=None, required_representation='validated_incremental', missing_policy='raise',
             check_val=True, emit_mode='state_at_source_event', time_policy='archive_push_time',
             require_full_depth=False):
    if (venue != 'OKX' or not isinstance(instruments, (list, tuple)) or len(instruments) != 1
            or not isinstance(instruments[0], str)):
        raise OkxArchiveError('one explicit supported OKX instrument required')
    from .okx_derivative_books import derivative_identity
    if instruments[0] not in PRODUCTS and derivative_identity(instruments[0]) is None:
        raise OkxArchiveError('one supported CORE30 or ETH coin dated instrument required; no implicit multi-leg merge')
    if (end_exclusive is not True or check_val is not True or missing_policy != 'raise'
            or not isinstance(required_representation, str)
            or required_representation not in {'validated_incremental', 'archive_snapshot_update_stateful'}
            or emit_mode != 'state_at_source_event' or time_policy != 'archive_push_time'
            or type(depth) is not int or not 1 <= depth <= 100 or type(require_full_depth) is not bool):
        raise OkxArchiveError('unsupported validation/time/emit/depth policy; no resample or candle fallback')
    if snapshot_id is not None and (not isinstance(snapshot_id, str) or not re.fullmatch('[0-9a-f]{64}', snapshot_id)):
        raise OkxArchiveError('snapshot_id must be the immutable release bundle SHA256')
    a, b = _utc_ms(start_date), _utc_ms(end_date)
    if a >= b:
        raise OkxArchiveError('nonempty half-open interval required')
    return dict(instrument=instruments[0], start_ms=a, end_ms=b, depth=depth,
                snapshot_id=snapshot_id, require_full_depth=require_full_depth)


def _pinned_json(root, ref, *, max_bytes=16*1024**2):
    if (not isinstance(ref, dict) or set(ref) != {'path', 'sha256'}
            or not isinstance(ref['path'], str) or not isinstance(ref['sha256'], str)
            or not re.fullmatch('[0-9a-f]{64}', ref['sha256'])):
        raise BookReplayUnavailable('invalid immutable release reference')
    relative = Path(ref['path'])
    if relative.is_absolute() or '..' in relative.parts:
        raise BookReplayUnavailable('consumer references must be storage-root-relative')
    path = root/relative
    if not path.resolve().is_relative_to(root):
        raise BookReplayUnavailable('consumer reference escapes read-only storage')
    for parent in (path, *path.parents):
        if parent == root:
            break
        if parent.is_symlink():
            raise BookReplayUnavailable('symlink in immutable release reference')
    if path.stat().st_size > max_bytes:
        raise BookReplayUnavailable('immutable release reference hash/length changed')
    with path.open('rb') as stream:
        body=stream.read(max_bytes+1)
    if len(body)>max_bytes or hashlib.sha256(body).hexdigest()!=ref['sha256']:
        raise BookReplayUnavailable('immutable release reference hash/length changed')
    value=json.loads(body)
    if not isinstance(value,dict):
        raise BookReplayUnavailable('immutable release document must be an object')
    return path,value


def resolve_release(storage_root, instrument, *, snapshot_id=None):
    root = _root(storage_root)
    release = validate_accepted_release_manifest(read_release_manifest(root))
    if not any(x['dataset_id'] == DATASET_ID for x in release['datasets']):
        raise BookReplayUnavailable('OKX_NOT_RELEASED: no accepted okx_orderbook_v1 dataset; private numeric files are not consumer authority')
    contract = assert_loader_compatible(root, dataset_id=DATASET_ID, loader_contract_version=CONTRACT)
    try:
        ref = select_reference(root,contract,contract=CONTRACT,snapshot_id=snapshot_id)
    except SnapshotUnavailable as exc:
        raise BookReplayUnavailable(f'snapshot selection failed: {exc}') from exc
    _, bundle = _pinned_json(root, ref)
    if (bundle.get('status') != 'PASS' or bundle.get('contract_version') != CONTRACT
            or bundle.get('consumer_released') is not True or bundle.get('replay_qualified') is not True):
        raise BookReplayUnavailable('OKX archive release/source profile is not accepted')
    instruments=bundle.get('instruments')
    if not isinstance(instruments,dict):
        raise BookReplayUnavailable('release instrument mapping must be an object')
    entry = instruments.get(instrument)
    if not isinstance(entry, dict):
        raise BookReplayUnavailable('instrument not declared by accepted book release')
    manifest_path, manifest = _pinned_json(root, entry.get('manifest_reference'))
    if (manifest.get('status') != 'QUALIFIED_RELEASED_CORE30' or manifest.get('public_consumer_release') is not True
            or manifest.get('instrument') != instrument):
        raise BookReplayUnavailable('instrument replay manifest is not accepted')
    profile = manifest.get('profile', {})
    if not isinstance(profile,dict):
        raise BookReplayUnavailable('source profile must be an object')
    try:
        validate_profile(profile, instrument)
    except ValueError as exc:
        raise BookReplayUnavailable(str(exc)) from exc
    try:
        QualifiedBookState(profile)
    except SourceProfileUnqualified as exc:
        raise BookReplayUnavailable(str(exc)) from exc
    if (not isinstance(profile.get('native_quantity_unit'), str) or not profile['native_quantity_unit'].strip()
            or profile.get('native_quantity_unit') in {'UNKNOWN', 'UNQUALIFIED'}
            or profile.get('source_time_semantics') != 'ARCHIVE_PUSH_TIME'):
        raise BookReplayUnavailable('quantity unit or source timestamp semantics unqualified')
    proof_ref = entry.get('profile_evidence_reference')
    _, proof = _pinned_json(root, proof_ref)
    body = {k:v for k,v in profile.items() if k != 'evidence_sha256'}
    if (profile['evidence_sha256'] != proof_ref['sha256'] or proof.get('status') != 'PROFILE_ACCEPTED'
            or proof.get('profile') != body):
        raise BookReplayUnavailable('source-profile evidence hash/body not accepted')
    report = dict(status='RELEASED_BOOK_REPLAY', dataset_id=DATASET_ID, venue='OKX', instrument=instrument,
                  snapshot_id=ref['sha256'], representation='archive_snapshot_update_stateful',
                  source_time_semantics='ARCHIVE_PUSH_TIME', exchange_event_time_available=False,
                  receive_time_available=False, continuity='UNVERIFIABLE_NO_SEQUENCE', queue_observability=False,
                  native_quantity_unit=profile['native_quantity_unit'], economic_conversion=False,
                  native_quantity=True, venue_sequence_continuity=False,
                  profile_id=profile['profile_id'], acceptance_basis=profile['acceptance_basis'],
                  qualification_scope=profile['qualification_scope'], producer_certified=False,
                  historical_contract_factors='NOT_APPLIED',
                  source_profile_sha256=proof_ref['sha256'], engine_integration='NOT_CERTIFIED_BY_READER',
                  multi_leg_merge=False, prefetch_batches=0, process_concurrent_replays=1)
    return dict(manifest_path=manifest_path, manifest_sha256=entry['manifest_reference']['sha256'],
                snapshot_id=ref['sha256'], report=report)


@dataclass(frozen=True)
class CoverageReport:
    details: dict

    def as_dict(self):
        return copy.deepcopy(self.details)

    def require(self, capability):
        allowed = {'book_replay', 'native_quantity', 'economic_conversion',
                   'venue_sequence_continuity', 'queue_observability', 'multi_leg_merge'}
        if capability not in allowed or self.details.get(capability) is not True:
            raise BookReplayUnavailable(self.details.get('reason', f'capability {capability!r} is not released'))
        return self


def book_reader(storage_root,instrument,*,snapshot_id=None):
    if instrument in PRODUCTS:
        from .okx_books import CoreBookReader
        return CoreBookReader.from_released(storage_root,instrument,snapshot_id=snapshot_id)
    from .okx_derivative_books import DerivativeBookReader
    return DerivativeBookReader.from_released(storage_root,instrument,snapshot_id=snapshot_id)


class HistoricalDataCoverage:
    def __init__(self, *, storage_root=None):
        self.storage_root = _root(storage_root)

    def check(self, request):
        params = _request(**request)
        try:
            with book_reader(self.storage_root, params['instrument'], snapshot_id=params['snapshot_id']) as reader:
                # Before the first source snapshot there is no valid initial
                # state. Do not advertise midnight as replayable by rounding.
                first_ms = (reader.coverage_start_ms if hasattr(reader,'coverage_start_ms')
                            else reader.segments[0][2]['snapshots'][0]['ts_ms'])
                first = dt.datetime.fromtimestamp(first_ms / 1000, dt.timezone.utc)
                last = (dt.datetime.fromtimestamp(reader.coverage_end_ms/1000,dt.timezone.utc) if hasattr(reader,'coverage_end_ms')
                        else dt.datetime.fromisoformat(reader.segments[-1][2]['raw']['day']).replace(tzinfo=dt.timezone.utc)+dt.timedelta(days=1))
                if hasattr(reader, 'assert_interval'):
                    interval = reader.assert_interval(params['start_ms'], params['end_ms'])
                    first = dt.datetime.fromtimestamp(interval['start_ms']/1000, dt.timezone.utc)
                    last = dt.datetime.fromtimestamp(interval['end_ms']/1000, dt.timezone.utc)
                if params['start_ms'] < _utc_ms(first) or params['end_ms'] > _utc_ms(last):
                    raise BookReplayUnavailable('OUTSIDE_ACCEPTED_COVERAGE; interval is never truncated')
                return CoverageReport(dict(reader.release_report, book_replay=True, start_inclusive=first.isoformat(),
                                           end_exclusive=last.isoformat(), actual_depth='SOURCE_ACTUAL_UP_TO_100'))
        except (StorageManifestError, OSError, ValueError, KeyError, OkxArchiveError) as exc:
            return CoverageReport(dict(status='NOT_RELEASED_OR_UNSUPPORTED', book_replay=False,
                                       reason=str(exc), engine_integration='NOT_CERTIFIED', requested=params))


class BookReplaySession:
    """One pull stream. Cursor is delivered-input position, NOT engine ACK."""
    def __init__(self, reader, params, *, target_bytes, cancelled):
        if type(target_bytes) is not int or not 1024 <= target_bytes <= 8*1024**2:
            reader.close()
            raise OkxArchiveError('output byte target must be 1KiB..8MiB')
        self.reader, self.params = reader, params
        self.target_bytes, self.cancelled = target_bytes, cancelled
        self.closed = False
        self._iterator = None
        self._admitted = False
        self._pending = None
        self._pending_cursor = None
        self.continuation = None
        self._iterating = False
        self._max_rows = 65536

    @property
    def stats(self):
        return dict(self.reader.stats)

    def quality_report(self):
        return copy.deepcopy(self.reader.release_report)

    def _prepare(self):
        if self.closed:
            raise OkxArchiveError('replay session closed')
        if self._iterator is not None:
            return
        if not _ADMISSION.acquire(blocking=False):
            raise ReaderResourceBusy('READER_RESOURCE_BUSY: one active replay per process; host/container budget is separate')
        self._admitted = True
        self._iterator = self.reader.iter_batches(start_ms=self.params['start_ms'], end_ms=self.params['end_ms'],
            depth=self.params['depth'], target_bytes=self.target_bytes, after=self.params.get('after'),
            require_full_depth=self.params['require_full_depth'], cancelled=self.cancelled, max_rows=self._max_rows)
        try:
            self._pending = next(self._iterator, None)
            self._pending_cursor = self.reader.continuation
        except BaseException:
            self.close()
            raise

    @property
    def initial_checkpoint(self):
        # Explicit context request prepares at most one bounded output batch.
        # No in-range event is emitted as prior-state context or ACKed here.
        self._prepare()
        return copy.deepcopy(self.reader.initial_checkpoint)

    def iter_batches(self, *, max_rows=65536):
        if type(max_rows) is not int or not 1 <= max_rows <= 65536 or self._iterating:
            raise OkxArchiveError('invalid row ceiling or concurrent iterator on one session')
        if self._iterator is not None and max_rows != self._max_rows:
            raise OkxArchiveError('configure row ceiling before preparing initial_checkpoint')
        self._max_rows = max_rows
        self._iterating = True
        try:
            self._prepare()
            if self._pending is not None:
                batch, self._pending = self._pending, None
                self.continuation = self._pending_cursor
                yield batch
            for batch in self._iterator:
                self.continuation = self.reader.continuation
                yield batch
        finally:
            self._iterating = False
            self.close()

    def close(self):
        self.closed = True
        self._pending = None
        if self._iterator is not None:
            self._iterator.close()
        self.reader.close()
        if self._admitted:
            _ADMISSION.release()
            self._admitted = False

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class HistoricalOrderBook:
    def __init__(self, *, storage_root=None):
        self.storage_root = _root(storage_root)

    def open_replay(self, *, target_bytes=8*1024**2, after=None, cancelled=None, **request):
        params = _request(**request)
        coverage = HistoricalDataCoverage(storage_root=self.storage_root).check(request)
        coverage.require('book_replay')
        reader = book_reader(self.storage_root, params['instrument'], snapshot_id=coverage.details['snapshot_id'])
        params['after'] = after
        return BookReplaySession(reader, params, target_bytes=target_bytes, cancelled=cancelled)

    def open_stateful_archive(self, *, representation='archive_snapshot_update_stateful', **request):
        if 'required_representation' in request:
            raise OkxArchiveError('specify representation only once')
        return self.open_replay(required_representation=representation, **request)


historical_orderbook = HistoricalOrderBook
historical_data_coverage = HistoricalDataCoverage
