"""Read-only, release-pinned OKX market/rate readers. No provider fallback."""
from __future__ import annotations

import datetime as dt
from pathlib import Path

from storage_manifest import (assert_loader_compatible, read_release_manifest,
                              StorageManifestError, StorageCompatibilityError)
from .okx_archive import _sha
from .okx_replay import BookReplayUnavailable, _pinned_json, _root, _utc_ms

DATASET_ID = 'okx_core_history_v1'
CONTRACT = 'hmd-okx-core-history-v1'


class OkxHistoryUnavailable(BookReplayUnavailable):
    pass


def _owned_batches(rows, schema, target_bytes):
    """Pack independent bounded batches, not one Arrow allocation per row.

    The input is already bounded to one validated <=8MiB row group. Rebuild
    each emitted chunk so a small batch cannot retain the whole input buffer.
    Estimate from actual encoded bytes, then halve if variable-width rows need
    a smaller chunk. Never silently exceed the requested backing-buffer limit.
    """
    import pyarrow as pa
    if not rows:
        return
    table = pa.Table.from_pylist(rows, schema=schema)
    backing = table.get_total_buffer_size()
    if backing <= target_bytes:
        yield table.to_batches()[0]
        return
    stride = max(1, len(rows)*target_bytes//backing)
    del table
    position = 0
    while position < len(rows):
        count = min(stride, len(rows)-position)
        while True:
            chunk = pa.Table.from_pylist(rows[position:position+count], schema=schema)
            if chunk.get_total_buffer_size() <= target_bytes:
                break
            if count == 1:
                raise OkxHistoryUnavailable('STATE_FRAME_TOO_LARGE')
            count = max(1, count//2)
        position += count
        yield chunk.to_batches()[0]


def interval_profiles(bundle, *, kind, identity, start, end, filters):
    """Validate the entire request BEFORE yielding; never bridge an unknown gap.

    Profiles with distinct resolutions/roles remain distinct. Multiple exact
    intervals of one role may be adjacent, but may not overlap or be flattened
    to their bounding min/max. The original single-profile contract still works.
    """
    refs = [r for r in bundle['series'] if r['kind'] == kind and r['identity'] == identity
            and all(r.get(k) == v for k, v in filters.items())]
    refs.sort(key=lambda r: r['start_ms'])
    previous = None
    for ref in refs:
        a, b = ref['start_ms'], ref['end_ms']
        if (type(a) is not int or type(b) is not int or a >= b
                or previous is not None and a < previous):
            raise OkxHistoryUnavailable('INVALID_OR_OVERLAPPING_CORE_HISTORY_INTERVALS')
        previous = b
    selected, cursor = [], start
    for ref in refs:
        if ref['end_ms'] <= cursor or ref['start_ms'] >= end:
            continue
        if ref['start_ms'] > cursor:
            break
        selected.append(ref)
        cursor = min(end, ref['end_ms'])
        if cursor == end:
            return selected
    raise OkxHistoryUnavailable('OUTSIDE_ACCEPTED_CORE_HISTORY_COVERAGE; no silent interval stitch')


def resolve(root, snapshot_id=None):
    try:
        assert_loader_compatible(root, dataset_id=DATASET_ID, loader_contract_version=CONTRACT)
        manifest = read_release_manifest(root)
        entry = next(d for d in manifest['datasets'] if d['dataset_id'] == DATASET_ID)
        ref = entry['release_index_reference']
        if snapshot_id is not None and snapshot_id != ref['sha256']:
            raise OkxHistoryUnavailable('historical snapshot mismatch')
        _, bundle = _pinned_json(root, ref)
        if bundle.get('status') != 'PASS' or bundle.get('contract') != CONTRACT:
            raise OkxHistoryUnavailable('core history is not accepted')
        if 'qualification_reference' in bundle:
            _, proof = _pinned_json(root, bundle['qualification_reference'])
            if (proof.get('status') != 'Q_EXACT_ALL_ROW_PUBLIC_REFERENCE_PASS'
                    or proof.get('fresh_exact_all_row_readback') is not True):
                raise OkxHistoryUnavailable('CORE_REFERENCE_PROOF_NOT_ACCEPTED')
        return bundle, ref['sha256']
    except (ValueError, KeyError, OSError, StopIteration, StorageManifestError, StorageCompatibilityError) as exc:
        raise OkxHistoryUnavailable('DATASET_NOT_RELEASED_OR_INVALID_CORE_HISTORY') from exc


class _History:
    def __init__(self, *, storage_root=None):
        self.storage_root = _root(storage_root)

    def coverage(self, *, kind, identity, snapshot_id=None, **filters):
        """Small immutable metadata only; page-capped source is never called EOF."""
        bundle, pinned = resolve(self.storage_root, snapshot_id)
        refs = [r for r in bundle['series'] if r['kind'] == kind and r['identity'] == identity
                and all(r.get(k) == v for k, v in filters.items())]
        return dict(snapshot_id=pinned, kind=kind, identity=identity,
            intervals=[{k: r[k] for k in ('start_ms', 'end_ms', 'acquisition_status',
                'rows', 'coverage_basis') if k in r} for r in sorted(refs, key=lambda r: r['start_ms'])],
            continuous_between_intervals=False)

    def iter_batches(self, *, kind, identities, start_date, end_date, end_exclusive,
                     snapshot_id=None, check_val=True, target_bytes=1024**2, **filters):
        import pyarrow.parquet as pq
        start, end = _utc_ms(start_date), _utc_ms(end_date)
        if (start >= end or end_exclusive is not True or check_val is not True
                or not isinstance(identities, (list, tuple)) or not 1 <= len(identities) <= 16
                or any(not isinstance(name, str) or not name for name in identities)
                or len(set(identities)) != len(identities)
                or type(target_bytes) is not int or not 65536 <= target_bytes <= 8*1024**2):
            raise OkxHistoryUnavailable('explicit bounded half-open request required')
        bundle, pinned = resolve(self.storage_root, snapshot_id)
        admitted = [(identity, interval_profiles(bundle, kind=kind, identity=identity,
            start=start, end=end, filters=filters)) for identity in identities]
        for identity, profiles in admitted:
            previous = None
            parts = [p for profile in profiles for p in profile['parts']]
            for ref in sorted(parts, key=lambda r: (r['min_ms'], r.get('min_trade_id',0), r['path'])):
                if ref['max_ms'] < start or ref['min_ms'] >= end:
                    continue
                relative = Path(ref['path'])
                path = self.storage_root/relative
                if (relative.is_absolute() or '..' in relative.parts or path.is_symlink()
                        or not path.resolve().is_relative_to(self.storage_root) or _sha(path) != ref['sha256']):
                    raise OkxHistoryUnavailable('pinned historical part changed/escaped')
                for parent in path.parents:
                    if parent == self.storage_root:
                        break
                    if parent.is_symlink():
                        raise OkxHistoryUnavailable('symlink in historical part reference')
                with pq.ParquetFile(path) as reader:
                    for group in range(reader.num_row_groups):
                        if reader.metadata.row_group(group).total_byte_size > 8*1024**2:
                            raise OkxHistoryUnavailable('oversized input group')
                        table = reader.read_row_group(group, use_threads=False)
                        if table.get_total_buffer_size() > 8*1024**2:
                            raise OkxHistoryUnavailable('oversized decoded group')
                        selected = []
                        for row in table.to_pylist():  # One <=400-row API page, never a history.
                            stamp = row['event_ts_ms']
                            if not start <= stamp < end:
                                continue
                            key = (stamp, int(row['trade_id'] or 0))
                            if previous is not None and key <= previous:
                                raise OkxHistoryUnavailable('non-increasing keys or source revision')
                            previous = key
                            if (row['venue'] != 'OKX' or (row['instrument'] or row['currency']) != identity
                                    or row['known_from_ms'] < stamp or row['capacity_observed'] is not False):
                                raise OkxHistoryUnavailable('source identity/time/capacity drift')
                            if any(row.get(k) != v for k, v in filters.items()):
                                raise OkxHistoryUnavailable('row-level rate role/units/resolution mismatch')
                            selected.append(row)
                        if not selected:
                            continue
                        yield from _owned_batches(selected, table.schema, target_bytes)

    def _load(self, *, columns='full', **request):
        import pandas as pd
        if columns != 'full':
            raise OkxHistoryUnavailable('explicit full provenance required for the initial release')
        batches, rows = [], 0
        for batch in self.iter_batches(**request):
            rows += batch.num_rows
            if rows > 200000:
                raise OkxHistoryUnavailable('REQUEST_TOO_LARGE: use iter_batches instead of eager load')
            batches.append(batch)
        if not batches:
            return pd.DataFrame()
        import pyarrow as pa
        return pa.Table.from_batches(batches).to_pandas()


class OkxFundingRates(_History):
    def load(self, *, instruments, series_kind, **kwargs):
        if series_kind != 'settlement':
            raise OkxHistoryUnavailable('historical forecast vintages unavailable; never substitute settled rates')
        return self._load(kind='funding', identities=instruments, series_kind=series_kind, **kwargs)


class OkxBorrowRates(_History):
    def load(self, *, currencies, rate_role, native_rate_basis, product_scope, **kwargs):
        if (rate_role, native_rate_basis, product_scope) != ('public_borrow', 'annual', 'public_savings_borrow_reference'):
            raise OkxHistoryUnavailable('BORROW_ROLE_OR_UNIT_MISMATCH; public history does not prove account capacity')
        return self._load(kind='borrow', identities=currencies, rate_role=rate_role,
                          native_rate_basis='ANNUAL', product_scope=product_scope, **kwargs)


class HistoricalTrades(_History):
    def load(self, *, venue, instruments, **kwargs):
        if venue != 'OKX':
            raise OkxHistoryUnavailable('this additive observed-trades route supports OKX only')
        return self._load(kind='trades', identities=instruments, **kwargs)


class OkxMarketHistory(_History):
    def index_asof(self, *, instrument, as_of, max_reference_age_ms=60001, snapshot_id=None):
        """Last completed 1m close, pinned lag0 MODEL, not observed publication.

        Read one page-selected minute, not the whole reference history. A query
        in either missing interval or without its exact past bar fails closed.
        """
        at = _utc_ms(as_of)
        if instrument != 'ETH-USD' or type(max_reference_age_ms) is not int or max_reference_age_ms <= 0:
            raise OkxHistoryUnavailable('explicit native ETH-USD reference and positive freshness required')
        bundle, pinned = resolve(self.storage_root, snapshot_id)
        policy = bundle.get('reference_policy', {})
        if policy != dict(instrument='ETH-USD', bar='1m', publication_lag_ms=0,
                          availability='MODELED_CONFIRMED_BAR_CLOSE_NOT_OBSERVED_PUBLICATION'):
            raise OkxHistoryUnavailable('CONFIRMED_INDEX_AVAILABILITY_MODEL_NOT_ACCEPTED')
        opening = (at//60000-1)*60000
        stamp = lambda value: dt.datetime.fromtimestamp(value/1000, dt.timezone.utc).isoformat()
        rows = [r for batch in self.iter_batches(kind='index', identities=[instrument],
            start_date=stamp(opening), end_date=stamp(opening+60000), end_exclusive=True,
            snapshot_id=pinned, bar='1m', target_bytes=65536) for r in batch.to_pylist()]
        if len(rows) != 1:
            raise OkxHistoryUnavailable('MISSING_EXACT_PAST_INDEX_MINUTE')
        row = rows[0]
        event, known = opening+59999, row['known_from_ms']
        if (known != opening+60000 or known > at or at-event > max_reference_age_ms
                or row['close'] is None or row['close'] <= 0):
            raise OkxHistoryUnavailable('MISSING_STALE_FUTURE_OR_WRONG_INDEX')
        return dict(venue='OKX', instrument=instrument, role='INDEX', event_ms=event,
            known_ms=known, price=str(row['close']), bar_open_ms=opening,
            availability=policy['availability'], publication_lag_ms=0, snapshot_id=pinned)

    def load(self, *, instruments, series_kind, bar, **kwargs):
        if series_kind not in {'bars', 'index', 'mark'} or bar not in {'1m', '1Dutc'}:
            raise OkxHistoryUnavailable('explicit market price role/resolution required')
        return self._load(kind=series_kind, identities=instruments, bar=bar, **kwargs)


okx_funding_rates = OkxFundingRates
okx_borrow_rates = OkxBorrowRates
historical_trades = HistoricalTrades
