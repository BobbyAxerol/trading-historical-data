"""Native-ID ATM discovery and held replay preflight, not a factor-rule vintage.

Only accepted public indexes are read. No book payload/history is loaded for
selection, no provider calls, durable ATM cache, or implicit close on band exit.
Observed member presence is not a complete venue listing universe. The actual
book reader still verifies payload hashes/bootstrap and quote age at read time.
"""
from __future__ import annotations

import datetime as dt
from decimal import Decimal, localcontext
import json

from .okx_derivative_books import derivative_identity, native_profile, resolve_bundle
from .okx_history import OkxHistoryUnavailable, OkxMarketHistory, resolve
from .okx_replay import _pinned_json, _utc_ms

POLICY = 'atm20_native_identity'
IDENTITY_BASIS = 'PAST_ARCHIVE_PRESENCE_AND_NATIVE_ID_NOT_HISTORICAL_FACTOR_VINTAGE'
MIN_METADATA_BYTES = 16*1024**2
DEFAULT_METADATA_BYTES = 64*1024**2
MAX_METADATA_BYTES = 512*1024**2


def _require(condition, reason):
    if not condition:
        raise OkxHistoryUnavailable(reason)


def _day(stamp):
    return dt.datetime.fromtimestamp(stamp/1000, dt.timezone.utc).date().isoformat()


def _day_of_ref(ref):
    name = ref['path'].rsplit('/', 1)[-1]
    _require(name.startswith('ETH-USD-optionchain-') and name.endswith('.json'),
             'INVALID_NATIVE_OPTION_DAY_REFERENCE')
    value = name[len('ETH-USD-optionchain-'):-5]
    try:
        _require(dt.date.fromisoformat(value).isoformat() == value, 'invalid UTC day')
    except ValueError as exc:
        raise OkxHistoryUnavailable('INVALID_NATIVE_OPTION_DAY_REFERENCE') from exc
    return value


def _metadata_read_plan(root, references, *, at, end, held, max_metadata_bytes):
    """Stat only the required immutable indexes; never learn future members.

    Automatic admission is a READ budget, not a RAM allocation. Every admitted
    body is still authenticated and processed one day at a time below. Explicit
    caller limits remain hard limits, and automatic planning never exceeds512MiB.
    """
    dated = sorted(((_day_of_ref(ref), ref) for ref in references.values()),
                   key=lambda item: item[0])
    today = [ref for day, ref in dated if day == _day(at)]
    _require(len(today) == 1, 'NATIVE_OPTION_DAY_NOT_RELEASED')
    prefix = [ref for day, ref in dated if day <= _day(at)]
    needed = [ref for day, ref in dated if _day(at) <= day <= _day(end-1)] if held else []
    unique = {ref['path']: ref for ref in (*prefix, *needed)}
    planned = 0
    for ref in unique.values():
        size = (root/ref['path']).stat().st_size
        _require(type(size) is int and size > 0, 'INVALID_NATIVE_OPTION_METADATA_SIZE')
        planned += size
        _require(planned <= MAX_METADATA_BYTES, 'SELECTION_METADATA_READ_BUDGET; narrow interval')
    limit = max(DEFAULT_METADATA_BYTES, planned) if max_metadata_bytes is None else max_metadata_bytes
    _require(planned <= limit, 'SELECTION_METADATA_READ_BUDGET; narrow interval')
    return today[0], prefix, needed, planned, limit


def select_native_asof(root, *, venue, underlying, settlement_scope, as_of,
                       held_instruments=(), hold_end=None, max_reference_age_ms=60001,
                       reference_snapshot_id=None, book_snapshot_id=None,
                       check_val=True, max_metadata_bytes=None):
    _require(venue == 'OKX' and underlying == 'ETH' and settlement_scope == 'coin'
             and check_val is True and isinstance(held_instruments, (list, tuple))
             and len(held_instruments) <= 64
             and all(isinstance(n, str) for n in held_instruments)
             and len(set(held_instruments)) == len(held_instruments)
             and (max_metadata_bytes is None or (type(max_metadata_bytes) is int
                  and MIN_METADATA_BYTES <= max_metadata_bytes <= MAX_METADATA_BYTES)),
             'EXPLICIT_BOUNDED_NATIVE_ETH_SELECTION_REQUIRED')
    at = _utc_ms(as_of)
    end = _utc_ms(hold_end) if hold_end is not None else at+1
    _require(at < end and end-at <= 31*86400000 and (not held_instruments or hold_end is not None),
             'EXPLICIT_HELD_PREFLIGHT_HALF_OPEN_INTERVAL_REQUIRED_MAX31D')
    core, reference_pin = resolve(root, reference_snapshot_id)
    authority = core.get('native_selection', {})
    _require(authority.get('policy') == POLICY and authority.get('identity_basis') == IDENTITY_BASIS
             and authority.get('historical_factor_vintages') is False,
             'NATIVE_ID_SELECTION_NOT_RELEASED')
    book, book_pin = resolve_bundle(root, book_snapshot_id)
    _require(book_pin == authority.get('book_snapshot_sha256'), 'NATIVE_SELECTION_BOOK_SNAPSHOT_MISMATCH')
    reference = OkxMarketHistory(storage_root=root).index_asof(instrument='ETH-USD',
        as_of=as_of, max_reference_age_ms=max_reference_age_ms, snapshot_id=reference_pin)
    references = {}
    for name, item in book['instruments'].items():
        identity = derivative_identity(name)
        if identity is not None and identity['inst_type'] == 'OPTION':
            for ref in item['segments']:
                old = references.setdefault(ref['path'], ref)
                _require(old == ref, 'CONFLICTING_NATIVE_OPTION_DAY_REFERENCE')
    today, prefix, needed, planned, metadata_limit = _metadata_read_plan(root, references,
        at=at, end=end, held=bool(held_instruments), max_metadata_bytes=max_metadata_bytes)
    charged = 0
    def read(ref):
        nonlocal charged
        size = (root/ref['path']).stat().st_size
        charged += size
        _require(charged <= metadata_limit, 'SELECTION_METADATA_READ_BUDGET; narrow interval')
        _, doc = _pinned_json(root, ref)
        _require(doc.get('status') == 'NATIVE_ETH_DERIVATIVE_DAY_PASS'
                 and doc.get('profile') == native_profile()
                 and doc.get('logical_readback') in {'PASS', 'PASS_REHASHED_ALL_NUMERIC_GROUPS'}
                 and type(doc.get('start_ms')) is int and type(doc.get('end_ms')) is int
                 and doc['start_ms'] % 86400000 == 0
                 and doc['end_ms'] == doc['start_ms']+86400000
                 and isinstance(doc.get('members'), dict) and len(doc['members']) <= 8192
                 and _day(doc['start_ms']) == _day_of_ref(ref), 'NATIVE_OPTION_DAY_NOT_ACCEPTED')
        return doc

    def member_state(name, member, current, ref, *, bootstrap=False):
        identity = derivative_identity(name)
        _require(identity is not None and identity['inst_type'] == 'OPTION'
                 and isinstance(member, dict) and member.get('status') == 'PASS'
                 and type(member.get('first_ms')) is int and type(member.get('last_ms')) is int
                 and current['start_ms'] <= member['first_ms'] <= member['last_ms'] < current['end_ms']
                 and name in book['instruments'] and ref in book['instruments'][name]['segments'],
                 'NATIVE_MEMBER_BUNDLE_BINDING_MISMATCH')
        first_snapshot = None
        if bootstrap:
            snapshots = member.get('snapshots')
            _require(isinstance(snapshots, list) and all(isinstance(s, dict)
                     and type(s.get('ts_ms')) is int
                     and member['first_ms'] <= s['ts_ms'] <= member['last_ms'] for s in snapshots),
                     'HELD_NATIVE_REPLAY_INVALID_BOOTSTRAP')
            first_snapshot = min((s['ts_ms'] for s in snapshots), default=None)
        return identity, first_snapshot

    # Native identity does not disappear at a UTC partition boundary. Build a
    # compact PAST prefix, not a future survivor universe or a book-state cache.
    # Keep only one full day dictionary and at most8192 observed identities;
    # byte admission above still charges every immutable day reference read.
    presence, held_days = {}, {name: {} for name in held_instruments}
    previous_end = None
    for ref in prefix:
        doc = read(ref)
        _require(previous_end is None or doc['start_ms'] == previous_end,
                 'NATIVE_OPTION_PRESENCE_DAY_GAP_OR_DUPLICATE')
        previous_end = doc['end_ms']
        for name, member in doc['members'].items():
            identity, snapshot = member_state(name, member, doc, ref, bootstrap=name in held_days)
            state = presence.setdefault(name, dict(identity=identity, first_ms=member['first_ms']))
            state['first_ms'] = min(state['first_ms'], member['first_ms'])
            _require(len(presence) <= 8192, 'NATIVE_SELECTION_METADATA_TOO_LARGE; no silent truncation')
            if name in held_days:
                held_days[name][doc['start_ms']] = snapshot
        if ref != today:
            del doc
    _require(doc['start_ms'] <= at < doc['end_ms'], 'NATIVE_OPTION_DAY_INTERVAL_MISMATCH')
    with localcontext() as context:
        context.prec = 90
        price = Decimal(reference['price']); low, high = price*Decimal('.8'), price*Decimal('1.2')
    selected = []
    eligible = set()
    for name, state in presence.items():
        identity = state['identity']
        if state['first_ms'] > at or at >= identity['nominal_expiry_ms']:
            continue
        eligible.add(name)
        inside = low <= Decimal(identity['strike']) <= high
        if inside or name in held_instruments:
            selected.append(dict(identity, entry_eligible=inside, held_pin=name in held_instruments,
                identity_basis=IDENTITY_BASIS, first_observed_ms=state['first_ms'],
                observed_in_day_from_ms=doc['members'].get(name, {}).get('first_ms'),
                reference_event_ms=reference['event_ms'], reference_known_ms=reference['known_ms']))
    _require(set(held_instruments) <= eligible, 'HELD_ID_ABSENT_FUTURE_OR_EXPIRED_NO_FORCED_CLOSE')
    _require(len(selected) <= 8192, 'NATIVE_SELECTION_METADATA_TOO_LARGE; no silent truncation')
    held = {}
    if held_instruments:
        for name in held_instruments:
            identity = derivative_identity(name)
            _require(end <= identity['nominal_expiry_ms'], 'HELD_PREFLIGHT_CROSSES_EXPIRY_LIFECYCLE_UNRESOLVED')
            seeds = [day for day, snapshot in held_days[name].items()
                     if snapshot is not None and snapshot <= at]
            _require(bool(seeds), 'HELD_NATIVE_REPLAY_PAST_BOOTSTRAP_MISSING')
            seed, current_day = max(seeds), at//86400000*86400000
            _require(all(day in held_days[name] for day in range(seed, current_day+1, 86400000)),
                     'HELD_NATIVE_REPLAY_DAY_GAP_NO_FORCED_CLOSE')
            held[name] = dict(cursor=at, start_ms=at, end_ms=end, source_days=0,
                              bootstrap_preroll_days=(current_day-seed)//86400000)
        # At most ONE day-index dictionary retained, not a full-month JSON tree.
        for ref in needed:
            current = doc if ref == today else read(ref)
            a, b = current['start_ms'], current['end_ms']
            for name, proof in held.items():
                left, right = max(at, a), min(end, b)
                member = current['members'].get(name)
                _require(left < right and member is not None and member.get('status') == 'PASS'
                         and ref in book['instruments'][name]['segments']
                         and left <= proof['cursor'], 'HELD_NATIVE_REPLAY_DAY_GAP_NO_FORCED_CLOSE')
                proof['cursor'] = right; proof['source_days'] += 1
            if ref == today:
                del doc
            del current
        for proof in held.values():
            _require(proof.pop('cursor') == end, 'HELD_NATIVE_REPLAY_DAY_GAP_NO_FORCED_CLOSE')
            proof.update(status='QUALIFIED_NATIVE_REPLAY_INVENTORY_PREFLIGHT',
                payload_rehashed=False, quote_freshness_through_interval_proven=False,
                venue_sequence_continuity=False, integrity_and_freshness_checked_at_payload_read=True)
    selected.sort(key=lambda r: (r['nominal_expiry_ms'], Decimal(r['strike']), r['option_right']))
    return dict(status='NATIVE_ID_ATM_SELECTION_NOT_FACTOR_OR_FILL_CERTIFICATION', policy=POLICY,
        reference_snapshot_id=reference_pin, book_snapshot_id=book_pin,
        as_of_ms=at, reference=reference, instruments=selected, held_coverage=held,
        metadata_bytes_read=charged, book_payload_bytes_read=0,
        metadata_bytes_planned=planned, metadata_read_budget_bytes=metadata_limit,
        universe='OBSERVED_ARCHIVE_MEMBERS_NOT_COMPLETE_VENUE_LISTINGS',
        historical_factor_vintages=False, economic_conversion=False,
        quote_payload_route='HistoricalOptionChain.load_asof(selection_policy=explicit_instruments)',
        automatic_executable_full_chain=False)
