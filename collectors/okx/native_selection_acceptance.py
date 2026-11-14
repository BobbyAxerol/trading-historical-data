"""H07 policy/reader comparison, not release or executable-quote authority.

Reuse the existing causal window planner; retain one day of references, one
member's windows and four small selection views. No market/storage/network IO,
canonical rewrite, ATM cache, whole-month state or runtime registration here.
The caller must independently attest actual pinned public inputs/user probes.
"""
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
from itertools import islice
import json
from pathlib import Path
import re

from .catalog import QualificationError
from .option_prefilter import IndexReference, OptionPrefilter, confirmed_minute_close
from loaders.okx_derivative_books import derivative_identity, native_profile
from loaders.okx_selection import IDENTITY_BASIS, POLICY

MINUTE, DAY = 60000, 86400000
AVAILABILITY = 'MODELED_CONFIRMED_BAR_CLOSE_NOT_OBSERVED_PUBLICATION'


def require(ok, reason):
    if not ok:
        raise QualificationError('H07_AUDIT_'+reason)


def pin(value):
    return isinstance(value,str) and re.fullmatch('[0-9a-f]{64}',value) is not None


def stamp(value):
    return datetime.fromtimestamp(value/1000,timezone.utc).isoformat()


def reference_row(row, at):
    require(isinstance(row,dict) and row.get('venue') == 'OKX'
        and row.get('instrument') == 'ETH-USD' and row.get('series_kind') == 'index'
        and row.get('bar') == '1m' and row.get('price_role') == 'INDEX'
        and type(row.get('event_ts_ms')) is int and row['event_ts_ms'] == at-MINUTE
        and type(row.get('known_from_ms')) is int and row['known_from_ms'] == at
        and all(isinstance(row.get(k),Decimal) for k in ('open','high','low','close')),
        'EXACT_PREVIOUS_CONFIRMED_INDEX_MINUTE_REQUIRED')
    return confirmed_minute_close([str(row['event_ts_ms']),
        *[str(row[k]) for k in ('open','high','low','close')],'1'],publication_lag_ms=0)


def view(result, at, reference, reference_pin, book_pin):
    require(isinstance(result,dict) and result.get('status') ==
        'NATIVE_ID_ATM_SELECTION_NOT_FACTOR_OR_FILL_CERTIFICATION'
        and result.get('policy') == POLICY and result.get('as_of_ms') == at
        and result.get('reference_snapshot_id') == reference_pin
        and result.get('book_snapshot_id') == book_pin
        and result.get('historical_factor_vintages') is False
        and result.get('economic_conversion') is False
        and result.get('automatic_executable_full_chain') is False
        and result.get('book_payload_bytes_read') == 0,
        'NATIVE_VIEW_PINS_AND_LIMITS_NOT_ECONOMIC_CERTIFICATION')
    actual = result.get('reference',{})
    require(actual.get('venue') == 'OKX' and actual.get('instrument') == 'ETH-USD'
        and actual.get('role') == 'INDEX' and actual.get('event_ms') == reference.event_ms
        and actual.get('known_ms') == reference.known_ms
        and actual.get('availability') == AVAILABILITY
        and isinstance(actual.get('price'),str)
        and Decimal(actual['price']) == Decimal(reference.price), 'REFERENCE_VIEW_OR_KNOWLEDGE_DRIFT')
    rows = result.get('instruments')
    require(isinstance(rows,list) and len(rows) <= 8192
        and all(isinstance(row,dict) and isinstance(row.get('instrument'),str) for row in rows)
        and len({row['instrument'] for row in rows}) == len(rows), 'BOUNDED_UNIQUE_NATIVE_VIEW')
    return rows


def audit_native_day(document, reference_rows, *, day_reference, book, start_ms, end_ms,
                     reference_pin, book_pin, probe, guard):
    """All causal windows for one day, four actual-callback reader comparisons.

    ``probe`` must be the real pinned public selector at runtime. Fixtures may
    supply an offline adapter, but the pure result never attests real execution.
    first_ms clips OBSERVED archive presence, not a historical listing claim.
    """
    require(type(start_ms) is int and type(end_ms) is int
        and 0 <= start_ms < end_ms and start_ms % MINUTE == end_ms % MINUTE == 0
        and callable(probe) and callable(guard) and pin(reference_pin) and pin(book_pin),
        'FINITE_MINUTE_INTERVAL_CALLBACKS_AND_PINS')
    require(isinstance(document,dict) and document.get('status') == 'NATIVE_ETH_DERIVATIVE_DAY_PASS'
        and document.get('profile') == native_profile()
        and document.get('logical_readback') in {'PASS','PASS_REHASHED_ALL_NUMERIC_GROUPS'}
        and type(document.get('start_ms')) is int and document['start_ms'] % DAY == 0
        and document.get('end_ms') == document['start_ms']+DAY
        and document['start_ms'] <= start_ms < end_ms <= document['end_ms'], 'ACCEPTED_EXACT_DAY_REQUIRED')
    day = stamp(document['start_ms'])[:10]
    require(isinstance(day_reference,dict) and pin(day_reference.get('sha256'))
        and day_reference.get('path','').rsplit('/',1)[-1] == 'ETH-USD-optionchain-'+day+'.json',
        'BOUND_NATIVE_OPTION_DAY_REFERENCE')
    count = (end_ms-start_ms)//MINUTE
    rows = list(islice(reference_rows,count+1))
    require(len(rows) == count and 1 <= count <= 1440, 'EXACT_REFERENCE_COUNT_NO_GAP_OR_EXTRA')
    references = []
    for index,row in enumerate(rows):
        guard(); references.append(reference_row(row,start_ms+index*MINUTE))
    del rows
    planner = OptionPrefilter(references,max_reference_age_ms=60001)
    samples = sorted({0,count//3,count//2,count-1})
    expected = {start_ms+i*MINUTE:[] for i in samples}
    members = document.get('members')
    require(isinstance(members,dict) and 1 <= len(members) <= 8192
        and isinstance(book,dict) and isinstance(book.get('instruments'),dict), 'BOUNDED_MEMBER_INVENTORY')
    digest = hashlib.sha256(); windows_count = eligibility_ms = late_only = 0
    for name,member in sorted(members.items()):
        guard(); identity = derivative_identity(name)
        require(identity is not None and identity['inst_type'] == 'OPTION'
            and isinstance(member,dict) and member.get('status') == 'PASS'
            and type(member.get('first_ms')) is int and type(member.get('last_ms')) is int
            and document['start_ms'] <= member['first_ms'] <= member['last_ms'] < document['end_ms']
            and name in book['instruments'] and day_reference in book['instruments'][name]['segments'],
            'EXACT_NATIVE_MEMBER_PRESENCE_AND_BUNDLE_BINDING')
        if member['first_ms'] >= identity['nominal_expiry_ms']:
            windows = (); late_only += 1
        else:
            windows = planner.windows(identity['strike'],start_ms=start_ms,end_ms=end_ms,
                listed_ms=member['first_ms'],expiry_ms=identity['nominal_expiry_ms'])
        digest.update(json.dumps([name,[(w.start_ms,w.end_ms) for w in windows]],
            separators=(',',':')).encode()+b'\n')
        windows_count += len(windows); eligibility_ms += sum(w.end_ms-w.start_ms for w in windows)
        for at,selected in expected.items():
            if any(w.start_ms <= at < w.end_ms for w in windows):
                selected.append(identity)
    comparisons = []
    for at,selected in expected.items():
        guard(); selected.sort(key=lambda r:(r['nominal_expiry_ms'],Decimal(r['strike']),r['option_right']))
        result = probe(venue='OKX',underlying='ETH',settlement_scope='coin',as_of=stamp(at),
            reference_snapshot_id=reference_pin,book_snapshot_id=book_pin,check_val=True)
        actual = view(result,at,references[(at-start_ms)//MINUTE],reference_pin,book_pin)
        require([r['instrument'] for r in actual] == [r['instrument'] for r in selected]
            and not result.get('held_coverage')
            and all(r.get('entry_eligible') is True and r.get('held_pin') is False
                and r.get('identity_basis') == IDENTITY_BASIS
                and r.get('reference_event_ms') == references[(at-start_ms)//MINUTE].event_ms
                and r.get('reference_known_ms') == references[(at-start_ms)//MINUTE].known_ms
                and r.get('observed_in_day_from_ms') == members[r['instrument']]['first_ms']
                and all(r.get(k) == identity[k] for k in identity)
                for r,identity in zip(actual,selected)), 'READER_MEMBERSHIP_ORDER_OR_IDENTITY_DRIFT')
        comparisons.append(dict(as_of_ms=at,selected=len(actual)))
    return dict(status='NATIVE_DAY_POLICY_WINDOWS_AND_SAMPLED_READER_CHECKED_NOT_H07_COMPLETION',
        day=day,start_ms=start_ms,end_ms=end_ms,reference_minutes=count,members=len(members),
        causal_windows=windows_count,contract_eligibility_ms=eligibility_ms,
        members_without_preexpiry_presence=late_only,window_digest_sha256=digest.hexdigest(),
        reader_comparisons=comparisons,reference_snapshot_id=reference_pin,book_snapshot_id=book_pin,
        day_reference=day_reference,reference_model=AVAILABILITY,historical_listing_proof=False,
        actual_user_or_pinned_input_attested=False,all_instant_reader_calls_compared=False,
        payload_rehashed=False,full_h07_accepted=False,consumer_released=False)


def audit_held_result(result, *, instrument, start_ms, end_ms, reference_pin, book_pin):
    """Native inventory preflight only; never future fresh/executable coverage."""
    require(type(start_ms) is int and type(end_ms) is int and 0 < end_ms-start_ms <= 31*DAY
        and pin(reference_pin) and pin(book_pin), 'EXPLICIT_BOUNDED_HELD_INTERVAL')
    reference = result.get('reference',{})
    ref = IndexReference(reference.get('event_ms'),reference.get('known_ms'),reference.get('price'))
    planner = OptionPrefilter([ref],max_reference_age_ms=60001)
    rows = view(result,start_ms,ref,reference_pin,book_pin)
    identity = derivative_identity(instrument)
    require(identity is not None and identity['inst_type'] == 'OPTION'
        and start_ms < identity['nominal_expiry_ms'] and end_ms <= identity['nominal_expiry_ms'],
        'HELD_NATIVE_ID_OR_EXPIRY')
    eligible = bool(planner.windows(identity['strike'],start_ms=start_ms,end_ms=start_ms+1,
        listed_ms=0,expiry_ms=identity['nominal_expiry_ms']))
    selected = [r for r in rows if r['instrument'] == instrument]
    proof = result.get('held_coverage',{}).get(instrument,{})
    days = (end_ms-1)//DAY-start_ms//DAY+1
    require(len(selected) == 1 and selected[0].get('held_pin') is True
        and selected[0].get('entry_eligible') is eligible
        and selected[0].get('identity_basis') == IDENTITY_BASIS
        and all(selected[0].get(k) == value for k,value in identity.items())
        and selected[0].get('reference_event_ms') == ref.event_ms
        and selected[0].get('reference_known_ms') == ref.known_ms
        and proof.get('status') == 'QUALIFIED_NATIVE_REPLAY_INVENTORY_PREFLIGHT'
        and proof.get('start_ms') == start_ms and proof.get('end_ms') == end_ms
        and proof.get('source_days') == days and proof.get('payload_rehashed') is False
        and proof.get('quote_freshness_through_interval_proven') is False
        and proof.get('venue_sequence_continuity') is False
        and proof.get('integrity_and_freshness_checked_at_payload_read') is True,
        'HELD_MISSING_DROPPED_OR_INVENTED_FRESH_EXECUTION_COVERAGE')
    return dict(status='HELD_NATIVE_INVENTORY_FLAGS_CHECKED_NOT_EXECUTABLE_QUOTES',
        instrument=instrument,start_ms=start_ms,end_ms=end_ms,source_days=days,
        entry_eligible=eligible,held_pin=True,forced_close=False,payload_rehashed=False,
        actual_user_or_pinned_input_attested=False,full_h07_accepted=False)


def audit_released_day(root, *, start_ms, end_ms, reference_pin, book_pin, guard):
    """Existing public readers only; caller owns actual user/profile/budget.

    Import does no I/O. Calling this scans <=1 day of accepted INDEX minutes
    and metadata, not option-book Parquet. Heavy actual invocation must wait
    for its normal-slot/native-user packet; this function is not a launcher.
    """
    from loaders.okx_history import resolve, OkxMarketHistory
    from loaders.okx_derivative_books import resolve_bundle
    from loaders.okx_options import HistoricalOptionChain
    from loaders.okx_replay import _pinned_json
    require(isinstance(root,Path) and callable(guard) and pin(reference_pin) and pin(book_pin),
        'EXPLICIT_PUBLIC_ROOT_PINS_AND_GUARD')
    require(type(start_ms) is int and type(end_ms) is int
        and start_ms % MINUTE == end_ms % MINUTE == 0 and 0 < end_ms-start_ms <= DAY
        and start_ms//DAY == (end_ms-1)//DAY, 'ONE_DAY_PUBLIC_ADAPTER_INTERVAL')
    guard(); core, actual_reference = resolve(root,reference_pin)
    guard(); book, actual_book = resolve_bundle(root,book_pin)
    policy=core.get('native_selection',{})
    require(actual_reference == reference_pin and actual_book == book_pin
        and policy.get('policy') == POLICY and policy.get('identity_basis') == IDENTITY_BASIS
        and policy.get('historical_factor_vintages') is False
        and policy.get('book_snapshot_sha256') == book_pin, 'PUBLIC_SELECTION_PIN_OR_POLICY_DRIFT')
    require(core.get('reference_policy') == dict(instrument='ETH-USD',bar='1m',publication_lag_ms=0,
        availability=AVAILABILITY), 'PUBLIC_CONFIRMED_INDEX_MODEL_NOT_ACCEPTED')
    basename='ETH-USD-optionchain-'+stamp(start_ms)[:10]+'.json'
    references={}
    for name,item in book['instruments'].items():
        identity=derivative_identity(name)
        if identity is not None and identity['inst_type'] == 'OPTION':
            for ref in item['segments']:
                if ref['path'].rsplit('/',1)[-1] == basename:
                    old=references.setdefault(ref['path'],ref)
                    require(old == ref, 'CONFLICTING_PUBLIC_DAY_REFERENCE')
    require(len(references) == 1, 'ONE_ACCEPTED_NATIVE_OPTION_DAY_REQUIRED')
    day_reference=next(iter(references.values()))
    guard(); _,document=_pinned_json(root,day_reference)
    market=OkxMarketHistory(storage_root=root); chain=HistoricalOptionChain(storage_root=root)
    def rows():
        for batch in market.iter_batches(kind='index',identities=['ETH-USD'],bar='1m',
                start_date=stamp(start_ms-MINUTE),end_date=stamp(end_ms-MINUTE),end_exclusive=True,
                snapshot_id=reference_pin,check_val=True,target_bytes=65536):
            guard()
            require(0 < batch.num_rows <= 400 and batch.get_total_buffer_size() <= 65536,
                'BOUNDED_EXACT_REFERENCE_BATCH')
            yield from batch.to_pylist()
    def probe(**request):
        guard(); result=chain.select_asof(**request); guard(); return result
    report=audit_native_day(document,rows(),day_reference=day_reference,book=book,
        start_ms=start_ms,end_ms=end_ms,reference_pin=reference_pin,book_pin=book_pin,
        probe=probe,guard=guard)
    guard()
    report.update(input_route='MANIFEST_PINNED_PUBLIC_READERS_NOT_PRIVATE_STATE',
        reference_input_max_bytes=65536,book_payload_route_used=False)
    return report
