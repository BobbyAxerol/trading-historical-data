"""Independent past-prefix policy oracle, NOT a reader or release authority.

Keep only first presence and one bootstrap timestamp per member/day. Never
reset known IDs at a partition boundary, derive listings from future survivors,
materialize book payloads, or attest fresh executable quotes from inventory.
No import-time I/O. Runtime callers own public hashes, actual users and caps.
"""
from decimal import Decimal
import hashlib
from itertools import islice
import json
from pathlib import Path

from .native_selection_acceptance import (DAY, MINUTE, AVAILABILITY, pin,
    reference_row, require, stamp, view)
from .option_prefilter import OptionPrefilter
from loaders.okx_derivative_books import derivative_identity, native_profile
from loaders.okx_selection import IDENTITY_BASIS, POLICY


class NativePresenceOracle:
    """At most31 adjacent days/8192 IDs; compact metadata, not a book cache."""
    def __init__(self, *, reference_pin, book_pin, guard):
        require(pin(reference_pin) and pin(book_pin) and callable(guard), 'PRESENCE_PINS_AND_GUARD')
        self.reference_pin = reference_pin; self.book_pin = book_pin; self.guard = guard
        self.members = {}; self.days = []; self.references = []

    def observe(self, document, *, day_reference, book):
        self.guard()
        a = document.get('start_ms'); b = document.get('end_ms')
        require(document.get('status') == 'NATIVE_ETH_DERIVATIVE_DAY_PASS'
            and document.get('profile') == native_profile()
            and document.get('logical_readback') in {'PASS','PASS_REHASHED_ALL_NUMERIC_GROUPS'}
            and type(a) is int and type(b) is int and a % DAY == 0 and b == a+DAY
            and (not self.days or a == self.days[-1]+DAY) and len(self.days) < 31,
            'ACCEPTED_ADJACENT_PRESENCE_DAYS_MAX31')
        require(isinstance(day_reference,dict) and pin(day_reference.get('sha256'))
            and day_reference.get('path','').rsplit('/',1)[-1] ==
                'ETH-USD-optionchain-'+stamp(a)[:10]+'.json'
            and isinstance(book,dict) and isinstance(book.get('instruments'),dict),
            'PRESENCE_EXACT_DAY_REFERENCE')
        members = document.get('members')
        require(isinstance(members,dict) and 0 < len(members) <= 8192, 'PRESENCE_BOUNDED_MEMBERS')
        # Validate a complete day before advancing the oracle checkpoint.
        pending = {}
        for name, member in members.items():
            self.guard(); identity = derivative_identity(name)
            require(identity is not None and identity['inst_type'] == 'OPTION'
                and isinstance(member,dict) and member.get('status') == 'PASS'
                and type(member.get('first_ms')) is int and type(member.get('last_ms')) is int
                and a <= member['first_ms'] <= member['last_ms'] < b
                and name in book['instruments'] and day_reference in book['instruments'][name]['segments'],
                'PRESENCE_MEMBER_BOUNDS_AND_BUNDLE_BINDING')
            snapshots = member.get('snapshots')
            require(isinstance(snapshots,list) and all(isinstance(s,dict)
                and type(s.get('ts_ms')) is int
                and member['first_ms'] <= s['ts_ms'] <= member['last_ms'] for s in snapshots),
                'PRESENCE_SNAPSHOT_MUST_BE_ORIGINAL_IN_RANGE')
            pending[name] = dict(first_ms=member['first_ms'], last_ms=member['last_ms'],
                first_snapshot_ms=min((s['ts_ms'] for s in snapshots),default=None))
        require(len(self.members.keys() | pending.keys()) <= 8192, 'PRESENCE_MAX8192_NO_TRUNCATION')
        for name, segment in pending.items():
            state = self.members.setdefault(name,dict(first_observed_ms=segment['first_ms'],days={}))
            state['first_observed_ms'] = min(state['first_observed_ms'],segment['first_ms'])
            state['days'][a] = segment
        self.days.append(a); self.references.append(dict(day_reference))

    def check_day(self, reference_rows, *, start_ms, end_ms, probe):
        """All causal minute windows + four independent public-reader views.

        An ID seen only yesterday remains known until native expiry. Today's
        member absence is a coverage fact, never automatic delisting. New IDs
        first seen after as-of remain excluded even though a day is immutable.
        """
        require(type(start_ms) is int and type(end_ms) is int and self.days
            and self.days[-1] <= start_ms < end_ms <= self.days[-1]+DAY
            and start_ms % MINUTE == end_ms % MINUTE == 0 and callable(probe),
            'PRESENCE_FINITE_CURRENT_DAY')
        count = (end_ms-start_ms)//MINUTE
        rows = list(islice(reference_rows,count+1))
        require(len(rows) == count and 1 <= count <= 1440, 'PRESENCE_EXACT_REFERENCE_COUNT')
        references = []
        for i, row in enumerate(rows):
            self.guard(); references.append(reference_row(row,start_ms+i*MINUTE))
        del rows
        planner = OptionPrefilter(references,max_reference_age_ms=60001)
        samples = sorted({0,count//3,count//2,count-1})
        expected = {start_ms+i*MINUTE:[] for i in samples}
        digest = hashlib.sha256(); windows_count = eligibility_ms = 0
        for name, state in sorted(self.members.items()):
            self.guard(); identity = derivative_identity(name)
            first, expiry = state['first_observed_ms'], identity['nominal_expiry_ms']
            windows = () if first >= expiry else planner.windows(identity['strike'],
                start_ms=start_ms,end_ms=end_ms,listed_ms=first,expiry_ms=expiry)
            digest.update(json.dumps([name,[(w.start_ms,w.end_ms) for w in windows]],
                separators=(',',':')).encode()+b'\n')
            windows_count += len(windows); eligibility_ms += sum(w.end_ms-w.start_ms for w in windows)
            for at, selected in expected.items():
                if any(w.start_ms <= at < w.end_ms for w in windows): selected.append(identity)
        comparisons = []
        for at, selected in expected.items():
            self.guard(); selected.sort(key=lambda r:(r['nominal_expiry_ms'],Decimal(r['strike']),r['option_right']))
            reference = references[(at-start_ms)//MINUTE]
            result = probe(venue='OKX',underlying='ETH',settlement_scope='coin',as_of=stamp(at),
                reference_snapshot_id=self.reference_pin,book_snapshot_id=self.book_pin,check_val=True)
            actual = view(result,at,reference,self.reference_pin,self.book_pin)
            actual_names = [r['instrument'] for r in actual]; expected_names = [r['instrument'] for r in selected]
            actual_set = set(actual_names)
            missing = list(islice((n for n in expected_names if n not in actual_set),4))
            require(actual_names == expected_names, 'CAUSAL_PREFIX_MEMBERSHIP_DRIFT; expected='
                +str(len(expected_names))+' actual='+str(len(actual_names))
                +' missing='+','.join(missing))
            require(not result.get('held_coverage') and all(r.get('entry_eligible') is True
                and r.get('held_pin') is False and r.get('identity_basis') == IDENTITY_BASIS
                and r.get('reference_event_ms') == reference.event_ms
                and r.get('reference_known_ms') == reference.known_ms
                and r.get('observed_in_day_from_ms') ==
                    self.members[r['instrument']]['days'].get(self.days[-1],{}).get('first_ms')
                and all(r.get(k) == identity[k] for k in identity)
                for r,identity in zip(actual,selected)), 'PRESENCE_READER_IDENTITY_OR_FLAGS_DRIFT')
            comparisons.append(dict(as_of_ms=at,selected=len(actual)))
        return dict(status='CAUSAL_PREFIX_WINDOWS_AND_SAMPLED_READER_NOT_H07_COMPLETION',
            day=stamp(start_ms)[:10],start_ms=start_ms,end_ms=end_ms,reference_minutes=count,
            members=len(self.members),member_days_in_current_partition=
                sum(self.days[-1] in s['days'] for s in self.members.values()),
            causal_windows=windows_count,contract_eligibility_ms=eligibility_ms,
            window_digest_sha256=digest.hexdigest(),reader_comparisons=comparisons,
            reference_snapshot_id=self.reference_pin,book_snapshot_id=self.book_pin,
            day_reference=self.references[-1],reference_model=AVAILABILITY,
            cross_day_presence_oracle=True,historical_listing_proof=False,
            actual_user_or_pinned_input_attested=False,payload_rehashed=False,
            full_h07_accepted=False,consumer_released=False)

    def held_preflight(self, *, instrument, start_ms, end_ms):
        """Independent inventory expectation; payload/freshness remains separate."""
        identity = derivative_identity(instrument); state = self.members.get(instrument)
        require(type(start_ms) is int and type(end_ms) is int and 0 < end_ms-start_ms <= 31*DAY
            and identity is not None and state is not None
            and state['first_observed_ms'] <= start_ms < end_ms <= identity['nominal_expiry_ms'],
            'PRESENCE_HELD_UNKNOWN_FUTURE_OR_EXPIRED')
        seeds = [day for day,s in state['days'].items()
            if s['first_snapshot_ms'] is not None and s['first_snapshot_ms'] <= start_ms]
        require(bool(seeds), 'PRESENCE_HELD_NO_PAST_BOOTSTRAP')
        seed = max(seeds)
        require(all(day in state['days'] for day in range(seed,(end_ms-1)//DAY*DAY+1,DAY)),
            'PRESENCE_HELD_DAY_GAP_NO_FORCED_CLOSE')
        return dict(instrument=instrument,source_days=(end_ms-1)//DAY-start_ms//DAY+1,
            bootstrap_preroll_days=(start_ms//DAY*DAY-seed)//DAY,forced_close=False,
            payload_rehashed=False,quote_freshness_proven=False,full_h07_accepted=False)


def audit_released_presence_day(root, *, oracle, start_ms, end_ms, reference_pin, book_pin, guard,
                               compare=True):
    """Pinned public adapter; full native execution requires its separate packet."""
    from loaders.okx_derivative_books import resolve_bundle
    from loaders.okx_history import resolve, OkxMarketHistory
    from loaders.okx_options import HistoricalOptionChain
    from loaders.okx_replay import _pinned_json
    require(isinstance(root,Path) and isinstance(oracle,NativePresenceOracle)
        and oracle.reference_pin == reference_pin and oracle.book_pin == book_pin and type(compare) is bool,
        'PRESENCE_PUBLIC_ADAPTER_PINS')
    guard(); core, reference_actual = resolve(root,reference_pin)
    guard(); book, book_actual = resolve_bundle(root,book_pin)
    authority = core.get('native_selection',{})
    require(reference_actual == reference_pin and book_actual == book_pin
        and authority.get('book_snapshot_sha256') == book_pin
        and authority.get('policy') == POLICY and authority.get('identity_basis') == IDENTITY_BASIS
        and authority.get('historical_factor_vintages') is False
        and core.get('reference_policy') == dict(instrument='ETH-USD',bar='1m',publication_lag_ms=0,
            availability=AVAILABILITY), 'PRESENCE_PUBLIC_REFERENCE_POLICY')
    name = 'ETH-USD-optionchain-'+stamp(start_ms)[:10]+'.json'
    refs = {}
    for item in book['instruments'].values():
        for ref in item['segments']:
            if ref['path'].rsplit('/',1)[-1] == name:
                old = refs.setdefault(ref['path'],ref)
                require(old == ref,'PRESENCE_CONFLICTING_PUBLIC_DAY_REFERENCE')
    require(len(refs) == 1,'PRESENCE_ONE_PUBLIC_DAY_REQUIRED')
    guard(); ref = next(iter(refs.values())); _, document = _pinned_json(root,ref)
    oracle.observe(document,day_reference=ref,book=book); del document
    if not compare:
        return dict(status='PUBLIC_PREFIX_METADATA_INGESTED_NOT_POLICY_OR_PAYLOAD_ACCEPTANCE',
            day=stamp(start_ms)[:10],reader_views_compared=0,full_h07_accepted=False,
            consumer_released=False,book_payload_route_used=False)
    market = OkxMarketHistory(storage_root=root); chain = HistoricalOptionChain(storage_root=root)
    def rows():
        for batch in market.iter_batches(kind='index',identities=['ETH-USD'],bar='1m',
                start_date=stamp(start_ms-MINUTE),end_date=stamp(end_ms-MINUTE),end_exclusive=True,
                snapshot_id=reference_pin,check_val=True,target_bytes=65536):
            guard(); require(0 < batch.num_rows <= 400 and batch.get_total_buffer_size() <= 65536,
                'PRESENCE_BOUNDED_REFERENCE_BATCH')
            yield from batch.to_pylist()
    def probe(**request):
        guard(); result = chain.select_asof(**request); guard(); return result
    report = oracle.check_day(rows(),start_ms=start_ms,end_ms=end_ms,probe=probe)
    guard(); report.update(input_route='MANIFEST_PINNED_PUBLIC_READERS_NOT_PRIVATE_STATE',
        reference_input_max_bytes=65536,book_payload_route_used=False)
    return report
