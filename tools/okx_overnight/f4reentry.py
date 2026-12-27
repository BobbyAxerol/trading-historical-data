"""Dec 1 F4 successor; exact windows and append-only accounting.

The old market and HOST reservations remain the only network authority. No
operation is admitted until the expected Dec 1 audit pin is committed.
"""
import json
import math
import os
import time
from collections import OrderedDict

from tools import f4_dated_day_policy_20261126 as terms
from tools.okx_overnight import f4closeout28 as parent, f4r_context as c
from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight.f4dated_authority import _record
from tools.okx_overnight.f4r_authority import immutable_record

DOC = 'OKX_F4_FAST_REENTRY_PROPOSAL_20261130.md'
EXECUTION_DOC = 'OKX_F4_FAST_REENTRY_EXECUTION_20261201.md'
CARD_COMMIT = '54211c4'
PROPOSAL = 'bd7cb9a04378b76541a3f53fc00dd1ba231f6bb47786e4aea7f74b8915b3cbb8'
OWNER = 'Duyệt hết gói F4 không phải hỏi lại.'
APPROVAL = 'PRIMUS_HMD_F4_REENTRY_APPROVED'
ROOT_NAME = 'f4-fast-reentry-20261201-v1'
TABLE = 'f4_fast_reentry_authority_20261201'
JOIN_TABLE = 'f4_fast_reentry_join_20261201'
OLD_AUTHORITY = 'a4c35232eb8d93f9c8748484ff46e1c5dd7e7abc303b236dadbec658ee69e361'
STOP_PIN = '33c928c683a7d9368bd21dac4d4ca12892a7216af1391cd843f4cab83434f872'
BASELINE = '9fafe12beeea89a3cc0d7e5509c64ea070e35648ba4e0944f86881257cf00425'
BASELINE_AUDIT = '29d058d1338dd293f32a74d49320fd63338275add5c243267c76c8638a781ae6'
BASELINE_UPDATED = '2026-11-30T01:12:18+00:00'
PARENT_UPDATED = '2026-11-28T01:12:16+00:00'
# A separate generated, committed source member binds the independent audit
# before freeze. Importing unbound source never admits a runtime action.
try:
    from tools.okx_overnight.f4reentry_audit_pin import MANIFEST, AUDIT
except ModuleNotFoundError as exc:
    if exc.name != 'tools.okx_overnight.f4reentry_audit_pin':
        raise
    MANIFEST = AUDIT = None
ADMISSION_FIRST, WAIT_END, PREP_END, DEADLINE = 1796088600, 1796112000, 1796118300, 1796202000
AUTO_END = DEADLINE
RETAINED_WAIT = RETAINED_TOTAL_WAIT = 18229
WAIT_CAP = 18601
DELTA = f.costs(cpu_millis=500000)
PREP = dict(parent.PREP, cpu_millis=6500000)
ORIGINAL_PREP = parent.PREP
DAY_CAPS = dict(terms.ORDINARY)
DATED_CAPS = {ADMISSION_FIRST // 86400: dict(terms.EXCEPTION)}
PRICING_PREP, NEW, CAPS, INCLUSIVE = (
    {k: getattr(parent, name)[k] + DELTA[k] for k in DELTA}
    for name in ('PRICING_PREP', 'NEW', 'CAPS', 'INCLUSIVE'))
_CACHE = OrderedDict()


def __getattr__(name):
    return getattr(parent, name)


def selected():
    return os.environ.get(c.KEY) == c.REENTRY_NAME


def clock(now, *, initial=False):
    f.require(type(now) in (int, float) and math.isfinite(now)
              and ADMISSION_FIRST <= now < PREP_END, 'F4REENTRY_FIXED_PREP_WINDOW')
    if initial:
        f.require(now < WAIT_END and now + 5520 + WAIT_CAP - RETAINED_WAIT < PREP_END - 480,
                  'F4REENTRY_WHOLE_PREP_AND_RENEWAL_FIT')


def ram_clock(first, end, now):
    clock(now)
    f.require(all(type(v) in (int, float) and math.isfinite(v) for v in (first, end))
              and ADMISSION_FIRST <= first <= now < end <= min(first + parent.RAM_WINDOW_SECONDS, PREP_END),
              'F4REENTRY_ONE_BOUNDED_RAM_WINDOW')


def prep_roots():
    return (*parent.prep_roots(), c.CONTROL / ROOT_NAME)


def plan():
    return dict(parent.plan(), prep_cap=PREP)


def whole_plan():
    plan = parent.whole_plan()
    return dict(plan, retained_cpu_millis=3375000, total_cpu_millis=6205000,
                total_read_bytes=89254789120, total_output_bytes=5251268608, prep_cap=PREP)


def read_handoff(old, current, audit, *, now_ms, bound=True):
    from tools.okx_overnight import f4_daily_audit as check, f4full_manifest as m

    baseline = m.strict(old)
    f.require(m.sha(old) == BASELINE and baseline['datasets'][5]['audit_sha256'] == BASELINE_AUDIT
              and baseline['updated_at'] == BASELINE_UPDATED, 'F4REENTRY_EXACT_NOV30_BASELINE')
    evidence = check.compare(old, current, audit, now_ms=now_ms)
    updated = check.stamp(m.strict(current)['updated_at']).timestamp()
    f.require(ADMISSION_FIRST - 1800 <= updated <= ADMISSION_FIRST,
              'F4REENTRY_EXACT_DEC1_AUDIT_TIME')
    if bound:
        f.digest(MANIFEST); f.digest(AUDIT)
        f.require(m.sha(current) == MANIFEST and evidence['source_audit_sha256'] == AUDIT,
                  'F4REENTRY_COMMITTED_PIN_AND_INDEPENDENT_AUDIT')
    return evidence


def baseline(raw):
    """Reconstruct, then check exact pin; never treat the reconstruction as authority."""
    from tools.okx_overnight import f4full_manifest as m
    value = m.strict(raw)
    value['updated_at'] = BASELINE_UPDATED
    value['datasets'][5]['audit_sha256'] = BASELINE_AUDIT
    output = (json.dumps(value, indent=2, sort_keys=True) + '\n').encode()
    f.require(m.sha(output) == BASELINE, 'F4REENTRY_EXACT_BASELINE_BYTES')
    return output


def bridge(old_raw, new_raw):
    """Extend the retained full-manifest proof to the exact Dec 1 read pin."""
    from tools.okx_overnight import f4full_manifest as m

    f.digest(MANIFEST); f.digest(AUDIT)
    value = m.strict(new_raw)
    f.require(m.sha(new_raw) == MANIFEST and value['datasets'][5]['audit_sha256'] == AUDIT,
              'F4REENTRY_EXACT_BRIDGE_TARGET')
    previous = baseline(new_raw)
    value['updated_at'] = PARENT_UPDATED
    value['datasets'][5]['audit_sha256'] = parent.AUDIT
    closeout = (json.dumps(value, indent=2, sort_keys=True) + '\n').encode()
    parent.bridge(old_raw, closeout)
    for earlier, later, old_pin, new_pin in ((closeout, previous, parent.MANIFEST, BASELINE),
                                              (previous, new_raw, BASELINE, MANIFEST)):
        diff = m.compare(earlier, later, old_pin=old_pin, new_pin=new_pin)
        f.require({tuple(p) for p in diff['changed_paths']} == m.ALLOWED,
                  'F4REENTRY_BRIDGE_ONLY_FORWARD_BINANCE_AUDIT')
    return diff


def expected():
    f.digest(MANIFEST); f.digest(AUDIT)
    return dict(schema='HMD_F4_FAST_REENTRY_20261201_V1', proposal_sha256=PROPOSAL,
                owner_approval=OWNER, parent_authority_sha256=OLD_AUTHORITY, stop_sha256=STOP_PIN,
                initial_read_manifest_sha256=MANIFEST, previous_read_manifest_sha256=BASELINE,
                initial_audit_sha256=AUDIT, financial_manifest_sha256=terms.MANIFEST,
                prep_token=parent.TOKEN, worker_token=terms.WORKER, prep_cap=PREP, prep_delta=DELTA,
                admission_first_epoch=ADMISSION_FIRST, admission_end_epoch=WAIT_END,
                prep_end_epoch=PREP_END, deadline_epoch=DEADLINE, retained_wait_seconds=RETAINED_WAIT,
                wait_cap_seconds=WAIT_CAP, dated_caps={str(k): v for k, v in DATED_CAPS.items()},
                native_numbers=[146, 147], retained_test_count=1792, max_offline_starts=4,
                finite_component=parent.FINITE_COMPONENT, combined_cpu_millis=12000000,
                new_holds=0, new_market_starts=0, new_gets=0, old_costs_reset=False)


def validate(value):
    exact = expected()
    keys = {'source_commit', 'source_sha256', 'retained_sha256'}
    f.require(type(value) is dict and set(value) == set(exact) | keys
              and f.encoded({k: value[k] for k in exact}) == f.encoded(exact), 'F4REENTRY_EXACT_CARD')
    commit = value['source_commit']
    f.require(type(commit) is str and len(commit) == 40 and all(x in '0123456789abcdef' for x in commit),
              'F4REENTRY_COMMITTED_SOURCE')
    for key in keys - {'source_commit'}:
        f.digest(value[key])
    return value


def exists(db):
    return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?', (TABLE,)).fetchone())


def authority(db):
    f.require(selected() and parent.authority(db)[1] == OLD_AUTHORITY, 'F4REENTRY_EXACT_RETAINED_PARENT')
    value, pin = _record(db, TABLE)
    return validate(value), pin


def pending(db, *, now_ms):
    clock(now_ms / 1000)
    parent.parent.retained_preparation(db, now_ms=now_ms)
    return authority(db)


def preparation_addon(db):
    """Charge the full allocation even after original PREP settlement."""
    if not exists(db):
        return 0
    value, _ = _record(db, TABLE)
    validate(value)
    f.require(_record(db, parent.TABLE)[1] == OLD_AUTHORITY, 'F4REENTRY_PREP_DELTA_RETAINS_PARENT')
    return DELTA['cpu_millis']


def register(db, shared, *, source_commit, source_sha256, retained_sha256, now_ms):
    from tools.okx_overnight import f4commission_control as ctl
    clock(now_ms / 1000, initial=True)
    f.require(selected() and not exists(db) and not exists(shared), 'F4REENTRY_ONE_UNUSED_APPEND')
    parent_receipt = parent.authority(db)
    f.require(parent_receipt[1] == OLD_AUTHORITY and _record(shared, parent.TABLE) == parent_receipt,
              'F4REENTRY_MATCHING_PARENT_AUTHORITIES')
    parent.parent.retained_preparation(db, now_ms=now_ms, for_successor_evidence=True)
    old = f.status(db, binding=parent.BINDING, now_ms=now_ms)
    k = 'cpu_millis'
    f.require(old['stop_reason'] is None and old['pending'] == 9 and
              old['charged'][k] + DELTA[k] <= old['caps'][k] and
              old['per_stage']['F4'][k] + DELTA[k] <= old['effective_stage_caps']['F4'][0] and
              ctl.whole(old)[k] + DELTA[k] <= parent.WHOLE_CAPS[k], 'F4REENTRY_ALL_EXISTING_CPU_CEILINGS')
    value = validate(dict(expected(), source_commit=source_commit, source_sha256=source_sha256,
                          retained_sha256=retained_sha256))
    with f.transaction(db), f.transaction(shared):
        pin = immutable_record(db, TABLE, value)
        f.require(immutable_record(shared, TABLE, value) == pin, 'F4REENTRY_IDENTICAL_LEDGER_APPEND')
    return dict(authority=value, sha256=pin)


def authenticated_deadline(db):
    from tools.okx_overnight.f4_witness_snapshot import deadline
    f.require(parent.authenticated_deadline(db) == parent.DEADLINE, 'F4REENTRY_ORIGINAL_CLOCK_UNCHANGED')
    return deadline(db, cache=_CACHE, read_records=lambda x: ((TABLE, _record(x, TABLE)[1]),),
                    validate=authority, now=time.monotonic, deadline_epoch=DEADLINE)


def shared_caps(db, *, now_ms, base, complete):
    result = parent.shared_caps(db, now_ms=now_ms, base=base, complete=complete)
    if not selected() or not exists(db):
        return result
    validate(_record(db, TABLE)[0])
    f.require(_record(db, parent.TABLE)[1] == OLD_AUTHORITY, 'F4REENTRY_SHARED_ORIGINAL_PARENT')
    f.require(type(now_ms) is int and type(complete) is bool, 'F4REENTRY_SHARED_STRICT_CLOCK')
    if complete or not ADMISSION_FIRST * 1000 <= now_ms < DEADLINE * 1000:
        return result
    return dict(DATED_CAPS.get(now_ms // terms.DAY, result))


def metadata_limits(*, prior_handoffs, now_ms):
    from tools.okx_overnight import f4replacement
    f.require(type(prior_handoffs) is int and 1 <= prior_handoffs < f4replacement.MAX_HANDOFFS
              and type(now_ms) is int and PREP_END * 1000 <= now_ms < DEADLINE * 1000
              and now_ms // terms.DAY == DEADLINE * 1000 // terms.DAY,
              'F4REENTRY_ONLY_DEC2_AUDIT_WITHIN_ORIGINAL_HANDOFF_LIMIT')
    return audit_work_limits()


def audit_work_limits():
    from tools.okx_overnight import n04_budget
    return n04_budget.costs(cpu_millis=2000, read_bytes=16*1024**2,
        output_bytes=16*1024**2, wall_millis=10000)


def check_audit_day(updated_at, *, now_ms):
    from tools.okx_overnight.f4_daily_audit import stamp
    instant = stamp(updated_at).timestamp() * 1000
    f.require(type(now_ms) is int and instant <= now_ms and instant // terms.DAY == now_ms // terms.DAY,
              'F4REENTRY_PHYSICAL_AUDIT_SAME_UTC_DAY')


def steady_completion(db, *, source_sha, now_ms):
    """Authenticate ongoing readiness without reviving any expired market lease."""
    from tools.okx_overnight import f4now_day as day
    f.require(selected() and type(now_ms) is int, 'F4REENTRY_EXACT_STEADY_CONTEXT')
    f.digest(source_sha)
    if not day.exists(db, day.DONE):
        return None
    day.authenticated(db)
    value, pin = _record(db, day.DONE)
    epoch = value.get('epoch')
    stored = value.get('observations')
    f.require(value.get('status') == 'THREE_REAL_MODES_OBSERVED_STEADY_CAPS_RESTORED' and
              value.get('source_zip_sha256') == source_sha and
              type(epoch) in (int, float) and math.isfinite(epoch) and
              ADMISSION_FIRST <= epoch < DEADLINE and epoch * 1000 <= now_ms and
              type(stored) is dict and set(stored) == set(day.ORDER) and
              stored == day.observed(db), 'F4REENTRY_STEADY_REJOINS_THREE_OBSERVATIONS')
    cycles = set()
    for mode, record in stored.items():
        report = record.get('report', {})
        cycle = report.get('cycle')
        f.digest(cycle)
        f.require(record.get('mode') == mode and record.get('scheduled_execution_observed') is True and
                  record.get('status') == 'F4_ACTUAL_SCHEDULED_ONGOING_CYCLE_SETTLED' and
                  report.get('source_zip_sha256') == source_sha and cycle not in cycles,
                  'F4REENTRY_DISTINCT_ACTUAL_STEADY_MODE')
        cycles.add(cycle)
    return pin


def runtime_binding(db, receipt):
    value, pin = authority(db)
    f.require(receipt == dict(authority=value, sha256=pin), 'F4REENTRY_AUTHENTIC_RUNTIME_BINDING')
    return parent.BINDING


def join_body(db, pin, executable_sha256):
    f.digest(executable_sha256)
    return dict(schema='HMD_F4_FAST_REENTRY_EXECUTABLE_JOIN_V1', authority_sha256=pin,
                retained_authority_sha256=OLD_AUTHORITY, executable_source_zip_sha256=executable_sha256,
                metadata_join_sha256=_record(db, parent.parent.JOIN_TABLE)[1])


def install_executable_join(db, shared, *, executable_sha256, now_ms):
    import sys
    value, pin = pending(db, now_ms=now_ms)
    f.require(_record(shared, TABLE) == (value, pin), 'F4REENTRY_SAME_AUTHORITY_BOTH_LEDGERS')
    for target in (db, shared):
        f.require(not target.execute('SELECT 1 FROM sqlite_master WHERE name IN (?,?)',
                  (JOIN_TABLE, parent.JOIN_TABLE)).fetchone(), 'F4REENTRY_NO_PRIOR_OR_NEW_EXECUTABLE_JOIN')
    result = parent.parent.install_executable_join(db, shared, executable_sha256=executable_sha256,
        now_ms=now_ms, qualification_policy=sys.modules[__name__])
    body = join_body(db, pin, executable_sha256)
    f.require(join_body(shared, pin, executable_sha256) == body, 'F4REENTRY_BOTH_VALIDATED_METADATA_JOINS')
    with f.transaction(db), f.transaction(shared):
        f.require(immutable_record(db, JOIN_TABLE, body) == immutable_record(shared, JOIN_TABLE, body),
                  'F4REENTRY_MATCHING_NEW_EXECUTABLE_JOINS')
    return result


def financial_source(db, *, token, executable_sha256):
    _, pin = authority(db)
    f.require(_record(db, JOIN_TABLE)[0] == join_body(db, pin, executable_sha256),
              'F4REENTRY_EXACT_EXECUTABLE_JOIN')
    return parent.parent.financial_source(db, token=token, executable_sha256=executable_sha256)


def settle_preparation(db, *, now_ms):
    pending(db, now_ms=now_ms)
    parent.parent.settle_retained_preparation(db, now_ms=now_ms)
