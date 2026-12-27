"""One approved offline cache requalification; preserve all six old holds.

TOKEN/PREP deliberately keep the unused UTC renewal, not a new network grant.
Only EXTRA_TOKEN reserves the seventh, strictly non-network PREP hold.
"""
import hashlib
import json
import math
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f4utc_authority as parent, f4r_context as c
from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight import f4_utc_cache_requalification_plan as quote

DOC = 'OKX_F4_UTC_CACHE_REQUALIFICATION_20261125.md'
EXECUTION_DOC = 'OKX_F4_UTC_CACHE_EXECUTION_20261125.md'
CARD_COMMIT = '6873b8a'
PROPOSAL = '052aa9d852c9d93e57ca22a66c06eabf82ff795018b3d70dc3d30e0165b8689b'
OWNER = 'Duyệt F4 UTC-CACHE REQUALIFICATION đúng card'
TABLE = 'f4_utc_cache_requalification_20261125'
ROOT_NAME = 'f4-utc-cache-correction-20261125-v1'
# OLD_ROOT_NAME is the inherited native102 ancestry, not the immediate UTC
# failure root. Native freeze must still authenticate that complete lineage.
OLD_ROOT_NAME = parent.OLD_ROOT_NAME
RETAINED_ROOT_NAME = parent.ROOT_NAME
OLD_AUTHORITY = '11c8633dbac7c31736a6c3d7719d58fd1b3086867c304baec7f046c09551d0df'
TOKEN, PREP = parent.TOKEN, dict(parent.PREP)
EXTRA_TOKEN = hashlib.sha256(b'F4-UTC-CACHE-20261125-ONE-OFFLINE-SEVENTH-PREP').hexdigest()
EXTRA = dict(quote.EXTRA)
PREP_END, DEADLINE = quote.PREP_END, quote.HARD_END
AUTO_END = DEADLINE
_CAPS = quote.proposed_caps(parent)
NEW, CAPS, INCLUSIVE = (_CAPS[k] for k in ('new_inclusive', 'cumulative', 'inclusive'))
FINITE_CAPS, WHOLE_CAPS = (_CAPS[k] for k in ('finite', 'whole'))
PRICING_PREP = dict(_CAPS['composite_prep'])
STAGE_CAP = tuple(_CAPS['stage'])
FINITE_READ_CAP, WHOLE_READ_CAP = FINITE_CAPS['read_bytes'], WHOLE_CAPS['read_bytes']
FINITE_COMPONENT = dict(parent.FINITE_COMPONENT)
_DEADLINE_WITNESSES = OrderedDict()


def __getattr__(name): return getattr(parent, name)
def selected(): return os.environ.get(c.KEY) == c.CACHE_NAME
def exists(db): return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?', (TABLE,)).fetchone())


def clock(now, *, initial=False):
    f.require(type(now) in (int, float) and parent.ACTIVATION_FIRST <= now < PREP_END,
              'F4CACHE_FIXED_ABSOLUTE_PREP_CLOCK')
    if initial:
        f.require(now+quote.plan()['conservative_combined_prep_wall_seconds'] < PREP_END,
                  'F4CACHE_COMPLETE_PREPARATION_MUST_FIT_FIXED_CUTOFF')


def plan():
    value = quote.plan()
    names = dict(freeze_a='freeze122', native_a='native122', freeze_b='freeze123',
                 native_b='native123', finite='finite_matching', ongoing='ongoing_matching',
                 create='create_no_start', host_wait='memory_slot_wait',
                 planning='source_regression_including_prior_repair')
    actions = {next((k for k, v in names.items() if v == name), name): dict(row)
               for name, row in quote.ACTIONS.items()}
    # These actions use their retained UTC allocation, not the offline hold.
    for name in ('calendar', 'renewal_config', 'renewal', 'whole_fit_prepare',
                 'metadata_handoffs', 'closeout'):
        actions[name] = dict(parent.plan()['actions'][name])
    return dict(actions=actions, full_upper_total={k: sum(v[k] for v in actions.values())
                for k in ('cpu_millis', 'read_bytes', 'output_bytes')},
                offline_corrective_upper=value['full_posted_upper'],
                retained_utc_posted_upper=parent.plan()['full_upper_total'],
                prep_cap=PRICING_PREP, extra_cap=EXTRA,
                full_wall_upper_seconds=value['conservative_combined_prep_wall_seconds'],
                prep_end_epoch=PREP_END, deadline_epoch=DEADLINE,
                old_costs_reset=False, new_network_allocation=False)


def remaining(now, *, native=2, finite_profile=True, ongoing=True, prep=False):
    return parent.remaining(now, native=native, finite_profile=finite_profile,
                            ongoing=ongoing, prep=prep)
def action_key(name): return name
def prep_roots(): return (*parent.prep_roots(), c.CONTROL/ROOT_NAME)


def predecessor(db):
    from tools.okx_overnight.f4calendar_window import _record
    body, pin = _record(db, parent.TABLE)
    parent.validate(body)
    f.require(pin == OLD_AUTHORITY and body['parent_sha256'] == parent.predecessor(db),
              'F4CACHE_EXACT_UNCHANGED_UTC_ANCESTRY')
    return pin


def expected():
    return dict(parent.expected(), schema='HMD_F4_UTC_CACHE_REQUALIFICATION_V1',
                proposal_sha256=PROPOSAL, owner_approval=OWNER,
                extra_token=EXTRA_TOKEN, extra_cap=EXTRA, composite_prep=PRICING_PREP,
                new_caps=NEW, cumulative_caps=CAPS, inclusive_caps=INCLUSIVE,
                finite_caps=FINITE_CAPS, whole_caps=WHOLE_CAPS, stage_caps=list(STAGE_CAP),
                native_numbers=[122, 123], unused_renewal_token=TOKEN,
                new_network_allocation=False,
                plan_sha256=hashlib.sha256(f.encoded(plan())).hexdigest())


def validate(body):
    want = expected()
    extra = {'parent_sha256', 'source_commit', 'source_sha256', 'retained_sha256'}
    f.require(type(body) is dict and set(body) == set(want)|extra and
              f.encoded({k: body[k] for k in want}) == f.encoded(want),
              'F4CACHE_EXACT_APPROVED_CARD')
    for key in extra-{'source_commit'}: f.digest(body[key])
    commit = body['source_commit']
    f.require(type(commit) is str and len(commit) == 40 and
              all(v in '0123456789abcdef' for v in commit), 'F4CACHE_COMMITTED_SOURCE')
    return body


def authority(db):
    from tools.okx_overnight.f4calendar_window import _record
    f.require(selected(), 'F4CACHE_EXPLICIT_CONTEXT')
    body, pin = _record(db, TABLE)
    validate(body)
    f.require(body['parent_sha256'] == predecessor(db), 'F4CACHE_NO_ANCESTOR_REPIN')
    return body, pin


def _deadline_records(db):
    from tools.okx_overnight.f4calendar_window import _record
    return (*parent._deadline_records(db), (TABLE, _record(db, TABLE)[1]))


def authenticated_deadline(db):
    """Eight witness hashes per call; never cache mutable admission state."""
    f.require(selected(), 'F4CACHE_EXPLICIT_CONTEXT')
    records = _deadline_records(db)
    stamp = time.monotonic()
    f.require(type(stamp) in (int, float) and math.isfinite(stamp), 'F4CACHE_FINITE_CLOCK')
    previous = _DEADLINE_WITNESSES.get(db)
    if previous is not None:
        f.require(previous[0] == records and stamp >= previous[2], 'F4CACHE_NO_REPIN_OR_BACKWARD_CLOCK')
    if previous is None or stamp-previous[1] >= 15:
        authority(db)
        f.require(_deadline_records(db) == records, 'F4CACHE_VALIDATION_TIME_MUTATION')
        checked = stamp
        if previous is None and len(_DEADLINE_WITNESSES) >= 4:
            _DEADLINE_WITNESSES.popitem(last=False)
    else: checked = previous[1]
    _DEADLINE_WITNESSES[db] = (records, checked, stamp)
    _DEADLINE_WITNESSES.move_to_end(db)
    return DEADLINE


def runtime_binding(db, receipt):
    body, pin = authority(db)
    f.require(receipt == dict(authority=body, sha256=pin), 'F4CACHE_EXACT_RUNTIME_WITNESS')
    return body['binding']


def old_caps(): return dict(parent.old_caps(), **{TOKEN: PREP})


def hold_rows(db, *, include_new=True, settled=False):
    caps = old_caps()
    if include_new: caps[EXTRA_TOKEN] = EXTRA
    rows = db.execute('SELECT token,stage,kind,reserved,actual,gets,response,state FROM reservations '
                      'WHERE token IN ('+','.join('?' for _ in caps)+')', tuple(caps)).fetchall()
    f.require(len(rows) == len(caps) == (7 if include_new else 6), 'F4CACHE_EXACT_SEVEN_HOLDS')
    for token, stage, kind, reserved, actual, gets, response, state in rows:
        cap = caps[token]
        f.require((stage, kind) == ('F4', 'PREP') and json.loads(reserved) == cap and
                  type(gets) is int and 0 <= gets <= cap['requests'] and
                  type(response) is int and 0 <= response <= cap['response_bytes'],
                  'F4CACHE_EXACT_HOLD_COUNTERS_NO_NETWORK_IN_EXTRA')
        f.require((state == 'PASS' and json.loads(actual) == dict(cap, requests=gets, response_bytes=response))
                  if settled else (state == 'PENDING' and actual is None), 'F4CACHE_NO_COST_REFUND')
    bytoken = {r[0]: r for r in rows}
    for token, counter in ((parent.parent.TOKEN, (20, 99432)),
            (parent.parent.parent.parent.parent.TOKEN, (20, 99425)),
            (parent.parent.parent.parent.parent.parent.TOKEN, (20, 99325))):
        f.require(bytoken[token][5:7] == counter, 'F4CACHE_KEEP_THREE_CONSUMED_RENEWALS')
    pending = {v[0] for v in db.execute("SELECT token FROM reservations WHERE state='PENDING'")}
    f.require(not pending if settled else pending == set(caps), 'F4CACHE_NO_UNKNOWN_PENDING')
    return rows


def install(db, *, source_commit, source_sha256, retained_sha256, now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000, initial=True)
    with f.transaction(db):
        f.require(selected() and not exists(db), 'F4CACHE_ONE_CANDIDATE_NO_RETRY')
        hold_rows(db, include_new=False)
        f.require(db.execute('SELECT gets,response FROM reservations WHERE token=?', (TOKEN,)).fetchone()
                  == (0, 0), 'F4CACHE_ORIGINAL_UTC_RENEWAL_STILL_UNUSED')
        f.require(not db.execute('SELECT 1 FROM reservations WHERE token=?', (parent.WORKER_TOKEN,)).fetchone(),
                  'F4CACHE_STAGE9_UNUSED')
        before = db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body = validate(dict(expected(), parent_sha256=predecessor(db), source_commit=source_commit,
                             source_sha256=source_sha256, retained_sha256=retained_sha256))
        pin = immutable_record(db, TABLE, body)
        f._meta(db, parent.BINDING, now_ms)
        f.require(before == db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),
                  'F4CACHE_ALL_OLD_ROWS_UNCHANGED')
    return dict(authority=body, sha256=pin)


def pending(db, *, now_ms):
    value = authority(db)
    f._meta(db, parent.BINDING, now_ms)
    clock(now_ms/1000)
    hold_rows(db)
    return value


def permits_extra_hold(db, *, token, stage, kind, budget, source_sha, now_ms):
    if not selected() or not exists(db) or (token, stage, kind) != (EXTRA_TOKEN, 'F4', 'PREP'): return False
    body, _ = authority(db)
    clock(now_ms/1000)
    hold_rows(db, include_new=False)
    f.require(budget == EXTRA and source_sha == body['source_sha256'], 'F4CACHE_ONLY_ONE_OFFLINE_HOLD')
    return True


def prep_holds(db):
    authority(db)
    rows = hold_rows(db)
    f.require(next(r for r in rows if r[0] == TOKEN)[5] == 20, 'F4CACHE_UNUSED_UTC_RENEWAL_DONE_ONCE')
    caps = dict(old_caps(), **{EXTRA_TOKEN: EXTRA})
    return tuple((r[0], dict(caps[r[0]], requests=r[5], response_bytes=r[6])) for r in rows)


def permits_successor(db, *, token, stage, kind, previous):
    if not selected() or not exists(db) or (token, stage, kind) != (parent.WORKER_TOKEN, 'F4', 'WORKER'): return False
    authority(db)
    f.require([tuple(r) for r in previous] == parent.OLD_HISTORY, 'F4CACHE_RETAIN_OLD_WORKERS')
    hold_rows(db, settled=True)
    return True


def effective_caps(db, previous):
    if selected() and exists(db): authority(db); return dict(FINITE_CAPS)
    return previous
def effective_stages(db, previous):
    if selected() and exists(db): authority(db); return dict(previous, F4=STAGE_CAP)
    return previous
