"""One append-only pre-freeze source witness; no new hold or network grant."""
import hashlib
import math
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f4cache_authority as parent, f4r_context as c, f_finish_budget as f

DOC = 'OKX_F4_PRE_FREEZE_PATH_CORRECTION_20261125.md'
EXECUTION_DOC = 'OKX_F4_PRE_FREEZE_EXECUTION_20261125.md'
CARD_COMMIT = 'f867bb8'
PROPOSAL = '12283f23d965206b2ed15c92923baae0712c6b01d51ac4a2cd1f57ca1113e9a7'
OWNER = 'Duyệt F4 PRE-FREEZE PATH-CORRECTION trong quota UTC-CACHE cũ'
TABLE = 'f4_cache_prefreeze_path_correction_20261125'
ROOT_NAME = 'f4-utc-cache-prefreeze-20261125-v1'
OLD_AUTHORITY = '633599627f1096ffbdaaa940b6b357d0f8f12b2d34c9f53e00ff5365e818b8c1'
UTC_ROOT_NAME = parent.parent.ROOT_NAME
FAILURES = {
    'STOP.json': '5a219705bbf94e2fb31c6cb0135642c8f6b4843c12dd13010daeee007976fdfa',
    'action-freeze_a-result.json': '0e3bf86ed1773f371b2c7305b3639948dc93bc649f64e11bf43b20d7d70ac91b',
}
METADATA = dict(cpu_millis=20000, read_bytes=128*1024**2, output_bytes=4*1024**2, wall_seconds=60)
_DEADLINE_WITNESSES = OrderedDict()


def __getattr__(name): return getattr(parent, name)
def selected(): return os.environ.get(c.KEY) in (c.PREFREEZE_NAME, *c.DATED_CONTEXTS)
def exists(db): return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?', (TABLE,)).fetchone())
def prep_roots(): return (*parent.prep_roots(), c.CONTROL/ROOT_NAME)


def plan():
    old = parent.plan()
    failed = dict(old['actions']['freeze_a'])
    additions = {k: failed[k]+METADATA[k] for k in ('cpu_millis', 'read_bytes', 'output_bytes')}
    offline = {k: old['offline_corrective_upper'][k]+additions[k] for k in additions}
    f.require(offline == dict(cpu_millis=3240000, read_bytes=60397977600, output_bytes=1526726656)
              and all(offline[k] <= parent.EXTRA[k] for k in offline), 'F4PREFREEZE_NO_QUOTA_INCREASE')
    return dict(old, actions=dict(old['actions'], metadata_successor=METADATA),
                retained_posted=dict(failed_cache_freeze=failed),
                full_upper_total={k: old['full_upper_total'][k]+additions[k] for k in additions},
                offline_corrective_upper=offline, full_wall_upper_seconds=19370)


def clock(now, *, initial=False):
    parent.clock(now)
    if initial:
        f.require(now+19370 < parent.PREP_END, 'F4PREFREEZE_ALL_RETAINED_WALL_FITS_SAME_CUTOFF')


def predecessor(db):
    from tools.okx_overnight.f4calendar_window import _record
    body, pin = _record(db, parent.TABLE)
    parent.validate(body)
    f.require(pin == OLD_AUTHORITY and body['parent_sha256'] == parent.predecessor(db),
              'F4PREFREEZE_EXACT_FAILED_SOURCE_WITNESS')
    return pin


def expected():
    return dict(parent.expected(), schema='HMD_F4_PRE_FREEZE_PATH_CORRECTION_V1',
                proposal_sha256=PROPOSAL, owner_approval=OWNER,
                retained_failures=FAILURES, root_name=ROOT_NAME, new_holds=0,
                pre_freeze_successors=1, new_container_starts=0,
                plan_sha256=hashlib.sha256(f.encoded(plan())).hexdigest())


def validate(body):
    want = expected(); extra = {'parent_sha256', 'source_commit', 'source_sha256', 'retained_sha256'}
    f.require(type(body) is dict and set(body) == set(want)|extra and
              f.encoded({k: body[k] for k in want}) == f.encoded(want), 'F4PREFREEZE_EXACT_CARD')
    for key in extra-{'source_commit'}: f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit']) == 40 and
              all(v in '0123456789abcdef' for v in body['source_commit']), 'F4PREFREEZE_COMMITTED_SOURCE')
    return body


def authority(db):
    from tools.okx_overnight.f4calendar_window import _record
    f.require(selected(), 'F4PREFREEZE_EXPLICIT_CONTEXT')
    body, pin = _record(db, TABLE); validate(body)
    f.require(body['parent_sha256'] == predecessor(db), 'F4PREFREEZE_NO_ANCESTOR_REPIN')
    return body, pin


def _deadline_records(db):
    from tools.okx_overnight.f4calendar_window import _record
    return (*parent._deadline_records(db), (TABLE, _record(db, TABLE)[1]))


def authenticated_deadline(db):
    f.require(selected(), 'F4PREFREEZE_EXPLICIT_CONTEXT')
    records = _deadline_records(db); stamp = time.monotonic()
    f.require(type(stamp) in (int, float) and math.isfinite(stamp), 'F4PREFREEZE_FINITE_CLOCK')
    prior = _DEADLINE_WITNESSES.get(db)
    if prior is not None:
        f.require(prior[0] == records and stamp >= prior[2], 'F4PREFREEZE_NO_REPIN_OR_BACKWARD_CLOCK')
    if prior is None or stamp-prior[1] >= 15:
        authority(db)
        f.require(_deadline_records(db) == records, 'F4PREFREEZE_WITNESS_CHANGED_DURING_VALIDATION')
        checked = stamp
        if prior is None and len(_DEADLINE_WITNESSES) >= 4: _DEADLINE_WITNESSES.popitem(last=False)
    else: checked = prior[1]
    _DEADLINE_WITNESSES[db] = (records, checked, stamp)
    _DEADLINE_WITNESSES.move_to_end(db)
    return parent.DEADLINE


def runtime_binding(db, receipt):
    body, pin = authority(db)
    f.require(receipt == dict(authority=body, sha256=pin), 'F4PREFREEZE_RUNTIME_WITNESS')
    return body['binding']


def install(db, *, source_commit, source_sha256, retained_sha256, now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000, initial=True)
    with f.transaction(db):
        f.require(selected() and not exists(db), 'F4PREFREEZE_ONE_APPEND_ONLY_SUCCESSOR')
        parent.hold_rows(db)
        f.require(db.execute('SELECT gets,response FROM reservations WHERE token=?', (parent.TOKEN,)).fetchone()
                  == (0, 0), 'F4PREFREEZE_KEEP_UNUSED_UTC_TOKEN')
        f.require(not db.execute('SELECT 1 FROM reservations WHERE token=?', (parent.WORKER_TOKEN,)).fetchone(),
                  'F4PREFREEZE_STAGE9_STILL_UNUSED')
        before = db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body = validate(dict(expected(), parent_sha256=predecessor(db), source_commit=source_commit,
                             source_sha256=source_sha256, retained_sha256=retained_sha256))
        pin = immutable_record(db, TABLE, body)
        f._meta(db, parent.BINDING, now_ms)
        f.require(before == db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),
                  'F4PREFREEZE_ALL_SEVEN_HOLDS_BYTE_UNCHANGED')
    return dict(authority=body, sha256=pin)


def pending(db, *, now_ms):
    result = authority(db); f._meta(db, parent.BINDING, now_ms); clock(now_ms/1000); parent.hold_rows(db)
    return result


def prep_holds(db):
    authority(db); rows = parent.hold_rows(db)
    f.require(next(r for r in rows if r[0] == parent.TOKEN)[5] == 20, 'F4PREFREEZE_RENEWAL_DONE_ONCE')
    caps = dict(parent.old_caps(), **{parent.EXTRA_TOKEN: parent.EXTRA})
    return tuple((r[0], dict(caps[r[0]], requests=r[5], response_bytes=r[6])) for r in rows)


def permits_extra_hold(db, **kwargs): return False
def permits_successor(db, *, token, stage, kind, previous):
    if not selected() or not exists(db) or (token, stage, kind) != (parent.WORKER_TOKEN, 'F4', 'WORKER'): return False
    authority(db)
    f.require([tuple(r) for r in previous] == parent.OLD_HISTORY, 'F4PREFREEZE_RETAIN_OLD_WORKERS')
    parent.hold_rows(db, settled=True)
    return True
def effective_caps(db, previous):
    if selected() and exists(db): authority(db); return dict(parent.FINITE_CAPS)
    return previous
def effective_stages(db, previous):
    if selected() and exists(db): authority(db); return dict(previous, F4=parent.STAGE_CAP)
    return previous
