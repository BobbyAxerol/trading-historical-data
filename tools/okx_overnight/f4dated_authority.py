"""Owner-approved dated source successor, with append-only financial joins.

No import-time IO, activation, request, clock reset, or reservation rewrite.
The executable ZIP is deliberately separate from the original financial ZIP.
"""
import hashlib
import json
import math
import os
import time
from collections import OrderedDict
from tools import f4_dated_day_policy_20261126 as terms
from tools.okx_overnight import f4cache_prefreeze as parent, f4r_context as c
from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight import f4dated_manifest as read_pin

DOC = 'OKX_F4_DATED_DAY_SOURCE_COMPLETION_20261126.md'
EXECUTION_DOC = 'OKX_F4_DATED_DAY_EXECUTION_20261126.md'
CARD_COMMIT = '2f9ffd7'
PROPOSAL = '4fdb578e4d5a411b591a95e15f0b59e48f5b3f1a709d6e19601bea94e7ca2d05'
OWNER = 'Duyệt F4 DATED-DAY SOURCE COMPLETION đúng card'
TABLE = 'f4_dated_day_source_authority_20261126'
JOIN_TABLE = 'f4_dated_day_executable_join_20261126'
ROOT_NAME = 'f4-dated-day-source-20261126-v1'
MANIFEST = read_pin.READ  # Read snapshot only; expected()/terms keep the financial pin.
TOKEN = hashlib.sha256(b'F4-DATED-DAY-SOURCE-20261126-ONE-PREP').hexdigest()
PREP = f.costs(cpu_millis=3600000, read_bytes=64*1024**3, output_bytes=2*1024**3)
HOST_TOKEN = hashlib.sha256(b'F4-HOST-PRESTART-RECOVERY-20261125-ONE-PREP').hexdigest()
HOST_PREP = f.costs(cpu_millis=3600000, read_bytes=52*1024**3,
                    output_bytes=5*1024**3//2, requests=20, response_bytes=16*1024**2)
WORKER_TOKEN = terms.WORKER
FIRST, PREP_END, DEADLINE = 1795331851, 1795690800, 1795935908
AUTO_END = DEADLINE
DAY_CAPS = dict(terms.ORDINARY)
DATED_CAPS = dict(parent.DATED_CAPS, **{})
DATED_CAPS.update({20782: dict(terms.EXCEPTION), 20783: dict(terms.EXCEPTION)})
UTC_ROOT_NAME = parent.UTC_ROOT_NAME
PRICING_PREP = {k: parent.PRICING_PREP[k]+HOST_PREP[k]+PREP[k] for k in PREP}
NEW = dict(cpu_millis=53800000, read_bytes=1052266987520, output_bytes=37044092928,
           requests=3220, response_bytes=2147384184)
INCLUSIVE = dict(parent.INCLUSIVE, cpu_millis=65800000, read_bytes=1275605286912,
                 output_bytes=45634027520, requests=3220)
CAPS = dict(cpu_millis=264290367, read_bytes=4619781125428, output_bytes=194336784384,
            requests=3331, response_bytes=2147946541)
FINITE_CAPS = dict(parent.FINITE_CAPS, cpu_millis=264300000, read_bytes=4643933388800,
                   output_bytes=204547817472)
WHOLE_CAPS = dict(parent.WHOLE_CAPS, cpu_millis=422300000, read_bytes=8704824967168,
                  output_bytes=350576705536)
STAGE_CAP = (190300000, 3474628542464, 135828340736)
FINITE_READ_CAP, WHOLE_READ_CAP = FINITE_CAPS['read_bytes'], WHOLE_CAPS['read_bytes']
_CACHE = OrderedDict()


def __getattr__(name): return getattr(parent, name)
def selected(): return os.environ.get(c.KEY) in c.DATED_CONTEXTS
def exists(db): return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?', (TABLE,)).fetchone())
def _record(db, table):
    from tools.okx_overnight.f4calendar_window import _record as read_record
    return read_record(db, table)


def clock(now, *, initial=False):
    f.require(type(now) in (int, float) and FIRST <= now < PREP_END, 'F4DATED_FIXED_PREP_CLOCK')
    if initial: f.require(now+8400 < PREP_END, 'F4DATED_WHOLE_QUALIFICATION_AND_SLOT_WAIT_MUST_FIT')


def expected():
    return dict(schema='HMD_F4_DATED_DAY_SOURCE_AUTHORITY_V1', binding=parent.BINDING,
        proposal_sha256=PROPOSAL, owner_approval=OWNER, first_epoch=FIRST,
        prep_end_epoch=PREP_END, deadline_epoch=DEADLINE, token=TOKEN, prep_cap=PREP,
        financial_token=terms.WORKER, financial_source_zip_sha256=terms.ORIGINAL_ZIP,
        manifest_sha256=terms.MANIFEST, dated_terms=terms.approved_terms(),
        read_manifest_sha256=MANIFEST, read_pin_proposal_sha256=read_pin.PROPOSAL,
        retained_preflight_cpu_millis=100000,
        finite_caps=FINITE_CAPS, whole_caps=WHOLE_CAPS, stage_cap=list(STAGE_CAP),
        new_caps=NEW, inclusive_caps=INCLUSIVE, cumulative_caps=CAPS,
        native_numbers=[124, 125], matching_starts=2, create_no_start=1,
        new_financial_workers=0, old_costs_reset=False)


def validate(body):
    want = expected()
    extra = {'parent_sha256', 'host_authority_sha256', 'source_commit',
             'source_sha256', 'retained_sha256', 'financial_row_sha256',
             'read_reconciliation_sha256'}
    f.require(type(body) is dict and set(body) == set(want)|extra and
        f.encoded({k: body[k] for k in want}) == f.encoded(want), 'F4DATED_EXACT_APPROVED_CARD')
    for key in extra-{'source_commit'}: f.digest(body[key])
    commit = body['source_commit']
    f.require(type(commit) is str and len(commit) == 40 and
              all(v in '0123456789abcdef' for v in commit), 'F4DATED_COMMITTED_SOURCE')
    return body


def authority(db):
    f.require(selected(), 'F4DATED_EXPLICIT_CONTEXT')
    body, pin = _record(db, TABLE); validate(body)
    read_body, read_sha = _record(db, read_pin.TABLE)
    read_pin.validate(read_body)
    f.require(body['read_reconciliation_sha256'] == read_sha,
              'F4DATED_IMMUTABLE_READ_AND_FINANCIAL_PINS_SEPARATE')
    from tools import f4_host_recovery_20261125 as host
    f.require(body['parent_sha256'] == parent.authority(db)[1] and
              body['host_authority_sha256'] == host.authority(db)[1], 'F4DATED_KEEP_BOTH_ANCESTRIES')
    return body, pin


def _deadline_records(db):
    return (*parent._deadline_records(db), (TABLE, _record(db, TABLE)[1]))


def authenticated_deadline(db):
    records, stamp = _deadline_records(db), time.monotonic()
    f.require(type(stamp) in (int,float) and math.isfinite(stamp), 'F4DATED_FINITE_MONOTONIC_CLOCK')
    prior = _CACHE.get(db)
    if prior is not None:
        f.require(records == prior[0] and stamp >= prior[2], 'F4DATED_NO_REPIN_OR_BACKWARD_CLOCK')
    if prior is None or stamp-prior[1] >= 15:
        authority(db)
        f.require(_deadline_records(db) == records, 'F4DATED_NO_MID_VALIDATION_CHANGE')
        checked = stamp
        if prior is None and len(_CACHE) >= 4: _CACHE.popitem(last=False)
    else: checked = prior[1]
    _CACHE[db] = (records, checked, stamp); _CACHE.move_to_end(db)
    return DEADLINE


def pending(db, *, now_ms):
    value = authority(db); f._meta(db, parent.BINDING, now_ms); clock(now_ms/1000)
    allowed = {terms.WORKER, HOST_TOKEN, TOKEN}
    f.require({r[0] for r in db.execute("SELECT token FROM reservations WHERE state='PENDING'")}
              == allowed, 'F4DATED_EXACT_THREE_PENDING_HOLDS')
    row = db.execute('SELECT stage,kind,source_sha,reserved FROM reservations WHERE token=?', (terms.WORKER,)).fetchone()
    from tools import f4_host_recovery_20261125 as host
    f.require(row is not None and row[:3] == ('F4', 'WORKER', terms.ORIGINAL_ZIP)
        and json.loads(row[3]) == host.WORKER_LIMIT, 'F4DATED_ORIGINAL_FINANCIAL_WORKER_UNCHANGED')
    return value


def permits_extra_hold(db, *, token, stage, kind, budget, source_sha, now_ms):
    if os.environ.get(c.KEY)==c.FASTPATH_NAME:
        from tools.okx_overnight import f4fastpath
        return f4fastpath.permits_extra_hold(db,token=token,stage=stage,kind=kind,
            budget=budget,source_sha=source_sha,now_ms=now_ms)
    if os.environ.get(c.KEY)==c.DATED_RECOVERY_NAME:return False
    if not selected() or not exists(db) or (token, stage, kind) != (TOKEN, 'F4', 'PREP'): return False
    body, _ = authority(db); clock(now_ms/1000)
    f.require(budget == PREP and source_sha == body['source_sha256'] and
        {r[0] for r in db.execute("SELECT token FROM reservations WHERE state='PENDING'")}
        == {terms.WORKER, HOST_TOKEN}, 'F4DATED_ONLY_ONE_NEW_OFFLINE_PREP')
    return True


def effective_caps(db, previous):
    if selected() and exists(db): authority(db); return dict(FINITE_CAPS)
    return previous


def effective_stages(db, previous):
    if selected() and exists(db): authority(db); return dict(previous, F4=STAGE_CAP)
    return previous


def shared_day_policy(historical):
    # Validate the old witness against its OLD grant, not this additive one.
    return parent.shared_day_policy(historical)


def shared_caps(db, *, now_ms, base, complete):
    # No implicit activation merely because the source is present on disk.
    if not selected() or not exists(db): return dict(base)
    body, _ = _record(db, TABLE); validate(body)
    read_body, read_sha = _record(db, read_pin.TABLE)
    read_pin.validate(read_body)
    f.require(body['read_reconciliation_sha256'] == read_sha,
              'F4DATED_SHARED_EXACT_READ_RECONCILIATION')
    return terms.select_caps(base=base, now_ms=now_ms, terms=body['dated_terms'],
        finite_worker_token=body['financial_token'],
        financial_source_zip_sha256=body['financial_source_zip_sha256'],
        manifest_sha256=body['manifest_sha256'], commissioning_complete=complete)


def runtime_binding(db, receipt):
    body, pin = authority(db)
    f.require(receipt == dict(authority=body, sha256=pin), 'F4DATED_EXACT_RUNTIME_WITNESS')
    return body['binding']


def action_key(name): return name


def financial_source(db, *, token, executable_sha256):
    """Return the old financial source only for ONE authenticated new ZIP."""
    if not selected(): return executable_sha256
    if os.environ.get(c.KEY) in c.CPU_CONTEXTS:
        return c.authority_module(os.environ[c.KEY]).financial_source(db,token=token,
            executable_sha256=executable_sha256)
    if os.environ.get(c.KEY)==c.MIRROR_NAME:
        return c.authority_module(c.MIRROR_NAME).financial_source(db,token=token,
            executable_sha256=executable_sha256)
    if os.environ.get(c.KEY)==c.FASTPATH_NAME:
        from tools.okx_overnight import f4fastpath
        return f4fastpath.financial_source(db,token=token,executable_sha256=executable_sha256)
    if os.environ.get(c.KEY)==c.DATED_RECOVERY_NAME:
        from tools.okx_overnight import f4dated_recovery as recovery
        return recovery.financial_source(db,token=token,executable_sha256=executable_sha256)
    return _financial_source(db,token=token,executable_sha256=executable_sha256)


def _financial_source(db, *, token, executable_sha256):
    body, pin = authority(db)
    join, _ = _record(db, JOIN_TABLE)
    f.require(join == dict(schema='HMD_F4_DATED_EXECUTABLE_JOIN_V1', authority_sha256=pin,
        finite_worker_token=terms.WORKER, financial_source_zip_sha256=terms.ORIGINAL_ZIP,
        financial_row_sha256=body['financial_row_sha256'],
        executable_source_zip_sha256=executable_sha256) and token == terms.WORKER,
        'F4DATED_ONE_EXECUTABLE_ORIGINAL_FINANCIAL_JOIN')
    return terms.ORIGINAL_ZIP


def prep_roots():
    return (*parent.prep_roots(), c.CONTROL/parent.ROOT_NAME/'host-prestart-recovery', c.CONTROL/ROOT_NAME)


def install_executable_join(db, shared_db, *, executable_sha256, now_ms,qualification_policy=None):
    """Add one exact qualified ZIP join; never alter the old reservation."""
    from tools.okx_overnight import f4_production18_control as ctl
    from tools.okx_overnight import f4full_measure, f4_m5_precreate
    from tools.okx_overnight.f4r_authority import immutable_record
    if qualification_policy is None:body,pin=pending(db,now_ms=now_ms)
    else:
        from tools.okx_overnight import f4fastpath,f4cpu,f4cpuclock,f4cpuclock_repair,f4binding_continuation,f4exact,f4disk,f4metadata,f4closeout28,f4reentry
        f.require(qualification_policy in (f4fastpath,f4cpu,f4cpuclock,f4cpuclock_repair,f4binding_continuation,f4exact,f4disk,f4metadata,f4closeout28,f4reentry) and qualification_policy.selected(),
            'F4DATED_ONLY_EXACT_APPROVED_ADDITIVE_QUALIFICATION')
        qualification_policy.pending(db,now_ms=now_ms)
        body,pin=authority(db)
    shared_body, shared_pin = _record(shared_db, TABLE)
    f.require(shared_body == body and shared_pin == pin, 'F4DATED_BOTH_LEDGERS_SAME_AUTHORITY')
    qualified = ctl.qualified_source()
    f.require(qualified['source_zip_sha256'] == executable_sha256,
              'F4DATED_EXACT_NEW_QUALIFIED_ZIP_BEFORE_FINANCIAL_JOIN')
    config = dict(source_zip_sha256=executable_sha256,
                  native_profiles=ctl.native_profile_paths(c.context()['root']))
    f4full_measure.require_pair(config)
    f4_m5_precreate.require_pass(executable_sha256)
    for target in (db,shared_db):
        f.require(not target.execute('SELECT 1 FROM sqlite_master WHERE name=?',(JOIN_TABLE,)).fetchone(),
                  'F4DATED_ONE_UNUSED_EXECUTABLE_JOIN_NO_RETRY')
    row = db.execute('SELECT stage,kind,source_sha,state,reserved,actual,gets,response,fault '
                     'FROM reservations WHERE token=?',(terms.WORKER,)).fetchone()
    f.require(hashlib.sha256(f.encoded(row)).hexdigest() == body['financial_row_sha256'],
              'F4DATED_FINANCIAL_ROW_STILL_EXACTLY_UNUSED')
    join = dict(schema='HMD_F4_DATED_EXECUTABLE_JOIN_V1', authority_sha256=pin,
        finite_worker_token=terms.WORKER, financial_source_zip_sha256=terms.ORIGINAL_ZIP,
        financial_row_sha256=body['financial_row_sha256'],
        executable_source_zip_sha256=executable_sha256)
    before = db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
    with f.transaction(db): join_pin = immutable_record(db,JOIN_TABLE,join)
    with f.transaction(shared_db):
        f.require(immutable_record(shared_db,JOIN_TABLE,join)==join_pin,
                  'F4DATED_IDENTICAL_SHARED_EXECUTABLE_JOIN')
    f.require(before == db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),
              'F4DATED_JOIN_NEVER_MUTATES_FINANCIAL_RESERVATIONS')
    return dict(join=join,sha256=join_pin)


def install(db, *, source_commit, source_sha256, retained_sha256,
            read_reconciliation, now_ms):
    from tools import f4_host_recovery_20261125 as host
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000, initial=True)
    with f.transaction(db):
        f.require(selected() and not exists(db), 'F4DATED_ONE_AUTHORITY_NO_RETRY')
        parent_pin = parent.authority(db)[1]
        host_body, host_pin = host.authority(db)
        before = db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        row = db.execute('SELECT stage,kind,source_sha,state,reserved,actual,gets,response,fault '
                         'FROM reservations WHERE token=?', (terms.WORKER,)).fetchone()
        host.worker_row(row)
        f.require(hashlib.sha256(f.encoded(row)).hexdigest() == host_body['worker_row_sha256'] and
            db.execute('SELECT state,gets,response FROM reservations WHERE token=?', (HOST_TOKEN,)).fetchone()
            == ('PENDING', 0, 0), 'F4DATED_UNUSED_ORIGINAL_FINANCIAL_AND_RENEWAL_ALLOCATION')
        f.require({r[0] for r in db.execute("SELECT token FROM reservations WHERE state='PENDING'")}
                  == {terms.WORKER, HOST_TOKEN}, 'F4DATED_NO_FOREIGN_PENDING_BEFORE_ADDITION')
        read_pin.validate(read_reconciliation)
        read_sha = immutable_record(db, read_pin.TABLE, read_reconciliation)
        body = validate(dict(expected(), parent_sha256=parent_pin, host_authority_sha256=host_pin,
            source_commit=source_commit, source_sha256=source_sha256, retained_sha256=retained_sha256,
            financial_row_sha256=host_body['worker_row_sha256'], read_reconciliation_sha256=read_sha))
        pin = immutable_record(db, TABLE, body)
        f._meta(db, parent.BINDING, now_ms)
        f.require(before == db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),
                  'F4DATED_NO_OLD_RESERVATION_EDITS')
    return dict(authority=body, sha256=pin)


def bridge(old_raw, new_raw):
    """Authenticate the old transitive bridge before the exact new read diff."""
    from tools.okx_overnight import f4full_manifest as metadata
    value = metadata.strict(new_raw)
    # This is a hash-verified reconstruction, never claimed to be old bytes
    # found on disk. The independently retained preimage is checked at begin.
    value['updated_at'] = '2026-11-25T01:12:37+00:00'
    value['datasets'][5]['audit_sha256'] = '600796b5d0d7f20dc1a0bd3715cdaebb7c631253e97dfbef28c5ce869a75222f'
    financial = (json.dumps(value, indent=2, sort_keys=True)+'\n').encode()
    f.require(metadata.sha(financial) == read_pin.OLD and metadata.sha(new_raw) == MANIFEST,
              'F4DATED_EXACT_READ_PREIMAGE_AND_SUCCESSOR')
    parent.bridge(old_raw, financial)
    return metadata.compare(financial, new_raw, old_pin=read_pin.OLD, new_pin=MANIFEST)


def plan():
    # Posted bounds, not an estimate substituted for actual qualification.
    actions = {
        'freeze_a': (60000, 128*1024**2, 16*1024**2, 120),
        'native_a': (315000, 2*1024**3, 136*1024**2, 660),
        'freeze_b': (60000, 128*1024**2, 16*1024**2, 120),
        'native_b': (315000, 2*1024**3, 136*1024**2, 660),
        'finite': (630000, 16*1024**3, 394264576, 900),
        'ongoing': (930000, 24*1024**3, 394264576, 1200),
        'create': (10000, 128*1024**2, 8*1024**2, 60),
    }
    return dict(actions={k: dict(zip(('cpu_millis','read_bytes','output_bytes','wall_seconds'), v))
        for k, v in actions.items()}, prep_cap=PREP, old_costs_reset=False)


def remaining(now, *, native=2, finite_profile=True, ongoing=True, prep=False):
    # Whole conservative upper includes normal-slot wait, not launch-relative expiry.
    return native*660+(900 if finite_profile else 0)+(1200 if ongoing else 0)+3180
