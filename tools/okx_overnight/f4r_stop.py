"""ONE exact retained pre-create bookkeeping-stop acknowledgement.

Never clears meta.stop_reason, rewrites old costs, or acknowledges another
overrun. The acknowledgement is append-only and every use rechecks the old
row, authority and that no other OVERRUN_STOP exists.
"""
import json
from functools import lru_cache

from tools.okx_overnight import f4r_authority as approved
from tools.okx_overnight import f_finish_budget as finite

TABLE = 'f4r_precreate_stop_ack_20261119'
SCHEMA = 'HMD_F4R_EXACT_PRECREATE_STOP_ACK_V1'
STOP = 'N04_WORK_CROSSED_UTC_DAY_ACCOUNTING_STOP'
SHARED_BINDING = 'c46d6461f2b2837a6d12b8e5c9d4e13224fe86efea977dfb46d4f299dfb81993'
SHARED_POLICY = 'e2c9d375dfa02c7936d5e3d61476a7069787df5889f0dd3e2b12b1b211610915'
_MISSING=object()


def row_body(db, token, *, shared):
    key = 'id' if shared else 'token'
    cursor = db.execute('SELECT * FROM reservations WHERE '+key+'=?', (token,))
    row = cursor.fetchone()
    finite.require(row is not None, 'F4R_EXACT_OLD_ROW_REQUIRED')
    return dict(zip((v[0] for v in cursor.description), row))


def check_rows(old, work):
    finite.require(old['token'] == approved.OLD_FINITE and old['state'] == 'BLOCKED'
        and old['stage'] == 'F4' and old['kind'] == 'WORKER'
        and old['source_sha'] == approved.OLD_SOURCE and old['fault'] == 'PRECREATE_DECIMAL_REGISTRATION'
        and old['gets'] == old['response'] == 0 and type(old['ended_ms']) is int,
        'F4R_EXACT_BLOCKED_OLD_FINITE_ROW')
    reserved, actual = json.loads(old['reserved']), json.loads(old['actual'])
    finite.require(actual == dict(reserved, requests=0, response_bytes=0),
                   'F4R_FULL_OLD_FINITE_NONNETWORK_DEBIT')
    finite.require(work['id'] == approved.OLD_SHARED and work['state'] == 'OVERRUN_STOP'
        and work['kind'] == 'work' and work['item'] == approved.OLD_SOURCE
        and work['ordinal'] == 0 and work['day'] == 20775
        and work['started_ms'] == 1795026533216 and work['deadline_ms'] == 1795033441093,
        'F4R_EXACT_RETAINED_OLD_SHARED_ROW')
    limits, used = json.loads(work['reserved']), json.loads(work['actual'])
    finite.require(all(used[k] == limits[k] for k in limits if k != 'wall_millis')
        and used['wall_millis'] > limits['wall_millis']
        and used['requests'] == used['response_bytes'] == 0,
        'F4R_FULL_OLD_SHARED_COSTS_AND_ACTUAL_ELAPSED_STOP')


def acknowledged_original(db, meta):
    """False means the original stop remains active; malformed ack fails shut."""
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (TABLE,)).fetchone():
        return False
    finite.require(bool(meta['stop_reason']), 'F4R_ACK_CANNOT_HIDE_CLEARED_HISTORICAL_STOP')
    rows = db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows) == 1, 'F4R_SINGLE_RETAINED_STOP_ACK')
    raw, pin = rows[0]
    finite.require(type(raw) is str and len(raw.encode()) < 32768 and approved.sha(raw.encode()) == pin,
                   'F4R_ACK_BODY_HASH')
    value = json.loads(raw)
    finite.require(value.get('schema') == SCHEMA and value.get('proposal_sha256') == approved.PROPOSAL
        and value.get('owner_approval') == approved.OWNER and value.get('stop_reason') == STOP
        and value.get('failure_sha256') == approved.OLD_FAILURE
        and value.get('registration_sha256') == approved.OLD_REGISTRATION
        and meta['binding'] == SHARED_BINDING and meta['policy'] == SHARED_POLICY,
        'F4R_ACK_ONLY_EXACT_OWNER_APPROVED_STOP')
    for key in ('authority_sha256', 'precreate_proof_sha256', 'source_sha256'):
        finite.digest(value.get(key))
    authority = approved.validate(value['authority'])
    finite.require(value['authority_sha256'] == approved.sha(finite.encoded(authority))
        and authority['precreate_proof_sha256'] == value['precreate_proof_sha256']
        and authority['source_sha256'] == value['source_sha256'], 'F4R_ACK_AUTHORITY_AND_SOURCE_HASH_BINDING')
    old, work = value['finite_row'], row_body(db, approved.OLD_SHARED, shared=True)
    check_rows(old, work)
    finite.require(value['finite_row_sha256'] == approved.sha(finite.encoded(old))
        and value['shared_row_sha256'] == approved.sha(finite.encoded(work)), 'F4R_ACK_COST_ROW_HASHES')
    overruns = db.execute("SELECT id FROM reservations WHERE state='OVERRUN_STOP'").fetchall()
    return meta['stop_reason'] == STOP and len(overruns) == 1 and overruns[0][0] == approved.OLD_SHARED


def _proof_context():
    # No cache of SQLite state, clock, lease, ACK, growth or STOP. Pure proof
    # derivations are keyed by every mutable policy input used by validate.
    return (SCHEMA,STOP,SHARED_BINDING,SHARED_POLICY,finite.policy_sha(),
        approved.SCHEMA,approved.PROPOSAL,approved.OWNER,approved.BINDING,
        approved.FIRST,approved.DEADLINE,approved.MANIFEST,
        finite.encoded(approved.CAPS),finite.encoded(approved.PREP),tuple(approved.STAGE_CAP),
        approved.OLD_FINITE,approved.OLD_SHARED,approved.OLD_SOURCE,
        approved.OLD_FAILURE,approved.OLD_REGISTRATION,approved.validate,check_rows)


@lru_cache(maxsize=16)
def _static_proof(connection,schema_version,context,raw,pin,binding,policy):
    """Memoize only byte-identical proof derivation; return immutable scalars."""
    finite.require(type(raw) is str and len(raw.encode())<32768 and approved.sha(raw.encode())==pin,
        'F4R_ACK_BODY_HASH')
    value=json.loads(raw)
    finite.require(value.get('schema')==SCHEMA and value.get('proposal_sha256')==approved.PROPOSAL
        and value.get('owner_approval')==approved.OWNER and value.get('stop_reason')==STOP
        and value.get('failure_sha256')==approved.OLD_FAILURE
        and value.get('registration_sha256')==approved.OLD_REGISTRATION
        and binding==SHARED_BINDING and policy==SHARED_POLICY,
        'F4R_ACK_ONLY_EXACT_OWNER_APPROVED_STOP')
    for key in ('authority_sha256','precreate_proof_sha256','source_sha256'):
        finite.digest(value.get(key))
    authority=approved.validate(value['authority'])
    finite.require(value['authority_sha256']==approved.sha(finite.encoded(authority))
        and authority['precreate_proof_sha256']==value['precreate_proof_sha256']
        and authority['source_sha256']==value['source_sha256'],
        'F4R_ACK_AUTHORITY_AND_SOURCE_HASH_BINDING')
    return (finite.encoded(value['finite_row']),value.get('finite_row_sha256',_MISSING),
        value.get('shared_row_sha256',_MISSING))


@lru_cache(maxsize=16)
def _row_proof(connection,schema_version,context,old_raw,old_pin,work_pin,work_items):
    old,work=json.loads(old_raw),dict(work_items)
    check_rows(old,work)
    if old_pin is _MISSING:raise KeyError('finite_row_sha256')
    old_matches=old_pin==approved.sha(finite.encoded(old))
    if old_matches and work_pin is _MISSING:raise KeyError('shared_row_sha256')
    finite.require(old_matches and work_pin==approved.sha(finite.encoded(work)),'F4R_ACK_COST_ROW_HASHES')
    return True


def acknowledged(db,meta):
    """Fresh table/raw/work/overrun/meta reads on EVERY invocation.

    Content-addressed derivations only: external/same-connection changes,
    rollback, schema changes and a different connection cannot reuse a green
    result for different inputs. Neither cached helper performs SQLite IO or
    returns a mutable object. An RO mount is not assumed immutable.
    """
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(TABLE,)).fetchone():
        return False
    finite.require(bool(meta['stop_reason']),'F4R_ACK_CANNOT_HIDE_CLEARED_HISTORICAL_STOP')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4R_SINGLE_RETAINED_STOP_ACK')
    schema=db.execute('PRAGMA schema_version').fetchone()[0];context=_proof_context()
    old_raw,old_pin,work_pin=_static_proof(db,schema,context,*rows[0],meta['binding'],meta['policy'])
    work=row_body(db,approved.OLD_SHARED,shared=True)
    _row_proof(db,schema,context,old_raw,old_pin,work_pin,tuple(work.items()))
    overruns=db.execute("SELECT id FROM reservations WHERE state='OVERRUN_STOP'").fetchall()
    return meta['stop_reason']==STOP and len(overruns)==1 and overruns[0][0]==approved.OLD_SHARED


def active_reason(db, meta):
    return None if acknowledged(db, meta) else (meta['stop_reason'] or None)


def append(db, *, finite_db, precreate_proof_sha256, now_ms):
    """Caller has already used BOTH original settlement APIs, at actual time."""
    from tools.okx_overnight import n04_budget as daily
    authority, pin = approved.authority(finite_db)
    finite.require(approved.FIRST*1000 <= now_ms < (approved.DEADLINE-180)*1000,
                   'F4R_ACK_FIXED_EXECUTION_CLOCK')
    finite.require(precreate_proof_sha256 == authority['precreate_proof_sha256'],
                   'F4R_ACK_EXACT_AUTHENTICATED_PRECREATE_PROOF')
    old = row_body(finite_db, approved.OLD_FINITE, shared=False)
    work = row_body(db, approved.OLD_SHARED, shared=True)
    check_rows(old, work)
    with finite.transaction(db):
        meta = db.execute('SELECT * FROM meta WHERE id=1').fetchone()
        finite.require(meta['binding'] == SHARED_BINDING and meta['policy'] == SHARED_POLICY
            and meta['stop_reason'] == STOP and meta['last_ms'] <= now_ms
            and meta['growth_highwater'] <= daily.GROWTH_CAP, 'F4R_OLD_STOP_NOT_OTHER_GROWTH_OR_BINDING')
        finite.require(not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone()
            and [v[0] for v in db.execute("SELECT id FROM reservations WHERE state='OVERRUN_STOP'")]
                == [approved.OLD_SHARED], 'F4R_BOTH_CLOSEOUTS_COMPLETE_NO_OTHER_STOP')
        finite.require(not db.execute("SELECT 1 FROM sqlite_master WHERE name=?", (TABLE,)).fetchone(),
                       'F4R_ACK_ONCE_NO_RENEWAL')
        value = dict(schema=SCHEMA, proposal_sha256=approved.PROPOSAL, owner_approval=approved.OWNER,
            authority_sha256=pin, authority=authority, source_sha256=authority['source_sha256'],
            precreate_proof_sha256=precreate_proof_sha256,
            failure_sha256=approved.OLD_FAILURE, registration_sha256=approved.OLD_REGISTRATION,
            stop_reason=STOP, acknowledged_ms=now_ms, finite_row=old,
            finite_row_sha256=approved.sha(finite.encoded(old)), shared_row_sha256=approved.sha(finite.encoded(work)))
        result = approved.immutable_record(db, TABLE, value)
    finite.require(acknowledged(db, meta), 'F4R_ACK_RECHECK_AFTER_APPEND')
    return dict(sha256=result, acknowledgement=value, retained_stop_reason=STOP)
