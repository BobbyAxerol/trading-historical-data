"""19-Nov owner-approved F4-R additive authority, never an import-time grant.

The original policy, reservations, clocks and failure receipts stay intact.
This record supplies only the exact amendments in the approved recovery card.
"""
import hashlib
import json

from tools.okx_overnight import f_finish_budget as finite

DOC = 'OKX_F4_R_COMPLETE_RECOVERY_PROPOSAL_20261119.md'
PROPOSAL = 'c6c82256d56c88562a5c06a7931f2c417483ebc1cb0f018aeab2a2cdbe2e41b0'
OWNER = 'Duyệt hết bạn làm tiếp cho xong nhé, chậm trễ quá'
FIRST = 1795055400  # 19-Nov 02:30 UTC; includes preparation before activation.
DEADLINE = 1795143600  # fixed 20-Nov 03:00 UTC / 10:00 Vietnam.
MANIFEST = 'eef3603e2c922b7d156aeb672f09b922ab682d7ea40cee2f3a455fe93336b6c7'
OLD_MANIFEST = '1e1f71b932231335e4942bddb6c95373d3771d9ec2d0f2ce3b4132d57350bec9'
BINDING = 'c1984a7231ad53b4559ab9fc75f8d6079d44418bc05fd83c472e3aff2a6c12f1'
OLD_FINITE = '09ec9acbf18535403aee8357bd0de5a88454a239e3f0361596775ce3f8fceed1'
OLD_SHARED = 'fc2bce12a5addb64712694f94c69d0cc2547329c23a1920c9f4f8190c6eb38e8'
OLD_SOURCE = 'a011720f77827cb2de9cc593b7d9a1eac0807b065313278d7de9eea13a04b9e3'
OLD_REGISTRATION = '8de878ab3c544ffaba787b675d57a65d4d0695ea8993929e341e2b6e75d44c7d'
OLD_FAILURE = 'd5cd44b51b235594e41ec05ffb5b0b96f38f019821958a8f62fb3d0da690ecd2'
TOKEN = hashlib.sha256(b'F4-R-20261119-SOURCE-PREPARATION').hexdigest()
WORKER_TOKEN = hashlib.sha256(b'F4-R-20261119-STAGE2-ONE-WORKER').hexdigest()
PREP = finite.costs(cpu_millis=1860000, read_bytes=11*finite.GIB+64*1024**2,
                    output_bytes=520*1024**2)
CAPS = finite.costs(cpu_millis=8000000, read_bytes=112*finite.GIB,
                   output_bytes=6*finite.GIB, requests=4500,
                   response_bytes=3*finite.GIB//2)
STAGE_CAP = (30000000, 512*finite.GIB, 22*finite.GIB)
TABLE = 'f4r_authority_20261119'
SCHEMA = 'HMD_F4R_APPROVED_ADDITIVE_AUTHORITY_20261119_V1'


def sha(raw): return hashlib.sha256(raw).hexdigest()


def exists(db):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (TABLE,)).fetchone() is not None


def validate(value):
    finite.require(type(value) is dict and value.get('schema') == SCHEMA
        and value.get('proposal_sha256') == PROPOSAL and value.get('owner_approval') == OWNER
        and value.get('binding') == BINDING and value.get('original_policy_sha256') == finite.policy_sha()
        and value.get('first_epoch') == FIRST and value.get('deadline_epoch') == DEADLINE
        and value.get('manifest_sha256') == MANIFEST
        and value.get('inclusive_caps') == CAPS and value.get('prep_reservation') == PREP
        and value.get('f4_caps') == list(STAGE_CAP)
        and value.get('max_offline_starts') == 11 and value.get('whole_f_get_cap') == 4500
        and value.get('old_finite_token') == OLD_FINITE and value.get('old_shared_token') == OLD_SHARED
        and value.get('old_costs_reset') is False, 'F4R_EXACT_APPROVED_AUTHORITY')
    for key in ('source_sha256', 'precreate_proof_sha256', 'manifest_bridge_sha256', 'prior_costs_sha256'):
        finite.digest(value.get(key))
    return value


def authority(db):
    rows = db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows) == 1, 'F4R_ONE_APPEND_ONLY_AUTHORITY')
    raw, pin = rows[0]
    finite.require(type(raw) is str and len(raw.encode()) <= 16384 and sha(raw.encode()) == pin,
                   'F4R_AUTHORITY_HASH')
    value = validate(json.loads(raw))
    finite.require(tuple(db.execute('SELECT binding,policy FROM meta WHERE id=1').fetchone())
        == (BINDING, finite.policy_sha()), 'F4R_SAME_ORIGINAL_LEDGER')
    return value, pin


def immutable_record(db, table, value):
    raw = finite.encoded(value).decode(); pin = sha(raw.encode())
    db.execute('CREATE TABLE '+table+'(id INTEGER PRIMARY KEY CHECK(id=1),body TEXT NOT NULL,sha256 TEXT NOT NULL)')
    db.execute('INSERT INTO '+table+' VALUES(1,?,?)', (raw, pin))
    for operation in ('INSERT', 'UPDATE', 'DELETE'):
        db.execute('CREATE TRIGGER '+table+'_'+operation.lower()+' BEFORE '+operation+' ON '+table+
                   " BEGIN SELECT RAISE(ABORT,'F4R_IMMUTABLE_OWNER_RECORD'); END")
    return pin


def install(db, *, proposal_raw, source_sha256, precreate_proof_sha256,
            manifest_bridge_sha256, now_ms):
    finite.require(type(proposal_raw) is bytes and sha(proposal_raw) == PROPOSAL,
                   'F4R_EXACT_APPROVED_CARD_BYTES')
    finite.require(FIRST*1000 <= now_ms < (DEADLINE-180)*1000, 'F4R_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db, BINDING, now_ms)
        finite.require(not exists(db), 'F4R_NO_SECOND_AUTHORITY')
        rows = db.execute("SELECT token,stage,kind,state,source_sha,gets,response FROM reservations WHERE state='PENDING'").fetchall()
        finite.require(len(rows) == 1 and tuple(rows[0]) == (OLD_FINITE, 'F4', 'WORKER', 'PENDING', OLD_SOURCE, 0, 0),
                       'F4R_ONLY_IDENTIFIED_ZERO_MARKET_OLD_HOLD')
        prior = dict(total=finite._totals(db), f4=finite._totals(db, 'F4'))
        value = validate(dict(schema=SCHEMA, proposal_sha256=PROPOSAL, owner_approval=OWNER,
            binding=BINDING, original_policy_sha256=finite.policy_sha(), first_epoch=FIRST,
            deadline_epoch=DEADLINE, manifest_sha256=MANIFEST, inclusive_caps=CAPS,
            prep_reservation=PREP, f4_caps=list(STAGE_CAP), max_offline_starts=11,
            whole_f_get_cap=4500, old_finite_token=OLD_FINITE, old_shared_token=OLD_SHARED,
            old_costs_reset=False, source_sha256=source_sha256,
            precreate_proof_sha256=precreate_proof_sha256,
            manifest_bridge_sha256=manifest_bridge_sha256, prior_costs_sha256=sha(finite.encoded(prior))))
        pin = immutable_record(db, TABLE, value)
    return dict(authority=value, sha256=pin, prior_charged=prior)


def effective_stages(db, previous):
    if not exists(db): return previous
    authority(db)
    finite.require(previous['F4'] == (30000000, 512*finite.GIB, 16*finite.GIB),
                   'F4R_REQUIRES_ORIGINAL_ADDITIVE_AMENDMENT')
    return dict(previous, F4=STAGE_CAP)


def permits_successor(db, *, token, stage, kind, previous):
    if not exists(db) or token != WORKER_TOKEN or stage != 'F4' or kind != 'WORKER': return False
    authority(db)
    row = db.execute('SELECT token,state,fault,gets,response FROM reservations WHERE stage=? AND kind=?',
                     ('F4', 'WORKER')).fetchall()
    return len(previous) == len(row) == 1 and tuple(row[0]) == (
        OLD_FINITE, 'BLOCKED', 'PRECREATE_DECIMAL_REGISTRATION', 0, 0)
