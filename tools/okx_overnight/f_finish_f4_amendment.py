"""Exact 18 November owner amendment in the ORIGINAL finite F ledger.

No import side effects. The installer authenticates the fixed approval card,
original binding and complete prior costs, then appends one immutable record.
It is not market admission, a new ledger, a retry, or a policy/hash rewrite.
"""
import hashlib
import json

from tools.okx_overnight import f_finish_budget as original

SCHEMA = 'HMD_F4_APPROVED_PRODUCTION_AMENDMENT_20261118_V1'
PROPOSAL_SHA256 = '8eef93f85c00ed96bfa36a416b9aa508e18ae931a145122ddc64a4158e26a023'
OWNER_APPROVAL = 'Duyệt hết trời ơi,  bạn cứ làm cho xong F4 cho tôi nhé'
FIRST = 1794998034  # 18Nov10:33:54UTC, first preparation, not worker launch.
DEADLINE = FIRST + 86400
STAGE_CAP = (30000000, 512*original.GIB, 16*original.GIB)
PREP = original.costs(cpu_millis=1500000, read_bytes=8*original.GIB,
    output_bytes=256*1024**2)
TABLE = 'f4_production_amendment_20261118'


def validate(value):
    original.require(type(value) is dict and value.get('schema') == SCHEMA
        and value.get('proposal_sha256') == PROPOSAL_SHA256
        and value.get('owner_approval') == OWNER_APPROVAL
        and value.get('original_policy_sha256') == original.policy_sha()
        and value.get('first_preparation_epoch') == FIRST
        and value.get('deadline_epoch') == DEADLINE <= original.DEADLINE
        and value.get('stage') == 'F4'
        and value.get('old_stage_caps') == list(original.STAGES['F4'])
        and value.get('effective_stage_caps') == list(STAGE_CAP)
        and value.get('source_preparation_budget') == PREP
        and value.get('max_offline_starts') == 3
        and value.get('old_costs_reset') is False
        and value.get('market_start_counter_reset') is False,
        'F4_EXACT_OWNER_APPROVED_ADDITIVE_AMENDMENT')
    original.digest(value.get('activation_binding'))
    original.digest(value.get('source_sha256'))
    original.require(value.get('prior_charged') == original.costs(**value.get('prior_charged', {}))
        and value.get('prior_f4_charged') == original.costs(**value.get('prior_f4_charged', {})),
        'F4_ALL_PRIOR_COST_FIELDS_RETAINED')
    return value


def effective_stages(db):
    result = dict(original.STAGES)
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (TABLE,)).fetchone():
        return result
    rows = db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    original.require(len(rows) == 1, 'F4_SINGLE_IMMUTABLE_AMENDMENT')
    raw, pin = rows[0]
    original.require(type(raw) is str and len(raw.encode()) <= 16384
        and hashlib.sha256(raw.encode()).hexdigest() == pin,
        'F4_AMENDMENT_BODY_HASH')
    value = validate(json.loads(raw))
    meta = db.execute('SELECT binding,policy FROM meta WHERE id=1').fetchone()
    original.require(meta is not None and tuple(meta) ==
        (value['activation_binding'], value['original_policy_sha256']),
        'F4_AMENDMENT_SAME_ORIGINAL_LEDGER')
    result['F4'] = STAGE_CAP
    return result


def install(db, *, binding, source_sha256, proposal_raw, now_ms):
    """Caller independently checks protected/committed card and host admission."""
    original.require(type(proposal_raw) is bytes
        and hashlib.sha256(proposal_raw).hexdigest() == PROPOSAL_SHA256,
        'F4_APPROVED_PROPOSAL_BYTES_UNCHANGED')
    original.digest(source_sha256)
    original.require(FIRST*1000 <= now_ms < (DEADLINE-180)*1000,
        'F4_FIXED_PREPARATION_INCLUSIVE_CLOCK')
    with original.transaction(db):
        original._meta(db, binding, now_ms)
        original.require(not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4_NO_PENDING_WORK_AT_AMENDMENT')
        original.require(not db.execute("SELECT 1 FROM sqlite_master WHERE name=?", (TABLE,)).fetchone(),
            'F4_NO_AMENDMENT_OVERWRITE_OR_CLOCK_RESET')
        value = validate(dict(schema=SCHEMA, proposal_sha256=PROPOSAL_SHA256,
            owner_approval=OWNER_APPROVAL, original_policy_sha256=original.policy_sha(),
            activation_binding=binding, source_sha256=source_sha256,
            first_preparation_epoch=FIRST, deadline_epoch=DEADLINE, stage='F4',
            old_stage_caps=list(original.STAGES['F4']), effective_stage_caps=list(STAGE_CAP),
            source_preparation_budget=PREP, max_offline_starts=3,
            prior_charged=original._totals(db), prior_f4_charged=original._totals(db, 'F4'),
            old_costs_reset=False, market_start_counter_reset=False))
        raw = original.encoded(value).decode();pin = hashlib.sha256(raw.encode()).hexdigest()
        db.execute('CREATE TABLE '+TABLE+'(id INTEGER PRIMARY KEY CHECK(id=1),'
            'body TEXT NOT NULL,sha256 TEXT NOT NULL)')
        db.execute('INSERT INTO '+TABLE+' VALUES(1,?,?)', (raw, pin))
        for operation in ('INSERT', 'UPDATE', 'DELETE'):
            db.execute('CREATE TRIGGER '+TABLE+'_'+operation.lower()+' BEFORE '+operation+
                ' ON '+TABLE+" BEGIN SELECT RAISE(ABORT,'F4_IMMUTABLE_APPROVAL_RECORD'); END")
    return dict(authority=value, sha256=pin)
