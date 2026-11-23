"""One owner-approved, flat PREP recovery on the original finite ledger.

Historical financial rows and witnesses are never edited directly. Only the
original settle/reserve APIs may close the unmeasured PREP and post the new one.
Importing this module performs no IO, activation or context substitution.
"""
import hashlib
import json
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f_finish_budget as finite, f4r_context as c
from tools.okx_overnight import f4reschedule_authority as original

DOC='OKX_F4_PREP_ACCOUNTING_CLOSEOUT_PROPOSAL_20261123.md'
CARD_COMMIT='39986a4'
PROPOSAL='63b2eb679b9ed301d75d3320e194fddec77a4467179da08c2cc75e220d7a57c5'
OWNER='Duyệt F4 PREP-ACCOUNTING CLOSEOUT đúng card'
TABLE='f4_prep_accounting_closeout_20261123'
ROOT_NAME='f4-prep-accounting-closeout-20261123-v1'
OLD_ROOT_NAME=original.ROOT_NAME
FIRST,PREP_END,DEADLINE=original.FIRST,original.PREP_END,original.DEADLINE
TOKEN=hashlib.sha256(b'F4-PREP-ACCOUNTING-CLOSEOUT-20261123-ONE-NEW-PREP').hexdigest()
BINDING,WORKER_TOKEN,OBS_TOKEN=original.BINDING,original.WORKER_TOKEN,original.OBS_TOKEN
OBS_NETWORK,MANIFEST=original.OBS_NETWORK,original.MANIFEST
OLD_ACTUAL=dict(original.PREP,requests=0,response_bytes=0)
PREP=dict(original.PREP)
PRICING_PREP=dict(PREP)
INCLUSIVE=dict(original.INCLUSIVE,cpu_millis=28500000,read_bytes=496*finite.GIB,
    output_bytes=22*finite.GIB)
NEW=dict(original.NEW)
RETAINED={k:original.RETAINED[k]+OLD_ACTUAL[k] for k in NEW}
RETAINED_STAGE={k:original.RETAINED_STAGE[k]+OLD_ACTUAL[k] for k in NEW}
RETAINED_WHOLE={k:original.RETAINED_WHOLE[k]+OLD_ACTUAL[k] for k in NEW}
CAPS={k:RETAINED[k]+NEW[k] for k in NEW}
FINITE_CAPS=dict(original.FINITE_CAPS,cpu_millis=227000000,
    read_bytes=3900904046592,output_bytes=182536110080)
STAGE_CAP=(153000000,2731599200256,113816633344)
WHOLE_CAPS=dict(original.WHOLE_CAPS,cpu_millis=385000000,
    read_bytes=7961795624960,output_bytes=328564998144)
FINITE_READ_CAP,WHOLE_READ_CAP=FINITE_CAPS['read_bytes'],WHOLE_CAPS['read_bytes']
ENFORCE_NEW_NETWORK=True
OLD_BOUND,MATCHING,PROFILES,INDEX=original.OLD_BOUND,original.MATCHING,original.PROFILES,original.INDEX
DAY_CAPS,DATED_CAPS,OLD_HISTORY=original.DAY_CAPS,original.DATED_CAPS,original.OLD_HISTORY
LEGACY_LINK_SHA=original.LEGACY_LINK_SHA
_DEADLINE_WITNESSES=OrderedDict()


def selected():return os.environ.get(c.KEY) in c.CLOSEOUT_CONTEXTS
def health():return original.health()
def remaining(now,*,native=2,finite_profile=True,ongoing=True,prep=False):
    return original.remaining(now,native=native,finite_profile=finite_profile,ongoing=ongoing,prep=prep)
def bridge(old_raw,new_raw):return original.bridge(old_raw,new_raw)
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())


def expected():
    return dict(schema='HMD_F4_PREP_ACCOUNTING_CLOSEOUT_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=BINDING,first_epoch=FIRST,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST,failed_prep_token=original.TOKEN,
        failed_prep_reserved=original.PREP,failed_prep_actual=OLD_ACTUAL,
        failed_prep_fault='PREP_FIT_UNPROVEN_RETAINED',prep_token=TOKEN,prep_caps=PREP,
        retained_debit=RETAINED,retained_stage=RETAINED_STAGE,retained_whole=RETAINED_WHOLE,
        inclusive_caps_from_original_first=INCLUSIVE,remaining_grant=NEW,complete_caps=CAPS,
        finite_caps=FINITE_CAPS,f4_caps=list(STAGE_CAP),whole_caps=WHOLE_CAPS,
        native_numbers=[98,99],max_native_starts=11,max_actual_starts=24,
        max_matching_starts=7,max_create_only=3,max_source_corrections=3,
        old_costs_reset=False,new_get_quota=0,new_response_quota=0,
        dated_caps={str(k):v for k,v in DATED_CAPS.items()})


def validate(body):
    want=expected();extra={'reschedule_sha256','hold_join_sha256','source_commit',
        'source_sha256','retained_sha256'}
    finite.require(type(body) is dict and set(body)==set(want)|extra
        and finite.encoded({k:body[k] for k in want})==finite.encoded(want),
        'F4CLOSEOUT_EXACT_APPROVED_FLAT_RECOVERY')
    for key in extra-{'source_commit'}:finite.digest(body[key])
    commit=body['source_commit']
    finite.require(type(commit) is str and len(commit)==40
        and all(v in '0123456789abcdef' for v in commit),'F4CLOSEOUT_COMMITTED_SOURCE')
    return body


def predecessor(db):
    """Original flat RESCHEDULE plus historical HOLD; no environment impersonation."""
    from tools.okx_overnight import f4hold_join
    _,reschedule=original.base_authority(db)
    _,hold=f4hold_join.historical(db,parent_sha256=reschedule)
    return reschedule,hold


def base_witness(db):
    finite.require(selected(),'F4CLOSEOUT_EXPLICIT_CONTEXT_ONLY')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4CLOSEOUT_ONE_IMMUTABLE_WITNESS')
    raw,pin=rows[0]
    finite.require(hashlib.sha256(raw.encode()).hexdigest()==pin,'F4CLOSEOUT_WITNESS_HASH')
    body=validate(json.loads(raw));reschedule,hold=predecessor(db)
    finite.require((body['reschedule_sha256'],body['hold_join_sha256'])==(reschedule,hold),
        'F4CLOSEOUT_ORIGINAL_HISTORY_AUTHENTIC')
    return body,pin


def witness(db):
    value=base_witness(db)
    from tools.okx_overnight import f4cached_witness as qualification
    if qualification.selected():
        _,parent=qualification.authenticate(db,parent_sha256=value[1])
        from tools.okx_overnight import f4producer_contract as producer
        if producer.selected():
            _,parent=producer.authenticate(db,parent_sha256=parent)
            from tools.okx_overnight import f4rewindow as successor
            if successor.exists(db):successor.authenticate(db,parent_sha256=parent)
        else:finite.require(not producer.exists(db),'F4PRODUCER_OLD_CONTEXT_RETIRED')
    else:finite.require(not qualification.exists(db),'F4CACHE_OLD_CANDIDATE_RETIRED')
    return value


def closed_prep(db):
    row=db.execute('SELECT stage,kind,state,reserved,actual,gets,response,fault FROM reservations '
        'WHERE token=?',(original.TOKEN,)).fetchone()
    finite.require(row is not None and tuple(row[:3])==('F4','PREP','FAILED')
        and json.loads(row[3])==original.PREP and json.loads(row[4])==OLD_ACTUAL
        and tuple(row[5:])==(0,0,'PREP_FIT_UNPROVEN_RETAINED'),
        'F4CLOSEOUT_OLD_UNKNOWN_FULLY_CHARGED_NOT_REFUNDED')


def authority(db):
    value=witness(db);closed_prep(db);return value


def authenticated_deadline(db):
    # Settlement may authenticate this immutable clock before closing the old
    # PREP. Operational authority additionally requires closed_prep + pending.
    if os.environ.get(c.KEY) not in (c.CACHED_NAME,c.PRODUCER_NAME):
        witness(db);return DEADLINE
    from tools.okx_overnight import f4cached_witness as qualification
    # ONLY immutable proof is cached. _meta still reads binding/policy/clock/
    # stop on EVERY call; no budget, pending, network or health value is cached.
    records=[]
    from tools.okx_overnight import f4producer_contract as producer
    tables=(TABLE,qualification.TABLE,producer.TABLE) if producer.selected() else (TABLE,qualification.TABLE)
    for table in tables:
        rows=db.execute('SELECT body,sha256 FROM '+table).fetchall()
        finite.require(len(rows)==1,'F4CACHE_ONE_IMMUTABLE_RECORD')
        raw,pin=rows[0]
        finite.require(type(raw) is str and len(raw.encode())<=65536
            and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4CACHE_RECORD_HASH')
        records.append((raw,pin))
    records=tuple(records);stamp=time.monotonic();previous=_DEADLINE_WITNESSES.get(db)
    if previous is not None:
        finite.require(previous[0]==records and stamp>=previous[2],'F4CACHE_NO_REPIN_OR_BACKWARD_CLOCK')
    if previous is None or stamp-previous[1]>=15:
        witness(db)
        if previous is None and len(_DEADLINE_WITNESSES)>=4:_DEADLINE_WITNESSES.popitem(last=False)
        authenticated=stamp
    else:authenticated=previous[1]
    _DEADLINE_WITNESSES[db]=(records,authenticated,stamp)
    _DEADLINE_WITNESSES.move_to_end(db)
    return DEADLINE


def install(db,*,proposal_raw,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    finite.require(selected() and hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and FIRST*1000<=now_ms and now_ms+remaining(0)*1000<PREP_END*1000,
        'F4CLOSEOUT_CARD_AND_FULL_REMAINING_CLOCK')
    with finite.transaction(db):
        finite.require(not exists(db),'F4CLOSEOUT_NO_SECOND_RECOVERY')
        meta=finite._meta(db,BINDING,now_ms,active=False)
        finite.require(meta[5] is None,'F4CLOSEOUT_NO_STOP_CLEARING')
        previous=predecessor(db)
        rows=db.execute('SELECT token,stage,kind,state,reserved,actual,gets,response '
            "FROM reservations WHERE state='PENDING'").fetchall()
        finite.require(len(rows)==1 and tuple(rows[0][:4])==(original.TOKEN,'F4','PREP','PENDING')
            and json.loads(rows[0][4])==original.PREP and tuple(rows[0][5:])==(None,0,0)
            and not db.execute('SELECT 1 FROM reservations WHERE token IN (?,?,?)',
                (TOKEN,WORKER_TOKEN,OBS_TOKEN)).fetchone(),'F4CLOSEOUT_EXACT_OLD_PENDING_ONLY')
        expected_before={k:original.RETAINED[k]+original.PREP[k] for k in NEW}
        expected_stage={k:original.RETAINED_STAGE[k]+original.PREP[k] for k in NEW}
        finite.require(finite._totals(db)==expected_before and finite._totals(db,'F4')==expected_stage,
            'F4CLOSEOUT_ALL_PRIOR_COSTS_RETAINED')
        history=db.execute("SELECT state,fault FROM reservations WHERE stage='F4' AND kind='WORKER' "
            'ORDER BY started_ms,rowid').fetchall()
        finite.require([tuple(v) for v in history]==OLD_HISTORY,
            'F4CLOSEOUT_EIGHT_OLD_WORKER_DISPOSITIONS_RETAINED')
        body=validate(dict(expected(),reschedule_sha256=previous[0],hold_join_sha256=previous[1],
            source_commit=source_commit,source_sha256=source_sha256,retained_sha256=retained_sha256))
        pin=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=pin)


def recover(db,*,source_sha256,now_ms):
    """Fail-closed partial bootstrap; never manually update financial rows."""
    witness(db)
    finite.require(not db.execute('SELECT 1 FROM reservations WHERE token=?',(TOKEN,)).fetchone(),
        'F4CLOSEOUT_ONE_NEW_TOKEN_ONLY')
    finite.settle(db,binding=BINDING,token=original.TOKEN,actual=OLD_ACTUAL,
        outcome='FAILED',fault='PREP_FIT_UNPROVEN_RETAINED',now_ms=now_ms)
    closed_prep(db)
    finite.require(finite._totals(db)==RETAINED and finite._totals(db,'F4')==RETAINED_STAGE,
        'F4CLOSEOUT_FULL_OLD_DEBIT_RECONCILED')
    finite.reserve(db,binding=BINDING,token=TOKEN,stage='F4',kind='PREP',source_sha=source_sha256,
        budget=PREP,now_ms=now_ms,temp_peak_bytes=4*finite.GIB)


def pending(db,*,now_ms):
    value=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(now_ms<(PREP_END-60)*1000 and row is not None
        and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4CLOSEOUT_ONE_METERED_PENDING_PREP')
    return value


def permits_successor(db,*,token,stage,kind,previous):
    if not selected() or (token,stage,kind)!=(WORKER_TOKEN,'F4','WORKER') or not exists(db):return False
    authority(db)
    finite.require([tuple(v) for v in previous]==OLD_HISTORY,'F4CLOSEOUT_EIGHT_OLD_FAILURES_RETAINED')
    row=db.execute('SELECT state,actual,gets,response FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(row is not None and row[0]=='PASS' and row[2]==20 and 0<row[3]<=PREP['response_bytes']
        and json.loads(row[1])==dict(PREP,requests=20,response_bytes=row[3]),
        'F4CLOSEOUT_NEW_PREP_AND_RENEWAL_SETTLED')
    return True


def effective_caps(db,previous):
    if not selected() or not exists(db):return previous
    witness(db);finite.require(previous==original.parent.parent.FINITE_CAPS,
        'F4CLOSEOUT_EXACT_UNCHANGED_PARENT_CAPS')
    return dict(FINITE_CAPS)


def effective_stages(db,previous):
    if not selected() or not exists(db):return previous
    witness(db);finite.require(tuple(previous['F4'])==original.parent.parent.STAGE_CAP,
        'F4CLOSEOUT_EXACT_UNCHANGED_PARENT_STAGE')
    return dict(previous,F4=STAGE_CAP)
