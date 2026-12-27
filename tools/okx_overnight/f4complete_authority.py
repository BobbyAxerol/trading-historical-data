"""Exact owner-approved COMPLETE successor; original append-only accounting."""
import hashlib
import json

from tools.okx_overnight import f_finish_budget as finite,f4finish_authority as parent

DOC='OKX_F4_COMPLETE_PIPELINE_PROPOSAL_20261119.md'
CARD_COMMIT='69716bb'
PROPOSAL='92974d971435628e097fd9b19e46f8c556a934d466a16e3d6e828d07211fc8f8'
OWNER='Duyệt toàn bộ F4-COMPLETE đúng card'
TABLE='f4complete_authority_20261119'
SCHEMA='HMD_F4_COMPLETE_APPROVED_TRANSACTION_AUTHORITY_V1'
FIRST=1795074900
PREP_END=FIRST+5400
DEADLINE=1795230000
MANIFEST,BINDING=parent.MANIFEST,parent.BINDING
TOKEN=hashlib.sha256(b'F4-COMPLETE-20261119-PREP-ONCE').hexdigest()
WORKER_TOKEN=parent.WORKER_TOKEN
COMPLETION='d50e1213b7f668bfd9a1241f99969677f2a6c90154b75fbe7735506fe732b277'
PREP=dict(parent.PREP)
NEW=finite.costs(cpu_millis=10000000,read_bytes=176*finite.GIB,output_bytes=15*finite.GIB//2)
CAPS=dict(parent.CAPS,cpu_millis=15200000,read_bytes=224*finite.GIB,output_bytes=9*finite.GIB)
RETAINED=finite.costs(cpu_millis=5160000,read_bytes=45*finite.GIB+64*1024**2,
    output_bytes=1032*1024**2)
STAGE_CAP=(34000000,512*finite.GIB,26*finite.GIB)
PROFILES=dict(parent.PROFILES,transaction_wall_seconds=6000)


def exists(db):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(TABLE,)).fetchone() is not None


def validate(db,value):
    _,pin=parent.authority(db)
    expected=dict(schema=SCHEMA,proposal_sha256=PROPOSAL,owner_approval=OWNER,
        binding=BINDING,parent_authority_sha256=pin,parent_completion_sha256=COMPLETION,
        first_epoch=FIRST,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST,new_caps=NEW,inclusive_caps=CAPS,prep_reservation=PREP,
        retained_predecessor_debit=RETAINED,f4_caps=list(STAGE_CAP),max_offline_starts=21,
        allowed_native_pairs=[[18,19],[20,21]],profiles=PROFILES,old_costs_reset=False)
    finite.require(type(value) is dict and set(value)==set(expected)|{'source_sha256','preflight_sha256'}
        and all(value.get(k)==v for k,v in expected.items()),'F4COMPLETE_EXACT_APPROVED_CARD_AUTHORITY')
    for key in ('source_sha256','preflight_sha256'):finite.digest(value[key])
    row=db.execute('SELECT stage,kind,state,fault,reserved,actual FROM reservations WHERE token=?',
        (parent.TOKEN,)).fetchone()
    finite.require(row is not None and tuple(row[:4])==('F4','PREP','BLOCKED',
        'FINISH_FIXED_RESERVATION_CAP_MISMATCH') and json.loads(row[4])==json.loads(row[5])==parent.PREP,
        'F4COMPLETE_FULL_CLOSED_FINISH_DEBIT_NO_REOPEN')
    return value


def authority(db):
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4COMPLETE_ONE_IMMUTABLE_AUTHORITY')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384
        and parent.rm.r.sha(raw.encode())==pin,'F4COMPLETE_AUTHORITY_HASH')
    finite.require(tuple(db.execute('SELECT binding,policy FROM meta WHERE id=1').fetchone())
        ==(BINDING,finite.policy_sha()),'F4COMPLETE_SAME_ORIGINAL_LEDGER')
    return validate(db,json.loads(raw)),pin


def install(db,*,proposal_raw,source_sha256,preflight_sha256,now_ms):
    finite.require(type(proposal_raw) is bytes and parent.rm.r.sha(proposal_raw)==PROPOSAL
        and FIRST*1000<=now_ms<(PREP_END-180)*1000,'F4COMPLETE_CARD_ORIGINAL_PREP_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms)
        finite.require(not exists(db) and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone()
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(WORKER_TOKEN,)).fetchone(),
            'F4COMPLETE_NO_PENDING_NO_USED_STAGE2')
        _,pin=parent.authority(db)
        value=validate(db,dict(schema=SCHEMA,proposal_sha256=PROPOSAL,owner_approval=OWNER,
            binding=BINDING,parent_authority_sha256=pin,parent_completion_sha256=COMPLETION,
            first_epoch=FIRST,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
            manifest_sha256=MANIFEST,new_caps=NEW,inclusive_caps=CAPS,prep_reservation=PREP,
            retained_predecessor_debit=RETAINED,f4_caps=list(STAGE_CAP),max_offline_starts=21,
            allowed_native_pairs=[[18,19],[20,21]],profiles=PROFILES,old_costs_reset=False,
            source_sha256=source_sha256,preflight_sha256=preflight_sha256))
        pin=parent.rm.r.immutable_record(db,TABLE,value)
    return dict(authority=value,sha256=pin)


def effective_stages(db,previous):
    if not exists(db):return previous
    authority(db)
    finite.require(previous['F4']==parent.rm.r.STAGE_CAP,'F4COMPLETE_EXACT_PREDECESSOR_STAGE')
    return dict(previous,F4=STAGE_CAP)


def pending(db,*,now_ms):
    value,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(PREP_END-60)*1000 and row is not None
        and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4COMPLETE_ORIGINAL_PENDING_PREP_NO_CLOCK_RESET')
    return value,pin
