"""Approved FINISH amendment on the original ledgers; no import-time grant."""
import hashlib
import json

from tools.okx_overnight import f_finish_budget as finite, f4rm_authority as rm

DOC='OKX_F4_FINISH_TRANSACTION_PROPOSAL_20261119.md'
CARD_COMMIT='8fbe78e80f49378f03de3351632a57879c8e6c2a'
PROPOSAL='56acf9c06cd8c94a3347e67f770ffb90e5ed6c0f9f4717d61dec6304156de3cd'
OWNER='Duyệt nhé, khi nào mới xong được nhỉ?'
TABLE='f4finish_authority_20261119'
SCHEMA='HMD_F4_FINISH_APPROVED_TRANSACTION_AUTHORITY_V1'
FIRST,DEADLINE,MANIFEST,BINDING=rm.FIRST,rm.DEADLINE,rm.MANIFEST,rm.BINDING
TOKEN=hashlib.sha256(b'F4-FINISH-20261119-PREP-ONCE').hexdigest()
WORKER_TOKEN=rm.WORKER_TOKEN
COMPLETION='44683a1e75e19e11f66262c9c38e078ddc82e2f87b8f3a2ae607a46ed2501a3f'
PREP=finite.costs(cpu_millis=2000000,read_bytes=24*finite.GIB,output_bytes=256*1024**2)
NEW=finite.costs(cpu_millis=8000000,read_bytes=136*finite.GIB,output_bytes=5*finite.GIB)
CAPS=dict(rm.CAPS,cpu_millis=11200000,read_bytes=160*finite.GIB,output_bytes=25*finite.GIB//4)
PROFILES=dict(worker_wall_seconds=3600,transaction_wall_seconds=5400,
    rest_venue_cpu_count=1,rest_venue_memory_bytes=finite.GIB,archive_idle_only=True)


def validate(db,value):
    _,parent=rm.authority(db)
    expected=dict(schema=SCHEMA,proposal_sha256=PROPOSAL,owner_approval=OWNER,binding=BINDING,
        parent_authority_sha256=parent,parent_completion_sha256=COMPLETION,
        first_epoch=FIRST,deadline_epoch=DEADLINE,manifest_sha256=MANIFEST,
        inclusive_caps=CAPS,new_caps=NEW,prep_reservation=PREP,max_offline_starts=17,
        allowed_native_pairs=[[14,15],[16,17]],profiles=PROFILES,old_costs_reset=False)
    finite.require(type(value) is dict and set(value)==set(expected)|{'source_sha256'}
        and all(value.get(k)==v for k,v in expected.items()),'F4FINISH_EXACT_APPROVED_AUTHORITY')
    finite.digest(value['source_sha256'])
    row=db.execute('SELECT stage,kind,state,fault,reserved,actual FROM reservations WHERE token=?',
        (rm.TOKEN,)).fetchone()
    finite.require(row is not None and tuple(row[:4])==
        ('F4','PREP','BLOCKED','BOUNDED_MODE_PUBLICATION_NOT_QUALIFIED')
        and json.loads(row[4])==json.loads(row[5])==rm.PREP,'F4FINISH_RETAIN_FULL_RM_DEBIT')
    return value


def authority(db):
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4FINISH_ONE_IMMUTABLE_AUTHORITY')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384 and rm.r.sha(raw.encode())==pin,
        'F4FINISH_AUTHORITY_HASH')
    return validate(db,json.loads(raw)),pin


def install(db,*,proposal_raw,source_sha256,now_ms):
    finite.require(type(proposal_raw) is bytes and rm.r.sha(proposal_raw)==PROPOSAL
        and FIRST*1000<=now_ms<(DEADLINE-180)*1000,'F4FINISH_CARD_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms)
        finite.require(not db.execute('SELECT 1 FROM sqlite_master WHERE type=? AND name=?',
            ('table',TABLE)).fetchone() and not db.execute(
            "SELECT 1 FROM reservations WHERE state='PENDING'").fetchone()
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(WORKER_TOKEN,)).fetchone(),
            'F4FINISH_NO_PENDING_OR_USED_STAGE2')
        _,parent=rm.authority(db)
        value=validate(db,dict(schema=SCHEMA,proposal_sha256=PROPOSAL,owner_approval=OWNER,
            binding=BINDING,parent_authority_sha256=parent,parent_completion_sha256=COMPLETION,
            first_epoch=FIRST,deadline_epoch=DEADLINE,manifest_sha256=MANIFEST,
            inclusive_caps=CAPS,new_caps=NEW,prep_reservation=PREP,max_offline_starts=17,
            allowed_native_pairs=[[14,15],[16,17]],profiles=PROFILES,
            source_sha256=source_sha256,old_costs_reset=False))
        pin=rm.r.immutable_record(db,TABLE,value)
    return dict(authority=value,sha256=pin)


def pending(db,*,now_ms):
    value,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(now_ms<(DEADLINE-180)*1000 and row is not None
        and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4FINISH_ORIGINAL_PENDING_PREP_FIXED_END')
    return value,pin
