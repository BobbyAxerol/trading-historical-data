"""Owner-approved FINISH-NOW append-only successor, never import authority."""
import hashlib
import json
from tools.okx_overnight import f4complete_m5_authority as parent,f_finish_budget as finite

DOC='OKX_F4_FINISH_NOW_AMENDMENT_20261119.md'
CARD_COMMIT='e705b80'
PROPOSAL='01a1b5760d9c3578281396f01c4ae176335440dd40a0afbd1a12b4ee70570c58'
OWNER='Duyệt toàn bộ F4 FINISH-NOW đúng card'
TABLE='f4_finish_now_authority_20261119'
PARENT_SHA='6eb9288805a97d22be8cadf1b57f263013b382c7969fdfe903f804a5de73ccf4'
FIRST,PREP_END,DEADLINE=parent.FIRST,parent.PREP_END,parent.DEADLINE
MANIFEST,BINDING=parent.MANIFEST,parent.BINDING
TOKEN=hashlib.sha256(b'F4-FINISH-NOW-20261119-PREP-ONCE').hexdigest()
WORKER_TOKEN=hashlib.sha256(b'F4-FINISH-NOW-20261119-STAGE5-ONCE').hexdigest()
OLD_FINITE=parent.WORKER_TOKEN
OLD_SOURCE='459fbefa6aac801e58662dd516c319cbfa3239ef5e2e817b11e606f82d0079bd'
FAULT='OWNER_APPROVED_PRE_PROVIDER_HANDOFF'
OLD_BUDGET=finite.costs(cpu_millis=7249430,read_bytes=145602970868,
    output_bytes=6947864576,requests=3110,response_bytes=1162611750)
PREP=finite.costs(cpu_millis=2500000,read_bytes=32*finite.GIB,output_bytes=768*1024**2)
NEW=finite.costs(cpu_millis=11000000,read_bytes=176*finite.GIB,output_bytes=8*finite.GIB)
CAPS=dict(parent.CAPS,cpu_millis=46200000,read_bytes=736*finite.GIB,output_bytes=32*finite.GIB)
RETAINED=finite.costs(**{k:parent.CAPS[k] for k in ('cpu_millis','read_bytes','output_bytes')})
STAGE_CAP=(65000000,1024*finite.GIB,49*finite.GIB)
WHOLE_READ_CAP=6260988575744
DAY_CAPS=dict(requests=4000,response_bytes=2*finite.GIB,cpu_millis=16000000,
    wall_millis=57600000,read_bytes=256*finite.GIB,output_bytes=16*finite.GIB)
PROFILES,INDEX=parent.PROFILES,parent.INDEX

def exists(db):
    return db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone() is not None

def expected():
    return dict(schema='HMD_F4_FINISH_NOW_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,parent_authority_sha256=PARENT_SHA,binding=BINDING,
        first_epoch=FIRST,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST,new_caps=NEW,inclusive_caps=CAPS,prep_reservation=PREP,
        f4_caps=list(STAGE_CAP),whole_read_cap_bytes=WHOLE_READ_CAP,day_caps=DAY_CAPS,
        old_finite_token=OLD_FINITE,old_source_sha256=OLD_SOURCE,old_fault=FAULT,
        allowed_native_pairs=[[36,37],[38,39]],max_offline_starts=39,
        measurement_starts_max=2,expanded_source_cap=6*1024**2,
        old_costs_reset=False,market_retry=False,fifth_financial_worker_only=WORKER_TOKEN,
        worker_token=WORKER_TOKEN,stage_name='f4-stage-5')

def validate(body):
    want=expected()
    finite.require(type(body) is dict and set(body)==set(want)|{'source_sha256','preget_proof_sha256'}
        and all(body.get(k)==v for k,v in want.items()),'F4NOW_EXACT_OWNER_APPROVED_CARD')
    for key in ('source_sha256','preget_proof_sha256'):finite.digest(body[key])
    return body

def closed_old(db):
    row=db.execute('SELECT stage,kind,state,fault,source_sha,reserved,actual,gets,response '
        'FROM reservations WHERE token=?',(OLD_FINITE,)).fetchone()
    finite.require(row is not None and tuple(row[:5])==('F4','WORKER','BLOCKED',FAULT,OLD_SOURCE)
        and json.loads(row[5])==OLD_BUDGET
        and json.loads(row[6])==dict(OLD_BUDGET,requests=0,response_bytes=0)
        and row[7]==row[8]==0,'F4NOW_EXACT_FULL_M5_TERMINAL_NO_REFUND')

def authority(db):
    _,pin=parent.authority(db)
    finite.require(pin==PARENT_SHA,'F4NOW_AUTHENTICATED_RETAINED_M5')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4NOW_ONE_IMMUTABLE_AUTHORITY')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4NOW_AUTHORITY_HASH')
    body=validate(json.loads(raw));closed_old(db)
    return body,pin

def install(db,*,proposal_raw,source_sha256,preget_proof_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and FIRST*1000<=now_ms<(PREP_END-180)*1000,'F4NOW_CARD_AND_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);_,pin=parent.authority(db)
        finite.require(pin==PARENT_SHA and not exists(db)
            and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4NOW_QUIESCENT_AUTHENTICATED_PREDECESSOR')
        closed_old(db)
        body=validate(dict(expected(),source_sha256=source_sha256,preget_proof_sha256=preget_proof_sha256))
        from tools.okx_overnight.f4r_authority import immutable_record
        pin=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=pin)

def effective_stages(db,previous):
    if not exists(db):return previous
    authority(db)
    finite.require(tuple(previous['F4'])==parent.STAGE_CAP,'F4NOW_EXACT_STAGE_CAP_PREDECESSOR')
    return dict(previous,F4=STAGE_CAP)

def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(PREP_END-60)*1000 and row is not None
        and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4NOW_FULL_ORIGINAL_PREP_FIXED_END')
    return body,pin

def permits_successor(db,*,token,stage,kind,previous):
    if (token,stage,kind)!=(WORKER_TOKEN,'F4','WORKER') or not exists(db):return False
    authority(db)
    return len(previous)==4 and tuple(previous[-1])==('BLOCKED',FAULT)
