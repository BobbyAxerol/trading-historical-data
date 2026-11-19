"""Exact M5 append-only fourth-worker exception; no import-time authority."""
import hashlib
import json
from tools.okx_overnight import f4complete_m4_authority as parent,f_finish_budget as finite

DOC='OKX_F4_M5_PRECREATE_RECOVERY_PROPOSAL_20261119.md'
CARD_COMMIT='a2ab811'
PROPOSAL='3072cef6d86341eef70e570525711944db9c1b414f345d184c5d3b858be9b489'
OWNER='Tôi duyệt, bạn làm nhé'
TABLE='f4complete_m5_authority_20261119'
PARENT_SHA='d6ba096b3af653513a17264551096a28a6b687030c4d53e90eed55bc286e7a20'
FIRST,PREP_END,DEADLINE=parent.FIRST,1795118400,parent.DEADLINE
MANIFEST,BINDING=parent.MANIFEST,parent.BINDING
TOKEN=hashlib.sha256(b'F4-M5-20261119-PREP-ONCE').hexdigest()
WORKER_TOKEN=hashlib.sha256(b'F4-M5-20261119-STAGE4-PRECREATE-SUCCESSOR-ONCE').hexdigest()
OLD_FINITE=parent.WORKER_TOKEN
OLD_SOURCE='bab1ebee567a8e07a1562e1a7e82fb0998e82857193d8ffbafaedcb1d2da4c05'
FAULT='PRECREATE_CONTAINER_NAME_VALIDATION'
OLD_BUDGET=finite.costs(cpu_millis=7247574,read_bytes=145602973084,
    output_bytes=6947864576,requests=3110,response_bytes=1162611750)
PREP,NEW=parent.PREP,parent.NEW
CAPS=dict(parent.CAPS,cpu_millis=35200000,read_bytes=560*finite.GIB,output_bytes=24*finite.GIB)
RETAINED=finite.costs(**{k:parent.CAPS[k] for k in ('cpu_millis','read_bytes','output_bytes')})
STAGE_CAP=(54000000,848*finite.GIB,41*finite.GIB)
WHOLE_READ_CAP=6072010014720
PROFILES,INDEX=parent.PROFILES,parent.INDEX

def exists(db):
    return db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone() is not None

def expected():
    return dict(schema='HMD_F4_M5_PRECREATE_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,parent_authority_sha256=PARENT_SHA,binding=BINDING,
        first_epoch=FIRST,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST,new_caps=NEW,inclusive_caps=CAPS,prep_reservation=PREP,
        f4_caps=list(STAGE_CAP),whole_read_cap_bytes=WHOLE_READ_CAP,
        old_finite_token=OLD_FINITE,old_source_sha256=OLD_SOURCE,old_fault=FAULT,
        max_offline_starts=35,allowed_native_pairs=[[32,33],[34,35]],actual_native_starts_max=15,
        measurement_starts_max=5,old_costs_reset=False,market_retry=False,
        fourth_financial_worker_only=WORKER_TOKEN,worker_token=WORKER_TOKEN,stage_name='f4-stage-4')

def validate(body):
    want=expected()
    finite.require(type(body) is dict and set(body)==set(want)|{'source_sha256','preget_proof_sha256'}
        and all(body.get(k)==v for k,v in want.items()),'F4M5_EXACT_APPROVED_CARD')
    for key in ('source_sha256','preget_proof_sha256'):finite.digest(body[key])
    return body

def closed_old(db):
    row=db.execute('SELECT stage,kind,state,fault,source_sha,reserved,actual,gets,response '
        'FROM reservations WHERE token=?',(OLD_FINITE,)).fetchone()
    finite.require(row is not None and tuple(row[:5])==('F4','WORKER','BLOCKED',FAULT,OLD_SOURCE)
        and json.loads(row[5])==OLD_BUDGET
        and json.loads(row[6])==dict(OLD_BUDGET,requests=0,response_bytes=0)
        and row[7]==row[8]==0,'F4M5_EXACT_FULL_PRECREATE_TERMINAL_NO_REFUND')

def authority(db):
    _,pin=parent.authority(db)
    finite.require(pin==PARENT_SHA,'F4M5_AUTHENTICATED_RETAINED_PARENT')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4M5_ONE_IMMUTABLE_AUTHORITY')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4M5_AUTHORITY_HASH')
    body=validate(json.loads(raw));closed_old(db)
    return body,pin

def install(db,*,proposal_raw,source_sha256,preget_proof_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and FIRST*1000<=now_ms<(PREP_END-180)*1000,'F4M5_CARD_AND_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);_,pin=parent.authority(db)
        finite.require(pin==PARENT_SHA and not exists(db)
            and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4M5_QUIESCENT_AUTHENTICATED_PREDECESSOR')
        closed_old(db)
        body=validate(dict(expected(),source_sha256=source_sha256,preget_proof_sha256=preget_proof_sha256))
        from tools.okx_overnight.f4r_authority import immutable_record
        pin=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=pin)

def effective_stages(db,previous):
    if not exists(db):return previous
    authority(db)
    finite.require(tuple(previous['F4'])==parent.STAGE_CAP,'F4M5_EXACT_STAGE_CAP_PREDECESSOR')
    return dict(previous,F4=STAGE_CAP)

def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(PREP_END-60)*1000 and row is not None
        and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4M5_FULL_ORIGINAL_PREP_FIXED_END')
    return body,pin

def permits_successor(db,*,token,stage,kind,previous):
    if (token,stage,kind)!=(WORKER_TOKEN,'F4','WORKER') or not exists(db):return False
    authority(db)
    return len(previous)==3 and tuple(previous[-1])==('BLOCKED',FAULT)
