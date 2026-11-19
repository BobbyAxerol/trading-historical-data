"""Exact M4 card; append-only authority, all failed holds remain charged."""
import hashlib
import json

from tools.okx_overnight import f4complete_m3_authority as parent,f_finish_budget as finite

DOC='OKX_F4_COMPLETE_M4_BRIDGE_PROPOSAL_20261119.md'
CARD_COMMIT='91cc25a'
PROPOSAL='af4c92e7adac76c549d2d6aae254379a182579421d1d912c09679027ee71b0cd'
OWNER='Duyệt toàn bộ M4 đúng card'
TABLE='f4complete_m4_authority_20261119'
PARENT_SHA='7a2fddfb07559fbc1031fc6239868f92919e2101284568b7594d0792c82f11ab'
FIRST,PREP_END,DEADLINE=parent.FIRST,1795104000,1795316400
MANIFEST,BINDING=parent.MANIFEST,parent.BINDING
TOKEN=hashlib.sha256(b'F4-COMPLETE-M4-20261119-PREP-ONCE').hexdigest()
WORKER_TOKEN=hashlib.sha256(b'F4-COMPLETE-M4-20261119-STAGE3-ONE-PREGET-SUCCESSOR').hexdigest()
OLD_FINITE=parent.WORKER_TOKEN
OLD_SHARED='69c8cfc0f03d079733a7f8527a7481be08faab2ea5549418256d0abdefc0a1b5'
OLD_SOURCE='e9a668c8a89f82f3388d8b80a7275fec2ae673151f6cfc1a5d945f47c53e33e7'
OLD_FAILURE='06ff45b8fe79888863dba7443dceae7a6eaef8891baa02c8339991ba77ec5458'
FAULT='PRECREATE_RUNTIME_ORIGIN_BRIDGE'
PREP=finite.costs(cpu_millis=1750000,read_bytes=24*finite.GIB,output_bytes=512*1024**2)
NEW=finite.costs(cpu_millis=10000000,read_bytes=168*finite.GIB,output_bytes=15*finite.GIB//2)
CAPS=dict(parent.CAPS,cpu_millis=25200000,read_bytes=392*finite.GIB,output_bytes=33*finite.GIB//2)
RETAINED=finite.costs(**{k:parent.CAPS[k] for k in ('cpu_millis','read_bytes','output_bytes')})
STAGE_CAP=(44000000,680*finite.GIB,67*finite.GIB//2)
PROFILES=dict(parent.PROFILES)
INDEX=parent.INDEX
OLD_BUDGET=finite.costs(cpu_millis=7248818,read_bytes=145602970868,
    output_bytes=6947864576,requests=3110,response_bytes=1162611750)


def exists(db):
    return db.execute("SELECT 1 FROM sqlite_master WHERE name=?",(TABLE,)).fetchone() is not None


def expected():
    return dict(schema='HMD_F4_COMPLETE_M4_BRIDGE_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,parent_authority_sha256=PARENT_SHA,binding=BINDING,
        first_epoch=FIRST,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST,new_caps=NEW,inclusive_caps=CAPS,prep_reservation=PREP,
        f4_caps=list(STAGE_CAP),old_finite_token=OLD_FINITE,old_shared_token=OLD_SHARED,
        old_source_sha256=OLD_SOURCE,old_failure_sha256=OLD_FAILURE,max_offline_starts=31,
        allowed_native_pairs=[[28,29],[30,31]],actual_native_starts_max=13,
        measurement_starts_max=4,measurement_cpu_seconds=150,measurement_read_bytes=8*finite.GIB,
        measurement_output_bytes=192*1024**2,old_costs_reset=False,market_retry=False,
        worker_token=WORKER_TOKEN,stage_name='f4-stage-3')


def validate(value):
    want=expected()
    finite.require(type(value) is dict and set(value)==set(want)|{'source_sha256','preget_proof_sha256'}
        and all(value.get(k)==v for k,v in want.items()),'F4M4_EXACT_APPROVED_CARD')
    for key in ('source_sha256','preget_proof_sha256'):finite.digest(value[key])
    return value


def closed_old(db):
    row=db.execute('SELECT stage,kind,state,fault,source_sha,reserved,actual,gets,response '
        'FROM reservations WHERE token=?',(OLD_FINITE,)).fetchone()
    finite.require(row is not None and tuple(row[:5])==('F4','WORKER','BLOCKED',FAULT,OLD_SOURCE)
        and json.loads(row[5])==OLD_BUDGET
        and json.loads(row[6])==dict(OLD_BUDGET,requests=0,response_bytes=0)
        and row[7]==row[8]==0,'F4M4_EXACT_FULL_PREGET_FINITE_CLOSEOUT')


def authority(db):
    _,parent_pin=parent.authority(db)
    finite.require(parent_pin==PARENT_SHA,'F4M4_EXACT_RETAINED_PARENT')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4M4_ONE_IMMUTABLE_AUTHORITY')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4M4_AUTHORITY_HASH')
    value=validate(json.loads(raw));closed_old(db)
    return value,pin


def install(db,*,proposal_raw,source_sha256,preget_proof_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and FIRST*1000<=now_ms<(PREP_END-180)*1000,'F4M4_CARD_AND_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);_,pin=parent.authority(db)
        finite.require(pin==PARENT_SHA and not exists(db)
            and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4M4_CLOSED_PREDECESSOR_BEFORE_NEW_AUTHORITY')
        closed_old(db)
        value=validate(dict(expected(),source_sha256=source_sha256,preget_proof_sha256=preget_proof_sha256))
        from tools.okx_overnight.f4r_authority import immutable_record
        digest=immutable_record(db,TABLE,value)
    return dict(authority=value,sha256=digest)


def effective_stages(db,previous):
    if not exists(db):return previous
    authority(db)
    finite.require(tuple(previous['F4'])==tuple(parent.STAGE_CAP),'F4M4_UNCHANGED_STAGE_PREDECESSOR')
    return dict(previous,F4=STAGE_CAP)


def pending(db,*,now_ms):
    value,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(PREP_END-60)*1000 and row is not None
        and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4M4_ORIGINAL_FULL_PREP_PENDING_FIXED_END')
    return value,pin


def permits_successor(db,*,token,stage,kind,previous):
    if (token,stage,kind)!=(WORKER_TOKEN,'F4','WORKER') or not exists(db):return False
    authority(db)
    return len(previous)==2 and tuple(previous[-1])==('BLOCKED',FAULT)
