"""Exact owner-approved ACK correction; offline PREP only, never market."""
import hashlib
import json
from tools.okx_overnight import f4guard_authority as parent, f_finish_budget as finite

DOC='OKX_F4_ACK_SNAPSHOT_REPAIR_PROPOSAL_20261121.md'
CARD_COMMIT='3f48cc9'
PROPOSAL='769d51fde17ee810c115e1947b0c08a46c650c9867fab3fe1947e4f5c567679a'
OWNER='Duyệt F4 ACK-SNAPSHOT REPAIR đúng card'
FIRST=1795248811
DEADLINE=PREP_END=FIRST+6000
ROOT_NAME='f4-ack-snapshot-repair-20261121-v1'
TABLE='f4_ack_snapshot_offline_authority_20261121'
TOKEN=hashlib.sha256(b'F4-ACK-SNAPSHOT-REPAIR-20261121-OFFLINE-PREP-ONCE').hexdigest()
BINDING=parent.BINDING
MANIFEST=parent.MANIFEST
WORKER_TOKEN=None
WHOLE_CAPS=parent.WHOLE_CAPS
PREP=finite.costs(cpu_millis=2000000,read_bytes=32*finite.GIB,output_bytes=finite.GIB)
CLOSEOUT='cbb62fe6d66a6a4b24e6fd510519180feb22178a7856604b8f59b704b8db70cb'


def expected():
    return dict(schema='HMD_F4_ACK_SNAPSHOT_OFFLINE_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=BINDING,first_epoch=FIRST,deadline_epoch=DEADLINE,
        prep_end_epoch=PREP_END,manifest_sha256=MANIFEST,prep_token=TOKEN,prep_caps=PREP,
        predecessor_closeout_sha256=CLOSEOUT,max_native_starts=2,max_matching_starts=2,
        market_starts=0,provider_requests=0,old_costs_reset=False)


def predecessor(db):
    _,pin=parent.authority(db)
    row=db.execute('SELECT state,actual,gets,response FROM reservations WHERE token=?',
        (parent.TOKEN,)).fetchone()
    finite.require(row is not None and row[0]=='FAILED' and json.loads(row[1])==parent.PREP
        and row[2:]==(0,0),'F4ACK_PREDECESSOR_FULL_FAILED_PREP_RETAINED')
    return pin


def authority(db):
    pin=predecessor(db)
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4ACK_ONE_APPEND_ONLY_AUTHORITY')
    raw,digest=rows[0];body=json.loads(raw);want=expected()
    finite.require(hashlib.sha256(raw.encode()).hexdigest()==digest and
        set(body)==set(want)|{'source_sha256','parent_authority_sha256'} and
        finite.encoded({k:body[k] for k in want})==finite.encoded(want) and
        body['parent_authority_sha256']==pin,'F4ACK_EXACT_CARD_AND_PREDECESSOR')
    finite.digest(body['source_sha256']);return body,digest


def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(DEADLINE-60)*1000 and row is not None and
        row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==PREP,'F4ACK_FIXED_OFFLINE_PREP')
    return body,pin


def install(db,*,proposal_raw,source_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL and
        FIRST*1000<=now_ms<min(1795252800,DEADLINE-180)*1000,'F4ACK_EXACT_CARD_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);pin=predecessor(db)
        finite.require(not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone()
            and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4ACK_NO_PENDING_OR_REACTIVATION')
        from tools.okx_overnight.f4r_authority import immutable_record
        body=dict(expected(),source_sha256=finite.digest(source_sha256),parent_authority_sha256=pin)
        digest=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=digest)
