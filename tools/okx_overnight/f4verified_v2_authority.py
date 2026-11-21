"""Exact V2 offline grant; separate conservative V1 accounting, no reopening."""
import hashlib
import json
from tools.okx_overnight import f4verified_authority as v1, f_finish_budget as finite

parent=v1.parent
DOC='OKX_F4_SQLITE_VERIFIED_MATCHING_V2_PROPOSAL_20261121.md'
CARD_COMMIT='5ef44bc'
PROPOSAL='10e3cf9f9545c45a10cb4bc977cb603c37966ad735e0db84fc13e053749afbbd'
OWNER='Duyệt F4 SQLITE-VERIFIED MATCHING V2 đúng card'
FIRST=1795281836
DEADLINE=PREP_END=FIRST+6000
ROOT_NAME='f4-sqlite-verified-matching-20261121-v2'
TABLE='f4_sqlite_verified_offline_authority_20261121_v2'
TOKEN=hashlib.sha256(b'F4-SQLITE-VERIFIED-MATCHING-V2-20261121-OFFLINE-ONCE').hexdigest()
RETRO_TOKEN=hashlib.sha256(b'F4-SQLITE-VERIFIED-V1-FAILED-ADMISSION-RETROSPECTIVE-ONCE').hexdigest()
BINDING=v1.BINDING
MANIFEST=v1.MANIFEST
CLOSEOUT=v1.CLOSEOUT
WORKER_TOKEN=None
WHOLE_CAPS=dict(parent.WHOLE_CAPS,cpu_millis=348000000)
PREP=finite.costs(cpu_millis=2000000,read_bytes=32*finite.GIB,output_bytes=finite.GIB)
RETRO=dict(PREP)
predecessor=v1.predecessor


def expected():
    return dict(schema='HMD_F4_SQLITE_VERIFIED_MATCHING_OFFLINE_AUTHORITY_V2',
        proposal_sha256=PROPOSAL,owner_approval=OWNER,binding=BINDING,
        first_epoch=FIRST,deadline_epoch=DEADLINE,prep_end_epoch=PREP_END,
        manifest_sha256=MANIFEST,prep_token=TOKEN,prep_caps=PREP,
        retrospective_token=RETRO_TOKEN,retrospective_full_debit=RETRO,
        retrospective_actual_cost='UNKNOWN_NOT_ZERO',v1_reopened=False,
        predecessor_closeout_sha256=CLOSEOUT,max_native_starts=2,max_matching_starts=2,
        market_starts=0,provider_requests=0,old_costs_reset=False,
        finite_cpu_cap=190000000,stage_cpu_cap=116000000,whole_cpu_cap=348000000,
        source_closeout_sha256='bec24fdb4811646696006d31bb298997058cf6b685418a808ba6dd8a3031b26d')


def authority(db):
    pin=predecessor(db)
    finite.require(not v1.exists(db),'F4V2_NEVER_INSTALL_V1_AUTHORITY')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4V2_ONE_APPEND_ONLY_AUTHORITY')
    raw,digest=rows[0];body=json.loads(raw);want=expected()
    finite.require(hashlib.sha256(raw.encode()).hexdigest()==digest and
        set(body)==set(want)|{'source_sha256','parent_authority_sha256'} and
        finite.encoded({k:body[k] for k in want})==finite.encoded(want) and
        body['parent_authority_sha256']==pin,'F4V2_EXACT_APPROVED_CARD')
    finite.digest(body['source_sha256']);return body,digest


def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    retro=db.execute('SELECT state,actual,gets,response FROM reservations WHERE token=?',(RETRO_TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(DEADLINE-60)*1000 and row is not None and
        row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==PREP and
        retro is not None and retro[0]=='FAILED' and json.loads(retro[1])==RETRO and
        retro[2:]==(0,0),'F4V2_FIXED_PREP_AND_RETAINED_V1_DEBIT')
    return body,pin


def install(db,*,proposal_raw,source_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL and
        FIRST*1000<=now_ms<(DEADLINE-5560)*1000,'F4V2_WHOLE_PIPELINE_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);pin=predecessor(db)
        finite.require(not exists(db) and not v1.exists(db) and
            not db.execute('SELECT 1 FROM reservations WHERE token IN (?,?)',(v1.TOKEN,RETRO_TOKEN)).fetchone() and
            not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4V2_NO_PENDING_V1_REOPEN_OR_REACTIVATION')
        from tools.okx_overnight.f4r_authority import immutable_record
        body=dict(expected(),source_sha256=finite.digest(source_sha256),parent_authority_sha256=pin)
        digest=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=digest)


def record_retrospective(db,*,source_sha256,now_ms):
    authority(db)
    finite.reserve(db,binding=BINDING,token=RETRO_TOKEN,stage='F4',kind='PREP',
        source_sha=source_sha256,budget=RETRO,now_ms=now_ms)
    finite.settle(db,binding=BINDING,token=RETRO_TOKEN,actual=RETRO,outcome='FAILED',
        fault='V1_ADMISSION_UNKNOWN_FULL_CONSERVATIVE_DEBIT',now_ms=now_ms)


def exists(db):
    return db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone() is not None


def effective_caps(db,previous):
    if not exists(db):return previous
    from tools.okx_overnight import f4gap_authority as gap
    authority(db);finite.require(previous==gap.FINITE_CAPS,'F4V2_FINITE_BASE_UNCHANGED')
    return dict(previous,cpu_millis=190000000)


def effective_stages(db,previous):
    if not exists(db):return previous
    from tools.okx_overnight import f4gap_authority as gap
    authority(db);finite.require(tuple(previous['F4'])==gap.STAGE_CAP,'F4V2_STAGE_BASE_UNCHANGED')
    return dict(previous,F4=(116000000,*gap.STAGE_CAP[1:]))
