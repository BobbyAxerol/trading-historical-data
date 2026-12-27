"""Exact owner-approved SQLite-verified matching; offline PREP only, never market."""
import hashlib
import json
from tools.okx_overnight import f4sqlite_authority as parent, f_finish_budget as finite

DOC='OKX_F4_SQLITE_VERIFIED_MATCHING_PROPOSAL_20261121.md'
CARD_COMMIT='f92e85d'
PROPOSAL='8f028b1b85b66b191865e550cab75e9dd33bcc86619d3362936db980399943c2'
OWNER='Duyệt F4 SQLITE-VERIFIED MATCHING đúng card'
FIRST=1795255137
DEADLINE=PREP_END=FIRST+6000
ROOT_NAME='f4-sqlite-verified-matching-20261121-v1'
TABLE='f4_sqlite_verified_offline_authority_20261121'
TOKEN=hashlib.sha256(b'F4-SQLITE-VERIFIED-MATCHING-20261121-OFFLINE-PREP-ONCE').hexdigest()
BINDING=parent.BINDING
MANIFEST=parent.MANIFEST
WORKER_TOKEN=None
WHOLE_CAPS=dict(parent.WHOLE_CAPS,cpu_millis=346000000)
PREP=finite.costs(cpu_millis=2000000,read_bytes=32*finite.GIB,output_bytes=finite.GIB)
CLOSEOUT='62ade2c13621a7f9943312b3cbda90537a43fae205a8fb471ecd4577ae88c668'


def expected():
    return dict(schema='HMD_F4_SQLITE_VERIFIED_MATCHING_OFFLINE_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=BINDING,first_epoch=FIRST,deadline_epoch=DEADLINE,
        prep_end_epoch=PREP_END,manifest_sha256=MANIFEST,prep_token=TOKEN,prep_caps=PREP,
        predecessor_closeout_sha256=CLOSEOUT,max_native_starts=2,max_matching_starts=2,
        market_starts=0,provider_requests=0,old_costs_reset=False,
        finite_cpu_cap=188000000,stage_cpu_cap=114000000,whole_cpu_cap=346000000,
        source_closeout_sha256='bec24fdb4811646696006d31bb298997058cf6b685418a808ba6dd8a3031b26d')


def predecessor(db):
    _,pin=parent.authority(db)
    row=db.execute('SELECT state,actual,gets,response FROM reservations WHERE token=?',
        (parent.TOKEN,)).fetchone()
    finite.require(row is not None and row[0]=='FAILED' and json.loads(row[1])==parent.PREP
        and row[2:]==(0,0),'F4VERIFIED_PREDECESSOR_FULL_FAILED_PREP_RETAINED')
    from tools.okx_overnight import f4sqlite_source_repair as fix
    row=db.execute('SELECT state,actual,gets,response FROM reservations WHERE token=?',(fix.TOKEN,)).fetchone()
    finite.require(row is not None and row[0]=='PASS' and json.loads(row[1])==fix.PREP
        and row[2:]==(0,0),'F4VERIFIED_SOURCE_FIX_FULL_PREP_PASS')
    rows=db.execute('SELECT body,sha256 FROM '+fix.TABLE).fetchall()
    finite.require(len(rows)==1 and hashlib.sha256(rows[0][0].encode()).hexdigest()==rows[0][1]
        and json.loads(rows[0][0])['owner_approval']==fix.OWNER,'F4VERIFIED_SOURCE_FIX_AUTHORITY')
    return pin


def authority(db):
    pin=predecessor(db)
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4VERIFIED_ONE_APPEND_ONLY_AUTHORITY')
    raw,digest=rows[0];body=json.loads(raw);want=expected()
    finite.require(hashlib.sha256(raw.encode()).hexdigest()==digest and
        set(body)==set(want)|{'source_sha256','parent_authority_sha256'} and
        finite.encoded({k:body[k] for k in want})==finite.encoded(want) and
        body['parent_authority_sha256']==pin,'F4VERIFIED_EXACT_CARD_AND_PREDECESSOR')
    finite.digest(body['source_sha256']);return body,digest


def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(DEADLINE-60)*1000 and row is not None and
        row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==PREP,'F4VERIFIED_FIXED_OFFLINE_PREP')
    return body,pin


def install(db,*,proposal_raw,source_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL and
        FIRST*1000<=now_ms<(DEADLINE-5560)*1000,'F4VERIFIED_EXACT_CARD_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);pin=predecessor(db)
        finite.require(not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone()
            and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4VERIFIED_NO_PENDING_OR_REACTIVATION')
        from tools.okx_overnight.f4r_authority import immutable_record
        body=dict(expected(),source_sha256=finite.digest(source_sha256),parent_authority_sha256=pin)
        digest=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=digest)


def exists(db):
    return db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone() is not None


def effective_caps(db,previous):
    if not exists(db):return previous
    from tools.okx_overnight import f4gap_authority as gap
    authority(db)
    finite.require(previous==gap.FINITE_CAPS,'F4VERIFIED_FINITE_PREDECESSOR_UNCHANGED')
    return dict(previous,cpu_millis=188000000)


def effective_stages(db,previous):
    if not exists(db):return previous
    from tools.okx_overnight import f4gap_authority as gap
    authority(db)
    finite.require(tuple(previous['F4'])==gap.STAGE_CAP,'F4VERIFIED_STAGE_PREDECESSOR_UNCHANGED')
    return dict(previous,F4=(114000000,*gap.STAGE_CAP[1:]))
