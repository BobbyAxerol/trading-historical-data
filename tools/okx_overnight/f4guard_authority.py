"""Owner-approved offline successor. No market token, cap amendment or lease."""
import hashlib
import json
from tools.okx_overnight import f4fit_authority as parent, f_finish_budget as finite

DOC='OKX_F4_GUARD_PATH_REPAIR_PROPOSAL_20261121.md'
CARD_COMMIT='d2773d0'
PROPOSAL='61e1773bf5f31d9fab8ce295ea85918df76d38f5dd9a10f71f3b4cd4b0985165'
OWNER='Duyệt F4 GUARD-PATH REPAIR offline đúng card.'
FIRST=1795246318
DEADLINE=PREP_END=1795253518
ROOT_NAME='f4-guard-path-repair-20261121-v1'
TABLE='f4_guard_path_offline_authority_20261121'
TOKEN=hashlib.sha256(b'F4-GUARD-PATH-REPAIR-20261121-OFFLINE-PREP-ONCE').hexdigest()
BINDING=parent.BINDING
MANIFEST=parent.MANIFEST
WORKER_TOKEN=None
WHOLE_CAPS=parent.WHOLE_CAPS
PREP=finite.costs(cpu_millis=2500000,read_bytes=40*finite.GIB,output_bytes=finite.GIB)
CLOSEOUT='1838d44990aaadf727be4a3a21a93857f08115df2434a3b0c3c2de5b8a7cd63d'


def expected():
    return dict(schema='HMD_F4_GUARD_PATH_OFFLINE_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=BINDING,first_epoch=FIRST,deadline_epoch=DEADLINE,
        prep_end_epoch=PREP_END,manifest_sha256=MANIFEST,prep_token=TOKEN,prep_caps=PREP,
        predecessor_closeout_sha256=CLOSEOUT,max_native_starts=4,max_matching_starts=2,
        market_starts=0,provider_requests=0,old_costs_reset=False)


def predecessor(db):
    _,pin=parent.authority(db)
    row=db.execute('SELECT state,fault,gets,response FROM reservations WHERE token=?',
        (parent.WORKER_TOKEN,)).fetchone()
    finite.require(row==('FAILED','OLD_FREEZE_CPU_STOP_BEFORE_PROVIDER_RETAINED',0,0),
        'F4GUARD_CONSUMED_FAILED_MARKET_NEVER_REUSED')
    return pin


def authority(db):
    pin=predecessor(db)
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4GUARD_ONE_APPEND_ONLY_AUTHORITY')
    raw,digest=rows[0];body=json.loads(raw);want=expected()
    finite.require(hashlib.sha256(raw.encode()).hexdigest()==digest and
        set(body)==set(want)|{'source_sha256','parent_authority_sha256'} and
        finite.encoded({k:body[k] for k in want})==finite.encoded(want) and
        body['parent_authority_sha256']==pin,'F4GUARD_EXACT_CARD_AND_PREDECESSOR')
    finite.digest(body['source_sha256']);return body,digest


def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(DEADLINE-60)*1000 and row is not None and
        row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==PREP,'F4GUARD_FIXED_OFFLINE_PREP')
    return body,pin


def install(db,*,proposal_raw,source_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL and
        FIRST*1000<=now_ms<min(1795251600,DEADLINE-180)*1000,'F4GUARD_EXACT_CARD_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);pin=predecessor(db)
        finite.require(not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone()
            and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4GUARD_NO_PENDING_OR_REACTIVATION')
        from tools.okx_overnight.f4r_authority import immutable_record
        body=dict(expected(),source_sha256=finite.digest(source_sha256),parent_authority_sha256=pin)
        digest=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=digest)
