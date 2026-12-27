"""Exact approved offline whole-union qualification; never market authority."""
import hashlib
import json
from tools.okx_overnight import f4guard_cost_authority as parent, f_finish_budget as finite

DOC='OKX_F4_WHOLE_UNION_QUALIFICATION_PROPOSAL_20261122.md'
CARD_COMMIT='20d1628'
PROPOSAL='c6b49ce9d34348164fba1c6da2719475851c9bbad9dfe018f068acd433a3ef9c'
OWNER='Duyệt F4 WHOLE-UNION QUALIFICATION đúng card'
FIRST=1795328927
DEADLINE=PREP_END=1795339727
SOURCE_PREP_END=FIRST+1800
ROOT_NAME='f4-whole-union-qualification-20261122-v1'
TABLE='f4_whole_union_offline_authority_20261122'
TOKEN=hashlib.sha256(b'F4-WHOLE-UNION-QUALIFICATION-20261122-OFFLINE-ONCE').hexdigest()
BINDING=parent.BINDING
MANIFEST=parent.MANIFEST
CLOSEOUT='ed4d556f103cc292ce92220e666b59c5942a3b92470a81a7c0dc1e2b1a1a52d8'
WORKER_TOKEN=None
PREP=finite.costs(cpu_millis=4500000,read_bytes=64*finite.GIB,output_bytes=2*finite.GIB)
FINITE_CAPS=dict(parent.FINITE_CAPS,cpu_millis=198500000,read_bytes=3368328101888)
STAGE_CAP=(124500000,2199023255552,84*finite.GIB)
WHOLE_CAPS=dict(parent.WHOLE_CAPS,cpu_millis=356500000,read_bytes=7429219680256)
OLD_BOUND=(240,6*finite.GIB)
MATCHING={'finite':dict(cpu=600,read=16*finite.GIB,wall=1800),
    'ongoing':dict(cpu=900,read=24*finite.GIB,wall=2400)}


def remaining(now,*,native=4,finite_profile=True,ongoing=True,prep=True):
    return (max(0,SOURCE_PREP_END-now) if prep else 0)+native*660+(
        1830 if finite_profile else 0)+(2430 if ongoing else 0)+300


def health():return parent.health()
def bridge(old_raw,new_raw):return parent.bridge(old_raw,new_raw)


def expected():
    return dict(schema='HMD_F4_WHOLE_UNION_OFFLINE_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=BINDING,first_epoch=FIRST,deadline_epoch=DEADLINE,
        prep_end_epoch=PREP_END,source_prep_end_epoch=SOURCE_PREP_END,
        manifest_sha256=MANIFEST,prep_token=TOKEN,prep_caps=PREP,
        predecessor_closeout_sha256=CLOSEOUT,max_native_starts=4,max_matching_starts=2,
        market_starts=0,provider_requests=0,old_costs_reset=False,
        finite_caps=FINITE_CAPS,f4_caps=list(STAGE_CAP),whole_caps=WHOLE_CAPS,
        old_phase_bound=list(OLD_BOUND),matching_profiles=MATCHING,
        original_whole_deadline_not_extended=True)


def predecessor(db):
    _,pin=parent.authority(db)
    row=db.execute('SELECT state,actual,gets,response FROM reservations WHERE token=?',(parent.TOKEN,)).fetchone()
    finite.require(row is not None and row[0]=='FAILED' and json.loads(row[1])==parent.PREP
        and row[2:]==(0,0),'F4UNION_RETAIN_FULL_FAILED_PARENT_DEBIT')
    return pin


def exists(db):
    return db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone() is not None


def authority(db):
    pin=predecessor(db);rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4UNION_ONE_IMMUTABLE_AUTHORITY')
    raw,digest=rows[0];body=json.loads(raw);want=expected()
    finite.require(hashlib.sha256(raw.encode()).hexdigest()==digest and
        set(body)==set(want)|{'source_sha256','parent_authority_sha256'} and
        finite.encoded({k:body[k] for k in want})==finite.encoded(want) and
        body['parent_authority_sha256']==pin,'F4UNION_EXACT_CARD_CLOCK_BOUNDS_AND_CAPS')
    finite.digest(body['source_sha256']);return body,digest


def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(DEADLINE-60)*1000 and row is not None and
        row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==PREP,'F4UNION_FIXED_PENDING_PREP')
    return body,pin


def install(db,*,proposal_raw,source_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL and
        FIRST*1000<=now_ms and now_ms/1000+remaining(now_ms/1000)<DEADLINE,
        'F4UNION_COMPLETE_REMAINING_CLOCK_NO_RESET')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);pin=predecessor(db)
        finite.require(not exists(db) and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4UNION_NO_REOPEN_SECOND_AUTHORITY_OR_PENDING')
        from tools.okx_overnight.f4r_authority import immutable_record
        body=dict(expected(),source_sha256=finite.digest(source_sha256),parent_authority_sha256=pin)
        digest=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=digest)


def effective_caps(db,previous):
    if not exists(db):return previous
    authority(db);finite.require(previous==parent.FINITE_CAPS,'F4UNION_EXACT_FINITE_PREDECESSOR')
    return dict(FINITE_CAPS)


def effective_stages(db,previous):
    if not exists(db):return previous
    authority(db);finite.require(tuple(previous['F4'])==parent.STAGE_CAP,'F4UNION_EXACT_STAGE_PREDECESSOR')
    return dict(previous,F4=STAGE_CAP)
