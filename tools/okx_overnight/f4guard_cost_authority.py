"""Exact owner-approved guard-cost packet; narrowed starts, no market grant."""
import hashlib
import json
from tools.okx_overnight import f4verified_v2_authority as parent, f_finish_budget as finite

DOC='OKX_F4_GUARD_COST_COMPLETION_PROPOSAL_20261122.md'
CARD_COMMIT='13eb67b'
PROPOSAL='df9ebab1dec96d13ab13c104380a1186f6355189449070f6ef253cd306f0bd3b'
AMEND_DOC='OKX_F4_GUARD_COST_COMPLETION_EXECUTION_20261122.md'
AMEND_COMMIT='f38454f'
AMEND_SHA='a58b129131359b9f2612c8d5d549951df9c490f91c9da45af847147b4956501a'
OWNER='Duyệt F4 GUARD-COST COMPLETION đúng card'
PIN_OWNER='dytêht hết'
FIRST=1795322717
DEADLINE=PREP_END=1795333517
# Work-prep ceiling within the ORIGINAL clock; not a new execution window.
SOURCE_PREP_END=1795327519
ROOT_NAME='f4-guard-cost-completion-20261122-v1'
TABLE='f4_guard_cost_offline_authority_20261122'
TOKEN=hashlib.sha256(b'F4-GUARD-COST-COMPLETION-20261122-OFFLINE-ONCE').hexdigest()
BINDING=parent.BINDING
MANIFEST='c64ebe764f7e17b3a4b5e00c8a95be91e1ecbeadd4c39965d86364562ef6673b'
CLOSEOUT='eac6b10b14fe20d53bb47a75c5b4245523a5abad6550dd76cc58a9dfd39ea4d7'
WORKER_TOKEN=None
PREP=finite.costs(cpu_millis=4000000,read_bytes=64*finite.GIB,output_bytes=2*finite.GIB)
FINITE_CAPS=dict(finite.CAPS,cpu_millis=194000000,read_bytes=3299608625152)
STAGE_CAP=(120000000,2130303778816,82*finite.GIB)
WHOLE_CAPS=dict(parent.WHOLE_CAPS,cpu_millis=352000000,read_bytes=7360500203520)


def remaining(now):
    return max(0,SOURCE_PREP_END-now)+2*240+2*660+2*1830+300


def health():
    from tools.okx_overnight import f4fit_control as ctl
    from tools.okx_overnight.f_finish_f2m_monitor import snapshot
    value=snapshot(ctl.activation.RUNTIME/'state/monitoring/discord_monitor.json')
    finite.require(value['healthy'],'F4COST_FRESH_MONITOR_BEFORE_START')
    return value


def bridge(old_raw,new_raw):
    finite.require(hashlib.sha256(old_raw).hexdigest()==parent.MANIFEST and
        hashlib.sha256(new_raw).hexdigest()==MANIFEST,'F4COST_EXACT_BOTH_MANIFEST_PINS')
    old,new=json.loads(old_raw),json.loads(new_raw)
    finite.require(old['datasets'][5]['dataset_id']=='binance_daily_matrix' and
        old['datasets'][5]['audit_sha256']=='aaa8964b226ed595643c6479d3153ccc3ba46fc020c15eb8b618049fdf542357' and
        old['updated_at']=='2026-11-21T01:12:11+00:00','F4COST_OLD_AUDIT_IDENTITY')
    old['updated_at']='2026-11-22T01:12:09+00:00'
    old['datasets'][5]['audit_sha256']='2faa1a67efa53ae03addab9600630e4f7d3d566e6edfba2857e835494c64584b'
    finite.require(old==new,'F4COST_ONLY_APPROVED_TWO_LEAF_MANIFEST_CHANGE')


def expected():
    return dict(schema='HMD_F4_GUARD_COST_OFFLINE_V1',proposal_sha256=PROPOSAL,
        read_pin_amendment_sha256=AMEND_SHA,owner_approval=OWNER,pin_owner_reply=PIN_OWNER,
        binding=BINDING,first_epoch=FIRST,deadline_epoch=DEADLINE,prep_end_epoch=PREP_END,
        source_prep_end_epoch=SOURCE_PREP_END,manifest_sha256=MANIFEST,prep_token=TOKEN,
        prep_caps=PREP,predecessor_closeout_sha256=CLOSEOUT,max_native_starts=2,
        max_probe_starts=2,max_matching_starts=2,unused_corrective_pair_renounced=True,
        market_starts=0,provider_requests=0,old_costs_reset=False,
        finite_caps=FINITE_CAPS,f4_caps=list(STAGE_CAP),whole_caps=WHOLE_CAPS)


def predecessor(db):
    _,pin=parent.authority(db)
    for token in (parent.TOKEN,parent.RETRO_TOKEN):
        row=db.execute('SELECT state,actual,gets,response FROM reservations WHERE token=?',(token,)).fetchone()
        finite.require(row is not None and row[0]=='FAILED' and json.loads(row[1])==parent.PREP
            and row[2:]==(0,0),'F4COST_RETAIN_FULL_V1_AND_V2_FAILED_DEBITS')
    return pin


def exists(db):
    return db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone() is not None


def authority(db):
    pin=predecessor(db);rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4COST_ONE_IMMUTABLE_AUTHORITY')
    raw,digest=rows[0];body=json.loads(raw);want=expected()
    finite.require(hashlib.sha256(raw.encode()).hexdigest()==digest and
        set(body)==set(want)|{'source_sha256','parent_authority_sha256'} and
        finite.encoded({k:body[k] for k in want})==finite.encoded(want) and
        body['parent_authority_sha256']==pin,'F4COST_EXACT_CARD_PIN_CLOCK_AND_CAPS')
    finite.digest(body['source_sha256']);return body,digest


def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(DEADLINE-60)*1000 and row is not None and
        row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==PREP,'F4COST_FIXED_PENDING_PREP')
    return body,pin


def install(db,*,proposal_raw,source_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL and
        FIRST*1000<=now_ms and now_ms/1000+remaining(now_ms/1000)<DEADLINE,
        'F4COST_COMPLETE_REMAINING_CLOCK_NO_RESET')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);pin=predecessor(db)
        finite.require(not exists(db) and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4COST_NO_PENDING_REOPEN_OR_SECOND_AUTHORITY')
        from tools.okx_overnight.f4r_authority import immutable_record
        body=dict(expected(),source_sha256=finite.digest(source_sha256),parent_authority_sha256=pin)
        digest=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=digest)


def effective_caps(db,previous):
    if not exists(db):return previous
    authority(db)
    finite.require(previous==dict(finite.CAPS,cpu_millis=190000000,read_bytes=3009*finite.GIB),
        'F4COST_FINITE_PREDECESSOR_CAPS')
    return dict(FINITE_CAPS)


def effective_stages(db,previous):
    if not exists(db):return previous
    authority(db)
    finite.require(tuple(previous['F4'])==(116000000,1920*finite.GIB,82*finite.GIB),
        'F4COST_STAGE_PREDECESSOR_CAPS')
    return dict(previous,F4=STAGE_CAP)
