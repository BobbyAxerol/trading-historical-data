"""Exact FIT-ACCOUNTING successor; original ledgers and consumed debts stay intact."""
import hashlib
import json
from tools.okx_overnight import f4gap_authority as parent, f_finish_budget as finite

DOC='OKX_F4_FIT_ACCOUNTING_FINAL_PROPOSAL_20261121.md'
CARD_COMMIT='5bb40c7'
PROPOSAL='095a390ea2bbabaa413250891a5b57eadcffaac60e3a241726946e519ccdf1fe'
OWNER='Duyệt F4 FIT-ACCOUNTING FINAL đúng card'
TABLE='f4_fit_accounting_final_authority_20261121'
FIRST=1795241290
PREP_END=parent.PREP_END
DEADLINE=parent.DEADLINE
ROOT_NAME='f4-fit-accounting-final-20261121-v1'
TOKEN=hashlib.sha256(b'F4-FIT-ACCOUNTING-FINAL-20261121-PREP-ONCE').hexdigest()
WORKER_TOKEN=parent.WORKER_TOKEN
BINDING=parent.BINDING
MANIFEST=parent.MANIFEST
OLD_MANIFEST=parent.OLD_MANIFEST
PREDECESSOR_CLOSEOUT='0f21c662645e18d0e3f22ec2e7d45c98fb9492bef6e60a05ec631d55445c5bb0'
OLD_WINNING_ZIP='0e32ab25578dc293b578a41ca7ef29914dadc85e659572336ef0b14331e48fec'
PREP=finite.costs(cpu_millis=2000000,read_bytes=32*finite.GIB,output_bytes=finite.GIB,
    requests=20,response_bytes=16*1024**2)
NEW=dict(parent.NEW)
FINITE_CAPS=dict(parent.FINITE_CAPS)
STAGE_CAP=parent.STAGE_CAP
WHOLE_CAPS=dict(parent.WHOLE_CAPS)
CAPS=dict(parent.CAPS,requests=4000,response_bytes=16*finite.GIB)
# Conservative original CPU/read/output ceilings ARE retained debt. Network
# ceilings are NOT usage. These two actual original-before numbers are joined
# to the immutable original activation snapshot before installing authority.
RETAINED=dict(parent.RETAINED,requests=11,response_bytes=191668)
PRICING_PREP={k:parent.PRICING_PREP[k]+PREP[k] for k in PREP}
ENFORCE_NEW_NETWORK=True
DAY_CAPS=dict(parent.DAY_CAPS)
DATED_DAY=20778
DATED_READ=272*finite.GIB
PROFILES,INDEX=parent.PROFILES,parent.INDEX
FINITE_READ_CAP,WHOLE_READ_CAP=parent.FINITE_READ_CAP,parent.WHOLE_READ_CAP


def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())


def expected():
    return dict(schema='HMD_F4_FIT_ACCOUNTING_FINAL_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=BINDING,first_epoch=FIRST,prep_end_epoch=PREP_END,
        deadline_epoch=DEADLINE,manifest_sha256=MANIFEST,prep_token=TOKEN,worker_token=WORKER_TOKEN,
        predecessor_closeout_sha256=PREDECESSOR_CLOSEOUT,old_winning_zip_sha256=OLD_WINNING_ZIP,
        prep_caps=PREP,new_caps=NEW,finite_caps=FINITE_CAPS,f4_caps=list(STAGE_CAP),
        whole_caps=WHOLE_CAPS,complete_caps=CAPS,retained_debit=RETAINED,
        dated_day=DATED_DAY,dated_read_cap_bytes=DATED_READ,ordinary_day_caps=DAY_CAPS,
        native_pair=[62,63],max_attempted_native=9,max_matching=6,max_create_only=2,
        renewal_gets=20,market_retry=False,old_costs_reset=False)


def validate(body):
    want=expected();extra={'source_sha256','parent_authority_sha256','manifest_bridge_sha256',
        'predecessor_proof_sha256'}
    finite.require(type(body) is dict and set(body)==set(want)|extra
        and finite.encoded({k:body[k] for k in want})==finite.encoded(want),'F4FIT_EXACT_OWNER_CARD')
    for k in extra:finite.digest(body[k])
    return body


def closed_old(db):
    parent.authority(db)
    from tools.okx_overnight import f4gap_argv_authority
    f4gap_argv_authority.authority(db)
    row=db.execute('SELECT state,fault,reserved,actual,gets,response FROM reservations WHERE token=?',
        (parent.TOKEN,)).fetchone()
    finite.require(row is not None and row[:2]==('FAILED','FULL_PIPELINE_FIT_NETWORK_CAP_AS_DEBIT_RETAINED')
        and json.loads(row[2])==json.loads(row[3])==parent.PREP and row[4:]==(0,0),
        'F4FIT_OLD_FAILED_FULL_PREP_NEVER_REUSED')
    finite.require(db.execute('SELECT state,gets,response FROM reservations WHERE token=?',
        (parent.PROBE_TOKEN,)).fetchone()==('PASS',60,171803),'F4FIT_ORIGINAL_PROBE_RETAINED')


def authority(db):
    closed_old(db);_,parent_pin=parent.authority(db)
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4FIT_ONE_APPEND_ONLY_AUTHORITY')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4FIT_AUTHORITY_HASH')
    body=validate(json.loads(raw))
    finite.require(body['parent_authority_sha256']==parent_pin,'F4FIT_PARENT_NOT_REPLACED')
    return body,pin


def install(db,*,proposal_raw,source_sha256,predecessor_proof_sha256,manifest_bridge_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and FIRST*1000<=now_ms<(PREP_END-180)*1000,'F4FIT_EXACT_CARD_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);closed_old(db);_,pin=parent.authority(db)
        finite.require(not exists(db) and not db.execute(
            "SELECT 1 FROM reservations WHERE state='PENDING'").fetchone()
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(WORKER_TOKEN,)).fetchone(),
            'F4FIT_QUIESCENT_ORIGINAL_UNUSED_MARKET_TOKEN')
        body=validate(dict(expected(),source_sha256=source_sha256,parent_authority_sha256=pin,
            predecessor_proof_sha256=predecessor_proof_sha256,manifest_bridge_sha256=manifest_bridge_sha256))
        from tools.okx_overnight.f4r_authority import immutable_record
        pin=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=pin)


def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(PREP_END-60)*1000 and row is not None
        and row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4FIT_ONE_CORRECTIVE_PREP_NOT_OLD_PREP')
    return body,pin


def permits_successor(db,*,token,stage,kind,previous):
    if (token,stage,kind)!=(WORKER_TOKEN,'F4','WORKER') or not exists(db):return False
    authority(db)
    expected_old=[('BLOCKED','PRECREATE_DECIMAL_REGISTRATION'),('BLOCKED','PRECREATE_RUNTIME_ORIGIN_BRIDGE'),
        ('BLOCKED','PRECREATE_CONTAINER_NAME_VALIDATION'),('BLOCKED','OWNER_APPROVED_PRE_PROVIDER_HANDOFF'),
        ('FAILED','JOURNAL_ISOLATION_MARKET_FAILURE_RETAINED'),('FAILED','FULL_UNIVERSE_OLD_PHASE_FAILURE_RETAINED'),
        ('FAILED','SOURCE_EMPTY_BNB_NATIVE_METRICS_RETAINED')]
    finite.require([tuple(v) for v in previous]==expected_old,'F4FIT_NO_NEW_MARKET_GENERATION')
    row=db.execute('SELECT state,reserved,actual,gets,response FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(row is not None and row[0]=='PASS' and json.loads(row[1])==PREP and row[3]==20
        and 0<row[4]<=PREP['response_bytes'] and json.loads(row[2])==dict(PREP,requests=20,response_bytes=row[4]),
        'F4FIT_CORRECTIVE_PREP_AND_RENEWAL_SETTLED_BEFORE_MARKET')
    return True
