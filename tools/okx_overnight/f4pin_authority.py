"""Exact approved pin-contract addendum; same unused stage7 and old debt."""
import hashlib
import json
from tools.okx_overnight import f4receipt_authority as parent,f_finish_budget as finite

DOC='OKX_F4_PIN_CONTRACT_FINAL_PROPOSAL_20261120.md'
CARD_COMMIT='ac8de2355aa47b6eef705732a63eb8662de65979'
PROPOSAL='f5e1c2327cb1ee5e61a5ea752f6264a89728bb7c47883dddb9dba7456a9759fc'
OWNER='Duyệt F4 PIN-CONTRACT FINAL đúng card'
CLOCK_DOC='OKX_F4_PIN_PREP_CLOCK_AMENDMENT_20261120.md'
CLOCK_COMMIT='7a9f5a1a7421a53bf8157f724b7472b08233f221'
CLOCK_PROPOSAL='fdc3ab323a22138c598ca979ef30ebde6f0041a8bcd25e30fe62f9cbe8467a97'
CLOCK_OWNER='Duyệt, làm luôn đì'
TABLE='f4_pin_contract_authority_20261120'
PARENT_SHA='db455938dfbf0914df1032ff676078cb0f28668b08a62aa076db8f307ef57f1c'
FIRST,DEADLINE=parent.FIRST,parent.DEADLINE
PREVIOUS_PREP_END=1795160674
PREP_END=1795195800  #20Nov17:30UTC /21Nov00:30VN; explicit clock-only amendment.
MANIFEST,OLD_MANIFEST,BINDING=parent.MANIFEST,parent.OLD_MANIFEST,parent.BINDING
WORKER_TOKEN=parent.WORKER_TOKEN
TOKEN=hashlib.sha256(b'F4-PIN-CONTRACT-20261120-PREP-ONCE').hexdigest()
FAULT='WHOLE_FIT_PIN_SHAPE_STOP_RETAINED'
PREP=finite.costs(cpu_millis=3500000,read_bytes=64*finite.GIB,output_bytes=2*finite.GIB)
PRICING_PREP={k:parent.PRICING_PREP[k]+PREP[k] for k in PREP}
NEW=finite.costs(cpu_millis=17100000,read_bytes=304*finite.GIB,output_bytes=12*finite.GIB)
REMAINING_MAX=finite.costs(cpu_millis=12000000,read_bytes=208*finite.GIB,output_bytes=9*finite.GIB)
CAPS=dict(parent.CAPS,cpu_millis=74300000,read_bytes=1216*finite.GIB,output_bytes=52*finite.GIB)
RETAINED=parent.RETAINED
STAGE_CAP=parent.STAGE_CAP
FINITE_READ_CAP=2497*finite.GIB
WHOLE_READ_CAP=6742024912896
DAY_CAPS,PROFILES,INDEX=parent.DAY_CAPS,parent.PROFILES,parent.INDEX


def exists(db):
    return db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone() is not None


def expected():
    return dict(schema='HMD_F4_PIN_CONTRACT_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,parent_authority_sha256=PARENT_SHA,binding=BINDING,
        clock_amendment_sha256=CLOCK_PROPOSAL,clock_owner_approval=CLOCK_OWNER,
        previous_prep_end_epoch=PREVIOUS_PREP_END,
        first_epoch=FIRST,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST,predecessor_manifest_sha256=OLD_MANIFEST,
        new_caps=NEW,inclusive_caps=CAPS,prep_reservation=PREP,pricing_prep=PRICING_PREP,
        f4_caps=list(STAGE_CAP),finite_read_cap_bytes=FINITE_READ_CAP,
        whole_read_cap_bytes=WHOLE_READ_CAP,whole_cpu_cap_millis=320000000,day_caps=DAY_CAPS,
        allowed_native_pairs=[[50,51],[52,53]],max_offline_starts=53,
        measurement_pairs_max=2,measurement_starts_max=4,expanded_source_cap=6*1024**2,
        old_costs_reset=False,market_retry=False,worker_token=WORKER_TOKEN,stage_name='f4-stage-7',
        full_finite_measurement_required=True,phase_fences_increased=False)


def validate(body):
    want=expected();extra={'source_sha256','closeout_proof_sha256','manifest_bridge_sha256'}
    finite.require(type(body) is dict and set(body)==set(want)|extra
        and finite.encoded({k:body[k] for k in want})==finite.encoded(want),
        'F4PIN_EXACT_APPROVED_CARD_NO_COERCION')
    for k in extra:finite.digest(body[k])
    return body


def closed_prep(db):
    parent.closed_prep(db)
    row=db.execute('SELECT stage,kind,state,fault,reserved,actual,gets,response '
        'FROM reservations WHERE token=?',(parent.TOKEN,)).fetchone()
    finite.require(row is not None and tuple(row[:4])==('F4','PREP','FAILED',FAULT)
        and json.loads(row[4])==json.loads(row[5])==parent.PREP and row[6]==row[7]==0,
        'F4PIN_BOTH_OLD_PREPS_FULL_FAILED_DEBT_RETAINED')


def authority(db):
    _,pin=parent.authority(db);finite.require(pin==PARENT_SHA,'F4PIN_EXACT_PARENT')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4PIN_ONE_AUTHORITY')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4PIN_AUTHORITY_HASH')
    body=validate(json.loads(raw));closed_prep(db)
    return body,pin


def install(db,*,proposal_raw,clock_raw,source_sha256,closeout_proof_sha256,manifest_bridge_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and hashlib.sha256(clock_raw).hexdigest()==CLOCK_PROPOSAL
        and FIRST*1000<=now_ms<(PREP_END-180)*1000,'F4PIN_CARD_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);_,pin=parent.authority(db)
        finite.require(pin==PARENT_SHA and not exists(db)
            and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4PIN_QUIESCENT_ORIGINAL_LEDGER')
        closed_prep(db)
        body=validate(dict(expected(),source_sha256=source_sha256,
            closeout_proof_sha256=closeout_proof_sha256,manifest_bridge_sha256=manifest_bridge_sha256))
        from tools.okx_overnight.f4r_authority import immutable_record
        pin=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=pin)


def effective_caps(db,previous):
    if not exists(db):return previous
    authority(db)
    finite.require(previous==dict(finite.CAPS,read_bytes=parent.FINITE_READ_CAP),
        'F4PIN_ONLY_APPROVED_FINITE_READ_AMENDMENT')
    return dict(previous,read_bytes=FINITE_READ_CAP)


def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(PREP_END-60)*1000 and row is not None
        and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4PIN_ONE_PREP_FIXED_END')
    return body,pin
