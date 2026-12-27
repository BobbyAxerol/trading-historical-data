"""Exact approved receipt-only addendum; same unused stage7, no market retry."""
import hashlib
import json
from tools.okx_overnight import f4full_authority as parent, f_finish_budget as finite

DOC='OKX_F4_RECEIPT_FINALIZATION_PROPOSAL_20261120.md'
CARD_COMMIT='4c29e262ce8c34df7558ff4a4e309cdadf576a40'
PROPOSAL='86632bb9bbf95ffaa472ed9fea9567d08e49a211a1706752506de5d2268f3d2a'
OWNER='Duyệt F4 RECEIPT-FINALIZATION đúng card.'
TABLE='f4_receipt_finalization_authority_20261120'
PARENT_SHA='f8ad1de7bf96f06f6ca32687b0a0a2d8bb8e90145923c1054604117bbe471a77'
FIRST,PREP_END,DEADLINE=parent.FIRST,parent.PREP_END,parent.DEADLINE
MANIFEST,OLD_MANIFEST,BINDING=parent.MANIFEST,parent.OLD_MANIFEST,parent.BINDING
WORKER_TOKEN=parent.WORKER_TOKEN
TOKEN=hashlib.sha256(b'F4-RECEIPT-FINALIZATION-20261120-PREP-ONCE').hexdigest()
FAULT='RECEIPT_VALIDATION_PREWORK_STOP_RETAINED'
PREP=finite.costs(cpu_millis=1600000,read_bytes=32*finite.GIB,output_bytes=finite.GIB)
PRICING_PREP={k:parent.PREP[k]+PREP[k] for k in PREP}
NEW=finite.costs(cpu_millis=13600000,read_bytes=240*finite.GIB,output_bytes=10*finite.GIB)
REMAINING_MAX={k:NEW[k]-parent.PREP[k] for k in NEW}
CAPS=dict(parent.CAPS,cpu_millis=70800000,read_bytes=1152*finite.GIB,output_bytes=50*finite.GIB)
RETAINED=parent.RETAINED
STAGE_CAP=parent.STAGE_CAP
FINITE_READ_CAP=2433*finite.GIB
WHOLE_READ_CAP=parent.WHOLE_READ_CAP
DAY_CAPS,PROFILES,INDEX=parent.DAY_CAPS,parent.PROFILES,parent.INDEX


def exists(db):return parent.TABLE!=TABLE and db.execute(
    'SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone() is not None


def expected():
    return dict(schema='HMD_F4_RECEIPT_FINALIZATION_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,parent_authority_sha256=PARENT_SHA,binding=BINDING,
        first_epoch=FIRST,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST,predecessor_manifest_sha256=OLD_MANIFEST,
        new_caps=NEW,inclusive_caps=CAPS,prep_reservation=PREP,pricing_prep=PRICING_PREP,
        f4_caps=list(STAGE_CAP),finite_read_cap_bytes=FINITE_READ_CAP,
        whole_read_cap_bytes=WHOLE_READ_CAP,day_caps=DAY_CAPS,
        allowed_native_pairs=[[48,49]],max_offline_starts=49,measurement_pairs_max=1,
        measurement_starts_max=2,expanded_source_cap=6*1024**2,old_costs_reset=False,
        market_retry=False,worker_token=WORKER_TOKEN,stage_name='f4-stage-7',
        full_finite_measurement_required=True,phase_fences_increased=False)


def validate(body):
    want=expected();extra={'source_sha256','closeout_proof_sha256','manifest_bridge_sha256'}
    finite.require(type(body) is dict and set(body)==set(want)|extra
        and finite.encoded({k:body[k] for k in want})==finite.encoded(want),
        'F4RECEIPT_EXACT_APPROVED_CARD_NO_BOOL_COERCION')
    for k in extra:finite.digest(body[k])
    return body


def closed_prep(db):
    row=db.execute('SELECT stage,kind,state,fault,reserved,actual,gets,response '
        'FROM reservations WHERE token=?',(parent.TOKEN,)).fetchone()
    finite.require(row is not None and tuple(row[:4])==('F4','PREP','FAILED',FAULT)
        and json.loads(row[4])==json.loads(row[5])==parent.PREP and row[6]==row[7]==0,
        'F4RECEIPT_FULL_OLD_PREP_DEBIT_NOT_REFUNDED')


def authority(db):
    _,pin=parent.authority(db);finite.require(pin==PARENT_SHA,'F4RECEIPT_EXACT_PARENT')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4RECEIPT_ONE_AUTHORITY')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4RECEIPT_AUTHORITY_HASH')
    body=validate(json.loads(raw));closed_prep(db)
    return body,pin


def install(db,*,proposal_raw,source_sha256,closeout_proof_sha256,manifest_bridge_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and FIRST*1000<=now_ms<(PREP_END-180)*1000,'F4RECEIPT_CARD_FIXED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);_,pin=parent.authority(db)
        finite.require(pin==PARENT_SHA and not exists(db)
            and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4RECEIPT_QUIESCENT_ORIGINAL_LEDGER')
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
        'F4RECEIPT_ONLY_FINITE_READ_ONE_GIB_AMENDMENT')
    return dict(previous,read_bytes=FINITE_READ_CAP)


def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(PREP_END-60)*1000 and row is not None
        and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4RECEIPT_ONE_NEW_PREP_FIXED_END')
    return body,pin
