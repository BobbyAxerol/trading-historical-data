"""Exact approved PIN-JOIN successor, never a global authority override.

Original conservative FAILED PREP stays charged. NEW is only the remaining
inclusive grant from ORIGINAL FIRST, not a reset or double debit.
"""
from collections import OrderedDict
import hashlib
import json
import time
from tools.okx_overnight import f4commission_authority as parent
from tools.okx_overnight import f4commission_requal as requal
from tools.okx_overnight import f_finish_budget as finite

DOC='OKX_F4_PIN_JOIN_COMPLETION_PROPOSAL_20261122.md'
CARD_COMMIT='451b9b8'
PROPOSAL='7801d5ebffb3da666b3d67ebd60a93da4fab213290b288b10ea1e2189e728f52'
OWNER='duyệt hết bạn làm ngay nhé'
TABLE='f4_pin_join_completion_authority_20261122'
ROOT_NAME='f4-pin-join-completion-20261122-v1'
FIRST,PREP_END,DEADLINE=parent.FIRST,requal.PREP_END,parent.DEADLINE
TOKEN=hashlib.sha256(b'F4-PIN-JOIN-20261122-SUCCESSOR-PREP-ONCE').hexdigest()
WORKER_TOKEN,OBS_TOKEN,OBS_NETWORK=parent.WORKER_TOKEN,parent.OBS_TOKEN,parent.OBS_NETWORK
BINDING,MANIFEST=parent.BINDING,parent.MANIFEST
LEGACY_LINK_SHA=parent.LEGACY_LINK_SHA
OLD_ROOT_NAME=parent.ROOT_NAME
CLOSEOUT='d3acf5557598c2dee7de396c9617647032928ec20bee9e538bd8671fa2c69951'
OLD_ACTUAL=dict(parent.PREP,requests=20,response_bytes=99464)
PREP=finite.costs(cpu_millis=2500000,read_bytes=48*finite.GIB,
    output_bytes=2*finite.GIB,requests=20,response_bytes=16*1024**2)
PRICING_PREP=dict(PREP)
INCLUSIVE=finite.costs(cpu_millis=18500000,read_bytes=304*finite.GIB,
    output_bytes=14*finite.GIB,requests=3200,response_bytes=2*finite.GIB)
NEW={k:INCLUSIVE[k]-OLD_ACTUAL[k] for k in INCLUSIVE}
RETAINED={k:parent.RETAINED[k]+OLD_ACTUAL[k] for k in INCLUSIVE}
RETAINED_STAGE={k:parent.RETAINED_STAGE[k]+OLD_ACTUAL[k] for k in INCLUSIVE}
RETAINED_WHOLE={k:parent.RETAINED_WHOLE[k]+OLD_ACTUAL[k] for k in INCLUSIVE}
CAPS={k:RETAINED[k]+NEW[k] for k in NEW}
FINITE_CAPS=dict(parent.FINITE_CAPS,cpu_millis=217000000,
    read_bytes=3694745616384,output_bytes=173946175488)
STAGE_CAP=(143000000,2525440770048,105226698752)
WHOLE_CAPS=dict(parent.WHOLE_CAPS,cpu_millis=375000000,
    read_bytes=7755637194752,output_bytes=319975063552)
FINITE_READ_CAP,WHOLE_READ_CAP=FINITE_CAPS['read_bytes'],WHOLE_CAPS['read_bytes']
ENFORCE_NEW_NETWORK=True
OLD_BOUND,MATCHING=parent.OLD_BOUND,parent.MATCHING
PROFILES,INDEX=parent.PROFILES,parent.INDEX
DAY_CAPS,DATED_CAPS=parent.DAY_CAPS,parent.DATED_CAPS
OLD_HISTORY=parent.OLD_HISTORY
_DEADLINE_WITNESSES=OrderedDict()


def selected():
    import os
    from tools.okx_overnight import f4r_context as c
    return os.environ.get(c.KEY)==c.PINJOIN_NAME


def remaining(now,*,native=2,finite_profile=True,ongoing=True,prep=False):
    return native*660+(1830 if finite_profile else 0)+(2430 if ongoing else 0)+300


def health():return parent.health()
def bridge(old_raw,new_raw):return parent.bridge(old_raw,new_raw)
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())


def expected():
    return dict(schema='HMD_F4_PIN_JOIN_COMPLETION_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=BINDING,first_epoch=FIRST,prep_end_epoch=PREP_END,
        deadline_epoch=DEADLINE,manifest_sha256=MANIFEST,prep_token=TOKEN,
        worker_token=WORKER_TOKEN,stage_name='f4-stage-9',prep_caps=PREP,
        original_failed_prep_token=parent.TOKEN,original_failed_prep_actual=OLD_ACTUAL,
        original_failed_closeout_sha256=CLOSEOUT,inclusive_caps_from_original_first=INCLUSIVE,
        remaining_grant=NEW,retained_debit=RETAINED,complete_caps=CAPS,
        finite_caps=FINITE_CAPS,f4_caps=list(STAGE_CAP),whole_caps=WHOLE_CAPS,
        installed_network_accounting_token=OBS_TOKEN,installed_network_accounting_caps=OBS_NETWORK,
        retained_91_link_sha256=LEGACY_LINK_SHA,
        dated_caps={str(k):v for k,v in DATED_CAPS.items()},native_numbers=[90,91],
        max_native_starts=6,max_matching_starts=5,max_actual_starts=16,
        max_create_only=2,max_finite_market_starts=2,max_installed_observations=3,
        successor_renewal_gets=20,market_retry=False,old_costs_reset=False)


def validate(body):
    want=expected();extra={'source_sha256','parent_authority_sha256','retained_sha256'}
    finite.require(type(body) is dict and set(body)==set(want)|extra
        and finite.encoded({k:body[k] for k in want})==finite.encoded(want),
        'F4PINJOIN_EXACT_APPROVED_CARD_CLOCK_CAPS')
    for k in extra:finite.digest(body[k])
    return body


def closed_prep(db):
    row=db.execute('SELECT stage,kind,state,fault,reserved,actual,gets,response FROM reservations WHERE token=?',
        (parent.TOKEN,)).fetchone()
    finite.require(row is not None and tuple(row[:4])==('F4','PREP','FAILED','COMMISSIONING_PREPARATION_FAILED_RETAINED')
        and json.loads(row[4])==parent.PREP and json.loads(row[5])==OLD_ACTUAL
        and tuple(row[6:])==(20,99464),'F4PINJOIN_RETAIN_FULL_FAILED_PREP_NO_REFUND')


def witness(db):
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4PINJOIN_ONE_APPEND_ONLY_AUTHORITY')
    raw,pin=rows[0]
    finite.require(hashlib.sha256(raw.encode()).hexdigest()==pin,'F4PINJOIN_IMMUTABLE_RECORD')
    return raw,pin


def authority(db):
    finite.require(selected(),'F4PINJOIN_EXPLICIT_CONTEXT_REQUIRED')
    _,previous=parent.authority(db);_,rpin=requal.authenticate(db,previous)
    closed_prep(db);raw,pin=witness(db);body=validate(json.loads(raw))
    finite.require(body['parent_authority_sha256']==rpin,'F4PINJOIN_AUTHENTIC_REQUALIFIED_PARENT')
    return body,pin


def authenticated_deadline(db):
    finite.require(selected(),'F4PINJOIN_EXPLICIT_CONTEXT_REQUIRED')
    # Reuse bounded ancestry validation; exact new record checked EVERY hot
    # call, never cache clock/stop/ACK/lease/IO/OOM/growth observations.
    parent.authenticated_deadline(db)
    raw,pin=witness(db);stamp=time.monotonic();previous=_DEADLINE_WITNESSES.get(db)
    if previous is not None:
        finite.require(previous[:2]==(raw,pin) and stamp>=previous[2],
            'F4PINJOIN_DEADLINE_WITNESS_NO_AUTO_REPIN')
    if previous is None or stamp-previous[2]>=15:
        authority(db)
        if previous is None and len(_DEADLINE_WITNESSES)>=4:_DEADLINE_WITNESSES.popitem(last=False)
        _DEADLINE_WITNESSES[db]=(raw,pin,stamp)
    _DEADLINE_WITNESSES.move_to_end(db)
    return DEADLINE


def install(db,*,proposal_raw,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    finite.require(selected() and hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and FIRST*1000<=now_ms and now_ms+remaining(now_ms)*1000<PREP_END*1000,
        'F4PINJOIN_CARD_AND_ALL_PREP_ENVELOPES_FIT_FIXED_CLOCK')
    with finite.transaction(db):
        _,previous=parent.authority(db);_,rpin=requal.authenticate(db,previous)
        closed_prep(db);finite._meta(db,BINDING,now_ms)
        finite.require(not exists(db) and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone()
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(WORKER_TOKEN,)).fetchone(),
            'F4PINJOIN_ZERO_PENDING_KEEP_UNUSED_STAGE9')
        finite.require(finite._totals(db)==RETAINED and finite._totals(db,'F4')==RETAINED_STAGE,
            'F4PINJOIN_ALL_PRIOR_DEBITS_EXACT')
        body=validate(dict(expected(),source_sha256=source_sha256,
            parent_authority_sha256=rpin,retained_sha256=retained_sha256))
        pin=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=pin)


def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(PREP_END-60)*1000 and row is not None
        and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4PINJOIN_ONE_SUCCESSOR_PENDING_PREP')
    return body,pin


def permits_successor(db,*,token,stage,kind,previous):
    if not selected() or (token,stage,kind)!=(WORKER_TOKEN,'F4','WORKER') or not exists(db):return False
    authority(db)
    finite.require([tuple(v) for v in previous]==OLD_HISTORY,'F4PINJOIN_EIGHT_MARKET_FAILURES_RETAINED')
    row=db.execute('SELECT state,actual,gets,response FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(row is not None and row[0]=='PASS' and row[2]==20
        and 0<row[3]<=PREP['response_bytes'] and json.loads(row[1])==dict(PREP,requests=20,response_bytes=row[3]),
        'F4PINJOIN_SUCCESSOR_RENEWAL_AND_FULL_PREP_SETTLED')
    return True


def effective_caps(db,previous):
    if not selected() or not exists(db):return previous
    authority(db);finite.require(previous==parent.FINITE_CAPS,'F4PINJOIN_EXACT_PRIOR_CAPS')
    return dict(FINITE_CAPS)


def effective_stages(db,previous):
    if not selected() or not exists(db):return previous
    authority(db);finite.require(tuple(previous['F4'])==parent.STAGE_CAP,'F4PINJOIN_EXACT_PRIOR_STAGE_CAP')
    return dict(previous,F4=STAGE_CAP)
