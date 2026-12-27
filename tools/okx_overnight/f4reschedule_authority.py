"""Explicit RESCHEDULE23 witness; same unspent allocation, flat PIN-JOIN ancestry."""
from collections import OrderedDict
import hashlib
import json
import os
import time
from tools.okx_overnight import f4pinjoin_authority as parent
from tools.okx_overnight import f_finish_budget as finite

DOC='OKX_F4_STAGE9_RESCHEDULE_PROPOSAL_20261123.md'
CARD_COMMIT='420a39f'
PROPOSAL='399456605aeb0c7f20f8f8c3978325f52c48770d4605b0b06451e396d6fc9808'
AMEND_DOC='OKX_F4_STAGE9_CLOCK_AMENDMENT_20261122.md'
AMEND_SHA='0bc28ccb167243147640962ba87c68b4dca9e3414bac4abb1a288196167a65ac'
OWNER='Duyệt F4 STAGE9 RESCHEDULE23 đúng card'
AMEND_OWNER='OK'
TABLE='f4_stage9_reschedule_authority_20261123'
ROOT_NAME='f4-stage9-reschedule-20261123-v1'
OLD_ROOT_NAME=parent.ROOT_NAME
FIRST,PREP_END,DEADLINE=parent.FIRST,1795446000,1795503600
TOKEN=hashlib.sha256(b'F4-STAGE9-RESCHEDULE23-SAME-UNSPENT-PREP-ONCE').hexdigest()
WORKER_TOKEN,OBS_TOKEN,OBS_NETWORK=parent.WORKER_TOKEN,parent.OBS_TOKEN,parent.OBS_NETWORK
BINDING,LEGACY_LINK_SHA=parent.BINDING,parent.LEGACY_LINK_SHA
MANIFEST='d3dd5a1e1c31271c0d5695b5522ab744e3a9d73e97dd05aee0e6485cc36e6653'
CLOSEOUT='fe688ba848894ea5bfca3d777e8bf1006339bd5b342cb90b9abb59c4c82c4f15'
PRICE=parent.parent.PRICE
OLD_ACTUAL=dict(parent.PREP,requests=0,response_bytes=0)
PREP=finite.costs(cpu_millis=5000000,read_bytes=96*finite.GIB,
    output_bytes=4*finite.GIB,requests=20,response_bytes=16*1024**2)
PRICING_PREP=dict(PREP)
INCLUSIVE=finite.costs(cpu_millis=23500000,read_bytes=400*finite.GIB,
    output_bytes=18*finite.GIB,requests=3200,response_bytes=2*finite.GIB)
ALL_OLD={k:parent.OLD_ACTUAL[k]+OLD_ACTUAL[k] for k in INCLUSIVE}
NEW={k:INCLUSIVE[k]-ALL_OLD[k] for k in INCLUSIVE}
RETAINED={k:parent.RETAINED[k]+OLD_ACTUAL[k] for k in INCLUSIVE}
RETAINED_STAGE={k:parent.RETAINED_STAGE[k]+OLD_ACTUAL[k] for k in INCLUSIVE}
RETAINED_WHOLE={k:parent.RETAINED_WHOLE[k]+OLD_ACTUAL[k] for k in INCLUSIVE}
CAPS={k:RETAINED[k]+NEW[k] for k in NEW}
FINITE_CAPS=dict(parent.FINITE_CAPS,cpu_millis=222000000,
    read_bytes=3797824831488,output_bytes=178241142784)
STAGE_CAP=(148000000,2628519985152,109521666048)
WHOLE_CAPS=dict(parent.WHOLE_CAPS,cpu_millis=380000000,
    read_bytes=7858716409856,output_bytes=324270030848)
FINITE_READ_CAP,WHOLE_READ_CAP=FINITE_CAPS['read_bytes'],WHOLE_CAPS['read_bytes']
ENFORCE_NEW_NETWORK=True
OLD_BOUND,MATCHING,PROFILES,INDEX=parent.OLD_BOUND,parent.MATCHING,parent.PROFILES,parent.INDEX
DAY_CAPS,OLD_HISTORY=parent.DAY_CAPS,parent.OLD_HISTORY
DATED_CAPS={day:dict(DAY_CAPS) for day in (20780,20781)}
_DEADLINE_WITNESSES=OrderedDict()


def selected():
    from tools.okx_overnight import f4r_context as c
    return os.environ.get(c.KEY) in c.RESCHEDULE_CONTEXTS


def remaining(now,*,native=4,finite_profile=True,ongoing=True,prep=False):
    # Includes both candidates; never silently drop the correction envelope.
    return native*660+(2*1830 if finite_profile else 0)+(2*2430 if ongoing else 0)+600


def health():return parent.health()
def bridge(old_raw,new_raw):
    from tools.okx_overnight.f4_daily_audit import initial_bridge
    return initial_bridge(old_raw,new_raw)
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())


def expected():
    body=dict(parent.expected())
    body.update(schema='HMD_F4_STAGE9_RESCHEDULE23_V1',proposal_sha256=PROPOSAL,
        clock_amendment_sha256=AMEND_SHA,owner_approval=OWNER,clock_amendment_owner=AMEND_OWNER,
        first_epoch=FIRST,deadline_epoch=DEADLINE,manifest_sha256=MANIFEST,
        dated_caps={str(k):v for k,v in DATED_CAPS.items()},
        daily_audit_handoff='EXACT_TWO_LEAVES_PASS_AUDIT_ONCE_UTC_DAY_PRE_WORK',
        prep_end_epoch=PREP_END,prep_token=TOKEN,prep_caps=PREP,
        pin_join_failed_prep_token=parent.TOKEN,pin_join_failed_prep_actual=OLD_ACTUAL,
        pin_join_failed_closeout_sha256=CLOSEOUT,inclusive_caps_from_original_first=INCLUSIVE,
        remaining_grant=NEW,retained_debit=RETAINED,complete_caps=CAPS,
        finite_caps=FINITE_CAPS,f4_caps=list(STAGE_CAP),whole_caps=WHOLE_CAPS,
        native_numbers=[92,93,94,95],retired_native_numbers=[91],max_native_starts=9,
        max_matching_starts=7,max_actual_starts=21,max_create_only=3,
        max_prep_corrections=1,full_initial_prep_wall_seconds=11760)
    return body


def validate(body):
    want=expected();extra={'source_sha256','parent_authority_sha256','retained_sha256'}
    finite.require(type(body) is dict and set(body)==set(want)|extra
        and finite.encoded({k:body[k] for k in want})==finite.encoded(want),
        'F4CLOCK_EXACT_APPROVED_CARD_AND_CLOCK_AMENDMENT')
    for k in extra:finite.digest(body[k])
    return body


def predecessor(db):
    # Authenticate the exact PIN-JOIN witness without impersonating its context.
    _,original=parent.parent.authority(db)
    _,requalified=parent.requal.authenticate(db,original)
    parent.closed_prep(db)
    raw,pin=parent.witness(db);body=parent.validate(json.loads(raw))
    finite.require(body['parent_authority_sha256']==requalified,'F4CLOCK_PINJOIN_AUTHENTIC_ANCESTRY')
    row=db.execute('SELECT stage,kind,state,fault,reserved,actual,gets,response FROM reservations WHERE token=?',
        (parent.TOKEN,)).fetchone()
    finite.require(row is not None and tuple(row[:4])==('F4','PREP','FAILED','COMMISSIONING_PREPARATION_FAILED_RETAINED')
        and json.loads(row[4])==parent.PREP and json.loads(row[5])==OLD_ACTUAL
        and tuple(row[6:])==(0,0),'F4CLOCK_BOTH_FAILED_PREPS_FULLY_RETAINED')
    return pin


def witness(db):
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4CLOCK_ONE_APPEND_ONLY_AUTHORITY')
    raw,pin=rows[0]
    finite.require(hashlib.sha256(raw.encode()).hexdigest()==pin,'F4CLOCK_IMMUTABLE_WITNESS')
    return raw,pin


def base_authority(db):
    finite.require(selected(),'F4CLOCK_EXPLICIT_CONTEXT_REQUIRED')
    previous=predecessor(db);raw,pin=witness(db);body=validate(json.loads(raw))
    finite.require(body['parent_authority_sha256']==previous,'F4CLOCK_AUTHENTIC_PREDECESSOR')
    return body,pin


def authority(db):
    body,pin=base_authority(db)
    finite.require(not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',
        ('f4_prep_accounting_closeout_20261123',)).fetchone(),
        'F4CLOSEOUT_OLD_OPERATIONAL_CONTEXT_RETIRED')
    from tools.okx_overnight import f4hold_join as join
    if join.selected():join.authenticate(db,parent_sha256=pin)
    else:finite.require(not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',
        (join.TABLE,)).fetchone(),'F4HOLD_OLD_CANDIDATE_CONTEXT_RETIRED')
    return body,pin


def authenticated_deadline(db):
    finite.require(selected(),'F4CLOCK_EXPLICIT_CONTEXT_REQUIRED')
    finite.require(not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',
        ('f4_prep_accounting_closeout_20261123',)).fetchone(),
        'F4CLOSEOUT_OLD_OPERATIONAL_CONTEXT_RETIRED')
    parent.parent.authenticated_deadline(db)
    raw,pin=witness(db)
    from tools.okx_overnight import f4hold_join as join
    if join.selected():join.authenticate(db,parent_sha256=pin)
    else:finite.require(not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',
        (join.TABLE,)).fetchone(),'F4HOLD_OLD_CANDIDATE_CONTEXT_RETIRED')
    stamp=time.monotonic();previous=_DEADLINE_WITNESSES.get(db)
    if previous is not None:
        finite.require(previous[:2]==(raw,pin) and stamp>=previous[2],'F4CLOCK_NO_AUTO_REPIN')
    if previous is None or stamp-previous[2]>=15:
        authority(db)
        if previous is None and len(_DEADLINE_WITNESSES)>=4:_DEADLINE_WITNESSES.popitem(last=False)
        _DEADLINE_WITNESSES[db]=(raw,pin,stamp)
    _DEADLINE_WITNESSES.move_to_end(db)
    return DEADLINE


def install(db,*,proposal_raw,amendment_raw,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    finite.require(selected() and hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and hashlib.sha256(amendment_raw).hexdigest()==AMEND_SHA
        and FIRST*1000<=now_ms and now_ms+11760000<PREP_END*1000,
        'F4CLOCK_CARD_AND_FULL_11760_SECONDS_FIT_BEFORE_FIRST_START')
    with finite.transaction(db):
        previous=predecessor(db)
        # A newly approved fixed-clock witness is appended after the old
        # clock expired. Authenticate old identity/costs WITHOUT treating its
        # expired deadline as authority, then enforce this card's exact window.
        meta=finite._meta(db,BINDING,now_ms,active=False)
        finite.require(meta[5] is None,'F4RESCHEDULE_NO_LEDGER_STOP')
        from tools.okx_overnight import f4clock_authority as unadmitted
        finite.require(not unadmitted.exists(db)
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(unadmitted.TOKEN,)).fetchone(),
            'F4RESCHEDULE_CLOCK_NEVER_ADMITTED_NO_SECOND_ALLOCATION')
        finite.require(not exists(db) and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone()
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(WORKER_TOKEN,)).fetchone(),
            'F4CLOCK_ZERO_PENDING_STAGE9_UNUSED')
        finite.require(finite._totals(db)==RETAINED and finite._totals(db,'F4')==RETAINED_STAGE,
            'F4CLOCK_KEEP_ALL_OLD_DEBITS')
        body=validate(dict(expected(),source_sha256=source_sha256,
            parent_authority_sha256=previous,retained_sha256=retained_sha256))
        pin=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=pin)


def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(PREP_END-60)*1000 and row is not None
        and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4CLOCK_ONE_PENDING_SUCCESSOR_PREP')
    return body,pin


def permits_successor(db,*,token,stage,kind,previous):
    if not selected() or (token,stage,kind)!=(WORKER_TOKEN,'F4','WORKER') or not exists(db):return False
    authority(db)
    finite.require([tuple(v) for v in previous]==OLD_HISTORY,'F4CLOCK_EIGHT_OLD_MARKET_FAILURES_RETAINED')
    row=db.execute('SELECT state,actual,gets,response FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(row is not None and row[0]=='PASS' and row[2]==20
        and 0<row[3]<=PREP['response_bytes'] and json.loads(row[1])==dict(PREP,requests=20,response_bytes=row[3]),
        'F4CLOCK_RENEWAL_AND_FULL_PREP_SETTLED')
    return True


def effective_caps(db,previous):
    if not selected() or not exists(db):return previous
    authority(db);finite.require(previous==parent.parent.FINITE_CAPS,'F4CLOCK_EXACT_PRIOR_CAPS')
    return dict(FINITE_CAPS)


def effective_stages(db,previous):
    if not selected() or not exists(db):return previous
    authority(db);finite.require(tuple(previous['F4'])==parent.parent.STAGE_CAP,'F4CLOCK_EXACT_PRIOR_STAGE_CAP')
    return dict(previous,F4=STAGE_CAP)
