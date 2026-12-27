"""Explicit owner-approved rewindow; immutable ancestry, original ledger only.

No import IO, predecessor impersonation, policy mutation or missing-cost refund.
The extra hold is offline. The original PREP alone retains network authority.
"""
from collections import OrderedDict
import hashlib
import json
import os
import time
from tools.okx_overnight import f4producer_contract as parent, f4r_context as c
from tools.okx_overnight import f_finish_budget as f

DOC='OKX_F4_REWINDOW_COMPLETE_PROPOSAL_20261124.md'
CARD_COMMIT='72991cf'
PROPOSAL='c097cdb24620719b81f4cd1fe1a8990420ec4c3cc5bb563ae5844a44e438c76d'
OWNER='Duyệt F4 REWINDOW-COMPLETE đúng card'
TABLE='f4_rewindow_complete_20261124'
CORRECTION_TABLE=TABLE+'_corrective'
BASE_ROOT='f4-rewindow-complete-20261124-v1'
ROOT_NAME=BASE_ROOT+('-corrective' if os.environ.get(c.KEY)==c.REWINDOW_CORRECTED_NAME else '')
OLD_ROOT_NAME=parent.ROOT_NAME
FIRST=parent.FIRST
PREPARATION_FIRST=1795454454  # first approved preparation,23Nov17:20:54UTC
PREP_END,DEADLINE=1795518000,1795561200
EXTRA_TOKEN=hashlib.sha256(b'F4-REWINDOW-COMPLETE-20261124-ONE-OFFLINE-SUPPLEMENT').hexdigest()
EXTRA=f.costs(cpu_millis=8000000,read_bytes=128*f.GIB,output_bytes=4*f.GIB)
PRICING_PREP={k:parent.PRICING_PREP[k]+EXTRA[k] for k in EXTRA}
INCLUSIVE={k:parent.INCLUSIVE[k]+EXTRA[k] for k in EXTRA}
NEW={k:parent.NEW[k]+EXTRA[k] for k in EXTRA}
CAPS={k:parent.CAPS[k]+EXTRA[k] for k in EXTRA}
FINITE_CAPS={k:parent.FINITE_CAPS[k]+EXTRA[k] for k in EXTRA}
STAGE_CAP=tuple(x+EXTRA[k] for k,x in zip(('cpu_millis','read_bytes','output_bytes'),parent.STAGE_CAP))
WHOLE_CAPS={k:parent.WHOLE_CAPS[k]+EXTRA[k] for k in EXTRA}
FINITE_READ_CAP,WHOLE_READ_CAP=FINITE_CAPS['read_bytes'],WHOLE_CAPS['read_bytes']
_DEADLINE_WITNESSES=OrderedDict()


def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY) in c.REWINDOW_CONTEXTS
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())


def clock(now,*,initial=False):
    f.require(type(now) in (int,float) and FIRST<=now<PREP_END,'F4REWINDOW_FIXED_PREP_CLOCK')
    if initial:f.require(now+28800<PREP_END,'F4REWINDOW_FULL_EIGHT_HOUR_ADMISSION')


def remaining(now,*,native=4,finite_profile=True,ongoing=True,prep=False):
    # Source/controller/final accounting overhead plus BOTH candidate envelopes.
    # Never discard the corrective envelope to squeeze through admission.
    return max(0,native)*660+(3660 if finite_profile else 0)+(4860 if ongoing else 0)+11520


def plan():
    from tools.okx_overnight.f4prep_closeout_control import action,GIB,MIB
    from tools.okx_overnight import f4host_readmission as h
    one={
        'planning':action(600,4*GIB,128*MIB,1800),
        'bootstrap':action(100,GIB,32*MIB,180),
        'freeze_a':action(60,256*MIB,16*MIB,180),'freeze_b':action(60,256*MIB,16*MIB,180),
        'native_a':action(315,5*GIB//2,128*MIB,660),'native_b':action(315,5*GIB//2,128*MIB,660),
        'finite':action(630,16*GIB+64*MIB,392*MIB,1830),
        'ongoing':action(930,24*GIB+64*MIB,392*MIB,2430),
        'create':action(10,32*MIB,2*MIB,60),
        'renewal_config':action(60,512*MIB,16*MIB,180),
        'renewal':action(100,64*MIB,32*MIB,300),
        'whole_fit_prepare':action(60,2*GIB,64*MIB,180),
        'host_wait':action(30,128*MIB,8*MIB,1800),
        'closeout':action(300,2*GIB,64*MIB,900)}
    old=h.plan();actions=dict(old['actions'])
    for candidate in (1,2):
        for name,value in one.items():actions['rewindow%d_%s'%(candidate,name)]=value
    total={k:sum(v[k] for v in actions.values()) for k in old['full_upper_total']}
    f.require(total==dict(cpu_millis=15080000,read_bytes=255684771840,output_bytes=6643777536)
        and all(total[k]<=PRICING_PREP[k] for k in total),'F4REWINDOW_COMPLETE_OLD_PLUS_TWO_PLANS')
    return dict(actions=actions,full_upper_total=total,old_plan=old,
        original_first_epoch=FIRST,first_preparation_epoch=PREPARATION_FIRST,
        prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,old_costs_reset=False,new_get_quota=0)


def expected():
    return dict(schema='HMD_F4_REWINDOW_COMPLETE_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=parent.BINDING,manifest_sha256=parent.MANIFEST,
        first_epoch=FIRST,first_preparation_epoch=PREPARATION_FIRST,
        prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        original_holds={parent.TOKEN:parent.PREP,parent.EXTRA_TOKEN:parent.EXTRA},
        supplemental_token=EXTRA_TOKEN,supplemental_caps=EXTRA,composite_prep=PRICING_PREP,
        inclusive_caps=INCLUSIVE,finite_caps=FINITE_CAPS,f4_caps=list(STAGE_CAP),whole_caps=WHOLE_CAPS,
        native_numbers=[104,105,106,107],max_source_corrections=7,max_native_starts=19,
        max_matching_starts=14,max_create_only=6,max_actual_starts=42,
        full_plan_sha256=hashlib.sha256(f.encoded(plan())).hexdigest(),
        dated_caps={str(k):v for k,v in parent.DATED_CAPS.items()},
        old_costs_reset=False,new_get_quota=0,new_response_quota=0)


def validate(body):
    want=expected();extra={'producer_sha256','source_commit','source_sha256','retained_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4REWINDOW_EXACT_APPROVED_AUTHORITY')
    for name in extra-{'source_commit'}:f.digest(body[name])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(x in '0123456789abcdef' for x in body['source_commit']),'F4REWINDOW_COMMITTED_SOURCE')
    return body


def authenticate(db,*,parent_sha256):
    f.require(selected(),'F4REWINDOW_EXPLICIT_CONTEXT')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    f.require(len(rows)==1,'F4REWINDOW_ONE_IMMUTABLE_AUTHORITY')
    raw,pin=rows[0]
    f.require(type(raw) is str and len(raw.encode())<=65536
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4REWINDOW_RECORD_HASH')
    body=validate(json.loads(raw))
    f.require(body['producer_sha256']==parent_sha256,'F4REWINDOW_AUTHENTIC_PRODUCER_PARENT')
    return body,pin


def producer_witness(db):
    # Original witnesses authenticate historical facts, NOT their expired clocks.
    _,old=parent.base.base_witness(db)
    from tools.okx_overnight import f4cached_witness as cached
    _,old=cached.authenticate(db,parent_sha256=old)
    _,old=parent.authenticate(db,parent_sha256=old)
    parent.base.closed_prep(db)
    return old


def authority(db):
    old=producer_witness(db)
    body,pin=authenticate(db,parent_sha256=old)
    if os.environ.get(c.KEY)==c.REWINDOW_CORRECTED_NAME:
        correction(db,parent_sha256=pin)
    else:f.require(not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(CORRECTION_TABLE,)).fetchone(),
        'F4REWINDOW_INITIAL_CONTEXT_RETIRED')
    return body,pin


def authenticated_deadline(db):
    # Keep immutable 15s/four-connection caching policy; never cache live _meta.
    tables=(parent.base.TABLE,'f4_cached_witness_qualification_20261123',parent.TABLE,TABLE)
    if os.environ.get(c.KEY)==c.REWINDOW_CORRECTED_NAME:tables+= (CORRECTION_TABLE,)
    records=[]
    for table in tables:
        rows=db.execute('SELECT body,sha256 FROM '+table).fetchall()
        f.require(len(rows)==1,'F4REWINDOW_ONE_IMMUTABLE_RECORD')
        raw,pin=rows[0]
        f.require(type(raw) is str and len(raw.encode())<=65536
            and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4REWINDOW_IMMUTABLE_RECORD_HASH')
        records.append((raw,pin))
    stamp=time.monotonic();previous=_DEADLINE_WITNESSES.get(db);records=tuple(records)
    if previous is not None:f.require(previous[0]==records and stamp>=previous[2],'F4REWINDOW_NO_AUTO_REPIN')
    if previous is None or stamp-previous[1]>=15:
        authority(db)
        if previous is None and len(_DEADLINE_WITNESSES)>=4:_DEADLINE_WITNESSES.popitem(last=False)
        authenticated=stamp
    else:authenticated=previous[1]
    _DEADLINE_WITNESSES[db]=(records,authenticated,stamp);_DEADLINE_WITNESSES.move_to_end(db)
    return DEADLINE


def hold_rows(db,*,include_new=True,settled=False):
    caps={parent.TOKEN:parent.PREP,parent.EXTRA_TOKEN:parent.EXTRA}
    if include_new:caps[EXTRA_TOKEN]=EXTRA
    if settled:
        rows=db.execute('SELECT token,stage,kind,reserved,actual,gets,response,state FROM reservations '
            'WHERE token IN ('+','.join('?' for _ in caps)+')',tuple(caps)).fetchall()
    else:
        rows=db.execute("SELECT token,stage,kind,reserved,actual,gets,response,state FROM reservations WHERE state='PENDING'").fetchall()
    f.require(len(rows)==len(caps) and {v[0] for v in rows}==set(caps),'F4REWINDOW_EXACT_THREE_HOLD_COMPOSITION')
    for token,stage,kind,reserved,actual,gets,response,state in rows:
        cap=caps[token]
        f.require((stage,kind)==('F4','PREP') and json.loads(reserved)==cap
            and 0<=gets<=cap['requests'] and 0<=response<=cap['response_bytes'],
            'F4REWINDOW_NO_ADDITIONAL_NETWORK_OR_CAP_DRIFT')
        if settled:
            f.require(state=='PASS' and json.loads(actual)==dict(cap,requests=gets,response_bytes=response),
                'F4REWINDOW_ALL_HOLDS_FULLY_SETTLED')
        else:f.require(actual is None and state=='PENDING','F4REWINDOW_UNRESOLVED_FULL_UPPERS')
    return rows


def pending(db,*,now_ms):
    value=authority(db);f._meta(db,parent.BINDING,now_ms);clock(now_ms/1000)
    f.require(now_ms<(PREP_END-60)*1000,'F4REWINDOW_PREP_REMAINING');hold_rows(db)
    return value


def permits_extra_hold(db,*,token,stage,kind,budget,source_sha,now_ms):
    if not selected() or not exists(db) or (token,stage,kind)!=(EXTRA_TOKEN,'F4','PREP'):return False
    body,_=authority(db);f._meta(db,parent.BINDING,now_ms);clock(now_ms/1000,initial=True)
    rows=hold_rows(db,include_new=False)
    f.require(budget==EXTRA and source_sha==body['source_sha256']
        and all(x[4:7]==(None,0,0) for x in rows),'F4REWINDOW_ONLY_EXACT_OFFLINE_RESERVE')
    return True


def prep_holds(db):
    authority(db);rows=hold_rows(db);caps={parent.TOKEN:parent.PREP,parent.EXTRA_TOKEN:parent.EXTRA,EXTRA_TOKEN:EXTRA}
    original=next(v for v in rows if v[0]==parent.TOKEN)
    f.require(original[5]==20 and 0<original[6]<=parent.PREP['response_bytes'],'F4REWINDOW_ORIGINAL_RENEWAL_ONLY')
    return tuple((v[0],dict(caps[v[0]],requests=v[5],response_bytes=v[6])) for v in rows)


def permits_successor(db,*,token,stage,kind,previous):
    if not selected() or not exists(db) or (token,stage,kind)!=(parent.WORKER_TOKEN,'F4','WORKER'):return False
    authority(db);f.require([tuple(v) for v in previous]==parent.OLD_HISTORY,'F4REWINDOW_EIGHT_OLD_WORKERS_RETAINED')
    hold_rows(db,settled=True)
    original=db.execute('SELECT gets,response FROM reservations WHERE token=?',(parent.TOKEN,)).fetchone()
    f.require(original[0]==20 and original[1]>0,'F4REWINDOW_ACTUAL_RENEWAL_SETTLED')
    return True


def effective_caps(db,previous):
    old=parent.effective_caps(db,previous)
    if selected() and exists(db):authority(db);return dict(FINITE_CAPS)
    return old


def effective_stages(db,previous):
    old=parent.effective_stages(db,previous)
    if selected() and exists(db):authority(db);return dict(old,F4=STAGE_CAP)
    return old


def install(db,*,proposal_raw,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000,initial=True)
    f.require(selected() and os.environ[c.KEY]==c.REWINDOW_NAME
        and hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL,'F4REWINDOW_EXACT_APPROVED_CARD')
    with f.transaction(db):
        f.require(not exists(db),'F4REWINDOW_NO_REPEAT_AMENDMENT')
        old=producer_witness(db);f._meta(db,parent.BINDING,now_ms,active=False)
        f.require(db.execute('SELECT stop_reason FROM meta').fetchone()==(None,), 'F4REWINDOW_KEEP_ORIGINAL_STOP')
        rows=hold_rows(db,include_new=False)
        f.require(all(v[4:7]==(None,0,0) for v in rows),'F4REWINDOW_UNSPENT_OLD_NETWORK')
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body=validate(dict(expected(),producer_sha256=old,source_commit=source_commit,
            source_sha256=source_sha256,retained_sha256=retained_sha256))
        pin=immutable_record(db,TABLE,body)
        f.require(db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()==before,'F4REWINDOW_NO_FINANCIAL_ROW_EDITS')
    return dict(authority=body,sha256=pin)


def correction(db,*,parent_sha256):
    rows=db.execute('SELECT body,sha256 FROM '+CORRECTION_TABLE).fetchall()
    f.require(len(rows)==1,'F4REWINDOW_ONE_CORRECTIVE_WITNESS')
    raw,pin=rows[0];body=json.loads(raw)
    f.require(hashlib.sha256(raw.encode()).hexdigest()==pin
        and set(body)=={'schema','parent_sha256','source_commit','source_sha256','failed_sha256'}
        and body['schema']=='HMD_F4_REWINDOW_CORRECTIVE_V1' and body['parent_sha256']==parent_sha256,
        'F4REWINDOW_EXACT_CORRECTIVE_PARENT')
    for k in ('source_sha256','failed_sha256'):f.digest(body[k])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(x in '0123456789abcdef' for x in body['source_commit']),'F4REWINDOW_CORRECTIVE_COMMIT')
    return body,pin


def install_correction(db,*,source_commit,source_sha256,failed_sha256,now_ms):
    """One pre-network technical candidate, same holds/caps/fixed clocks."""
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000)
    f.require(os.environ.get(c.KEY)==c.REWINDOW_CORRECTED_NAME,
        'F4REWINDOW_EXPLICIT_CORRECTIVE_CONTEXT')
    with f.transaction(db):
        _,pin=authenticate(db,parent_sha256=producer_witness(db))
        f.require(not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(CORRECTION_TABLE,)).fetchone(),
            'F4REWINDOW_ONLY_ONE_CORRECTION')
        rows=hold_rows(db)
        f.require(all(v[4:7]==(None,0,0) for v in rows),'F4REWINDOW_NO_CORRECTION_AFTER_NETWORK')
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body=dict(schema='HMD_F4_REWINDOW_CORRECTIVE_V1',parent_sha256=pin,
            source_commit=source_commit,source_sha256=source_sha256,failed_sha256=failed_sha256)
        result=immutable_record(db,CORRECTION_TABLE,body)
        correction(db,parent_sha256=pin)
        f._meta(db,parent.BINDING,now_ms)
        f.require(db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()==before,
            'F4REWINDOW_CORRECTION_NO_FINANCIAL_ROW_EDITS')
    return dict(authority=body,sha256=result)
