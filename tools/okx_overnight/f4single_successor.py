"""Explicit approved fifth PREP hold; retained authorities are never rewritten."""
import hashlib
import json
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f4calendar_window as parent,f4r_context as c,f_finish_budget as f
from tools.okx_overnight import n04_budget as daily

DOC='OKX_F4_SINGLE_SUCCESSOR_COMPLETION_20261124.md'
EXECUTION_DOC='OKX_F4_SINGLE_SUCCESSOR_EXECUTION_20261124.md'
CARD_COMMIT='0519119'
PROPOSAL='58e17f8c87b403bf648a1ee895c904138e7253f842214a6d57888d22bcb2fba0'
OWNER='Duyệt F4 SINGLE-SUCCESSOR COMPLETION đúng card'
CLOCK_OWNER='Duyệt sửa riêng clock như trên; giữ mọi giới hạn khác'
TABLE='f4_single_successor_completion_20261124'
CORRECTION_TABLE=TABLE+'_correction'
BASE_ROOT='f4-single-successor-20261124-v1'
ROOT_NAME=BASE_ROOT+('-corrected' if os.environ.get(c.KEY)==c.SINGLE_CORRECTED_NAME else '')
OLD_ROOT_NAME=parent.OLD_ROOT_NAME
PREDECESSOR_ROOT=parent.BASE_ROOT+'-corrected'
PREPARATION_FIRST=1795527315
FIRST,PREP_END,DEADLINE=parent.FIRST,1795541400,parent.DEADLINE
AUTO_END=DEADLINE
TOKEN=hashlib.sha256(b'F4-SINGLE-SUCCESSOR-20261124-ONE-FIFTH-HOLD').hexdigest()
PREP=dict(parent.PREP)
PRICING_PREP={k:parent.PRICING_PREP[k]+PREP[k] for k in PREP}
def _add(old):
    return {k:v+(PREP[k] if k in ('cpu_millis','read_bytes','output_bytes') else 0) for k,v in old.items()}
INCLUSIVE,NEW,CAPS=map(_add,(parent.INCLUSIVE,parent.NEW,parent.CAPS))
FINITE_CAPS,WHOLE_CAPS=map(_add,(parent.FINITE_CAPS,parent.WHOLE_CAPS))
STAGE_CAP=tuple(v+PREP[k] for k,v in zip(('cpu_millis','read_bytes','output_bytes'),parent.STAGE_CAP))
FINITE_READ_CAP,WHOLE_READ_CAP=FINITE_CAPS['read_bytes'],WHOLE_CAPS['read_bytes']
MANIFEST=parent.MANIFEST
DAY_CAPS=dict(daily.CAPS)
DATED_CAPS={k:dict(v) for k,v in parent.DATED_CAPS.items()}
_WITNESSES=OrderedDict()

def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY) in (c.SINGLE_NAME,c.SINGLE_CORRECTED_NAME)
def shared_day_policy(historical):
    # Authenticate the SAME dated grant; the ordinary default is deliberately
    # smaller, per the card. It must never inherit the old broad default.
    f.require(DATED_CAPS==historical.DATED_CAPS and DAY_CAPS==daily.CAPS,
        'F4SINGLE_SAME_DATED_GRANT_ORDINARY_DEFAULT')
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())
def clock(now,*,initial=False):
    f.require(type(now) in (int,float) and PREPARATION_FIRST<=now<PREP_END,'F4SINGLE_FIXED_PREP_CLOCK')

def plan():
    value=parent.plan()
    actions={k:dict(v) for k,v in value['actions'].items()}
    for name,row in actions.items():
        if name.endswith('_finite'):row['wall_seconds']=900
        if name.endswith('_ongoing'):row['wall_seconds']=1200
    total={k:sum(v[k] for v in actions.values()) for k in ('cpu_millis','read_bytes','output_bytes')}
    f.require(sum(v['wall_seconds'] for v in actions.values())==13200
        and all(total[k]<=PREP[k] for k in total),'F4SINGLE_FULL_TWO_ENVELOPE_FIT')
    return dict(actions=actions,full_upper_total=total,prep_cap=PREP,full_wall_upper_seconds=13200,
        original_first_epoch=FIRST,first_preparation_epoch=PREPARATION_FIRST,
        prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,old_costs_reset=False)

def remaining(now,*,native=4,finite_profile=True,ongoing=True,prep=False):
    # Full unconsumed pair/correction and control bounds, not measured fast time.
    return max(0,native)*660+(1800 if finite_profile else 0)+(2400 if ongoing else 0)+3660
def action_key(name):
    candidate=2 if os.environ.get(c.KEY)==c.SINGLE_CORRECTED_NAME else 1
    return 'window%d_%s'%(candidate,name) if name in (
        'freeze_a','freeze_b','native_a','native_b','finite','ongoing','create') else name
def prep_roots():return (*parent.prep_roots(),c.CONTROL/BASE_ROOT,c.CONTROL/(BASE_ROOT+'-corrected'))
def memory_first(root):return root/'memory-wait-first.json'

def predecessor(db):
    body,pin=parent._record(db,parent.TABLE);parent.validate(body)
    f.require(body['parent_sha256']==parent.predecessor(db),'F4SINGLE_AUTHENTIC_OLD_ANCESTRY')
    correction,cpin=parent._record(db,parent.CORRECTION_TABLE)
    f.require(correction['parent_sha256']==pin and correction['provider_requests']==0
        and correction['market_started'] is False,'F4SINGLE_RETAIN_OLD_CORRECTIVE_WITNESS')
    return pin,cpin

def expected():
    return dict(schema='HMD_F4_SINGLE_SUCCESSOR_COMPLETION_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,clock_owner=CLOCK_OWNER,binding=parent.BINDING,first_epoch=FIRST,
        first_preparation_epoch=PREPARATION_FIRST,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST,token=TOKEN,prep_cap=PREP,composite_prep=PRICING_PREP,
        inclusive_caps=INCLUSIVE,finite_caps=FINITE_CAPS,whole_caps=WHOLE_CAPS,stage_caps=list(STAGE_CAP),
        native_numbers=[112,113,114,115],max_native=27,max_matching=22,max_create=10,max_containers=62,
        ordinary_day_caps=DAY_CAPS,dated_caps={str(k):v for k,v in DATED_CAPS.items()},
        plan_sha256=hashlib.sha256(f.encoded(plan())).hexdigest(),old_costs_reset=False)

def validate(body):
    want=expected();extra={'parent_sha256','corrective_sha256','source_commit','source_sha256','retained_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4SINGLE_EXACT_APPROVED_AUTHORITY')
    for key in extra-{'source_commit'}:f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(x in '0123456789abcdef' for x in body['source_commit']),'F4SINGLE_COMMITTED_SOURCE')
    return body

def authority(db):
    f.require(selected(),'F4SINGLE_EXPLICIT_CONTEXT')
    body,pin=parent._record(db,TABLE);validate(body)
    f.require((body['parent_sha256'],body['corrective_sha256'])==predecessor(db),
        'F4SINGLE_NO_ANCESTRY_REPLACEMENT')
    if os.environ.get(c.KEY)==c.SINGLE_CORRECTED_NAME:
        correction,_=parent._record(db,CORRECTION_TABLE)
        f.require(correction['parent_sha256']==pin and correction['provider_requests']==0
            and correction['market_started'] is False,'F4SINGLE_ONLY_PRE_NETWORK_CORRECTION')
        body=dict(body,source_commit=correction['source_commit'],source_sha256=correction['source_sha256'])
    else:f.require(not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(CORRECTION_TABLE,)).fetchone(),
        'F4SINGLE_INITIAL_RETIRED')
    return body,pin

def runtime_binding(db,receipt):
    """Correction receipt is a witness, not a second complete authority body.

    Join its EXACT immutable row to the authenticated original authority;
    never add fields to, rewrite, or trust a projected local receipt.
    """
    body,_=authority(db)
    table=CORRECTION_TABLE if os.environ.get(c.KEY)==c.SINGLE_CORRECTED_NAME else TABLE
    witness,pin=parent._record(db,table)
    f.require(receipt==dict(authority=witness,sha256=pin),'F4SINGLE_RUNTIME_EXACT_WITNESS')
    return body['binding']

def authenticated_deadline(db):
    tables=(parent.TABLE,parent.CORRECTION_TABLE,TABLE)+(
        (CORRECTION_TABLE,) if os.environ.get(c.KEY)==c.SINGLE_CORRECTED_NAME else ())
    records=tuple((t,parent._record(db,t)[1]) for t in tables)
    old=_WITNESSES.get(db);stamp=time.monotonic()
    if old is not None:f.require(old[0]==records and stamp>=old[2],'F4SINGLE_NO_AUTO_REPIN')
    if old is None or stamp-old[1]>=15:
        authority(db)
        if old is None and len(_WITNESSES)>=4:_WITNESSES.popitem(last=False)
        checked=stamp
    else:checked=old[1]
    _WITNESSES[db]=(records,checked,stamp);_WITNESSES.move_to_end(db)
    return DEADLINE

def old_caps():return dict(parent.old_caps(),**{parent.TOKEN:parent.PREP})
def hold_rows(db,*,include_new=True,settled=False):
    caps=old_caps()
    if include_new:caps[TOKEN]=PREP
    rows=db.execute('SELECT token,stage,kind,reserved,actual,gets,response,state FROM reservations '
        'WHERE token IN ('+','.join('?' for _ in caps)+')',tuple(caps)).fetchall()
    f.require(len(rows)==len(caps),'F4SINGLE_EXACT_FIVE_HOLDS')
    for token,stage,kind,reserved,actual,gets,response,state in rows:
        cap=caps[token]
        f.require((stage,kind)==('F4','PREP') and json.loads(reserved)==cap
            and type(gets) is int and 0<=gets<=cap['requests'] and 0<=response<=cap['response_bytes'],
            'F4SINGLE_EXACT_HOLD_CAPS_COUNTERS')
        f.require((state=='PASS' and json.loads(actual)==dict(cap,requests=gets,response_bytes=response))
            if settled else (state=='PENDING' and actual is None),'F4SINGLE_HOLD_STATE_NO_REFUND')
    bytoken={r[0]:r for r in rows}
    f.require(bytoken[parent.TOKEN][5:7]==(20,99425)
        and bytoken[parent.parent.TOKEN][5:7]==(20,99325),'F4SINGLE_RETAIN_BOTH_CONSUMED_RENEWALS')
    pending={v[0] for v in db.execute("SELECT token FROM reservations WHERE state='PENDING'")}
    f.require(not pending if settled else pending==set(caps),'F4SINGLE_NO_UNKNOWN_PENDING')
    return rows

def install(db,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000)
    with f.transaction(db):
        f.require(selected() and not exists(db),'F4SINGLE_ONE_NEW_AUTHORITY')
        hold_rows(db,include_new=False)
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        old,correction=predecessor(db)
        body=validate(dict(expected(),parent_sha256=old,corrective_sha256=correction,
            source_commit=source_commit,source_sha256=source_sha256,retained_sha256=retained_sha256))
        pin=immutable_record(db,TABLE,body);f._meta(db,parent.BINDING,now_ms)
        f.require(db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()==before,
            'F4SINGLE_NO_OLD_ROW_EDITS')
    return dict(authority=body,sha256=pin)

def pending(db,*,now_ms):
    value=authority(db);f._meta(db,parent.BINDING,now_ms);clock(now_ms/1000);hold_rows(db)
    return value
def permits_extra_hold(db,*,token,stage,kind,budget,source_sha,now_ms):
    if not selected() or not exists(db) or (token,stage,kind)!=(TOKEN,'F4','PREP'):return False
    body,_=authority(db);clock(now_ms/1000);hold_rows(db,include_new=False)
    f.require(budget==PREP and source_sha==body['source_sha256'],'F4SINGLE_ONE_ADDITIVE_HOLD')
    return True
def prep_holds(db):
    authority(db);rows=hold_rows(db)
    f.require(next(r for r in rows if r[0]==TOKEN)[5]==20,'F4SINGLE_NEW_RENEWAL_COMPLETE')
    caps=dict(old_caps(),**{TOKEN:PREP})
    return tuple((r[0],dict(caps[r[0]],requests=r[5],response_bytes=r[6])) for r in rows)
def permits_successor(db,*,token,stage,kind,previous):
    if not selected() or (token,stage,kind)!=(parent.WORKER_TOKEN,'F4','WORKER') or not exists(db):return False
    authority(db);f.require([tuple(r) for r in previous]==parent.OLD_HISTORY,'F4SINGLE_OLD_MARKET_HISTORY')
    hold_rows(db,settled=True);return True
def effective_caps(db,previous):
    if selected() and exists(db):authority(db);return dict(FINITE_CAPS)
    return previous
def effective_stages(db,previous):
    if selected() and exists(db):authority(db);return dict(previous,F4=STAGE_CAP)
    return previous

def install_correction(db,*,source_commit,source_sha256,failed_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    f.require(os.environ.get(c.KEY)==c.SINGLE_CORRECTED_NAME,'F4SINGLE_ONE_CORRECTIVE_CONTEXT')
    clock(now_ms/1000)
    with f.transaction(db):
        body,pin=parent._record(db,TABLE);validate(body);hold_rows(db)
        f.require((body['parent_sha256'],body['corrective_sha256'])==predecessor(db)
            and not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(CORRECTION_TABLE,)).fetchone(),
            'F4SINGLE_NO_SECOND_CORRECTION')
        f.require(db.execute('SELECT gets,response FROM reservations WHERE token=?',(TOKEN,)).fetchone()==(0,0)
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(parent.WORKER_TOKEN,)).fetchone(),
            'F4SINGLE_BEFORE_NETWORK_AND_MARKET')
        for pinvalue in (source_sha256,failed_sha256):f.digest(pinvalue)
        f.require(type(source_commit) is str and len(source_commit)==40
            and all(x in '0123456789abcdef' for x in source_commit),'F4SINGLE_CORRECTIVE_COMMIT')
        value=dict(parent_sha256=pin,source_commit=source_commit,source_sha256=source_sha256,
            failed_sha256=failed_sha256,provider_requests=0,market_started=False,now_ms=now_ms)
        digest=immutable_record(db,CORRECTION_TABLE,value)
    return dict(authority=value,sha256=digest)
