"""Explicit CALENDAR/WINDOW-COMPLETE successor, original financial generation.

No import IO. Old consumed renewal and failed CREATE/calendar remain immutable.
Only this named context can use its one additive hold and later deadline.
"""
import hashlib
import json
import os
from collections import OrderedDict
import time
from tools.okx_overnight import f4bootstrap_night as parent,f4r_context as c,f_finish_budget as f

DOC='OKX_F4_CALENDAR_AND_WINDOW_COMPLETION_20261124.md'
EXECUTION_DOC='OKX_F4_CALENDAR_WINDOW_EXECUTION_20261124.md'
CARD_COMMIT='ee0fc83'
PROPOSAL='a4868a8e63bd79c6b01c35e02604d2a5963a8aae091bf14fbcb425f8c49fc59a'
OWNER='Duyệt F4 CALENDAR/WINDOW-COMPLETE đúng card'
TABLE='f4_calendar_window_complete_20261124'
CORRECTION_TABLE=TABLE+'_correction'
BASE_ROOT='f4-calendar-window-20261124-v1'
ROOT_NAME=BASE_ROOT+('-corrected' if os.environ.get(c.KEY)==c.WINDOW_CORRECTED_NAME else '')
OLD_ROOT_NAME=parent.OLD_ROOT_NAME
PREPARATION_FIRST=1795495463
FIRST,PREP_END,DEADLINE=parent.FIRST,parent.PREP_END,1795579200
AUTO_END=DEADLINE
TOKEN=hashlib.sha256(b'F4-CALENDAR-WINDOW-COMPLETE-20261124-ONE-SUPPLEMENT').hexdigest()
PREP=f.costs(cpu_millis=6000000,read_bytes=128*f.GIB,output_bytes=4*f.GIB,
    requests=20,response_bytes=16*1024**2)
PRICING_PREP={k:parent.PRICING_PREP[k]+PREP[k] for k in PREP}
# Network ceilings are NOT raised, although the new hold contains20GET.
def _add(old):return {k:v+(PREP[k] if k in ('cpu_millis','read_bytes','output_bytes') else 0)
    for k,v in old.items()}
INCLUSIVE,NEW,CAPS=map(_add,(parent.INCLUSIVE,parent.NEW,parent.CAPS))
FINITE_CAPS,WHOLE_CAPS=map(_add,(parent.FINITE_CAPS,parent.WHOLE_CAPS))
STAGE_CAP=tuple(v+PREP[k] for k,v in zip(('cpu_millis','read_bytes','output_bytes'),parent.STAGE_CAP))
FINITE_READ_CAP,WHOLE_READ_CAP=FINITE_CAPS['read_bytes'],WHOLE_CAPS['read_bytes']
MANIFEST='394e6077f14d1ab7ddba88cc346d256c2b7f8b6fa518c74d4d7e90219fcaa55e'
OLD_STOP='f81ca3ab340ab6f3d1fae0c0055a3df40240943fb4ffc9a65949cb36dcfd026a'
CALENDAR_STOP='2879b8bdb49fc1dfee69e262b9eb2213d52c106b4feb13289431f439ffe7fe77'
_WITNESSES=OrderedDict()

def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY) in c.WINDOW_CONTEXTS
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())
def clock(now,*,initial=False):
    f.require(type(now) in (int,float) and FIRST<=now<PREP_END,'F4WINDOW_FIXED_PREP_CLOCK')
    if initial:f.require(now+14400<PREP_END,'F4WINDOW_FOUR_HOUR_PREP_ADMISSION')

def remaining(now,*,native=4,finite_profile=True,ongoing=True,prep=False):
    return max(0,native)*660+(3660 if finite_profile else 0)+(4860 if ongoing else 0)+6180

def plan():
    from tools.okx_overnight.f4prep_closeout_control import action
    g,m=f.GIB,1024**2
    one=dict(freeze_a=action(60,256*m,16*m,180),freeze_b=action(60,256*m,16*m,180),
        native_a=action(315,5*g//2,128*m,660),native_b=action(315,5*g//2,128*m,660),
        finite=action(630,16*g+64*m,392*m,1830),ongoing=action(930,24*g+64*m,392*m,2430),
        create=action(20,128*m,4*m,60))
    actions=dict(planning=action(600,4*g,128*m,1800),bootstrap=action(100,g,32*m,180),
        renewal_config=action(60,512*m,16*m,180),renewal=action(100,64*m,32*m,300),
        whole_fit_prepare=action(60,2*g,64*m,180),calendar=action(60,g,32*m,180),
        host_wait=action(30,128*m,8*m,1800),
        closeout=action(300,2*g,64*m,900))
    for candidate in (1,2):
        for name,row in one.items():actions['window%d_%s'%(candidate,name)]=row
    total={k:sum(v[k] for v in actions.values()) for k in ('cpu_millis','read_bytes','output_bytes')}
    f.require(all(v<=PREP[k] for k,v in total.items()),'F4WINDOW_BOTH_ENVELOPES_FULL_FIT')
    return dict(actions=actions,full_upper_total=total,prep_cap=PREP,
        original_first_epoch=FIRST,first_preparation_epoch=PREPARATION_FIRST,
        prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,old_costs_reset=False)

def action_key(name):
    return ('window%d_'%(2 if os.environ.get(c.KEY)==c.WINDOW_CORRECTED_NAME else 1)+name
        if name in ('freeze_a','freeze_b','native_a','native_b','finite','ongoing','create') else name)
def prep_roots():return (*parent.prep_roots(),c.CONTROL/BASE_ROOT,c.CONTROL/(BASE_ROOT+'-corrected'))
def memory_first(root):return root/'memory-wait-first.json'

def _record(db,table):
    rows=db.execute('SELECT body,sha256 FROM '+table).fetchall()
    f.require(len(rows)==1,'F4WINDOW_ONE_IMMUTABLE_WITNESS')
    raw,pin=rows[0]
    f.require(type(raw) is str and len(raw.encode())<=65536
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4WINDOW_WITNESS_HASH')
    return json.loads(raw),pin

def predecessor(db):
    body,pin=_record(db,parent.TABLE);parent.validate(body)
    old,corrective=parent.predecessor(db)
    f.require((body['parent_sha256'],body['corrective_sha256'])==(old,corrective),
        'F4WINDOW_AUTHENTIC_OLD_NIGHT_ANCESTRY')
    return pin

def expected():
    return dict(schema='HMD_F4_CALENDAR_WINDOW_COMPLETE_V1',owner_approval=OWNER,
        proposal_sha256=PROPOSAL,binding=parent.BINDING,first_epoch=FIRST,
        first_preparation_epoch=PREPARATION_FIRST,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST,token=TOKEN,prep_cap=PREP,composite_prep=PRICING_PREP,
        inclusive_caps=INCLUSIVE,finite_caps=FINITE_CAPS,whole_caps=WHOLE_CAPS,
        stage_caps=list(STAGE_CAP),native_numbers=[108,109,110,111],source_candidates=[9,10],
        max_native=23,max_matching=18,max_create=8,max_containers=52,
        failed_create_sha256=OLD_STOP,calendar_stop_sha256=CALENDAR_STOP,
        old_costs_reset=False,plan_sha256=hashlib.sha256(f.encoded(plan())).hexdigest())

def validate(body):
    want=expected();extra={'parent_sha256','source_commit','source_sha256','retained_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4WINDOW_EXACT_APPROVED_AUTHORITY')
    for key in extra-{'source_commit'}:f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(x in '0123456789abcdef' for x in body['source_commit']),'F4WINDOW_COMMITTED_SOURCE')
    return body

def authority(db):
    f.require(selected(),'F4WINDOW_EXPLICIT_CONTEXT')
    body,pin=_record(db,TABLE);validate(body)
    f.require(body['parent_sha256']==predecessor(db),'F4WINDOW_EXACT_PREDECESSOR')
    if os.environ.get(c.KEY)==c.WINDOW_CORRECTED_NAME:
        correction,_=_record(db,CORRECTION_TABLE)
        f.require(correction['parent_sha256']==pin and correction['provider_requests']==0
            and correction['market_started'] is False,'F4WINDOW_PRE_MARKET_CORRECTION_ONLY')
        body=dict(body,source_commit=correction['source_commit'],source_sha256=correction['source_sha256'])
    else:f.require(not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(CORRECTION_TABLE,)).fetchone(),
        'F4WINDOW_INITIAL_RETIRED')
    return body,pin

def authenticated_deadline(db):
    # Live financial stop/backdated-clock checks remain in f._meta on EVERY call.
    tables=(parent.TABLE,TABLE)+((CORRECTION_TABLE,) if os.environ.get(c.KEY)==c.WINDOW_CORRECTED_NAME else ())
    records=tuple((table,_record(db,table)[1]) for table in tables)
    old=_WITNESSES.get(db);now=time.monotonic()
    if old is not None:f.require(old[0]==records and now>=old[2],'F4WINDOW_NO_AUTO_REPIN')
    if old is None or now-old[1]>=15:
        authority(db)
        if old is None and len(_WITNESSES)>=4:_WITNESSES.popitem(last=False)
        stamp=now
    else:stamp=old[1]
    _WITNESSES[db]=(records,stamp,now);_WITNESSES.move_to_end(db)
    return DEADLINE

def old_caps():return {parent.parent.parent.TOKEN:parent.parent.parent.PREP,
    parent.parent.parent.EXTRA_TOKEN:parent.parent.parent.EXTRA,parent.parent.EXTRA_TOKEN:parent.parent.EXTRA}

def hold_rows(db,*,include_new=True,settled=False):
    caps=old_caps()
    if include_new:caps[TOKEN]=PREP
    rows=db.execute('SELECT token,stage,kind,reserved,actual,gets,response,state FROM reservations '
        'WHERE token IN ('+','.join('?' for _ in caps)+')',tuple(caps)).fetchall()
    f.require(len(rows)==len(caps),'F4WINDOW_EXACT_FOUR_HOLDS')
    for token,stage,kind,reserved,actual,gets,response,state in rows:
        cap=caps[token]
        f.require((stage,kind)==('F4','PREP') and json.loads(reserved)==cap
            and type(gets) is int and 0<=gets<=cap['requests'] and 0<=response<=cap['response_bytes'],
            'F4WINDOW_EXACT_HOLD_CAPS_COUNTERS')
        f.require((state=='PASS' and json.loads(actual)==dict(cap,requests=gets,response_bytes=response))
            if settled else (state=='PENDING' and actual is None),'F4WINDOW_HOLD_STATE_NO_REFUND')
    original=next(v for v in rows if v[0]==parent.TOKEN)
    f.require(original[5:7]==(20,99325),'F4WINDOW_RETAIN_CONSUMED_OLD_RENEWAL')
    pending={v[0] for v in db.execute("SELECT token FROM reservations WHERE state='PENDING'")}
    f.require(not pending if settled else pending==set(caps),'F4WINDOW_NO_UNKNOWN_PENDING')
    return rows

def install(db,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000,initial=True)
    with f.transaction(db):
        f.require(selected() and not exists(db),'F4WINDOW_ONE_NEW_AUTHORITY')
        hold_rows(db,include_new=False)
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body=validate(dict(expected(),parent_sha256=predecessor(db),source_commit=source_commit,
            source_sha256=source_sha256,retained_sha256=retained_sha256))
        pin=immutable_record(db,TABLE,body);f._meta(db,parent.BINDING,now_ms)
        f.require(db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()==before,
            'F4WINDOW_NO_OLD_ROW_EDITS')
    return dict(authority=body,sha256=pin)

def pending(db,*,now_ms):
    value=authority(db);f._meta(db,parent.BINDING,now_ms);clock(now_ms/1000)
    hold_rows(db);return value

def permits_extra_hold(db,*,token,stage,kind,budget,source_sha,now_ms):
    if not selected() or not exists(db) or (token,stage,kind)!=(TOKEN,'F4','PREP'):return False
    body,_=authority(db);clock(now_ms/1000,initial=True);hold_rows(db,include_new=False)
    f.require(budget==PREP and source_sha==body['source_sha256'],'F4WINDOW_ONE_EXACT_ADDITIVE_HOLD')
    return True

def prep_holds(db):
    authority(db);rows=hold_rows(db)
    f.require(next(v for v in rows if v[0]==TOKEN)[5]==20,'F4WINDOW_NEW_RENEWAL_MUST_COMPLETE')
    caps=dict(old_caps(),**{TOKEN:PREP})
    return tuple((v[0],dict(caps[v[0]],requests=v[5],response_bytes=v[6])) for v in rows)

def permits_successor(db,*,token,stage,kind,previous):
    if not selected() or (token,stage,kind)!=(parent.WORKER_TOKEN,'F4','WORKER') or not exists(db):return False
    authority(db);f.require([tuple(v) for v in previous]==parent.OLD_HISTORY,'F4WINDOW_OLD_MARKET_HISTORY_RETAINED')
    hold_rows(db,settled=True);return True

def effective_caps(db,previous):
    old=parent.parent.parent.effective_caps(db,previous)
    if selected() and exists(db):authority(db);return dict(FINITE_CAPS)
    return old
def effective_stages(db,previous):
    old=parent.parent.parent.effective_stages(db,previous)
    if selected() and exists(db):authority(db);return dict(old,F4=STAGE_CAP)
    return old

def install_correction(db,*,source_commit,source_sha256,failed_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    f.require(os.environ.get(c.KEY)==c.WINDOW_CORRECTED_NAME,'F4WINDOW_ONE_CORRECTIVE_CONTEXT')
    clock(now_ms/1000)
    with f.transaction(db):
        body,pin=_record(db,TABLE);validate(body);hold_rows(db)
        f.require(body['parent_sha256']==predecessor(db) and not db.execute(
            'SELECT 1 FROM sqlite_master WHERE name=?',(CORRECTION_TABLE,)).fetchone(),
            'F4WINDOW_NO_SECOND_TECHNICAL_CORRECTION')
        row=db.execute('SELECT gets,response FROM reservations WHERE token=?',(TOKEN,)).fetchone()
        f.require(row==(0,0) and not db.execute('SELECT 1 FROM reservations WHERE token=?',
            (parent.WORKER_TOKEN,)).fetchone(),'F4WINDOW_CORRECTION_BEFORE_ANY_NEW_NETWORK_OR_MARKET')
        for value in (source_sha256,failed_sha256):f.digest(value)
        f.require(type(source_commit) is str and len(source_commit)==40
            and all(x in '0123456789abcdef' for x in source_commit),'F4WINDOW_CORRECTIVE_SOURCE_COMMIT')
        value=dict(parent_sha256=pin,source_commit=source_commit,source_sha256=source_sha256,
            failed_sha256=failed_sha256,provider_requests=0,market_started=False,now_ms=now_ms)
        digest=immutable_record(db,CORRECTION_TABLE,value)
    return dict(authority=value,sha256=digest)

def bridge(old_raw,new_raw):
    from tools.okx_overnight import f4_daily_audit as audit,f4full_manifest as metadata
    middle=metadata.strict(new_raw)
    middle['updated_at']='2026-11-23T01:11:50+00:00'
    middle['datasets'][5]['audit_sha256']=audit.NEW_AUDIT
    raw=json.dumps(middle,indent=2,sort_keys=True).encode()
    matches=[v for v in (raw,raw+b'\n') if metadata.sha(v)==parent.MANIFEST]
    f.require(len(matches)==1 and metadata.sha(new_raw)==MANIFEST,'F4WINDOW_EXACT_TWO_LEAF_HANDOFF')
    parent.bridge(old_raw,matches[0])
    return metadata.compare(old_raw,new_raw,old_pin=metadata.sha(old_raw),new_pin=MANIFEST)
