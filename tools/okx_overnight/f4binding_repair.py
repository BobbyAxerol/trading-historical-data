"""One approved pre-native pin successor; no sixth hold or correction rights."""
import hashlib
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f4single_successor as parent,f4r_context as c,f_finish_budget as f

DOC='OKX_F4_PRE_NATIVE_BINDING_REPAIR_PROPOSAL_20261124.md'
EXECUTION_DOC='OKX_F4_PRE_NATIVE_BINDING_REPAIR_EXECUTION_20261124.md'
CARD_COMMIT='8c83897'
PROPOSAL='5df8a9a212f079990fa25677ffd054d972f27e858143894698a81200b86483ce'
OWNER='Duyệt hết'
TABLE='f4_pre_native_binding_repair_20261124'
ROOT_NAME='f4-pre-native-binding-repair-20261124-v1'
PREPARATION_FIRST=parent.PREPARATION_FIRST
REPAIR_FIRST=1795530988
CLOCK_DOC='OKX_F4_BINDING_CLOCK_AMENDMENT_20261124.md'
CLOCK_COMMIT='a29f0e2'
CLOCK_SHA256='b7e7077c6a942a0c45028b5e049d5e1741da26e44b626f0518369fc33857258a'
CLOCK_OWNER='Làm luôn di'
CLOCK_WORK_FIRST=1795534841
SOURCE_PREP_END=CLOCK_WORK_FIRST+1800
PREP_END,DEADLINE=1795546800,1795665600
AUTO_END=DEADLINE
CORRECTED_ROOT=parent.BASE_ROOT+'-corrected'
CORRECTED_RECEIPT='c056610bc989f68042f10fe59398ec1ab5c9b0a08c46aea5f3d6ae4457eaef13'
FORFEITED_ZIP='cbc3a22e27e357a4f49ea3afeea5c848e0aa3af045f1155729ac6a40815122d3'
FORFEITED_CONFIG='7f8e38384f2d59c3aba0b93ad398822ba6ebddbf201b6b3ca5fa1feb7bd2f40c'
_WITNESSES=OrderedDict()

def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY)==c.BINDING_NAME
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())
def clock(now,*,initial=False):
    f.require(type(now) in (int,float) and PREPARATION_FIRST<=now<PREP_END,
        'F4BIND_OWNER_AMENDED_FIXED_PREP_CLOCK')

def plan():
    """FULL posted upper, including failed preparations; never measured refunds."""
    from tools.okx_overnight.f4prep_closeout_control import action
    old=parent.plan()['actions'];g,m=f.GIB,1024**2
    retained=dict(planning=dict(old['planning']),initial_bootstrap=dict(old['bootstrap']),
        corrective_bootstrap=dict(old['bootstrap']),initial_freeze=dict(old['window1_freeze_a']),
        corrective_freeze=dict(old['window2_freeze_a']),stopped_memory_wait=dict(old['host_wait']),
        binding_planning=dict(old['planning']),binding_slot_wait=dict(old['host_wait']))
    actions={k:dict(old[k]) for k in ('planning','bootstrap','renewal_config','renewal',
        'whole_fit_prepare','calendar','host_wait','closeout')}
    for name in ('freeze_a','freeze_b','native_a','native_b','finite','ongoing','create'):
        actions['binding_'+name]=dict(old['window2_'+name])
    total={k:sum(v[k] for v in (*retained.values(),*actions.values()))
        for k in ('cpu_millis','read_bytes','output_bytes')}
    f.require(all(v<=parent.PREP[k] for k,v in total.items()),'F4BIND_FULL_RETAINED_PLUS_REMAINING_FIT')
    return dict(retained_posted=retained,actions=actions,full_upper_total=total,prep_cap=parent.PREP,
        full_wall_upper_seconds=sum(v['wall_seconds'] for v in actions.values()),
        original_first_epoch=parent.FIRST,first_preparation_epoch=PREPARATION_FIRST,
        repair_first_epoch=REPAIR_FIRST,source_prep_end_epoch=SOURCE_PREP_END,
        clock_work_first_epoch=CLOCK_WORK_FIRST,clock_amendment_sha256=CLOCK_SHA256,
        prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        same_five_holds=True,new_holds=0,old_costs_reset=False)

def remaining(now,*,native=2,finite_profile=True,ongoing=True,prep=False):
    # Both freezes/control/idle/closeout remain fully priced, even after PASS.
    return max(0,native)*660+(900 if finite_profile else 0)+(1200 if ongoing else 0)+4140
def action_key(name):
    return 'binding_'+name if name in ('freeze_a','freeze_b','native_a','native_b','finite','ongoing','create') else name
def prep_roots():return (*parent.prep_roots(),c.CONTROL/ROOT_NAME)

def predecessor(db):
    body,pin=parent.parent._record(db,parent.TABLE);parent.validate(body)
    f.require((body['parent_sha256'],body['corrective_sha256'])==parent.predecessor(db),
        'F4BIND_AUTHENTIC_SINGLE_ANCESTRY')
    correction,cpin=parent.parent._record(db,parent.CORRECTION_TABLE)
    f.require(correction['parent_sha256']==pin and correction['provider_requests']==0
        and correction['market_started'] is False,'F4BIND_AUTHENTIC_CONSUMED_CORRECTION')
    return body,pin,cpin

def expected():
    return dict(schema='HMD_F4_PRE_NATIVE_BINDING_REPAIR_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=parent.BINDING,first_epoch=parent.FIRST,
        first_preparation_epoch=PREPARATION_FIRST,repair_first_epoch=REPAIR_FIRST,
        clock_owner=CLOCK_OWNER,clock_amendment_sha256=CLOCK_SHA256,
        clock_work_first_epoch=CLOCK_WORK_FIRST,source_prep_end_epoch=SOURCE_PREP_END,
        prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,manifest_sha256=parent.MANIFEST,
        token=parent.TOKEN,prep_cap=parent.PREP,composite_prep=parent.PRICING_PREP,
        inclusive_caps=parent.INCLUSIVE,finite_caps=parent.FINITE_CAPS,whole_caps=parent.WHOLE_CAPS,
        stage_caps=list(parent.STAGE_CAP),native_numbers=[116,117],forfeited_native_numbers=[114,115],
        max_native=27,max_matching=22,max_create=10,max_containers=62,max_corrections=0,
        ordinary_day_caps=parent.DAY_CAPS,dated_caps={str(k):v for k,v in parent.DATED_CAPS.items()},
        plan_sha256=hashlib.sha256(f.encoded(plan())).hexdigest(),old_costs_reset=False)
def validate(body):
    want=expected();extra={'parent_sha256','corrective_sha256','source_commit','source_sha256','retained_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4BIND_EXACT_OWNER_CARD_NO_NEW_CAP')
    for key in extra-{'source_commit'}:f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(v in '0123456789abcdef' for v in body['source_commit']),'F4BIND_COMMITTED_SOURCE')
    return body
def authority(db):
    f.require(selected(),'F4BIND_EXPLICIT_CONTEXT')
    body,pin=parent.parent._record(db,TABLE);validate(body)
    _,base,correction=predecessor(db)
    f.require((body['parent_sha256'],body['corrective_sha256'])==(base,correction),'F4BIND_EXACT_ANCESTRY')
    return body,pin
def runtime_binding(db,receipt):
    body,pin=authority(db)
    f.require(receipt==dict(authority=body,sha256=pin),'F4BIND_EXACT_RUNTIME_WITNESS')
    return body['binding']
def authenticated_deadline(db):
    # Reuse the bounded witness cache contract; live clock/financial meters
    # are NEVER cached. Re-read exact immutable rows on every call.
    tables=(parent.parent.TABLE,parent.parent.CORRECTION_TABLE,parent.TABLE,parent.CORRECTION_TABLE,TABLE)
    records=tuple((t,parent.parent._record(db,t)[1]) for t in tables)
    old=_WITNESSES.get(db);stamp=time.monotonic()
    if old is not None:f.require(old[0]==records and stamp>=old[2],'F4BIND_NO_AUTO_REPIN')
    if old is None or stamp-old[1]>=15:
        authority(db)
        if old is None and len(_WITNESSES)>=4:_WITNESSES.popitem(last=False)
        checked=stamp
    else:checked=old[1]
    _WITNESSES[db]=(records,checked,stamp);_WITNESSES.move_to_end(db)
    return DEADLINE
def install(db,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000)
    with f.transaction(db):
        f.require(selected() and not exists(db),'F4BIND_ONE_SUCCESSOR_NO_CORRECTION')
        parent.hold_rows(db)
        f.require(db.execute('SELECT gets,response FROM reservations WHERE token=?',(parent.TOKEN,)).fetchone()==(0,0)
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(parent.WORKER_TOKEN,)).fetchone(),
            'F4BIND_UNUSED_NETWORK_AND_WORKER')
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        _,base,corrective=predecessor(db)
        body=validate(dict(expected(),parent_sha256=base,corrective_sha256=corrective,
            source_commit=source_commit,source_sha256=source_sha256,retained_sha256=retained_sha256))
        pin=immutable_record(db,TABLE,body);f._meta(db,parent.BINDING,now_ms)
        f.require(db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()==before,'F4BIND_NO_HOLD_WRITE')
    return dict(authority=body,sha256=pin)
def pending(db,*,now_ms):
    result=authority(db);f._meta(db,parent.BINDING,now_ms);clock(now_ms/1000);parent.hold_rows(db);return result
def permits_extra_hold(*args,**kwargs):return False
def prep_holds(db):
    authority(db);rows=parent.hold_rows(db)
    f.require(next(r for r in rows if r[0]==parent.TOKEN)[5]==20,'F4BIND_SAME_ONE_RENEWAL_REQUIRED')
    caps=dict(parent.old_caps(),**{parent.TOKEN:parent.PREP})
    return tuple((r[0],dict(caps[r[0]],requests=r[5],response_bytes=r[6])) for r in rows)
def permits_successor(db,*,token,stage,kind,previous):
    if not selected() or not exists(db) or (token,stage,kind)!=(parent.WORKER_TOKEN,'F4','WORKER'):return False
    authority(db);f.require([tuple(r) for r in previous]==parent.OLD_HISTORY,'F4BIND_RETAIN_FAILED_WORKER_HISTORY')
    parent.hold_rows(db,settled=True);return True
def effective_caps(db,previous):
    if selected() and exists(db):authority(db);return dict(parent.FINITE_CAPS)
    return previous
def effective_stages(db,previous):
    if selected() and exists(db):authority(db);return dict(previous,F4=parent.STAGE_CAP)
    return previous
