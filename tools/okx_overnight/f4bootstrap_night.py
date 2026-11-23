"""Owner-approved bootstrap successor; same financial holds/caps, no import IO."""
import hashlib
import json
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f4rewindow as parent,f4r_context as c,f_finish_budget as f

DOC='OKX_F4_BOOTSTRAP_NIGHT_20261124.md'
OWNER='tiếp nhé, duyệt đến 10h sáng mai, auto nhé'
TABLE='f4_bootstrap_night_20261124'
ROOT_NAME='f4-bootstrap-night-20261124-v1'
PREPARATION_FIRST=1795458274
AUTO_END=1795575600  #25Nov03:00UTC =25Nov10:00VN
_WITNESSES=OrderedDict()


def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY)==c.BOOTSTRAP_NIGHT_NAME
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())


def plan():
    from tools.okx_overnight.f4prep_closeout_control import action
    old=parent.plan();extra=dict(night_planning=action(300,f.GIB,64*1024**2,1800),
        night_bootstrap=action(100,f.GIB,32*1024**2,180),
        night_freeze_a=action(60,256*1024**2,16*1024**2,180),
        night_host_wait=action(30,128*1024**2,8*1024**2,1800),
        night_closeout=action(70,512*1024**2,16*1024**2,600))
    actions=dict(old['actions'],**extra)
    total={k:sum(v[k] for v in actions.values()) for k in old['full_upper_total']}
    f.require(total==dict(cpu_millis=15640000,read_bytes=258771779584,output_bytes=6786383872)
        and all(v<=parent.PRICING_PREP[k] for k,v in total.items()),'F4NIGHT_SAME_THREE_HOLD_FIT')
    return dict(old,actions=actions,full_upper_total=total,predecessor_plan=old,
        latest_owner_approval=OWNER,automatic_window_end=AUTO_END,new_reservations=0)


def action_key(name):return 'night_freeze_a' if name=='freeze_a' else 'rewindow2_'+name
def prep_roots():return (c.CONTROL/parent.OLD_ROOT_NAME,c.CONTROL/parent.BASE_ROOT,
    c.CONTROL/(parent.BASE_ROOT+'-corrective'),c.CONTROL/ROOT_NAME)
def memory_first(root):return root/'memory-wait-first.json'


def predecessor(db):
    _,pin=parent.authenticate(db,parent_sha256=parent.producer_witness(db))
    _,corrective=parent.correction(db,parent_sha256=pin)
    return pin,corrective


def validate(body):
    f.require(type(body) is dict and set(body)=={'schema','owner_approval','binding','parent_sha256',
        'corrective_sha256','card_sha256','source_commit','source_sha256','retained_sha256',
        'first_preparation_epoch','automatic_window_end','plan_sha256','financial_caps_changed'}
        and body['schema']=='HMD_F4_BOOTSTRAP_NIGHT_V1' and body['owner_approval']==OWNER
        and body['binding']==parent.BINDING
        and body['first_preparation_epoch']==PREPARATION_FIRST and body['automatic_window_end']==AUTO_END
        and body['plan_sha256']==hashlib.sha256(f.encoded(plan())).hexdigest()
        and body['financial_caps_changed'] is False,'F4NIGHT_EXACT_AUTHORITY')
    for key in ('parent_sha256','corrective_sha256','card_sha256','source_sha256','retained_sha256','plan_sha256'):
        f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(x in '0123456789abcdef' for x in body['source_commit']),'F4NIGHT_COMMITTED_SOURCE')
    return body


def authority(db):
    f.require(selected(),'F4NIGHT_EXPLICIT_CONTEXT')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    f.require(len(rows)==1,'F4NIGHT_ONE_WITNESS')
    raw,pin=rows[0]
    f.require(type(raw) is str and len(raw.encode())<=65536
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4NIGHT_WITNESS_HASH')
    body=validate(json.loads(raw));old,corrective=predecessor(db)
    f.require((body['parent_sha256'],body['corrective_sha256'])==(old,corrective),
        'F4NIGHT_EXACT_RETAINED_PREDECESSORS')
    return body,pin


def authenticated_deadline(db):
    tables=(parent.parent.base.TABLE,'f4_cached_witness_qualification_20261123',
        parent.parent.TABLE,parent.TABLE,parent.CORRECTION_TABLE,TABLE)
    records=[]
    for table in tables:
        rows=db.execute('SELECT body,sha256 FROM '+table).fetchall()
        f.require(len(rows)==1,'F4NIGHT_ONE_IMMUTABLE_RECORD')
        raw,pin=rows[0]
        f.require(type(raw) is str and len(raw.encode())<=65536
            and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4NIGHT_IMMUTABLE_HASH')
        records.append((raw,pin))
    records=tuple(records);now=time.monotonic();old=_WITNESSES.get(db)
    if old is not None:f.require(old[0]==records and now>=old[2],'F4NIGHT_NO_AUTO_REPIN')
    if old is None or now-old[1]>=15:
        authority(db)
        if old is None and len(_WITNESSES)>=4:_WITNESSES.popitem(last=False)
        checked=now
    else:checked=old[1]
    _WITNESSES[db]=(records,checked,now);_WITNESSES.move_to_end(db)
    return parent.DEADLINE


def install(db,*,card_sha256,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    f.require(selected(),'F4NIGHT_EXPLICIT_CONTEXT');parent.clock(now_ms/1000,initial=True)
    with f.transaction(db):
        f.require(not exists(db),'F4NIGHT_NO_SECOND_ACTIVATION')
        old,corrective=predecessor(db);rows=parent.hold_rows(db)
        f.require(all(v[4:7]==(None,0,0) for v in rows),'F4NIGHT_PRE_NETWORK_ONLY')
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body=validate(dict(schema='HMD_F4_BOOTSTRAP_NIGHT_V1',owner_approval=OWNER,binding=parent.BINDING,
            parent_sha256=old,corrective_sha256=corrective,card_sha256=card_sha256,
            source_commit=source_commit,source_sha256=source_sha256,retained_sha256=retained_sha256,
            first_preparation_epoch=PREPARATION_FIRST,automatic_window_end=AUTO_END,
            plan_sha256=hashlib.sha256(f.encoded(plan())).hexdigest(),financial_caps_changed=False))
        pin=immutable_record(db,TABLE,body);f._meta(db,parent.BINDING,now_ms)
        f.require(db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()==before,
            'F4NIGHT_NO_FINANCIAL_ROW_EDITS')
    return dict(authority=body,sha256=pin)


def pending(db,*,now_ms):
    value=authority(db);f._meta(db,parent.BINDING,now_ms);parent.clock(now_ms/1000)
    f.require(now_ms<(parent.PREP_END-60)*1000,'F4NIGHT_FIXED_PREP_END')
    parent.hold_rows(db);return value


def prep_holds(db):
    authority(db);rows=parent.hold_rows(db)
    caps={parent.parent.TOKEN:parent.parent.PREP,parent.parent.EXTRA_TOKEN:parent.parent.EXTRA,
        parent.EXTRA_TOKEN:parent.EXTRA}
    original=next(v for v in rows if v[0]==parent.TOKEN)
    f.require(original[5]==20 and 0<original[6]<=parent.PREP['response_bytes'],'F4NIGHT_ORIGINAL_RENEWAL_ONLY')
    return tuple((v[0],dict(caps[v[0]],requests=v[5],response_bytes=v[6])) for v in rows)


def permits_successor(db,*,token,stage,kind,previous):
    if not selected() or (token,stage,kind)!=(parent.WORKER_TOKEN,'F4','WORKER') or not exists(db):return False
    authority(db);f.require([tuple(v) for v in previous]==parent.OLD_HISTORY,'F4NIGHT_OLD_WORKERS_RETAINED')
    parent.hold_rows(db,settled=True);return True


def effective_caps(db,previous):
    old=parent.parent.effective_caps(db,previous)
    if selected() and exists(db):authority(db);return dict(parent.FINITE_CAPS)
    return old


def effective_stages(db,previous):
    old=parent.parent.effective_stages(db,previous)
    if selected() and exists(db):authority(db);return dict(old,F4=parent.STAGE_CAP)
    return old
