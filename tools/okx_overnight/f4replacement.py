"""One approved fixed 4h/96h window; append-only, same financial generation.

The old binding witness remains byte-identical. This module authenticates it
as an ancestor, never by selecting/impersonating its expired context.
"""
import hashlib
import json
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f4binding_repair as parent, f4r_context as c
from tools.okx_overnight import f_finish_budget as f

DOC='OKX_F4_REPLACEMENT_WINDOW_AND_METADATA_20261125.md'
EXECUTION_DOC='OKX_F4_REPLACEMENT_EXECUTION_20261125.md'
CARD_COMMIT='b4b4bc0'
PROPOSAL='fe72d5dfed08050a6bff57c7ffc79bbf917e88ff68a784f913410a391f31435a'
OWNER='Duyệt hết nhé'
TABLE='f4_replacement_window_metadata_20261125'
ROOT_NAME='f4-replacement-window-20261125-v1'
ACTIVATION_FIRST=1795590308  # First approved preparation: 25Nov07:05:08 UTC.
SOURCE_PREP_END=ACTIVATION_FIRST+3600
PREP_END=ACTIVATION_FIRST+4*3600
DEADLINE=ACTIVATION_FIRST+96*3600
AUTO_END=DEADLINE
MANIFEST='f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52'
OLD_PIN=parent.MANIFEST
OLD_AUTHORITY='2d04147edba65f70ea08b09020d3d3eef4cd5a83c002e85c245c12f1ceebc9d6'
OLD_AUDIT='8f4aab39fa8825f370f8eb2875ab559031548e8e602b65c0d89ea4eb5689584a'
OLD_UPDATED='2026-11-24T01:12:43+00:00'
NEW_AUDIT='600796b5d0d7f20dc1a0bd3715cdaebb7c631253e97dfbef28c5ce869a75222f'
MAX_HANDOFFS=5
_WITNESSES=OrderedDict()

def __getattr__(name): return getattr(parent,name)
def selected(): return os.environ.get(c.KEY)==c.REPLACEMENT_NAME
def exists(db): return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())
def clock(now,*,initial=False):
    f.require(type(now) in (int,float) and ACTIVATION_FIRST<=now<PREP_END,
        'F4REPLACE_SINGLE_FIXED_PREPARATION_WINDOW')
def plan():
    from tools.okx_overnight.f4prep_closeout_control import action
    value=parent.plan(); retained={k:dict(v) for k,v in value['retained_posted'].items()}
    actions={k:dict(v) for k,v in value['actions'].items()}
    for key,old in (('consumed_binding_freeze','binding_freeze_a'),
                    ('failed_native116','binding_native_a'),('consumed_binding_bootstrap','bootstrap'),
                    ('consumed_binding_memory','host_wait')):
        retained[key]=dict(actions[old])
    actions['replacement_source']=action(200,2*f.GIB,64*1024**2,3600)
    actions['metadata_handoffs']=action(10,80*1024**2,80*1024**2,50)
    total={k:sum(v[k] for v in (*retained.values(),*actions.values()))
        for k in ('cpu_millis','read_bytes','output_bytes')}
    f.require(total==dict(cpu_millis=5935000,read_bytes=78534148096,output_bytes=2252341248)
        and all(v<=parent.PREP[k] for k,v in total.items()),'F4REPLACE_EXACT_COMPLETE_RETAINED_PRICE')
    return dict(value,retained_posted=retained,actions=actions,full_upper_total=total,
        full_wall_upper_seconds=sum(v['wall_seconds'] for v in actions.values()),
        activation_first_epoch=ACTIVATION_FIRST,source_prep_end_epoch=SOURCE_PREP_END,
        prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,remaining_wall_upper_seconds=11210)
def remaining(now,*,native=2,finite_profile=True,ongoing=True,prep=False):
    return parent.remaining(now,native=native,finite_profile=finite_profile,ongoing=ongoing,prep=prep)+50
def action_key(name): return parent.action_key(name)
def prep_roots(): return (*parent.prep_roots(),c.CONTROL/ROOT_NAME)
def predecessor(db):
    body,pin=parent.parent.parent._record(db,parent.TABLE);parent.validate(body)
    _,base,correction=parent.predecessor(db)
    f.require(pin==OLD_AUTHORITY and (body['parent_sha256'],body['corrective_sha256'])==(base,correction),
        'F4REPLACE_EXACT_UNMODIFIED_BINDING_ANCESTRY')
    return pin
def expected():
    return dict(schema='HMD_F4_REPLACEMENT_WINDOW_METADATA_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=parent.BINDING,first_epoch=parent.FIRST,
        first_preparation_epoch=parent.PREPARATION_FIRST,activation_first_epoch=ACTIVATION_FIRST,
        source_prep_end_epoch=SOURCE_PREP_END,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST,previous_manifest_sha256=OLD_PIN,max_metadata_handoffs=MAX_HANDOFFS,
        token=parent.TOKEN,prep_cap=parent.PREP,composite_prep=parent.PRICING_PREP,
        inclusive_caps=parent.INCLUSIVE,finite_caps=parent.FINITE_CAPS,whole_caps=parent.WHOLE_CAPS,
        stage_caps=list(parent.STAGE_CAP),native_numbers=[118,119],forfeited_native_numbers=[117],
        max_native=27,max_matching=22,max_create=10,max_containers=62,max_corrections=0,
        ordinary_day_caps=parent.DAY_CAPS,dated_caps={str(k):v for k,v in parent.DATED_CAPS.items()},
        plan_sha256=hashlib.sha256(f.encoded(plan())).hexdigest(),old_costs_reset=False)
def validate(body):
    want=expected();extra={'parent_sha256','source_commit','source_sha256','retained_sha256','metadata_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4REPLACE_EXACT_APPROVED_CARD')
    for key in extra-{'source_commit'}: f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(v in '0123456789abcdef' for v in body['source_commit']),'F4REPLACE_COMMITTED_SOURCE')
    return body
def authority(db):
    f.require(selected(),'F4REPLACE_EXPLICIT_CONTEXT')
    body,pin=parent.parent.parent._record(db,TABLE);validate(body)
    f.require(body['parent_sha256']==predecessor(db),'F4REPLACE_NO_ANCESTOR_REPIN')
    return body,pin
def runtime_binding(db,receipt):
    body,pin=authority(db)
    f.require(receipt==dict(authority=body,sha256=pin),'F4REPLACE_EXACT_RUNTIME_FINANCIAL_WITNESS')
    return body['binding']
def authenticated_deadline(db):
    # Re-read immutable hashes every call; cache only the costly ancestry.
    records=tuple((t,parent.parent.parent._record(db,t)[1]) for t in
        (parent.parent.parent.TABLE,parent.parent.parent.CORRECTION_TABLE,
         parent.parent.TABLE,parent.parent.CORRECTION_TABLE,parent.TABLE,TABLE))
    stamp=time.monotonic();old=_WITNESSES.get(db)
    if old is not None:f.require(old[0]==records and stamp>=old[2],'F4REPLACE_NO_AUTO_REPIN')
    if old is None or stamp-old[1]>=15:
        authority(db);checked=stamp
        if old is None and len(_WITNESSES)>=4:_WITNESSES.popitem(last=False)
    else:checked=old[1]
    _WITNESSES[db]=(records,checked,stamp);_WITNESSES.move_to_end(db)
    return DEADLINE
def install(db,*,source_commit,source_sha256,retained_sha256,metadata_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000)
    with f.transaction(db):
        f.require(selected() and not exists(db),'F4REPLACE_ONE_CANDIDATE_NO_RETRY')
        parent.parent.hold_rows(db)
        f.require(db.execute('SELECT gets,response FROM reservations WHERE token=?',(parent.TOKEN,)).fetchone()==(0,0)
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(parent.WORKER_TOKEN,)).fetchone(),
            'F4REPLACE_NETWORK_AND_MARKET_UNUSED')
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body=validate(dict(expected(),parent_sha256=predecessor(db),source_commit=source_commit,
            source_sha256=source_sha256,retained_sha256=retained_sha256,metadata_sha256=metadata_sha256))
        pin=immutable_record(db,TABLE,body);f._meta(db,parent.BINDING,now_ms)
        f.require(before==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),
            'F4REPLACE_SAME_FIVE_HOLDS_NO_WRITE_OR_REFUND')
    return dict(authority=body,sha256=pin)
def pending(db,*,now_ms):
    result=authority(db);f._meta(db,parent.BINDING,now_ms);clock(now_ms/1000)
    parent.parent.hold_rows(db);return result
def permits_extra_hold(*args,**kwargs):return False
def prep_holds(db):
    authority(db);rows=parent.parent.hold_rows(db)
    f.require(next(r for r in rows if r[0]==parent.TOKEN)[5]==20,'F4REPLACE_ONE_RENEWAL_COMPLETE')
    caps=dict(parent.parent.old_caps(),**{parent.TOKEN:parent.PREP})
    return tuple((r[0],dict(caps[r[0]],requests=r[5],response_bytes=r[6])) for r in rows)
def permits_successor(db,*,token,stage,kind,previous):
    if not selected() or not exists(db) or (token,stage,kind)!=(parent.WORKER_TOKEN,'F4','WORKER'):return False
    authority(db);f.require([tuple(r) for r in previous]==parent.OLD_HISTORY,'F4REPLACE_OLD_WORKER_HISTORY')
    parent.parent.hold_rows(db,settled=True);return True
def effective_caps(db,previous):
    if selected() and exists(db):authority(db);return dict(parent.FINITE_CAPS)
    return previous
def effective_stages(db,previous):
    if selected() and exists(db):authority(db);return dict(previous,F4=parent.STAGE_CAP)
    return previous
def previous_bytes(new_raw):
    from tools.okx_overnight import f4full_manifest as metadata
    value=metadata.strict(new_raw);value['updated_at']=OLD_UPDATED
    value['datasets'][5]['audit_sha256']=OLD_AUDIT
    raw=(json.dumps(value,indent=2,sort_keys=True)+'\n').encode()
    f.require(metadata.sha(raw)==OLD_PIN,'F4REPLACE_EXACT_HASH_VERIFIED_RECONSTRUCTION')
    return raw
def bridge(old_raw,new_raw):
    from tools.okx_overnight import f4full_manifest as metadata
    previous=previous_bytes(new_raw)
    f.require(metadata.sha(new_raw)==MANIFEST,'F4REPLACE_EXACT_INITIAL_READ_PIN')
    parent.bridge(old_raw,previous)
    return metadata.compare(previous,new_raw,old_pin=OLD_PIN,new_pin=MANIFEST)

def metadata_limits(*,prior_handoffs,now_ms):
    """Bounded continuation, not an infinite daily maintenance delegation."""
    from tools.okx_overnight import n04_budget as daily
    f.require(type(prior_handoffs) is int and 1<=prior_handoffs<MAX_HANDOFFS
        and type(now_ms) is int and ACTIVATION_FIRST*1000<=now_ms<DEADLINE*1000,
        'F4REPLACE_FIVE_HANDOFFS_TOTAL_WITHIN_FIXED_WINDOW')
    return daily.costs(cpu_millis=2000,read_bytes=16*1024**2,
        output_bytes=16*1024**2,wall_millis=10000)
