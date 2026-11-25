"""Approved UTC transaction successor; one additive sixth PREP, no old-row edits.

Importing or quoting this module grants nothing. Execution authenticates the
immutable replacement witness, retained failure, new owner card and both DBs.
"""
import hashlib
import json
import math
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f4replacement as parent, f4r_context as c
from tools.okx_overnight import f_finish_budget as f, f4_utc_recovery_plan as quote

DOC='OKX_F4_UTC_TRANSACTION_COMPLETION_20261125.md'
EXECUTION_DOC='OKX_F4_UTC_TRANSACTION_EXECUTION_20261125.md'
CARD_COMMIT='6ae903e'
PROPOSAL='a63caa8f1f5002c73e24e185ef5ceae4f86a117b872b823487627d0d09599a0b'
OWNER='Duyệt hết nhé'
TABLE='f4_utc_transaction_completion_20261125'
ROOT_NAME='f4-utc-transaction-20261125-v1'
OLD_AUTHORITY='e48121c183d5d9949b1e38f62efb093f05f94ff3e9fd86cfd2d4d67644c322a1'
PREP_END,DEADLINE=quote.PREP_END,quote.HARD_END
AUTO_END=DEADLINE
PREP=dict(quote.PREP)
_CAPS=quote.proposed_caps(parent)
NEW,CAPS,INCLUSIVE=(_CAPS[k] for k in ('new_inclusive','cumulative','inclusive'))
FINITE_CAPS,WHOLE_CAPS=(_CAPS[k] for k in ('finite','whole'))
PRICING_PREP=dict(_CAPS['composite_prep'])
STAGE_CAP=tuple(_CAPS['stage'])
FINITE_READ_CAP,WHOLE_READ_CAP=FINITE_CAPS['read_bytes'],WHOLE_CAPS['read_bytes']
FINITE_COMPONENT=dict(quote.FINITE_COMPONENT)
TOKEN=hashlib.sha256(b'F4-UTC-TRANSACTION-20261125-ONE-SIXTH-PREP').hexdigest()
MANIFEST=parent.MANIFEST
_DEADLINE_WITNESSES=OrderedDict()

def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY)==c.UTC_NAME
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())
def clock(now,*,initial=False):
    f.require(type(now) in (int,float) and parent.ACTIVATION_FIRST<=now<PREP_END,
        'F4UTC_FIXED_ABSOLUTE_PREP_CLOCK')
def plan():
    value=quote.plan()
    names=dict(freeze_a='freeze120',native_a='native120',freeze_b='freeze121',native_b='native121',
        finite='finite_matching',ongoing='ongoing_matching',create='create_no_start',
        renewal='one_new_renewal',whole_fit_prepare='whole_prepare',host_wait='memory_wait',
        planning='source_and_regression')
    actions={next((k for k,v in names.items() if v==name),name):dict(row)
        for name,row in quote.ACTIONS.items()}
    return dict(actions=actions,full_upper_total=value['full_posted_upper'],prep_cap=PREP,
        full_wall_upper_seconds=value['full_wall_upper_seconds'],prep_end_epoch=PREP_END,
        deadline_epoch=DEADLINE,old_costs_reset=False)
def remaining(now,*,native=2,finite_profile=True,ongoing=True,prep=False):
    return max(0,native)*660+(900 if finite_profile else 0)+(1200 if ongoing else 0)+4190
def action_key(name):return name
def prep_roots():return (*parent.prep_roots(),c.CONTROL/ROOT_NAME)
def predecessor(db):
    from tools.okx_overnight.f4calendar_window import _record
    body,pin=_record(db,parent.TABLE);parent.validate(body)
    f.require(pin==OLD_AUTHORITY and body['parent_sha256']==parent.predecessor(db),
        'F4UTC_EXACT_UNCHANGED_REPLACEMENT_ANCESTOR')
    return pin
def expected():
    return dict(schema='HMD_F4_UTC_TRANSACTION_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,binding=parent.BINDING,first_epoch=parent.FIRST,
        first_preparation_epoch=parent.PREPARATION_FIRST,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST,token=TOKEN,prep_cap=PREP,composite_prep=PRICING_PREP,
        new_caps=NEW,cumulative_caps=CAPS,inclusive_caps=INCLUSIVE,finite_caps=FINITE_CAPS,
        whole_caps=WHOLE_CAPS,stage_caps=list(STAGE_CAP),finite_component=FINITE_COMPONENT,
        native_numbers=[120,121],max_native=27,max_matching=22,max_create=10,max_containers=62,
        max_corrections=0,max_metadata_handoffs=5,ordinary_day_caps=parent.DAY_CAPS,
        dated_caps={str(k):v for k,v in parent.DATED_CAPS.items()},
        plan_sha256=hashlib.sha256(f.encoded(plan())).hexdigest(),old_costs_reset=False)
def validate(body):
    want=expected();extra={'parent_sha256','source_commit','source_sha256','retained_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4UTC_EXACT_APPROVED_CARD')
    for key in extra-{'source_commit'}:f.digest(body[key])
    commit=body['source_commit']
    f.require(type(commit) is str and len(commit)==40 and all(v in '0123456789abcdef' for v in commit),
        'F4UTC_COMMITTED_SOURCE')
    return body
def authority(db):
    from tools.okx_overnight.f4calendar_window import _record
    f.require(selected(),'F4UTC_EXPLICIT_CONTEXT')
    body,pin=_record(db,TABLE);validate(body)
    f.require(body['parent_sha256']==predecessor(db),'F4UTC_NO_ANCESTOR_REPIN')
    return body,pin
def _deadline_records(db):
    # Same pinned witness set as the replacement adapter, plus this successor.
    # Full older ancestry is still authenticated initially and every15s.
    from tools.okx_overnight.f4calendar_window import _record
    tables=(parent.parent.parent.parent.TABLE,parent.parent.parent.parent.CORRECTION_TABLE,
        parent.parent.parent.TABLE,parent.parent.parent.CORRECTION_TABLE,
        parent.parent.TABLE,parent.TABLE,TABLE)
    return tuple((table,_record(db,table)[1]) for table in tables)

def authenticated_deadline(db):
    """Cache immutable ancestry validation only; never live admission state.

    Re-read/hash all seven pinned witness rows on EVERY call. Do not call the
    parent adapter under an impersonated expired context or inherit its cache.
    _meta and the worker still check live clock/STOP/lease/ACK/resources.
    """
    f.require(selected(),'F4UTC_EXPLICIT_CONTEXT')
    records=_deadline_records(db);stamp=time.monotonic()
    f.require(type(stamp) in (int,float) and math.isfinite(stamp),'F4UTC_FINITE_MONOTONIC_CLOCK')
    previous=_DEADLINE_WITNESSES.get(db)
    if previous is not None:
        f.require(previous[0]==records and stamp>=previous[2],'F4UTC_NO_REPIN_OR_BACKWARD_CLOCK')
    if previous is None or stamp-previous[1]>=15:
        authority(db)
        f.require(_deadline_records(db)==records,'F4UTC_WITNESSES_CHANGED_DURING_VALIDATION')
        checked=stamp
        if previous is None and len(_DEADLINE_WITNESSES)>=4:
            _DEADLINE_WITNESSES.popitem(last=False)
    else:checked=previous[1]
    _DEADLINE_WITNESSES[db]=(records,checked,stamp)
    _DEADLINE_WITNESSES.move_to_end(db)
    return DEADLINE
def runtime_binding(db,receipt):
    body,pin=authority(db)
    f.require(receipt==dict(authority=body,sha256=pin),'F4UTC_EXACT_RUNTIME_WITNESS')
    return body['binding']
def old_caps():return dict(parent.parent.parent.old_caps(),**{parent.TOKEN:parent.PREP})
def hold_rows(db,*,include_new=True,settled=False):
    caps=old_caps()
    if include_new:caps[TOKEN]=PREP
    rows=db.execute('SELECT token,stage,kind,reserved,actual,gets,response,state FROM reservations '
        'WHERE token IN ('+','.join('?' for _ in caps)+')',tuple(caps)).fetchall()
    f.require(len(caps)==(6 if include_new else 5) and len(rows)==len(caps),'F4UTC_EXACT_SIX_HOLDS')
    for token,stage,kind,reserved,actual,gets,response,state in rows:
        cap=caps[token]
        f.require((stage,kind)==('F4','PREP') and json.loads(reserved)==cap
            and type(gets) is int and 0<=gets<=cap['requests']
            and type(response) is int and 0<=response<=cap['response_bytes'],'F4UTC_EXACT_HOLD_COUNTERS')
        f.require((state=='PASS' and json.loads(actual)==dict(cap,requests=gets,response_bytes=response))
            if settled else (state=='PENDING' and actual is None),'F4UTC_HOLD_STATE_NO_REFUND')
    bytoken={r[0]:r for r in rows}
    # All three consumed renewals are immutable counters, not fresh allocations.
    for token,counter in ((parent.TOKEN,(20,99432)),
            (parent.parent.parent.parent.TOKEN,(20,99425)),
            (parent.parent.parent.parent.parent.TOKEN,(20,99325))):
        f.require(bytoken[token][5:7]==counter,'F4UTC_RETAIN_THREE_CONSUMED_RENEWALS')
    pending={v[0] for v in db.execute("SELECT token FROM reservations WHERE state='PENDING'")}
    f.require(not pending if settled else pending==set(caps),'F4UTC_NO_UNKNOWN_PENDING')
    return rows
def install(db,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000)
    with f.transaction(db):
        f.require(selected() and not exists(db),'F4UTC_ONE_CANDIDATE_NO_RETRY')
        hold_rows(db,include_new=False)
        f.require(not db.execute('SELECT 1 FROM reservations WHERE token=?',(parent.WORKER_TOKEN,)).fetchone(),
            'F4UTC_STAGE9_MARKET_UNUSED')
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body=validate(dict(expected(),parent_sha256=predecessor(db),source_commit=source_commit,
            source_sha256=source_sha256,retained_sha256=retained_sha256))
        pin=immutable_record(db,TABLE,body);f._meta(db,parent.BINDING,now_ms)
        f.require(before==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),
            'F4UTC_NO_OLD_ROW_EDITS')
    return dict(authority=body,sha256=pin)
def pending(db,*,now_ms):
    value=authority(db);f._meta(db,parent.BINDING,now_ms);clock(now_ms/1000);hold_rows(db);return value
def permits_extra_hold(db,*,token,stage,kind,budget,source_sha,now_ms):
    if not selected() or not exists(db) or (token,stage,kind)!=(TOKEN,'F4','PREP'):return False
    body,_=authority(db);clock(now_ms/1000);hold_rows(db,include_new=False)
    f.require(budget==PREP and source_sha==body['source_sha256'],'F4UTC_ONE_NEW_HOLD')
    return True
def prep_holds(db):
    authority(db);rows=hold_rows(db)
    f.require(next(r for r in rows if r[0]==TOKEN)[5]==20,'F4UTC_ONE_NEW_RENEWAL_COMPLETE')
    caps=dict(old_caps(),**{TOKEN:PREP})
    return tuple((r[0],dict(caps[r[0]],requests=r[5],response_bytes=r[6])) for r in rows)
def permits_successor(db,*,token,stage,kind,previous):
    if not selected() or not exists(db) or (token,stage,kind)!=(parent.WORKER_TOKEN,'F4','WORKER'):return False
    authority(db);f.require([tuple(r) for r in previous]==parent.OLD_HISTORY,'F4UTC_RETAIN_OLD_WORKERS')
    hold_rows(db,settled=True);return True
def effective_caps(db,previous):
    if selected() and exists(db):authority(db);return dict(FINITE_CAPS)
    return previous
def effective_stages(db,previous):
    if selected() and exists(db):authority(db);return dict(previous,F4=STAGE_CAP)
    return previous
