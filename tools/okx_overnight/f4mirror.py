"""Explicit source correction; same four holds, no additive financial grant."""
import hashlib
import math
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f4fastpath as parent, f4r_context as c, f_finish_budget as f

DOC='OKX_F4_SHARED_MIRROR_SOURCE_REPAIR_PROPOSAL_20261126.md'
EXECUTION_DOC='OKX_F4_SHARED_MIRROR_EXECUTION_20261126.md'
CARD_COMMIT='ba0aacf'
PROPOSAL='80df1b4af069eb6cecf67e20de3626f63e3cd5badb249ea4ad55ea7b760dc11d'
OWNER='Duyệt hết nhé'
TABLE='f4_shared_mirror_source_repair_20261126'
JOIN_TABLE='f4_shared_mirror_source_join_20261126'
ROOT_NAME='f4-fastpath-shared-mirror-repair-20261126-v1'
OLD_AUTHORITY='7fa8196676aab7cef0771ff4d303441c8a04fe21d2afa959c460513060891749'
_CACHE=OrderedDict()

def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY) in (c.MIRROR_NAME,*c.CPU_CONTEXTS)
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())
def clock(now,*,initial=False):
    parent.clock(now)
    if initial:f.require(now+10800<parent.PREP_END,'F4MIRROR_COMPLETE_10800S_FIXED_END')

def ram_clock(first,end,now):
    f.require(all(type(v) in (int,float) and math.isfinite(v) for v in (first,end,now))
        and parent.FIRST<=first<=now<end<=first+900,'F4MIRROR_ONE_RAM_ATTEMPT_900S')
    clock(now,initial=True)

def expected():
    return dict(schema='HMD_F4_SHARED_MIRROR_SOURCE_REPAIR_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,parent_authority_sha256=OLD_AUTHORITY,binding=parent.BINDING,
        root_name=ROOT_NAME,native_numbers=[130,131],barred_unused_native_numbers=[128,129],
        max_actual_native_starts=2,new_financial_reservations=0,new_work_quota=0,
        retained_prep_cap=parent.PREP,prep_end_epoch=parent.PREP_END,
        deadline_epoch=parent.DEADLINE,total_wait_upper_seconds=3600,retained_wait_debit_seconds=1792,
        qualification_wall_upper_seconds=10800,one_ram_attempt_wall_seconds=900,
        manifest_sha256=parent.MANIFEST,financial_manifest_sha256=parent.read_pin.OLD,
        old_costs_reset=False,worker_old_cpu_seconds=240)

def validate(body):
    want=expected();extra={'source_commit','source_sha256','retained_sha256','reservation_rows_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4MIRROR_EXACT_APPROVED_CORRECTION')
    for key in extra-{'source_commit'}:f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(x in '0123456789abcdef' for x in body['source_commit']),'F4MIRROR_COMMITTED_SOURCE')
    return body

def authority(db):
    f.require(selected(),'F4MIRROR_EXPLICIT_CONTEXT')
    _,old_pin=parent.authority(db)
    body,pin=parent.parent._record(db,TABLE);validate(body)
    f.require(old_pin==OLD_AUTHORITY,'F4MIRROR_UNCHANGED_ORIGINAL_FASTPATH_AUTHORITY')
    return body,pin

def pending(db,*,now_ms):
    parent.pending(db,now_ms=now_ms);clock(now_ms/1000)
    return authority(db)

def _deadline_records(db):return (*parent._deadline_records(db),(TABLE,parent.parent._record(db,TABLE)[1]))
def authenticated_deadline(db):
    from tools.okx_overnight.f4_witness_snapshot import deadline
    f.require(selected(),'F4MIRROR_EXPLICIT_CONTEXT')
    return deadline(db,cache=_CACHE,read_records=_deadline_records,validate=authority,
        now=time.monotonic,deadline_epoch=parent.DEADLINE)
def effective_caps(db,previous):
    if selected() and exists(db):authority(db);return dict(parent.FINITE_CAPS)
    return parent.effective_caps(db,previous)
def effective_stages(db,previous):
    if selected() and exists(db):authority(db);return dict(previous,F4=parent.STAGE_CAP)
    return parent.effective_stages(db,previous)
def shared_caps(db,*,now_ms,base,complete):
    if not selected():return dict(base)
    if exists(db):
        body,_=parent.parent._record(db,TABLE);validate(body)
        _,pin=parent.parent._record(db,parent.TABLE)
        f.require(pin==OLD_AUTHORITY,'F4MIRROR_SHARED_EXACT_ORIGINAL_AUTHORITY')
    return parent.shared_caps(db,now_ms=now_ms,base=base,complete=complete)
def runtime_binding(db,receipt):
    body,pin=authority(db)
    f.require(receipt==dict(authority=body,sha256=pin),'F4MIRROR_EXACT_RUNTIME_WITNESS')
    return parent.BINDING
def permits_extra_hold(db,**kwargs):return False
def install(db,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000,initial=True)
    with f.transaction(db):
        f.require(selected() and not exists(db),'F4MIRROR_ONE_UNUSED_SOURCE_CORRECTION')
        _,pin=parent.pending(db,now_ms=now_ms)
        f.require(pin==OLD_AUTHORITY,'F4MIRROR_EXACT_RETAINED_PARENT')
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body=validate(dict(expected(),source_commit=source_commit,source_sha256=source_sha256,
            retained_sha256=retained_sha256,reservation_rows_sha256=hashlib.sha256(f.encoded(rows)).hexdigest()))
        result=immutable_record(db,TABLE,body)
        f.require(rows==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),
            'F4MIRROR_NO_NEW_OR_REWRITTEN_RESERVATIONS')
    return dict(authority=body,sha256=result)
def install_executable_join(db,shared_db,*,executable_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    body,pin=pending(db,now_ms=now_ms)
    f.require(parent.parent._record(shared_db,TABLE)==(body,pin),'F4MIRROR_BOTH_EXACT_WITNESSES')
    for target in (db,shared_db):
        f.require(not target.execute('SELECT 1 FROM sqlite_master WHERE name=?',(JOIN_TABLE,)).fetchone(),
            'F4MIRROR_ONE_QUALIFIED_JOIN')
    result=parent.install_executable_join(db,shared_db,executable_sha256=executable_sha256,now_ms=now_ms)
    value=dict(schema='HMD_F4_SHARED_MIRROR_JOIN_V1',authority_sha256=pin,
        parent_join_sha256=parent.parent._record(db,parent.JOIN_TABLE)[1],
        executable_source_zip_sha256=executable_sha256)
    for target in (db,shared_db):
        with f.transaction(target):immutable_record(target,JOIN_TABLE,value)
    return result
def financial_source(db,*,token,executable_sha256):
    _,pin=authority(db);value,_=parent.parent._record(db,JOIN_TABLE)
    f.require(value==dict(schema='HMD_F4_SHARED_MIRROR_JOIN_V1',authority_sha256=pin,
        parent_join_sha256=parent.parent._record(db,parent.JOIN_TABLE)[1],
        executable_source_zip_sha256=executable_sha256),'F4MIRROR_REAL_NEW_QUALIFIED_SOURCE_JOIN')
    return parent.financial_source(db,token=token,executable_sha256=executable_sha256)
def settle_preparation(db,*,now_ms):
    pending(db,now_ms=now_ms);parent.settle_preparation(db,now_ms=now_ms)
def prep_roots():return (*parent.prep_roots(),c.CONTROL/ROOT_NAME)
def plan():return parent.plan()
def whole_plan():
    # Includes the retained original fastpath preparation/freeze/bootstrap,
    # this source correction and all remaining actions, not just this root.
    return dict(cpu_millis=4500000,read_bytes=60*1024**3,output_bytes=2560*1024**2,wall_seconds=10800)
def remaining(now,**kwargs):return 10800
