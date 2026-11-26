"""Explicit linked CPU grant: one original WORKER, no second market start.

Financial ancestry is validated in the financial DB. The shared mirror only
authenticates immutable records; it never receives financial-only tables.
No IO or activation occurs at import time.
"""
import hashlib
import json
import math
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f4mirror as parent, f4r_context as c, f_finish_budget as f

DOC='OKX_F4_CPU_CONTRACT_COMPLETION_PROPOSAL_20261126.md'
EXECUTION_DOC='OKX_F4_CPU_CONTRACT_EXECUTION_20261126.md'
CARD_COMMIT='77fb6c6'
PROPOSAL='e02c35090e3cf6c34ddec59a00caa0d739ca5a57a101578a04a1f3fe343352d5'
OWNER='Duyệt hết nhé'
TABLE='f4_cpu_contract_authority_20261126'
JOIN_TABLE='f4_cpu_contract_executable_join_20261126'
ROOT_NAME='f4-worker-cpu-completion-20261126-v1'
OLD_AUTHORITY='11e5aafa4cf94bb61da5e32b1d8388997b1ca7c2c9c71edf19f90fa8458b767a'
TOKEN=hashlib.sha256(b'F4-CPU-CONTRACT-20261126-CORRECTION-PREP').hexdigest()
CPU_TOKEN=hashlib.sha256(b'F4-CPU-CONTRACT-20261126-LINKED-ORIGINAL-WORKER-CPU').hexdigest()
PREP=f.costs(cpu_millis=5000000,read_bytes=80*f.GIB,output_bytes=2*f.GIB)
SUPPLEMENT=f.costs(cpu_millis=1954532)
ADDITION={k:PREP[k]+SUPPLEMENT[k] for k in PREP}
FIRST,PREP_END,DEADLINE=parent.FIRST,parent.PREP_END,parent.DEADLINE
WAIT_END=1795698000  # 26Nov13UTC; FULL10800s still required before16UTC.
WAIT_CAP,RETAINED_WAIT=14400,4277
BINDING=parent.BINDING
PRICING_PREP={k:parent.PRICING_PREP[k]+PREP[k] for k in PREP}
# These are derived allocation/price envelopes, not extra ledger grants. Every
# real admission is independently constrained by the three exact ledger caps.
NEW,INCLUSIVE,CAPS=({k:getattr(parent,name)[k]+ADDITION[k] for k in ADDITION}
                    for name in ('NEW','INCLUSIVE','CAPS'))
FINITE_CAPS=dict(parent.FINITE_CAPS,cpu_millis=275300000,read_bytes=4764192473088)
WHOLE_CAPS=dict(parent.WHOLE_CAPS,cpu_millis=433300000,read_bytes=8825084051456)
STAGE_CAP=(201300000,3560527888384,parent.STAGE_CAP[2])
FINITE_READ_CAP,WHOLE_READ_CAP=FINITE_CAPS['read_bytes'],WHOLE_CAPS['read_bytes']
_CACHE=OrderedDict()

def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY) in c.CPU_CONTEXTS
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())
def clock(now,*,initial=False):
    f.require(type(now) in (int,float) and math.isfinite(now) and FIRST<=now<PREP_END,
        'F4CPU_FIXED_PREP_CLOCK')
    if initial:f.require(now<WAIT_END and now+10800<PREP_END,'F4CPU_FULL10800S_BEFORE_FIXED_END')
def ram_clock(first,end,now):
    f.require(all(type(v) in (int,float) and math.isfinite(v) for v in (first,end,now))
        and FIRST<=first<=now<end<=min(first+900,WAIT_END),'F4CPU_ONE900S_RAM_WINDOW')
    clock(now,initial=True)
def expected():
    return dict(schema='HMD_F4_CPU_CONTRACT_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,parent_authority_sha256=OLD_AUTHORITY,binding=BINDING,
        root_name=ROOT_NAME,financial_worker_token=parent.WORKER_TOKEN,
        cpu_supplement_token=CPU_TOKEN,cpu_supplement=SUPPLEMENT,combined_cpu_millis=12000000,
        prep_token=TOKEN,prep_cap=PREP,finite_caps=FINITE_CAPS,whole_caps=WHOLE_CAPS,
        stage_cap=list(STAGE_CAP),native_numbers=[132,133],correction_native_numbers=[134,135],
        max_native_starts=4,max_matching_pairs=2,new_market_starts=0,old_costs_reset=False,
        prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,wait_end_epoch=WAIT_END,
        total_wait_cap_seconds=WAIT_CAP,retained_wait_seconds=RETAINED_WAIT,
        full_remaining_wall_seconds=10800,worker_old_cpu_seconds=240,
        manifest_sha256=parent.MANIFEST,financial_manifest_sha256=parent.read_pin.OLD)
def validate(body):
    want=expected();extra={'source_commit','source_sha256','retained_sha256','old_rows_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4CPU_EXACT_APPROVED_CARD')
    for key in extra-{'source_commit'}:f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(v in '0123456789abcdef' for v in body['source_commit']),'F4CPU_COMMITTED_SOURCE')
    return body
def authority(db):
    f.require(selected(),'F4CPU_EXPLICIT_CONTEXT')
    _,old=parent.authority(db);body,pin=parent.parent.parent._record(db,TABLE);validate(body)
    f.require(old==OLD_AUTHORITY,'F4CPU_FULL_FINANCIAL_ANCESTRY')
    return body,pin
def _deadline_records(db):return (*parent._deadline_records(db),(TABLE,parent.parent.parent._record(db,TABLE)[1]))
def authenticated_deadline(db):
    from tools.okx_overnight.f4_witness_snapshot import deadline
    f.require(selected(),'F4CPU_EXPLICIT_CONTEXT')
    return deadline(db,cache=_CACHE,read_records=_deadline_records,validate=authority,
        now=time.monotonic,deadline_epoch=DEADLINE)
def effective_caps(db,previous):
    if selected() and exists(db):authority(db);return dict(FINITE_CAPS)
    return parent.effective_caps(db,previous)
def effective_stages(db,previous):
    if selected() and exists(db):authority(db);return dict(previous,F4=STAGE_CAP)
    return parent.effective_stages(db,previous)
def shared_caps(db,*,now_ms,base,complete):
    if selected() and exists(db):
        body,_=parent.parent.parent._record(db,TABLE);validate(body)
        f.require(parent.parent.parent._record(db,parent.TABLE)[1]==OLD_AUTHORITY,
            'F4CPU_SPARSE_EXACT_PARENT_RECORD')
    return parent.shared_caps(db,now_ms=now_ms,base=base,complete=complete)
def runtime_binding(db,receipt):
    body,pin=authority(db);f.require(receipt==dict(authority=body,sha256=pin),'F4CPU_EXACT_RUNTIME_RECEIPT')
    return BINDING
def old_rows(db):
    return db.execute('SELECT * FROM reservations WHERE token NOT IN (?,?) ORDER BY rowid',(TOKEN,CPU_TOKEN)).fetchall()
def validate_new_row(db,token,cap,kind,*,pending=True):
    body,_=authority(db)
    row=db.execute('SELECT stage,kind,source_sha,reserved,actual,state,fault,gets,response FROM reservations WHERE token=?',(token,)).fetchone()
    f.require(row is not None and tuple(row[:3])==('F4',kind,body['source_sha256'])
        and json.loads(row[3])==cap and row[7:]==(0,0),'F4CPU_EXACT_ZERO_NETWORK_LINKED_ROW')
    if pending:f.require(row[4:7]==(None,'PENDING',None),'F4CPU_PENDING_UNUSED_LINKED_ROW')
    else:f.require(row[5]=='PASS' and row[6] is None and json.loads(row[4])==cap,'F4CPU_FULL_UPPER_SETTLED_NO_REFUND')
    return row
def holds(db,*,added):
    body,_=authority(db)
    allowed={parent.parent.parent.TOKEN,parent.HOST_TOKEN,parent.WORKER_TOKEN,parent.parent.TOKEN}|set(added)
    f.require({r[0] for r in db.execute("SELECT token FROM reservations WHERE state='PENDING'")}==allowed,
        'F4CPU_EXACT_FOUR_PLUS_LINKED_HOLDS')
    f.require(hashlib.sha256(f.encoded(old_rows(db))).hexdigest()==body['old_rows_sha256'],
        'F4CPU_EVERY_ORIGINAL_RESERVATION_BYTE_UNCHANGED')
    for token,cap,kind in ((TOKEN,PREP,'PREP'),(CPU_TOKEN,SUPPLEMENT,'CPU_SUPPLEMENT')):
        if token in added:validate_new_row(db,token,cap,kind)
def pending(db,*,now_ms):
    value=authority(db);f._meta(db,BINDING,now_ms);clock(now_ms/1000)
    holds(db,added=(TOKEN,CPU_TOKEN));return value
def permits_extra_hold(db,*,token,stage,kind,budget,source_sha,now_ms):
    if not selected() or not exists(db):return False
    wanted={TOKEN:('PREP',PREP,()),CPU_TOKEN:('CPU_SUPPLEMENT',SUPPLEMENT,(TOKEN,))}
    if token not in wanted:return False
    expected_kind,cap,added=wanted[token];body,_=authority(db);clock(now_ms/1000,initial=True)
    f.require((stage,kind,budget,source_sha)==('F4',expected_kind,cap,body['source_sha256']),
        'F4CPU_ONLY_EXACT_APPROVED_LINKED_GRANTS')
    holds(db,added=added);return True
def install(db,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000,initial=True)
    with f.transaction(db):
        f.require(selected() and not exists(db),'F4CPU_ONE_UNUSED_ACTIVATION')
        _,old=parent.pending(db,now_ms=now_ms)
        f.require(old==OLD_AUTHORITY,'F4CPU_EXACT_UNTOUCHED_PREDECESSOR')
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body=validate(dict(expected(),source_commit=source_commit,source_sha256=source_sha256,
            retained_sha256=retained_sha256,old_rows_sha256=hashlib.sha256(f.encoded(rows)).hexdigest()))
        pin=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=pin)
def worker_limit(db,*,settled=False):
    from tools import f4_host_recovery_20261125 as financial
    authority(db);validate_new_row(db,CPU_TOKEN,SUPPLEMENT,'CPU_SUPPLEMENT',pending=not settled)
    row=db.execute('SELECT stage,kind,source_sha,reserved,state,actual FROM reservations WHERE token=?',(parent.WORKER_TOKEN,)).fetchone()
    f.require(row is not None and tuple(row[:3])==('F4','WORKER',financial.ZIP)
        and json.loads(row[3])==financial.WORKER_LIMIT and row[4]==('PASS' if settled else 'PENDING'),
        'F4CPU_SAME_ORIGINAL_FINANCIAL_WORKER_NOT_REWRITTEN')
    return dict(financial.WORKER_LIMIT,cpu_millis=12000000)
def install_executable_join(db,shared_db,*,executable_sha256,now_ms):
    from tools.okx_overnight import f4dated_authority as dated
    from tools.okx_overnight.f4r_authority import immutable_record
    body,pin=pending(db,now_ms=now_ms)
    f.require(dated._record(shared_db,TABLE)==(body,pin),'F4CPU_EXACT_BOTH_WITNESSES')
    for target in (db,shared_db):f.require(not target.execute('SELECT 1 FROM sqlite_master WHERE name=?',(JOIN_TABLE,)).fetchone(),'F4CPU_ONE_QUALIFIED_JOIN')
    result=dated.install_executable_join(db,shared_db,executable_sha256=executable_sha256,
        now_ms=now_ms,qualification_policy=__import__(__name__,fromlist=['pending']))
    value=dict(schema='HMD_F4_CPU_EXECUTABLE_JOIN_V1',authority_sha256=pin,
        financial_join_sha256=result['sha256'],executable_source_zip_sha256=executable_sha256,
        financial_worker_token=parent.WORKER_TOKEN,cpu_supplement_token=CPU_TOKEN)
    for target in (db,shared_db):
        with f.transaction(target):immutable_record(target,JOIN_TABLE,value)
    return result
def financial_source(db,*,token,executable_sha256):
    from tools.okx_overnight import f4dated_authority as dated
    _,pin=authority(db);value,_=dated._record(db,JOIN_TABLE)
    f.require(value==dict(schema='HMD_F4_CPU_EXECUTABLE_JOIN_V1',authority_sha256=pin,
        financial_join_sha256=dated._record(db,dated.JOIN_TABLE)[1],executable_source_zip_sha256=executable_sha256,
        financial_worker_token=parent.WORKER_TOKEN,cpu_supplement_token=CPU_TOKEN),'F4CPU_NEW_ACTUAL_QUALIFIED_SOURCE_JOIN')
    return dated._financial_source(db,token=token,executable_sha256=executable_sha256)
def settle_preparation(db,*,now_ms):
    pending(db,now_ms=now_ms)
    for token,cap,outcome,fault in ((parent.parent.parent.TOKEN,parent.parent.parent.PREP,'FAILED','F4_PRIOR_MATCHING_CPU_PHASE_STOP'),
        (parent.parent.TOKEN,parent.parent.PREP,'PASS',None),(TOKEN,PREP,'PASS',None)):
        f.settle(db,binding=BINDING,token=token,actual=cap,outcome=outcome,fault=fault,now_ms=now_ms)
def settle_cpu(db,*,now_ms):
    worker_limit(db)
    f.settle(db,binding=BINDING,token=CPU_TOKEN,actual=SUPPLEMENT,outcome='PASS',now_ms=now_ms)
def prep_roots():return (*parent.prep_roots(),c.CONTROL/ROOT_NAME)
def plan():return parent.plan()
def whole_plan():
    # Global cap, including source/guards/closeout. A correction is conditional:
    # failed+remaining FULL actions must fit this same cap before any launch.
    return dict(cpu_millis=5000000,read_bytes=80*f.GIB,output_bytes=2*f.GIB,wall_seconds=10800)
def remaining(now,**kwargs):return 10800
