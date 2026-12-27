"""Append-only clock continuation: no new quota, reservation or market start."""
import hashlib
import math
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f4cpu as parent,f4r_context as c,f_finish_budget as f

DOC='OKX_F4_CPU_CLOCK_CONTINUATION_PROPOSAL_20261127.md'
EXECUTION_DOC='OKX_F4_CPU_CLOCK_EXECUTION_20261127.md'
CARD_COMMIT='e28bb7b'
PROPOSAL='f1739e553e9b7c2aaae46ee3a0cd17373979689ca8eff0084b35574024d802eb'
OWNER='Duyệt F4 CPU-CLOCK CONTINUATION đúng card'
TABLE='f4_cpu_clock_continuation_20261127'
JOIN_TABLE='f4_cpu_clock_executable_join_20261127'
ROOT_NAME='f4-cpu-clock-continuation-20261127-v1'
OLD_AUTHORITY='2bd2e9441ec5d81574a5ce8bcf79be0e2c8cdc6abfe232f15d317337b60d2772'
WAIT_END,PREP_END=1795723200,1795734000  # 03:00/06:00VN27Nov, fixed.
RETAINED_TOTAL_WAIT=8034
_CACHE=OrderedDict()

def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY) in c.CPU_CLOCK_CONTEXTS
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())
def clock(now,*,initial=False):
    f.require(type(now) in (int,float) and math.isfinite(now) and parent.FIRST<=now<PREP_END,
        'F4CPUCLOCK_FIXED_PREP_END')
    if initial:f.require(now<WAIT_END and now+10800<PREP_END,'F4CPUCLOCK_FULL_REMAINDER_BEFORE_FIXED_END')
def ram_clock(first,end,now):
    f.require(all(type(v) in (int,float) and math.isfinite(v) for v in (first,end,now))
        and parent.FIRST<=first<=now<end<=min(first+900,WAIT_END),'F4CPUCLOCK_SAME_ONE900S_RAM_WINDOW')
    clock(now,initial=True)
def expected():
    return dict(schema='HMD_F4_CPU_CLOCK_CONTINUATION_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,parent_authority_sha256=OLD_AUTHORITY,binding=parent.BINDING,
        root_name=ROOT_NAME,prep_end_epoch=PREP_END,wait_end_epoch=WAIT_END,
        deadline_epoch=parent.DEADLINE,total_wait_cap_seconds=parent.WAIT_CAP,
        retained_wait_seconds=RETAINED_TOTAL_WAIT,prep_cap=parent.PREP,
        cpu_supplement=parent.SUPPLEMENT,combined_cpu_millis=12000000,
        financial_worker_token=parent.WORKER_TOKEN,native_numbers=[132,133],
        correction_native_numbers=[134,135],max_native_starts=4,max_matching_pairs=2,
        new_financial_reservations=0,new_market_starts=0,old_costs_reset=False,
        retained_test_count=1692,finite_caps=parent.FINITE_CAPS,whole_caps=parent.WHOLE_CAPS,
        stage_cap=list(parent.STAGE_CAP),manifest_sha256=parent.MANIFEST,
        financial_manifest_sha256=parent.read_pin.OLD,worker_old_cpu_seconds=240)
def validate(body):
    want=expected();extra={'source_commit','source_sha256','retained_sha256','reservation_rows_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4CPUCLOCK_EXACT_CLOCK_ONLY_CARD')
    for key in extra-{'source_commit'}:f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(x in '0123456789abcdef' for x in body['source_commit']),'F4CPUCLOCK_COMMITTED_SOURCE')
    return body
def authority(db):
    f.require(selected(),'F4CPUCLOCK_EXPLICIT_CONTEXT')
    _,prior=parent.authority(db);body,pin=parent.parent.parent.parent._record(db,TABLE);validate(body)
    f.require(prior==OLD_AUTHORITY,'F4CPUCLOCK_UNCHANGED_CPU_AUTHORITY')
    return body,pin
def pending(db,*,now_ms):
    value=authority(db);f._meta(db,parent.BINDING,now_ms);clock(now_ms/1000)
    parent.holds(db,added=(parent.TOKEN,parent.CPU_TOKEN))
    rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
    f.require(hashlib.sha256(f.encoded(rows)).hexdigest()==value[0]['reservation_rows_sha256'],
        'F4CPUCLOCK_ALL_SIX_RESERVATIONS_STILL_BYTE_EXACT')
    return value
def install(db,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000,initial=True)
    with f.transaction(db):
        f.require(selected() and not exists(db),'F4CPUCLOCK_ONE_UNUSED_AMENDMENT')
        f.require(parent.authority(db)[1]==OLD_AUTHORITY,'F4CPUCLOCK_EXACT_ORIGINAL_CPU_PARENT')
        f._meta(db,parent.BINDING,now_ms);parent.holds(db,added=(parent.TOKEN,parent.CPU_TOKEN))
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body=validate(dict(expected(),source_commit=source_commit,source_sha256=source_sha256,
            retained_sha256=retained_sha256,reservation_rows_sha256=hashlib.sha256(f.encoded(rows)).hexdigest()))
        pin=immutable_record(db,TABLE,body)
        f.require(rows==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),
            'F4CPUCLOCK_NO_NEW_OR_CHANGED_RESERVATIONS')
    return dict(authority=body,sha256=pin)
def permits_extra_hold(db,**kwargs):return False
def _deadline_records(db):
    from tools.okx_overnight.f4dated_authority import _record
    return (*parent._deadline_records(db),(TABLE,_record(db,TABLE)[1]))
def authenticated_deadline(db):
    from tools.okx_overnight.f4_witness_snapshot import deadline
    f.require(selected(),'F4CPUCLOCK_EXPLICIT_CONTEXT')
    return deadline(db,cache=_CACHE,read_records=_deadline_records,validate=authority,
        now=time.monotonic,deadline_epoch=parent.DEADLINE)
def effective_caps(db,previous):
    if selected() and exists(db):authority(db);return dict(parent.FINITE_CAPS)
    return parent.effective_caps(db,previous)
def effective_stages(db,previous):
    if selected() and exists(db):authority(db);return dict(previous,F4=parent.STAGE_CAP)
    return parent.effective_stages(db,previous)
def shared_caps(db,*,now_ms,base,complete):
    from tools.okx_overnight.f4dated_authority import _record
    if selected() and exists(db):
        body,_=_record(db,TABLE);validate(body)
        f.require(_record(db,parent.TABLE)[1]==OLD_AUTHORITY,'F4CPUCLOCK_SPARSE_EXACT_CPU_PARENT')
    return parent.shared_caps(db,now_ms=now_ms,base=base,complete=complete)
def runtime_binding(db,receipt):
    f.require(authority(db)==(receipt['authority'],receipt['sha256']),'F4CPUCLOCK_EXACT_RUNTIME_WITNESS')
    return parent.BINDING
def install_executable_join(db,shared_db,*,executable_sha256,now_ms,qualification_policy=None):
    from tools.okx_overnight import f4dated_authority as dated
    from tools.okx_overnight.f4r_authority import immutable_record
    body,pin=pending(db,now_ms=now_ms)
    f.require(dated._record(shared_db,TABLE)==(body,pin),'F4CPUCLOCK_BOTH_EXACT_CLOCK_WITNESSES')
    for target in (db,shared_db):
        for table in (JOIN_TABLE,parent.JOIN_TABLE):
            f.require(not target.execute('SELECT 1 FROM sqlite_master WHERE name=?',(table,)).fetchone(),
                'F4CPUCLOCK_ONE_UNUSED_QUALIFIED_JOIN')
    result=dated.install_executable_join(db,shared_db,executable_sha256=executable_sha256,
        now_ms=now_ms,qualification_policy=qualification_policy or __import__(__name__,fromlist=['pending']))
    cpu=dict(schema='HMD_F4_CPU_EXECUTABLE_JOIN_V1',authority_sha256=parent.authority(db)[1],
        financial_join_sha256=result['sha256'],executable_source_zip_sha256=executable_sha256,
        financial_worker_token=parent.WORKER_TOKEN,cpu_supplement_token=parent.CPU_TOKEN)
    clock_join=dict(schema='HMD_F4_CPU_CLOCK_EXECUTABLE_JOIN_V1',authority_sha256=pin,
        cpu_join_sha256=hashlib.sha256(f.encoded(cpu)).hexdigest(),executable_source_zip_sha256=executable_sha256)
    for target in (db,shared_db):
        with f.transaction(target):
            immutable_record(target,parent.JOIN_TABLE,cpu);immutable_record(target,JOIN_TABLE,clock_join)
    return result
def financial_source(db,*,token,executable_sha256):
    from tools.okx_overnight.f4dated_authority import _record
    _,pin=authority(db);body,_=_record(db,JOIN_TABLE)
    f.require(body==dict(schema='HMD_F4_CPU_CLOCK_EXECUTABLE_JOIN_V1',authority_sha256=pin,
        cpu_join_sha256=_record(db,parent.JOIN_TABLE)[1],executable_source_zip_sha256=executable_sha256),
        'F4CPUCLOCK_REAL_CLOCK_AND_CPU_FINANCIAL_JOIN')
    return parent.financial_source(db,token=token,executable_sha256=executable_sha256)
def settle_preparation(db,*,now_ms):
    pending(db,now_ms=now_ms)
    for token,cap,outcome,fault in ((parent.parent.parent.parent.TOKEN,parent.parent.parent.parent.PREP,
        'FAILED','F4_PRIOR_MATCHING_CPU_PHASE_STOP'),(parent.parent.parent.TOKEN,parent.parent.parent.PREP,'PASS',None),
        (parent.TOKEN,parent.PREP,'PASS',None)):
        f.settle(db,binding=parent.BINDING,token=token,actual=cap,outcome=outcome,fault=fault,now_ms=now_ms)
def prep_roots():return (*parent.prep_roots(),c.CONTROL/ROOT_NAME)
