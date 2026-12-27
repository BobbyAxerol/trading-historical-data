"""Approved additive clock/day/read successor; no import-time IO or grants."""
import hashlib
import json
import math
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f4cpuclock_repair as parent, f4cpu as cpu
from tools.okx_overnight import f4r_context as c, f_finish_budget as f
from tools.okx_overnight.f4dated_authority import _record

DOC='OKX_F4_BINDING_CLOCK_DAY_READ_CONTINUATION_20261127.md'
EXECUTION_DOC='OKX_F4_BINDING_CONTINUATION_EXECUTION_20261127.md'
CARD_COMMIT='72e1c53'
PROPOSAL='5fe51aae16ce07de412c098dbb9444b06d7d49b4d3a31f8641c5a056e04da519'
OWNER='Duyể hết'
TABLE='f4_binding_clock_day_read_20261127'
JOIN_TABLE='f4_binding_clock_day_read_join_20261127'
ROOT_NAME='f4-binding-clock-day-read-20261127-v1'
OLD_AUTHORITY='e5ee1baf7bacfe6101b7ca7da1688570e0528d004ad9d0507ae46080ec37aef4'
MANIFEST='f551982ef7310a036267cab10b85268dcae21605bef979373d7c8698bc3c908b'
PREVIOUS_MANIFEST='fa7db6b2793b30458d78245560b00002a1c11f9e8da9ab71cd153cc6dfdab41c'
AUDIT='26dea00a1c3026638da8fef7b8155a6f0545e24335de4373ff7471456ecb4640'
WAIT_END,PREP_END=1795784400,1795795200  # 20:00/23:00VN27Nov, fixed.
RETAINED_WAIT=RETAINED_TOTAL_WAIT=13326
ROWS='8713c7ae50f2bb9184c89ec29b080d6cae4b49e64c07ce0c19a420aca5ca2e15'
DAY_START_MS,DAY_END_MS=1795737600000,1795910400000  # 27--28Nov UTC.
DATED_CAPS=dict(cpu.DATED_CAPS,**{})
DATED_CAPS.update({20784:dict(cpu.terms.EXCEPTION),20785:dict(cpu.terms.EXCEPTION)})
_CACHE=OrderedDict()

def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY) in c.BINDING_CONTEXTS
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())
def clock(now,*,initial=False):
    f.require(type(now) in (int,float) and math.isfinite(now) and cpu.FIRST<=now<PREP_END,
        'F4BIND_FIXED_PREP_END')
    if initial:f.require(now<WAIT_END and now+10800<PREP_END,'F4BIND_FULL10800_FIXED_END')
def ram_clock(first,end,now):
    f.require(all(type(v) in (int,float) and math.isfinite(v) for v in (first,end,now))
        and cpu.FIRST<=first<=now<end<=min(first+900,WAIT_END),'F4BIND_ONE_SHARED900S_WINDOW')
    clock(now,initial=True)
def expected():
    return dict(schema='HMD_F4_BINDING_CLOCK_DAY_READ_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,parent_authority_sha256=OLD_AUTHORITY,root_name=ROOT_NAME,
        prep_end_epoch=PREP_END,wait_end_epoch=WAIT_END,deadline_epoch=cpu.DEADLINE,
        retained_wait_seconds=RETAINED_WAIT,total_wait_cap_seconds=cpu.WAIT_CAP,
        prep_cap=cpu.PREP,combined_cpu_millis=12000000,native_numbers=[134,135],
        retained_test_count=1701,new_reservations=0,new_market_starts=0,old_costs_reset=False,
        financial_manifest_sha256=cpu.read_pin.OLD,read_manifest_sha256=MANIFEST,
        previous_read_manifest_sha256=PREVIOUS_MANIFEST,source_audit_sha256=AUDIT,
        utc_start_ms=DAY_START_MS,utc_end_ms=DAY_END_MS,day_caps=cpu.terms.EXCEPTION,
        ordinary_caps=cpu.terms.ORDINARY,reservation_rows_sha256=ROWS)
def validate(body):
    want=expected();extra={'source_commit','source_sha256','retained_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4BIND_EXACT_APPROVED_CARD')
    for key in extra-{'source_commit'}:f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(v in '0123456789abcdef' for v in body['source_commit']),'F4BIND_COMMITTED_SOURCE')
    return body
def authority(db):
    f.require(selected(),'F4BIND_EXPLICIT_CONTEXT')
    f.require(parent.authority(db)[1]==OLD_AUTHORITY,'F4BIND_EXACT_FAILED_PARENT')
    body,pin=_record(db,TABLE);validate(body);return body,pin
def pending(db,*,now_ms):
    value=authority(db);f._meta(db,cpu.BINDING,now_ms);clock(now_ms/1000)
    cpu.holds(db,added=(cpu.TOKEN,cpu.CPU_TOKEN))
    rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
    f.require(hashlib.sha256(f.encoded(rows)).hexdigest()==ROWS,'F4BIND_ALL115_ROWS_UNCHANGED')
    return value
def install(db,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000,initial=True)
    with f.transaction(db):
        f.require(selected() and not exists(db),'F4BIND_ONE_UNUSED_SUCCESSOR')
        f.require(parent.authority(db)[1]==OLD_AUTHORITY,'F4BIND_RETAINED_PARENT')
        f._meta(db,cpu.BINDING,now_ms);cpu.holds(db,added=(cpu.TOKEN,cpu.CPU_TOKEN))
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        f.require(hashlib.sha256(f.encoded(rows)).hexdigest()==ROWS,'F4BIND_ORIGINAL_ROWS_BEFORE_APPEND')
        body=validate(dict(expected(),source_commit=source_commit,source_sha256=source_sha256,
            retained_sha256=retained_sha256))
        pin=immutable_record(db,TABLE,body)
        f.require(rows==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),
            'F4BIND_NO_RESERVATION_MUTATION')
    return dict(authority=body,sha256=pin)
def permits_extra_hold(db,**kwargs):return False
def _deadline_records(db):return (*parent._deadline_records(db),(TABLE,_record(db,TABLE)[1]))
def authenticated_deadline(db):
    from tools.okx_overnight.f4_witness_snapshot import deadline
    # Retain the existing <=16-table query fence. Authenticate the unchanged
    # parent inventory on EVERY call, plus this one separately pinned record;
    # neither cache contains mutable admission/STOP state or accepts repinning.
    f.require(parent.authenticated_deadline(db)==cpu.DEADLINE,'F4BIND_PARENT_DEADLINE_UNCHANGED')
    return deadline(db,cache=_CACHE,read_records=lambda target:((TABLE,_record(target,TABLE)[1]),),validate=authority,
        now=time.monotonic,deadline_epoch=cpu.DEADLINE)
def effective_caps(db,previous):
    if selected() and exists(db):authority(db);return dict(cpu.FINITE_CAPS)
    return parent.effective_caps(db,previous)
def effective_stages(db,previous):
    if selected() and exists(db):authority(db);return dict(previous,F4=cpu.STAGE_CAP)
    return parent.effective_stages(db,previous)
def select_day(*,now_ms,base,complete):
    f.require(type(now_ms) is int and now_ms>=0 and type(complete) is bool
        and f.encoded(base)==f.encoded(cpu.terms.ORDINARY),'F4BIND_EXACT_DAY_ARGUMENTS')
    return dict(cpu.terms.EXCEPTION if DAY_START_MS<=now_ms<DAY_END_MS and not complete else base)
def shared_caps(db,*,now_ms,base,complete):
    if not selected() or not exists(db):return parent.shared_caps(db,now_ms=now_ms,base=base,complete=complete)
    body,_=_record(db,TABLE);validate(body)
    f.require(_record(db,parent.TABLE)[1]==OLD_AUTHORITY,'F4BIND_SPARSE_ORIGINAL_PARENT')
    parent.shared_caps(db,now_ms=now_ms,base=base,complete=complete)
    return select_day(now_ms=now_ms,base=base,complete=complete)
def runtime_binding(db,receipt):
    f.require(authority(db)==(receipt['authority'],receipt['sha256']),'F4BIND_AUTHENTIC_RUNTIME_BINDING')
    return cpu.BINDING
def reconciliation(old_raw,new_raw,audit_raw,*,now_ms):
    from tools.okx_overnight import f4_daily_audit as audit
    report=audit.compare(old_raw,new_raw,audit_raw,now_ms=now_ms)
    f.require(report['diff']['old_sha256']==PREVIOUS_MANIFEST
        and report['diff']['new_sha256']==MANIFEST and report['source_audit_sha256']==AUDIT,
        'F4BIND_EXACT_INITIAL_READ_TRANSITION')
    return report
def bridge(old_raw,new_raw):
    from tools.okx_overnight import f4dated_authority as dated,f4full_manifest as metadata
    value=metadata.strict(new_raw)
    value['updated_at']='2026-11-25T01:12:37+00:00'
    value['datasets'][5]['audit_sha256']='600796b5d0d7f20dc1a0bd3715cdaebb7c631253e97dfbef28c5ce869a75222f'
    financial=(json.dumps(value,indent=2,sort_keys=True)+'\n').encode()
    f.require(metadata.sha(financial)==cpu.read_pin.OLD and metadata.sha(new_raw)==MANIFEST,
        'F4BIND_FINANCIAL_AND_READ_PREIMAGES')
    dated.parent.bridge(old_raw,financial)
    return metadata.compare(financial,new_raw,old_pin=cpu.read_pin.OLD,new_pin=MANIFEST)
def correction_fit():
    value=parent.correction_fit();upper=dict(value['inclusive_upper'])
    for key in upper:upper[key]+=parent.plan()['actions']['freeze_a'][key]
    f.require(all(upper[k]<=cpu.PREP[k] for k in upper),'F4BIND_FAILED_FREEZE_PLUS_FULL_REMAINDER')
    return dict(value,inclusive_upper=upper,failed_binding_freeze_full_bound_retained=True)
def retained():
    from tools.okx_overnight import f4dated_control as old
    older=parent.retained();root=c.CONTROL/parent.ROOT_NAME
    values={str(p.relative_to(root)):old.sha(old.read(p)) for p in sorted(root.rglob('*')) if p.is_file()}
    f.require(len(values)==16 and old.sha(f.encoded(values))==
        'd32e3df40308685dcca33445a4142076f5b8d107416018b053431cfd70ee0c8d',
        'F4BIND_ALL_FAILED_FREEZE_BYTES_UNCHANGED')
    controller=c.CONTROL/'f4-cpu-clock-controller-20261127-correction-v1'
    terminal=json.loads(old.read(controller/'terminal-observation.json'))
    f.require(terminal['actual']['MainPID']=='0' and terminal['actual']['ExecMainStatus']=='1'
        and terminal['actual']['NRestarts']=='0' and terminal['cumulative_wait_seconds']==RETAINED_WAIT
        and terminal['native_starts']==terminal['provider_requests']==terminal['new_market_starts']==0,
        'F4BIND_PROVEN_TERMINAL_AND_ALL_WAIT_CHARGED')
    f.require(not list(root.glob('native-*-*g')) and not (root/'resource-admission-attempt.json').exists()
        and (controller/'freeze_a-queue-result.json').is_file(),
        'F4BIND_NO_NATIVE_OR_RAM_ATTEMPT_IN_FAILED_FREEZE')
    f.require(old.sha(old.read(root/'STOP.json'))==
        '4248793607c5788987eff9f13ba89c446b6a76a8ae69bbc3ffed7dd724e13443',
        'F4BIND_FAILED_FREEZE_STOP_RETAINED')
    return dict(older=older,failed_root_sha256=old.sha(f.encoded(values)),terminal=terminal,
        additional_wait_seconds=0,retained_total_wait_seconds=RETAINED_WAIT)
def install_executable_join(db,shared_db,*,executable_sha256,now_ms,qualification_policy=None):
    from tools.okx_overnight import f4dated_authority as dated,f4cpuclock as clock_policy
    from tools.okx_overnight.f4r_authority import immutable_record
    if qualification_policy is None:
        qualification_policy=__import__(__name__,fromlist=['pending'])
    else:
        from tools.okx_overnight import f4exact,f4disk,f4metadata,f4closeout28,f4reentry
        f.require(qualification_policy in (f4exact,f4disk,f4metadata,f4closeout28,f4reentry) and qualification_policy.selected(),
            'F4BIND_EXACT_SUCCESSOR_QUALIFIER')
    qualification_policy.pending(db,now_ms=now_ms)
    body,pin=authority(db)
    f.require(_record(shared_db,TABLE)==(body,pin),'F4BIND_BOTH_LEDGER_WITNESSES')
    tables=(cpu.JOIN_TABLE,clock_policy.JOIN_TABLE,parent.JOIN_TABLE,JOIN_TABLE)
    for target in (db,shared_db):
        f.require(not any(target.execute('SELECT 1 FROM sqlite_master WHERE name=?',(t,)).fetchone()
            for t in tables),'F4BIND_ONE_UNUSED_EXECUTABLE_JOIN')
    result=dated.install_executable_join(db,shared_db,executable_sha256=executable_sha256,
        now_ms=now_ms,qualification_policy=qualification_policy)
    cpu_join=dict(schema='HMD_F4_CPU_EXECUTABLE_JOIN_V1',authority_sha256=cpu.authority(db)[1],
        financial_join_sha256=result['sha256'],executable_source_zip_sha256=executable_sha256,
        financial_worker_token=cpu.WORKER_TOKEN,cpu_supplement_token=cpu.CPU_TOKEN)
    sha=lambda v:hashlib.sha256(f.encoded(v)).hexdigest()
    clock_join=dict(schema='HMD_F4_CPU_CLOCK_EXECUTABLE_JOIN_V1',authority_sha256=clock_policy.authority(db)[1],
        cpu_join_sha256=sha(cpu_join),executable_source_zip_sha256=executable_sha256)
    repair_join=dict(schema='HMD_F4_CPU_CLOCK_TECHNICAL_JOIN_V1',authority_sha256=OLD_AUTHORITY,
        parent_join_sha256=sha(clock_join),executable_source_zip_sha256=executable_sha256)
    own_join=dict(schema='HMD_F4_BINDING_CONTINUATION_JOIN_V1',authority_sha256=pin,
        parent_join_sha256=sha(repair_join),executable_source_zip_sha256=executable_sha256)
    for target in (db,shared_db):
        with f.transaction(target):
            for table,value in zip(tables,(cpu_join,clock_join,repair_join,own_join)):
                immutable_record(target,table,value)
    return result
def financial_source(db,*,token,executable_sha256):
    _,pin=authority(db);value,_=_record(db,JOIN_TABLE)
    f.require(value==dict(schema='HMD_F4_BINDING_CONTINUATION_JOIN_V1',authority_sha256=pin,
        parent_join_sha256=_record(db,parent.JOIN_TABLE)[1],executable_source_zip_sha256=executable_sha256),
        'F4BIND_EXACT_QUALIFIED_FINANCIAL_JOIN')
    return parent.financial_source(db,token=token,executable_sha256=executable_sha256)
def settle_preparation(db,*,now_ms):
    pending(db,now_ms=now_ms)
    for token,cap,outcome,fault in ((cpu.parent.parent.parent.TOKEN,cpu.parent.parent.parent.PREP,
        'FAILED','F4_PRIOR_MATCHING_CPU_PHASE_STOP'),(cpu.parent.parent.TOKEN,cpu.parent.parent.PREP,'PASS',None),
        (cpu.TOKEN,cpu.PREP,'PASS',None)):
        f.settle(db,binding=cpu.BINDING,token=token,actual=cap,outcome=outcome,fault=fault,now_ms=now_ms)
def prep_roots():return (*parent.prep_roots(),c.CONTROL/ROOT_NAME)
