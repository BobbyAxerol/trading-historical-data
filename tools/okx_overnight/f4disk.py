"""Explicit disk-STOP successor: retain old proof/costs, never reopen its root."""
import hashlib
import math
import os
from collections import OrderedDict
from tools.okx_overnight import f4exact as parent, f4r_context as c, f_finish_budget as f
from tools.okx_overnight.f4dated_authority import _record

DOC='OKX_F4_DISK_STOP_READMISSION_PROPOSAL_20261127.md'
EXECUTION_DOC='OKX_F4_DISK_STOP_READMISSION_EXECUTION_20261127.md'
CARD_COMMIT='5872a6a'
PROPOSAL='052c3e70073b80d28628d8cbe6fe58a3b29130df59e08a1d7f9458e29ef821e0'
OWNER='Duyệt hết nhé'
TABLE='f4_disk_stop_readmission_20261127'
JOIN_TABLE='f4_disk_stop_join_20261127'
ROOT_NAME='f4-disk-stop-readmission-20261127-v1'
OLD_AUTHORITY='00aed5c2ef169e6ec80a2ac9db83286477cfcefbb4592b74292b3590806ce09f'
ROWS='0cbde3cde09a08ee1c92013490454b6df69cef67ce0b77ac3a63d957140c8faf'
TOKEN=hashlib.sha256(b'F4-DISK-STOP-READMISSION-20261127-ONE-PREP').hexdigest()
PREP=f.costs(cpu_millis=3000000,read_bytes=50*f.GIB,output_bytes=4*f.GIB)
ADDITION=PREP
PRICING_PREP,FINITE_CAPS,WHOLE_CAPS,NEW,INCLUSIVE,CAPS=(
    {k:getattr(parent,name)[k]+PREP[k] for k in PREP}
    for name in ('PRICING_PREP','FINITE_CAPS','WHOLE_CAPS','NEW','INCLUSIVE','CAPS'))
STAGE_CAP=tuple(parent.STAGE_CAP[i]+PREP[k] for i,k in enumerate(('cpu_millis','read_bytes','output_bytes')))
FINITE_READ_CAP,WHOLE_READ_CAP=FINITE_CAPS['read_bytes'],WHOLE_CAPS['read_bytes']
RETAINED_WAIT=RETAINED_TOTAL_WAIT=14360
WAIT_CAP=18000
RAM_WINDOW_SECONDS=1800
PARENT_FAILURE='F4_DISK_STOP_PREDECESSOR_FULL_PREP_RETAINED'
_CACHE=OrderedDict()

def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY) in c.DISK_CONTEXTS
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())
def expected():
    return dict(schema='HMD_F4_DISK_STOP_READMISSION_V1',proposal_sha256=PROPOSAL,owner_approval=OWNER,
        parent_authority_sha256=OLD_AUTHORITY,root_name=ROOT_NAME,prep_cap=PREP,prior_prep_cap=parent.PREP,
        finite_caps=FINITE_CAPS,whole_caps=WHOLE_CAPS,stage_cap=list(STAGE_CAP),pricing_prep=PRICING_PREP,
        native_numbers=[138,139],retained_test_count=1747,max_offline_starts=4,matching_pairs=1,
        prep_end_epoch=parent.PREP_END,wait_end_epoch=parent.WAIT_END,deadline_epoch=parent.DEADLINE,
        retained_wait_seconds=RETAINED_WAIT,total_wait_cap_seconds=WAIT_CAP,ram_window_seconds=RAM_WINDOW_SECONDS,
        worker_old_cpu_seconds=240,combined_cpu_millis=12000000,new_market_starts=0,new_gets=0,
        read_manifest_sha256=parent.MANIFEST,financial_manifest_sha256=parent.cpu.read_pin.OLD,
        old_rows_sha256=ROWS,old_costs_reset=False)
def validate(body):
    want=expected();extra={'source_commit','source_sha256','retained_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4DISK_EXACT_NUMERICAL_CARD')
    for key in extra-{'source_commit'}:f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(v in '0123456789abcdef' for v in body['source_commit']),'F4DISK_COMMITTED_SOURCE')
    return body
def authority(db):
    f.require(selected() and parent.authority(db)[1]==OLD_AUTHORITY,'F4DISK_AUTHENTIC_FAILED_PARENT')
    body,pin=_record(db,TABLE);validate(body);return body,pin
def old_rows(db):return db.execute('SELECT * FROM reservations WHERE token!=? ORDER BY rowid',(TOKEN,)).fetchall()
def original_holds():return parent.original_holds()|{parent.TOKEN}
def old_pending(db):
    f.require(hashlib.sha256(f.encoded(old_rows(db))).hexdigest()==ROWS,'F4DISK_ALL116_OLD_ROWS_UNCHANGED')
    f.require({r[0] for r in db.execute("SELECT token FROM reservations WHERE state='PENDING'")}
        -{TOKEN}==original_holds(),'F4DISK_SEVEN_RETAINED_HOLDS')
def pending(db,*,now_ms):
    value=authority(db);f._meta(db,parent.BINDING,now_ms);parent.clock(now_ms/1000);old_pending(db)
    row=db.execute('SELECT stage,kind,source_sha,reserved,actual,state,fault,gets,response FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    f.require(row is not None and row[:3]==('F4','PREP',value[0]['source_sha256'])
        and __import__('json').loads(row[3])==PREP and row[4:]==(None,'PENDING',None,0,0),
        'F4DISK_ONE_NEW_ZERO_GET_PREP')
    return value
def permits_extra_hold(db,*,token,stage,kind,budget,source_sha,now_ms):
    if not selected() or not exists(db) or token!=TOKEN:return False
    body,_=authority(db);parent.clock(now_ms/1000,initial=True);old_pending(db)
    f.require((stage,kind,budget,source_sha)==('F4','PREP',PREP,body['source_sha256'])
        and not db.execute('SELECT 1 FROM reservations WHERE token=?',(TOKEN,)).fetchone(),'F4DISK_ONE_EXPLICIT_HOLD')
    return True
def install(db,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    parent.clock(now_ms/1000,initial=True)
    with f.transaction(db):
        f.require(selected() and not exists(db),'F4DISK_ONE_UNUSED_SUCCESSOR')
        f.require(parent.pending(db,now_ms=now_ms)[1]==OLD_AUTHORITY,'F4DISK_PRE_APPEND_PARENT_PENDING')
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        f.require(hashlib.sha256(f.encoded(rows)).hexdigest()==ROWS,'F4DISK_EXACT_PRE_APPEND_ROWS')
        body=validate(dict(expected(),source_commit=source_commit,source_sha256=source_sha256,retained_sha256=retained_sha256))
        pin=immutable_record(db,TABLE,body)
        f.require(rows==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),'F4DISK_WITNESS_ONLY_INSTALL')
    return dict(authority=body,sha256=pin)
def authenticated_deadline(db):
    from tools.okx_overnight.f4_witness_snapshot import deadline
    f.require(parent.authenticated_deadline(db)==parent.DEADLINE,'F4DISK_PARENT_DEADLINE_UNCHANGED')
    return deadline(db,cache=_CACHE,read_records=lambda target:((TABLE,_record(target,TABLE)[1]),),
        validate=authority,now=__import__('time').monotonic,deadline_epoch=parent.DEADLINE)
def effective_caps(db,previous):
    if selected() and exists(db):authority(db);return dict(FINITE_CAPS)
    return parent.effective_caps(db,previous)
def effective_stages(db,previous):
    if selected() and exists(db):authority(db);return dict(previous,F4=STAGE_CAP)
    return parent.effective_stages(db,previous)
def shared_caps(db,*,now_ms,base,complete):
    if selected() and exists(db):
        body,_=_record(db,TABLE);validate(body)
        f.require(_record(db,parent.TABLE)[1]==OLD_AUTHORITY,'F4DISK_SHARED_SPARSE_PARENT')
    return parent.shared_caps(db,now_ms=now_ms,base=base,complete=complete)
def runtime_binding(db,receipt):
    f.require(authority(db)==(receipt['authority'],receipt['sha256']),'F4DISK_AUTHENTIC_RUNTIME_BINDING')
    return parent.BINDING
def install_executable_join(db,shared_db,*,executable_sha256,now_ms,qualification_policy=None):
    from tools.okx_overnight.f4r_authority import immutable_record
    if qualification_policy is None:qualification_policy=__import__(__name__,fromlist=['pending'])
    else:
        from tools.okx_overnight import f4metadata,f4closeout28,f4reentry
        f.require(qualification_policy in (f4metadata,f4closeout28,f4reentry) and qualification_policy.selected(),
            'F4DISK_EXPLICIT_METADATA_QUALIFIER')
    qualification_policy.pending(db,now_ms=now_ms);body,pin=authority(db)
    f.require(_record(shared_db,TABLE)==(body,pin),'F4DISK_BOTH_LEDGERS_SAME_WITNESS')
    for target in (db,shared_db):f.require(not target.execute('SELECT 1 FROM sqlite_master WHERE name=?',(JOIN_TABLE,)).fetchone(),'F4DISK_ONE_JOIN')
    result=parent.install_executable_join(db,shared_db,executable_sha256=executable_sha256,
        now_ms=now_ms,qualification_policy=qualification_policy)
    value=dict(schema='HMD_F4_DISK_STOP_JOIN_V1',authority_sha256=pin,
        parent_join_sha256=_record(db,parent.JOIN_TABLE)[1],executable_source_zip_sha256=executable_sha256)
    for target in (db,shared_db):
        with f.transaction(target):immutable_record(target,JOIN_TABLE,value)
    return result
def financial_source(db,*,token,executable_sha256):
    _,pin=authority(db);value,_=_record(db,JOIN_TABLE)
    f.require(value==dict(schema='HMD_F4_DISK_STOP_JOIN_V1',authority_sha256=pin,
        parent_join_sha256=_record(db,parent.JOIN_TABLE)[1],executable_source_zip_sha256=executable_sha256),
        'F4DISK_QUALIFIED_FINANCIAL_JOIN')
    return parent.financial_source(db,token=token,executable_sha256=executable_sha256)
def settle_preparation(db,*,now_ms):
    pending(db,now_ms=now_ms);cpu=parent.cpu
    rows=((cpu.parent.parent.parent.TOKEN,cpu.parent.parent.parent.PREP,'FAILED','F4_PRIOR_MATCHING_CPU_PHASE_STOP'),
        (cpu.parent.parent.TOKEN,cpu.parent.parent.PREP,'PASS',None),
        (cpu.TOKEN,cpu.PREP,'FAILED','F4_SQLITE_EXACT_PREDECESSOR_CPU_STOP'),
        (parent.TOKEN,parent.PREP,'FAILED',PARENT_FAILURE),(TOKEN,PREP,'PASS',None))
    for token,cap,outcome,fault in rows:
        f.settle(db,binding=parent.BINDING,token=token,actual=cap,outcome=outcome,fault=fault,now_ms=now_ms)
def prep_roots():return (*parent.prep_roots(),c.CONTROL/ROOT_NAME)
def plan():return dict(parent.plan(),prep_cap=PREP)
def whole_plan():return dict(parent.whole_plan(),cap=PREP,old_full_prep=parent.PREP)
def ram_clock(first,end,now):
    f.require(all(type(v) in (int,float) and math.isfinite(v) for v in (first,end,now))
        and parent.FIRST<=first<=now<end<=min(first+RAM_WINDOW_SECONDS,parent.WAIT_END),
        'F4DISK_ONE_NEW_SHARED1800_WINDOW')
    parent.clock(now,initial=True)
def resources_ready(*,root_free,root_inodes,volume_free,volume_inodes,available):
    values=(root_free,root_inodes,volume_free,volume_inodes,available)
    f.require(all(type(v) is int and v>=0 for v in values),'F4DISK_EXACT_RESOURCE_SAMPLE')
    return root_free>=105*f.GIB and volume_free>=305*f.GIB and \
        root_inodes>=100000 and volume_inodes>=100000 and available>=8*f.GIB
def retained():
    from tools.okx_overnight import f4dated_control as old
    root=c.CONTROL/parent.ROOT_NAME;controller=c.CONTROL/'f4-sqlite-exact-controller-20261127-v1'
    f.require(old.sha(old.read(root/'STOP.json'))=='457c3be439e32e64f1e9cf182057daf1c29dd539b4ac53345a9bf1edc73be64b',
        'F4DISK_EXACT_DISK_STOP_RETAINED')
    f.require(not (root/'native-137-1g/native-start-intent.json').exists()
        and not list(root.glob('full-density-*/*/intent.json'))
        and not (root/'commission-intent.json').exists(),'F4DISK_NO137_MATCHING_OR_COMMISSION')
    pins={str(p.relative_to(root)):old.sha(old.read(p)) for p in root.rglob('*') if p.is_file()}
    f.require(pins['native-136-2g/config.json']=='191536150edfd2dd8d845735e61620320d646387061179ecbb39e45b8446cba0'
        and pins['native-137-1g/config.json']=='9bb197804beb1ebb0728851b0bdffd21ea4ae0dbec8131fce5dd0d414e2e9b06',
        'F4DISK_BOTH_OLD_FREEZES_RETAINED')
    actual=__import__('json').loads(old.call(['sudo','-n','docker','inspect',
        '4bb8d25b09077f402b723aa19eab6ecbcd8f30e5de20c9de64cbce1a3b3665d0']))[0]
    f.require(actual['State']['Status']=='exited' and actual['State']['Pid']==actual['State']['ExitCode']==0
        and not actual['State']['OOMKilled'] and actual['RestartCount']==0,'F4DISK_NATIVE136_ACTUAL_PASS_RETAINED')
    terminal=dict(line.split('=',1) for line in old.call(['sudo','-n','systemctl','show',
        'primus-hmd-okx-f4-sqlite-exact-native-b-matching-20261127.service',
        '--property=MainPID,ExecMainStatus,NRestarts']).decode().splitlines())
    f.require(terminal==dict(MainPID='0',ExecMainStatus='1',NRestarts='0'),'F4DISK_OLD_CONTROLLER_TERMINAL')
    debits=[__import__('json').loads(old.read(p))['wait_seconds_upper'] for p in controller.glob('*-wait-debit.json')]
    f.require(parent.RETAINED_WAIT+sum(debits)==RETAINED_WAIT,'F4DISK_KEEP_ALL14360_WAIT')
    return dict(retained_pins=pins,terminal=terminal,additional_wait_seconds=0,retained_total_wait_seconds=RETAINED_WAIT)
