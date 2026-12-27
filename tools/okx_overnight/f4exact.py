"""One explicitly approved exact-SQLite successor; no import-time IO/grants."""
import hashlib
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f4binding_continuation as parent,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.f4dated_authority import _record

DOC='OKX_F4_SQLITE_EXACT_SUCCESSOR_PROPOSAL_20261127.md'
EXECUTION_DOC='OKX_F4_SQLITE_EXACT_EXECUTION_20261127.md'
CARD_COMMIT='40f8fa6'
PROPOSAL='7090ce7762a3cc572b2b91a53c14aed8ce17d56aed0885cf1721e4757136cfe3'
OWNER='Duyệt F4 SQLITE-EXACT SUCCESSOR đúng card'
TABLE='f4_sqlite_exact_successor_20261127'
JOIN_TABLE='f4_sqlite_exact_join_20261127'
ROOT_NAME='f4-sqlite-exact-successor-20261127-v1'
OLD_AUTHORITY='9aa4d50d5c79098ba73a9be9e5b347017debf4a080b1e348617a16d6b7e3e3a3'
TOKEN=hashlib.sha256(b'F4-SQLITE-EXACT-20261127-ONE-PREP').hexdigest()
PREP=f.costs(cpu_millis=3000000,read_bytes=50*f.GIB,output_bytes=4*f.GIB)
ADDITION=PREP
PRICING_PREP={k:parent.PRICING_PREP[k]+PREP[k] for k in PREP}
FINITE_CAPS={k:parent.FINITE_CAPS[k]+PREP[k] for k in PREP}
WHOLE_CAPS={k:parent.WHOLE_CAPS[k]+PREP[k] for k in PREP}
STAGE_CAP=tuple(parent.STAGE_CAP[i]+PREP[k] for i,k in enumerate(('cpu_millis','read_bytes','output_bytes')))
NEW,INCLUSIVE,CAPS=({k:getattr(parent,name)[k]+PREP[k] for k in PREP} for name in ('NEW','INCLUSIVE','CAPS'))
FINITE_READ_CAP,WHOLE_READ_CAP=FINITE_CAPS['read_bytes'],WHOLE_CAPS['read_bytes']
RETAINED_WAIT=RETAINED_TOTAL_WAIT=13404
ROWS=parent.ROWS
PARENT_FAILURE='F4_SQLITE_EXACT_PREDECESSOR_CPU_STOP'
_CACHE=OrderedDict()

def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY) in c.EXACT_CONTEXTS
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())
def expected():
    return dict(schema='HMD_F4_SQLITE_EXACT_SUCCESSOR_V1',proposal_sha256=PROPOSAL,owner_approval=OWNER,
        parent_authority_sha256=OLD_AUTHORITY,root_name=ROOT_NAME,prep_cap=PREP,prior_prep_cap=parent.PREP,
        finite_caps=FINITE_CAPS,whole_caps=WHOLE_CAPS,stage_cap=list(STAGE_CAP),pricing_prep=PRICING_PREP,
        native_numbers=[136,137],retained_test_count=1730,max_offline_starts=4,matching_pairs=1,
        prep_end_epoch=parent.PREP_END,wait_end_epoch=parent.WAIT_END,deadline_epoch=parent.DEADLINE,
        retained_wait_seconds=RETAINED_WAIT,total_wait_cap_seconds=parent.WAIT_CAP,ram_window_seconds=900,
        worker_old_cpu_seconds=240,combined_cpu_millis=12000000,new_market_starts=0,new_gets=0,
        read_manifest_sha256=parent.MANIFEST,financial_manifest_sha256=parent.cpu.read_pin.OLD,
        old_rows_sha256=parent.ROWS,old_costs_reset=False)
def validate(body):
    want=expected();extra={'source_commit','source_sha256','retained_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4EXACT_APPROVED_NUMERICAL_CARD')
    for key in extra-{'source_commit'}:f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(v in '0123456789abcdef' for v in body['source_commit']),'F4EXACT_COMMITTED_SOURCE')
    return body
def authority(db):
    f.require(selected() and parent.authority(db)[1]==OLD_AUTHORITY,'F4EXACT_AUTHENTIC_TERMINAL_PARENT')
    body,pin=_record(db,TABLE);validate(body);return body,pin
def old_rows(db):return db.execute('SELECT * FROM reservations WHERE token!=? ORDER BY rowid',(TOKEN,)).fetchall()
def original_holds():
    cpu=parent.cpu
    return {cpu.parent.parent.parent.TOKEN,cpu.parent.TOKEN,cpu.WORKER_TOKEN,cpu.HOST_TOKEN,cpu.TOKEN,cpu.CPU_TOKEN}
def old_pending(db):
    f.require(hashlib.sha256(f.encoded(old_rows(db))).hexdigest()==parent.ROWS,'F4EXACT_ALL115_OLD_ROWS_UNCHANGED')
    f.require({r[0] for r in db.execute("SELECT token FROM reservations WHERE state='PENDING'")}
        -{TOKEN}==original_holds(),'F4EXACT_RETAINED_SIX_OLD_HOLDS')
def pending(db,*,now_ms):
    value=authority(db);f._meta(db,parent.BINDING,now_ms);parent.clock(now_ms/1000);old_pending(db)
    row=db.execute('SELECT stage,kind,source_sha,reserved,actual,state,fault,gets,response FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    f.require(row is not None and row[:3]==('F4','PREP',value[0]['source_sha256'])
        and __import__('json').loads(row[3])==PREP and row[4:]==(None,'PENDING',None,0,0),
        'F4EXACT_ONE_UNUSED_ZERO_GET_PREP')
    return value
def permits_extra_hold(db,*,token,stage,kind,budget,source_sha,now_ms):
    if not selected() or not exists(db) or token!=TOKEN:return False
    body,_=authority(db);parent.clock(now_ms/1000,initial=True);old_pending(db)
    f.require((stage,kind,budget,source_sha)==('F4','PREP',PREP,body['source_sha256'])
        and not db.execute('SELECT 1 FROM reservations WHERE token=?',(TOKEN,)).fetchone(),
        'F4EXACT_ONE_EXPLICIT_NEW_PREP_NOT_MARKET')
    return True
def install(db,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    parent.clock(now_ms/1000,initial=True)
    with f.transaction(db):
        f.require(selected() and not exists(db),'F4EXACT_ONE_UNUSED_SUCCESSOR')
        f.require(parent.pending(db,now_ms=now_ms)[1]==OLD_AUTHORITY,'F4EXACT_PRE_APPEND_OLD_PENDING')
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body=validate(dict(expected(),source_commit=source_commit,source_sha256=source_sha256,retained_sha256=retained_sha256))
        pin=immutable_record(db,TABLE,body)
        f.require(rows==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),'F4EXACT_WITNESS_ONLY_INSTALL')
    return dict(authority=body,sha256=pin)
def authenticated_deadline(db):
    from tools.okx_overnight.f4_witness_snapshot import deadline
    # Keep the sixteen-table parent fence and read the two additive live rows
    # together. Never skip either previous or new authority, even on cache hits.
    f.require(parent.parent.authenticated_deadline(db)==parent.DEADLINE,'F4EXACT_PARENT_FIXED_DEADLINE')
    return deadline(db,cache=_CACHE,read_records=lambda target:tuple((table,_record(target,table)[1])
        for table in (parent.TABLE,TABLE)),validate=authority,now=time.monotonic,deadline_epoch=parent.DEADLINE)
def effective_caps(db,previous):
    if selected() and exists(db):authority(db);return dict(FINITE_CAPS)
    return parent.effective_caps(db,previous)
def effective_stages(db,previous):
    if selected() and exists(db):authority(db);return dict(previous,F4=STAGE_CAP)
    return parent.effective_stages(db,previous)
def shared_caps(db,*,now_ms,base,complete):
    if selected() and exists(db):
        body,_=_record(db,TABLE);validate(body)
        f.require(_record(db,parent.TABLE)[1]==OLD_AUTHORITY,'F4EXACT_SHARED_SPARSE_PARENT')
    return parent.shared_caps(db,now_ms=now_ms,base=base,complete=complete)
def runtime_binding(db,receipt):
    f.require(authority(db)==(receipt['authority'],receipt['sha256']),'F4EXACT_AUTHENTIC_RUNTIME_BINDING')
    return parent.BINDING
def install_executable_join(db,shared_db,*,executable_sha256,now_ms,qualification_policy=None):
    from tools.okx_overnight.f4r_authority import immutable_record
    if qualification_policy is None:qualification_policy=__import__(__name__,fromlist=['pending'])
    else:
        from tools.okx_overnight import f4disk,f4metadata,f4closeout28,f4reentry
        f.require(qualification_policy in (f4disk,f4metadata,f4closeout28,f4reentry) and qualification_policy.selected(),
            'F4EXACT_EXPLICIT_DISK_QUALIFIER')
    qualification_policy.pending(db,now_ms=now_ms);body,pin=authority(db)
    f.require(_record(shared_db,TABLE)==(body,pin),'F4EXACT_BOTH_LEDGERS_SAME_WITNESS')
    for target in (db,shared_db):f.require(not target.execute('SELECT 1 FROM sqlite_master WHERE name=?',(JOIN_TABLE,)).fetchone(),'F4EXACT_ONE_JOIN')
    result=parent.install_executable_join(db,shared_db,executable_sha256=executable_sha256,
        now_ms=now_ms,qualification_policy=qualification_policy)
    value=dict(schema='HMD_F4_SQLITE_EXACT_JOIN_V1',authority_sha256=pin,
        parent_join_sha256=_record(db,parent.JOIN_TABLE)[1],executable_source_zip_sha256=executable_sha256)
    for target in (db,shared_db):
        with f.transaction(target):immutable_record(target,JOIN_TABLE,value)
    return result
def financial_source(db,*,token,executable_sha256):
    _,pin=authority(db);value,_=_record(db,JOIN_TABLE)
    f.require(value==dict(schema='HMD_F4_SQLITE_EXACT_JOIN_V1',authority_sha256=pin,
        parent_join_sha256=_record(db,parent.JOIN_TABLE)[1],executable_source_zip_sha256=executable_sha256),
        'F4EXACT_QUALIFIED_SOURCE_FINANCIAL_JOIN')
    return parent.financial_source(db,token=token,executable_sha256=executable_sha256)
def settle_preparation(db,*,now_ms):
    pending(db,now_ms=now_ms);cpu=parent.cpu
    rows=((cpu.parent.parent.parent.TOKEN,cpu.parent.parent.parent.PREP,'FAILED','F4_PRIOR_MATCHING_CPU_PHASE_STOP'),
        (cpu.parent.parent.TOKEN,cpu.parent.parent.PREP,'PASS',None),
        (cpu.TOKEN,cpu.PREP,'FAILED','F4_SQLITE_EXACT_PREDECESSOR_CPU_STOP'),(TOKEN,PREP,'PASS',None))
    for token,cap,outcome,fault in rows:
        f.settle(db,binding=parent.BINDING,token=token,actual=cap,outcome=outcome,fault=fault,now_ms=now_ms)
def prep_roots():return (*parent.prep_roots(),c.CONTROL/ROOT_NAME)
def plan():return dict(parent.plan(),prep_cap=PREP)
def whole_plan():
    actions=plan()['actions'];base=dict(cpu_millis=500000,read_bytes=4*f.GIB,output_bytes=128*1024**2,wall_seconds=1800)
    total={k:base[k]+sum(v[k] for v in actions.values()) for k in base}
    total['output_bytes']+=2*f.GIB+4*128*1024**2
    f.require(all(total[k]<=PREP[k] for k in PREP if k in total),'F4EXACT_FULL_OFFLINE_PRICE_FIT')
    return dict(total,cap=PREP,old_full_prep=parent.PREP,old_costs_reset=False)
def retained():
    from tools.okx_overnight import f4dated_control as old
    root=c.CONTROL/parent.ROOT_NAME;controller=c.CONTROL/'f4-binding-continuation-controller-20261127-v1'
    relative=('STOP.json','authority.json','action-native_a-result.json','action-native_b-result.json',
        'action-finite-intent.json','action-finite-result.json','native-134-2g/config.json',
        'native-134-2g/source.zip','native-135-1g/config.json','native-135-1g/source.zip')
    pins={name:old.sha(old.read(root/name)) for name in relative}
    f.require(old.sha(old.read(root/'native-134-2g/source.zip'))==
        'b8f883cb51e7a8acdd62f1b284cd3fd3f4c87c5374e91c24d070986d310d7a3c', 'F4EXACT_PREVIOUS_ZIP_RETAINED')
    stop=__import__('json').loads(old.read(root/'STOP.json'))
    f.require(stop['status']=='STOP_RETAINED' and stop['action']=='finite'
        and not (root/'action-ongoing-intent.json').exists() and not (root/'action-create-intent.json').exists()
        and not (root/'commission-intent.json').exists(),'F4EXACT_MATCHING_FAILED_BEFORE_CREATE_NO_RETRY')
    matching=root/'full-density-clock-corrected/finite'
    for name,pin in (('result.json','05eb7d9e605f22aa7cdd1009f43a839be5dc4a07520cb4773af0ffa46cca2492'),
        ('inspect.json','b0e0c8e8e2550a2dcbe5d951ab363185ce17be7a56215b3f131c87bc8560eef7')):
        f.require(old.sha(old.read(matching/name))==pin,'F4EXACT_EXACT_FAILED_MATCHING_RECEIPTS_RETAINED')
        pins['full-density-clock-corrected/finite/'+name]=pin
    for cid,exit_code in (('e6ef42497a6f01117c1b5f90d70f3eb0ad8d7ffdfd1f4a14d2ffc0ea5cd9d3f6',0),
        ('6e0f6cdda6deed461dc52985a5d54c3ba5c98b5d09c3434f2e893a21c4c04467',0),
        ('f9f4ff1401efbfa7e25338e52ca5b2a5ef78d1c245110c04be5f2325855f39c3',1)):
        actual=__import__('json').loads(old.call(['sudo','-n','docker','inspect',cid]))[0]
        f.require(actual['Id']==cid and actual['State']['Status']=='exited'
            and actual['State']['Pid']==0 and actual['State']['ExitCode']==exit_code
            and not actual['State']['OOMKilled'] and actual['RestartCount']==0,
            'F4EXACT_PREDECESSOR_ACTUAL_TERMINAL_NO_OOM_OR_RESTART')
    terminal=dict(line.split('=',1) for line in old.call(['sudo','-n','systemctl','show',
        'primus-hmd-okx-f4-binding-native-b-matching-20261127.service',
        '--property=MainPID,ExecMainStatus,NRestarts']).decode().splitlines())
    f.require(terminal==dict(MainPID='0',ExecMainStatus='1',NRestarts='0'),'F4EXACT_OLD_COORDINATOR_TERMINAL')
    debits=[__import__('json').loads(old.read(p))['wait_seconds_upper'] for p in controller.glob('*-wait-debit.json')]
    f.require(parent.RETAINED_WAIT+sum(debits)==RETAINED_WAIT,'F4EXACT_ALL_OLD_WAIT_RETAINED')
    return dict(retained_pins=pins,terminal=terminal,additional_wait_seconds=0,retained_total_wait_seconds=RETAINED_WAIT)
