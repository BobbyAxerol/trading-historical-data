"""Owner-approved additive metadata-proof qualification; no import-time IO."""
import hashlib
import os
from collections import OrderedDict
from tools.okx_overnight import f4disk as parent, f4r_context as c, f_finish_budget as f
from tools.okx_overnight.f4dated_authority import _record

DOC='OKX_F4_METADATA_PROOF_QUALIFICATION_PROPOSAL_20261127.md'
EXECUTION_DOC='OKX_F4_METADATA_PROOF_QUALIFICATION_EXECUTION_20261127.md'
CARD_COMMIT='316e49b'
PROPOSAL='ab0cfb74acb2b235ae75f28d8a2d6991dec53e6e18bdb34c8020456085bb53a3'
OWNER='Duyệt F4 METADATA-PROOF QUALIFICATION đúng card'
TABLE='f4_metadata_proof_qualification_20261127'
JOIN_TABLE='f4_metadata_proof_join_20261127'
ROOT_NAME='f4-metadata-proof-qualification-20261127-v1'
OLD_AUTHORITY='47114d8c143283b4e5d82d5a08f86b728ff05312bd6c292a0c62759cbfb2d47c'
ROWS='96877306806d99e7c2b5d7517e17675c4077da974186670f3c488e967bd57575'
TOKEN=hashlib.sha256(b'F4-METADATA-PROOF-20261127-ONE-PREP').hexdigest()
PREP=f.costs(cpu_millis=6000000,read_bytes=128*f.GIB,output_bytes=8*f.GIB)
ADDITION=PREP
PRICING_PREP,FINITE_CAPS,WHOLE_CAPS,NEW,INCLUSIVE,CAPS=(
    {k:getattr(parent,name)[k]+PREP[k] for k in PREP}
    for name in ('PRICING_PREP','FINITE_CAPS','WHOLE_CAPS','NEW','INCLUSIVE','CAPS'))
STAGE_CAP=tuple(parent.STAGE_CAP[i]+PREP[k] for i,k in enumerate(('cpu_millis','read_bytes','output_bytes')))
FINITE_READ_CAP,WHOLE_READ_CAP=FINITE_CAPS['read_bytes'],WHOLE_CAPS['read_bytes']
RETAINED_WAIT=RETAINED_TOTAL_WAIT=14453
PARENT_FAILURE='F4_METADATA_PROOF_PREDECESSOR_FULL_PREP_RETAINED'
_CACHE=OrderedDict()

def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY) in c.METADATA_LINEAGE
def clock(now,*,initial=False):
    parent.clock(now,initial=initial)
    if initial:f.require(now+whole_plan()['wall_seconds']<parent.PREP_END,'F4META_ENTIRE_DOUBLE_GROUP_CLOCK_FIT')
def correction_reason(value):
    f.require(type(value) is dict and set(value)=={'kind','failed_sha256','source_commit'}
        and value['kind'] in ('IMPLEMENTATION','FIXTURE','MEASUREMENT_HOT_PATH'),
        'F4META_ONLY_PRICED_TECHNICAL_CORRECTION')
    f.digest(value['failed_sha256'])
    f.require(type(value['source_commit']) is str and len(value['source_commit'])==40
        and all(x in '0123456789abcdef' for x in value['source_commit']),'F4META_CORRECTION_COMMITTED_SOURCE')
    return value
def correction_source(diagnosis,supplement,*,diagnosis_sha256,head):
    correction_reason(diagnosis);f.digest(diagnosis_sha256)
    f.require(type(supplement) is dict and supplement==dict(schema='HMD_F4_METADATA_PREFREEZE_SOURCE_V1',
        diagnosis_sha256=diagnosis_sha256,base_source_commit=diagnosis['source_commit'],source_commit=head,
        proposal_sha256=PROPOSAL) and head!=diagnosis['source_commit'],'F4META_EXACT_APPEND_ONLY_SOURCE_SUPPLEMENT')
    return correction_reason(dict(diagnosis,source_commit=head))
def executable_qualification(db):
    """Financial witness stays immutable; correction source gets its own pin."""
    body,pin=authority(db)
    if os.environ.get(c.KEY)==c.METADATA_CORRECTED_NAME:
        from tools.okx_overnight import f4dated_control as old
        base=c.CONTROL/ROOT_NAME;root=c.context()['root']
        raw=old.read(base/'technical-correction.json');diagnosis=__import__('json').loads(raw)
        qualified=correction_reason(__import__('json').loads(old.read(root/'technical-correction-witness.json')))
        f.require(qualified['failed_sha256']==old.sha(old.read(base/'primary/STOP.json')),
            'F4META_EXACT_FAILED_PRIMARY_BINDING')
        supplement=base/'source-correction-supplement.json'
        if supplement.exists():
            f.require(qualified==correction_source(diagnosis,__import__('json').loads(old.read(supplement)),
                diagnosis_sha256=old.sha(raw),head=qualified['source_commit']), 'F4META_SOURCE_SUPPLEMENT_JOIN')
        else:f.require(qualified==diagnosis,'F4META_ORIGINAL_CORRECTION_SOURCE_JOIN')
        body=dict(body,source_commit=qualified['source_commit'])
    return body,pin
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())
def expected():
    return dict(schema='HMD_F4_METADATA_PROOF_QUALIFICATION_V1',proposal_sha256=PROPOSAL,owner_approval=OWNER,
        parent_authority_sha256=OLD_AUTHORITY,root_name=ROOT_NAME,prep_cap=PREP,prior_prep_cap=parent.PREP,
        finite_caps=FINITE_CAPS,whole_caps=WHOLE_CAPS,stage_cap=list(STAGE_CAP),pricing_prep=PRICING_PREP,
        native_numbers=[140,141,142,143],retained_test_count=1770,max_offline_starts=8,matching_pairs=2,
        prep_end_epoch=parent.PREP_END,wait_end_epoch=parent.WAIT_END,deadline_epoch=parent.DEADLINE,
        retained_wait_seconds=RETAINED_WAIT,total_wait_cap_seconds=parent.WAIT_CAP,
        ram_window_seconds=parent.RAM_WINDOW_SECONDS,worker_old_cpu_seconds=240,
        combined_cpu_millis=12000000,new_market_starts=0,new_gets=0,
        read_manifest_sha256=parent.MANIFEST,financial_manifest_sha256=parent.cpu.read_pin.OLD,
        old_rows_sha256=ROWS,old_costs_reset=False)
def validate(body):
    want=expected();extra={'source_commit','source_sha256','retained_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4META_EXACT_NUMERICAL_CARD')
    for key in extra-{'source_commit'}:f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(v in '0123456789abcdef' for v in body['source_commit']),'F4META_COMMITTED_SOURCE')
    return body
def authority(db):
    f.require(selected() and parent.authority(db)[1]==OLD_AUTHORITY,'F4META_AUTHENTIC_FAILED_PARENT')
    body,pin=_record(db,TABLE);validate(body);return body,pin
def old_rows(db):return db.execute('SELECT * FROM reservations WHERE token!=? ORDER BY rowid',(TOKEN,)).fetchall()
def original_holds():return parent.original_holds()|{parent.TOKEN}
def old_pending(db):
    f.require(hashlib.sha256(f.encoded(old_rows(db))).hexdigest()==ROWS,'F4META_ALL117_OLD_ROWS_UNCHANGED')
    f.require({r[0] for r in db.execute("SELECT token FROM reservations WHERE state='PENDING'")}
        -{TOKEN}==original_holds(),'F4META_EIGHT_RETAINED_HOLDS')
def pending(db,*,now_ms):
    parent.clock(now_ms/1000)
    return retained_preparation(db,now_ms=now_ms)
def retained_preparation(db,*,now_ms,for_successor_evidence=False):
    value=authority(db)
    meta=f._meta(db,parent.BINDING,now_ms,active=not for_successor_evidence)
    f.require(meta[5] is None,'F4META_RETAINED_LEDGER_NOT_STOPPED')
    old_pending(db)
    row=db.execute('SELECT stage,kind,source_sha,reserved,actual,state,fault,gets,response FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    f.require(row is not None and row[:3]==('F4','PREP',value[0]['source_sha256'])
        and __import__('json').loads(row[3])==PREP and row[4:]==(None,'PENDING',None,0,0),
        'F4META_ONE_NEW_ZERO_GET_PREP')
    return value
def permits_extra_hold(db,*,token,stage,kind,budget,source_sha,now_ms):
    if not selected() or not exists(db) or token!=TOKEN:return False
    body,_=authority(db);parent.clock(now_ms/1000,initial=True);old_pending(db)
    f.require((stage,kind,budget,source_sha)==('F4','PREP',PREP,body['source_sha256'])
        and not db.execute('SELECT 1 FROM reservations WHERE token=?',(TOKEN,)).fetchone(),'F4META_ONE_EXPLICIT_HOLD')
    return True
def install(db,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000,initial=True)
    with f.transaction(db):
        f.require(os.environ.get(c.KEY)==c.METADATA_NAME and not exists(db),'F4META_ONE_UNUSED_PRIMARY')
        f.require(parent.pending(db,now_ms=now_ms)[1]==OLD_AUTHORITY,'F4META_PRE_APPEND_PARENT_PENDING')
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        f.require(hashlib.sha256(f.encoded(rows)).hexdigest()==ROWS,'F4META_EXACT_PRE_APPEND_ROWS')
        body=validate(dict(expected(),source_commit=source_commit,source_sha256=source_sha256,retained_sha256=retained_sha256))
        pin=immutable_record(db,TABLE,body)
        f.require(rows==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),'F4META_WITNESS_ONLY_INSTALL')
    return dict(authority=body,sha256=pin)
def authenticated_deadline(db):
    from tools.okx_overnight.f4_witness_snapshot import deadline
    f.require(parent.authenticated_deadline(db)==parent.DEADLINE,'F4META_PARENT_DEADLINE_UNCHANGED')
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
        f.require(_record(db,parent.TABLE)[1]==OLD_AUTHORITY,'F4META_SHARED_SPARSE_PARENT')
    return parent.shared_caps(db,now_ms=now_ms,base=base,complete=complete)
def runtime_binding(db,receipt):
    f.require(authority(db)==(receipt['authority'],receipt['sha256']),'F4META_AUTHENTIC_RUNTIME_BINDING')
    return parent.BINDING
def install_executable_join(db,shared_db,*,executable_sha256,now_ms,qualification_policy=None):
    from tools.okx_overnight.f4r_authority import immutable_record
    if qualification_policy is None:
        qualification_policy=__import__(__name__,fromlist=['pending'])
    else:
        from tools.okx_overnight import f4closeout28, f4reentry
        f.require(qualification_policy in (f4closeout28, f4reentry)
            and c.authority_module(os.environ.get(c.KEY)) is qualification_policy,
            'F4META_EXACT_CLOSEOUT_QUALIFIER')
    qualification_policy.pending(db,now_ms=now_ms);body,pin=authority(db)
    f.require(_record(shared_db,TABLE)==(body,pin),'F4META_BOTH_LEDGERS_SAME_WITNESS')
    for target in (db,shared_db):f.require(not target.execute('SELECT 1 FROM sqlite_master WHERE name=?',(JOIN_TABLE,)).fetchone(),'F4META_ONE_JOIN')
    result=parent.install_executable_join(db,shared_db,executable_sha256=executable_sha256,
        now_ms=now_ms,qualification_policy=qualification_policy)
    value=dict(schema='HMD_F4_METADATA_PROOF_JOIN_V1',authority_sha256=pin,
        parent_join_sha256=_record(db,parent.JOIN_TABLE)[1],executable_source_zip_sha256=executable_sha256)
    for target in (db,shared_db):
        with f.transaction(target):immutable_record(target,JOIN_TABLE,value)
    return result
def financial_source(db,*,token,executable_sha256):
    _,pin=authority(db);value,_=_record(db,JOIN_TABLE)
    f.require(value==dict(schema='HMD_F4_METADATA_PROOF_JOIN_V1',authority_sha256=pin,
        parent_join_sha256=_record(db,parent.JOIN_TABLE)[1],executable_source_zip_sha256=executable_sha256),
        'F4META_QUALIFIED_FINANCIAL_JOIN')
    return parent.financial_source(db,token=token,executable_sha256=executable_sha256)
def settle_preparation(db,*,now_ms):
    pending(db,now_ms=now_ms)
    settle_retained_preparation(db,now_ms=now_ms)
def settle_retained_preparation(db,*,now_ms):
    cpu=parent.cpu
    rows=((cpu.parent.parent.parent.TOKEN,cpu.parent.parent.parent.PREP,'FAILED','F4_PRIOR_MATCHING_CPU_PHASE_STOP'),
        (cpu.parent.parent.TOKEN,cpu.parent.parent.PREP,'PASS',None),
        (cpu.TOKEN,cpu.PREP,'FAILED','F4_SQLITE_EXACT_PREDECESSOR_CPU_STOP'),
        (parent.parent.TOKEN,parent.parent.PREP,'FAILED',parent.PARENT_FAILURE),
        (parent.TOKEN,parent.PREP,'FAILED',PARENT_FAILURE),(TOKEN,PREP,'PASS',None))
    for token,cap,outcome,fault in rows:
        f.settle(db,binding=parent.BINDING,token=token,actual=cap,outcome=outcome,fault=fault,now_ms=now_ms)
def prep_roots():return (*parent.prep_roots(),c.CONTROL/ROOT_NAME)
def plan():return dict(parent.plan(),prep_cap=PREP)
def whole_plan():
    prior=parent.whole_plan();keys=('cpu_millis','read_bytes','output_bytes','wall_seconds')
    total={k:2*prior[k] for k in keys}
    f.require(all(total[k]<=PREP[k] for k in PREP if k in total),'F4META_BOTH_GROUPS_FULL_PRICE_FIT')
    return dict(total,cap=PREP,old_full_prep=parent.PREP,old_costs_reset=False)
def retained():
    from tools.okx_overnight import f4dated_control as old
    root=c.CONTROL/parent.ROOT_NAME;controller=c.CONTROL/'f4-disk-stop-controller-20261127-v1'
    pins={}
    for name,pin in (('STOP.json','7ca24ccf62bfff0d97f4746326c79f615b1b05c5e8d620af7f6f75076066a3f4'),
        ('full-density-clock-corrected/finite/result.json','6ead12639c812c91c457a511fe3358c18324a2ef0eb16a111410f37a237b1784')):
        f.require(old.sha(old.read(root/name))==pin,'F4META_EXACT_FAILED_PREDECESSOR');pins[name]=pin
    f.require(not (root/'action-ongoing-intent.json').exists() and not (root/'action-create-intent.json').exists()
        and not (root/'commission-intent.json').exists(),'F4META_NO_ONGOING_OR_COMMISSION_INTENT')
    for cid,code in (('763c2349a0f93bc6d7c90807e494a06242de6b8f515e0801196c49bd2be6c927',0),
        ('84f30fb6f2ab3f494e515ecf74702aa91ee7bce9caef2015b507c72b86e46cf2',0),
        ('4d1e5cd96342e3865784041e49d86874d8ffdc60ce6a61c2898166cb7269963d',1)):
        actual=__import__('json').loads(old.call(['sudo','-n','docker','inspect',cid]))[0]
        f.require(actual['Id']==cid and actual['State']['Status']=='exited' and actual['State']['Pid']==0
            and actual['State']['ExitCode']==code and not actual['State']['OOMKilled']
            and actual['RestartCount']==0,'F4META_ALL_PREDECESSORS_TERMINAL_NO_OOM')
    terminal=dict(line.split('=',1) for line in old.call(['sudo','-n','systemctl','show',
        'primus-hmd-okx-f4-disk-readmission-native-b-matching-20261127.service',
        '--property=MainPID,ExecMainStatus,NRestarts']).decode().splitlines())
    f.require(terminal==dict(MainPID='0',ExecMainStatus='1',NRestarts='0'),'F4META_OLD_CONTROLLER_TERMINAL')
    debits=[__import__('json').loads(old.read(p))['wait_seconds_upper'] for p in controller.glob('*-wait-debit.json')]
    f.require(parent.RETAINED_WAIT+sum(debits)==RETAINED_WAIT,'F4META_RETAIN_ALL14453_WAIT')
    return dict(retained_pins=pins,terminal=terminal,additional_wait_seconds=0,retained_total_wait_seconds=RETAINED_WAIT)
