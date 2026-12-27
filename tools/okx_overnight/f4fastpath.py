"""One additive owner-approved offline PREP; no import-time activation.

Old witnesses/holds remain byte-identical. The original financial WORKER is
not replaced. Mutable ledger state is never part of the witness cache.
"""
import hashlib
import json
import math
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f4dated_authority as parent,f4dated_recovery as previous
from tools.okx_overnight import f4r_context as c,f_finish_budget as f

DOC='OKX_F4_WITNESS_FASTPATH_COMPLETION_PROPOSAL_20261126.md'
EXECUTION_DOC='OKX_F4_DATED_DAY_EXECUTION_20261126.md'
CARD_COMMIT='79eb1e088509d77ffe35d809010936232c385de0'
PROPOSAL='fd53d2fc23af5e0adbf609cbdb52aae899c69516c7b7574b36a696dfa1c59ec2'
OWNER='Duyệt F4 WITNESS-FASTPATH COMPLETE đúng card'
TABLE='f4_witness_fastpath_authority_20261126'
JOIN_TABLE='f4_witness_fastpath_join_20261126'
ROOT_NAME='f4-witness-fastpath-20261126-v1'
OLD_AUTHORITY='0f3f4c7d86852152baa164f6597e08a9c7cddbfa1ddb59a10048e150a21844e4'
TOKEN=hashlib.sha256(b'F4-WITNESS-FASTPATH-COMPLETE-20261126-ONE-OFFLINE-PREP').hexdigest()
PREP=f.costs(cpu_millis=5000000,read_bytes=64*1024**3,output_bytes=4*1024**3)
FIRST,PREP_END,DEADLINE=parent.FIRST,1795708800,parent.DEADLINE
BINDING=parent.BINDING
AUTO_END=DEADLINE
SOURCE_PREP_FIRST=1795678545  # Factual approval-processing timestamp, not a resettable deadline.
SOURCE_WALL_UPPER=1800
FAILURES={'STOP.json':'91ae7db16e8033b923c58b3059b395c9cddc1e6fc82b5076eb7e6486aa2e0b20',
    'full-density-clock-corrected/finite/result.json':'a1cce4e67dc5af6e428dc9e0096cf049c530241cf2032c1b2901b00b6a551cb3',
    'full-density-clock-corrected/finite/terminal.json':'d02c6b85b0dba6b59d863fce93dc95fb7811a3aa78765d1a3f1e619cbd065e38'}
PRICING_PREP={k:parent.PRICING_PREP[k]+PREP[k] for k in PREP}
def additive(value):return {k:v+PREP.get(k,0) for k,v in value.items()}
NEW,INCLUSIVE,CAPS=map(additive,(parent.NEW,parent.INCLUSIVE,parent.CAPS))
FINITE_CAPS,WHOLE_CAPS=map(additive,(parent.FINITE_CAPS,parent.WHOLE_CAPS))
STAGE_CAP=tuple(v+PREP[k] for k,v in zip(('cpu_millis','read_bytes','output_bytes'),parent.STAGE_CAP))
FINITE_READ_CAP,WHOLE_READ_CAP=FINITE_CAPS['read_bytes'],WHOLE_CAPS['read_bytes']
_CACHE=OrderedDict()

def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY) in c.FASTPATH_CONTEXTS
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())
def clock(now,*,initial=False):
    f.require(type(now) in (int,float) and math.isfinite(now) and FIRST<=now<PREP_END,
        'F4FASTPATH_FIXED_PREP_CLOCK')
    if initial:f.require(SOURCE_PREP_FIRST<=now and now+9000<PREP_END,
        'F4FASTPATH_FULL_REMAINDER_MUST_FIT_FIXED_PREP_END')

def predecessor(db):
    old,old_pin=parent.authority(db)
    body,pin=parent._record(db,previous.TABLE);previous.validate(body)
    f.require(old_pin==previous.OLD_AUTHORITY and pin==OLD_AUTHORITY and all(body[k]==old[k]
        for k in ('parent_sha256','host_authority_sha256','financial_row_sha256','read_reconciliation_sha256')),
        'F4FASTPATH_EXACT_UNCHANGED_PREDECESSOR')
    return body,pin

def expected():
    return dict(parent.expected(),schema='HMD_F4_WITNESS_FASTPATH_AUTHORITY_V1',
        proposal_sha256=PROPOSAL,owner_approval=OWNER,token=TOKEN,prep_cap=PREP,
        prep_end_epoch=PREP_END,native_numbers=[128,129],root_name=ROOT_NAME,
        source_prep_first_epoch=SOURCE_PREP_FIRST,predecessor_witness_sha256=OLD_AUTHORITY,
        failed_evidence_sha256=FAILURES,finite_caps=FINITE_CAPS,whole_caps=WHOLE_CAPS,
        stage_cap=list(STAGE_CAP),new_caps=NEW,inclusive_caps=INCLUSIVE,cumulative_caps=CAPS,
        additive_offline_prep=PREP,total_pending_holds=4,qualification_wall_upper=9000,
        total_slot_wait_upper=1800,source_preparation_runtime_wall_upper=SOURCE_WALL_UPPER,
        worker_old_cpu_seconds=240)

def validate(body):
    want=expected();extra={'parent_sha256','host_authority_sha256','source_commit','source_sha256',
        'retained_sha256','financial_row_sha256','read_reconciliation_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra and
        f.encoded({k:body[k] for k in want})==f.encoded(want),'F4FASTPATH_EXACT_APPROVED_CARD')
    for key in extra-{'source_commit'}:f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(x in '0123456789abcdef' for x in body['source_commit']),'F4FASTPATH_COMMITTED_SOURCE')
    return body

def authority(db):
    f.require(selected(),'F4FASTPATH_EXPLICIT_CONTEXT')
    old,_=predecessor(db);body,pin=parent._record(db,TABLE);validate(body)
    f.require(all(body[k]==old[k] for k in ('parent_sha256','host_authority_sha256',
        'financial_row_sha256','read_reconciliation_sha256')),'F4FASTPATH_UNCHANGED_ANCESTRIES')
    return body,pin

def _deadline_records(db):
    return (*previous._deadline_records(db),(TABLE,parent._record(db,TABLE)[1]))
def authenticated_deadline(db):
    from tools.okx_overnight.f4_witness_snapshot import deadline
    f.require(selected(),'F4FASTPATH_EXPLICIT_CONTEXT')
    return deadline(db,cache=_CACHE,read_records=_deadline_records,validate=authority,
        now=time.monotonic,deadline_epoch=DEADLINE)

def holds(db,*,added):
    old,_=predecessor(db)
    allowed={parent.TOKEN,parent.HOST_TOKEN,parent.WORKER_TOKEN}|({TOKEN} if added else set())
    f.require({r[0] for r in db.execute("SELECT token FROM reservations WHERE state='PENDING'")}
        ==allowed,'F4FASTPATH_EXACT_THREE_PLUS_ONE_PENDING')
    host_body,_=__import__('tools.f4_host_recovery_20261125',fromlist=['authority']).authority(db)
    rows={parent.TOKEN:(parent.PREP,parent._record(db,parent.TABLE)[0]['source_sha256']),
        parent.HOST_TOKEN:(parent.HOST_PREP,host_body['source_sha256'])}
    if added:rows[TOKEN]=(PREP,authority(db)[0]['source_sha256'])
    for token,(cap,source) in rows.items():
        row=db.execute('SELECT stage,kind,source_sha,reserved,actual,gets,response FROM reservations WHERE token=?',
            (token,)).fetchone()
        f.require(row is not None and row[:3]==('F4','PREP',source) and json.loads(row[3])==cap
            and row[4:] == (None,0,0),'F4FASTPATH_EXACT_UNUSED_PREP_ROWS')
    row=db.execute('SELECT stage,kind,source_sha,state,reserved,actual,gets,response,fault FROM reservations WHERE token=?',
        (parent.WORKER_TOKEN,)).fetchone()
    f.require(hashlib.sha256(f.encoded(row)).hexdigest()==old['financial_row_sha256'],
        'F4FASTPATH_ORIGINAL_FINANCIAL_WORKER_BYTE_EXACT')

def pending(db,*,now_ms):
    value=authority(db);f._meta(db,parent.BINDING,now_ms);clock(now_ms/1000);holds(db,added=True)
    return value
def permits_extra_hold(db,*,token,stage,kind,budget,source_sha,now_ms):
    if not selected() or not exists(db) or (token,stage,kind)!=(TOKEN,'F4','PREP'):return False
    body,_=authority(db);clock(now_ms/1000);holds(db,added=False)
    f.require(budget==PREP and source_sha==body['source_sha256'],'F4FASTPATH_ONLY_ONE_NEW_OFFLINE_PREP')
    return True
def effective_caps(db,previous_caps):
    if selected() and exists(db):authority(db);return dict(FINITE_CAPS)
    return previous_caps
def effective_stages(db,previous_stages):
    if selected() and exists(db):authority(db);return dict(previous_stages,F4=STAGE_CAP)
    return previous_stages
def shared_caps(db,*,now_ms,base,complete):
    if not selected() or not exists(db):return dict(base)
    # A shared mirror is not the financial database. Authenticate exactly its
    # immutable record and pinned recovery→dated→read chain, never demand or
    # invent financial-only ancestry tables in that sparse mirror.
    body,_=parent._record(db,TABLE);validate(body)
    old,pin=parent._record(db,previous.TABLE);previous.validate(old)
    f.require(pin==OLD_AUTHORITY and all(body[k]==old[k] for k in
        ('parent_sha256','host_authority_sha256','financial_row_sha256','read_reconciliation_sha256')),
        'F4FASTPATH_SHARED_EXACT_RECOVERY_AND_FINANCIAL_IDENTITIES')
    return previous.shared_caps(db,now_ms=now_ms,base=base,complete=complete)
def runtime_binding(db,receipt):
    body,pin=authority(db)
    f.require(receipt==dict(authority=body,sha256=pin),'F4FASTPATH_RUNTIME_WITNESS')
    return body['binding']
def install(db,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    clock(now_ms/1000,initial=True)
    with f.transaction(db):
        f.require(selected() and not exists(db),'F4FASTPATH_ONE_UNUSED_AUTHORITY')
        old,_=predecessor(db);holds(db,added=False)
        body=validate(dict(expected(),**{k:old[k] for k in ('parent_sha256','host_authority_sha256',
            'financial_row_sha256','read_reconciliation_sha256')},source_commit=source_commit,
            source_sha256=source_sha256,retained_sha256=retained_sha256))
        pin=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=pin)
def install_executable_join(db,shared_db,*,executable_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    body,pin=pending(db,now_ms=now_ms)
    f.require(parent._record(shared_db,TABLE)==(body,pin),'F4FASTPATH_BOTH_IDENTICAL_AUTHORITIES')
    for target in (db,shared_db):f.require(not target.execute(
        'SELECT 1 FROM sqlite_master WHERE name=?',(JOIN_TABLE,)).fetchone(),'F4FASTPATH_ONE_JOIN')
    result=parent.install_executable_join(db,shared_db,executable_sha256=executable_sha256,
        now_ms=now_ms,qualification_policy=__import__(__name__,fromlist=['pending']))
    value=dict(schema='HMD_F4_WITNESS_FASTPATH_JOIN_V1',authority_sha256=pin,
        original_financial_join_sha256=result['sha256'],executable_source_zip_sha256=executable_sha256)
    for target in (db,shared_db):
        with f.transaction(target):immutable_record(target,JOIN_TABLE,value)
    return result
def financial_source(db,*,token,executable_sha256):
    _,pin=authority(db);join,_=parent._record(db,JOIN_TABLE)
    _,financial_pin=parent._record(db,parent.JOIN_TABLE)
    f.require(join==dict(schema='HMD_F4_WITNESS_FASTPATH_JOIN_V1',authority_sha256=pin,
        original_financial_join_sha256=financial_pin,executable_source_zip_sha256=executable_sha256),
        'F4FASTPATH_QUALIFIED_EXECUTABLE_JOIN')
    return parent._financial_source(db,token=token,executable_sha256=executable_sha256)
def settle_preparation(db,*,now_ms):
    pending(db,now_ms=now_ms)
    f.settle(db,binding=BINDING,token=parent.TOKEN,actual=parent.PREP,outcome='FAILED',
        fault='F4_PRIOR_MATCHING_CPU_PHASE_STOP',now_ms=now_ms)
    f.settle(db,binding=BINDING,token=TOKEN,actual=PREP,outcome='PASS',now_ms=now_ms)
def prep_roots():return (*previous.prep_roots(),c.CONTROL/ROOT_NAME)
def plan():
    value=parent.plan();value['prep_cap']=PREP
    value['actions']['create']=dict(cpu_millis=20000,read_bytes=256*1024**2,
        output_bytes=16*1024**2,wall_seconds=60)
    return value
def whole_plan():return dict(cpu_millis=3330000,read_bytes=55*1024**3+7*1024**3//8,
    output_bytes=1664*1024**2,wall_seconds=9000)
def remaining(now,**kwargs):return 9000
