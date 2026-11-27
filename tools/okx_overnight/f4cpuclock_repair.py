"""The card's ONE pre-market source correction; no additional grants/clock."""
import hashlib
import os
from collections import OrderedDict
from tools.okx_overnight import f4cpuclock as parent,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.f4dated_authority import _record

TABLE='f4_cpu_clock_technical_correction_20261127'
JOIN_TABLE='f4_cpu_clock_technical_join_20261127'
ROOT_NAME='f4-cpu-clock-technical-correction-20261127-v1'
OLD_AUTHORITY='29daacad71a8f0cd19f6b1656cfc17d12208e39b856cd838dff1d121cbc5310f'
RETAINED_TOTAL_WAIT=9874
_CACHE=OrderedDict()

def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY) in c.CPU_REPAIR_CONTEXTS
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())
def expected():
    return dict(schema='HMD_F4_CPU_CLOCK_ONE_TECHNICAL_CORRECTION_V1',proposal_sha256=parent.PROPOSAL,
        parent_authority_sha256=OLD_AUTHORITY,root_name=ROOT_NAME,correction_ordinal=1,
        native_numbers=[134,135],retained_test_count=1701,new_reservations=0,new_market_starts=0,
        prep_end_epoch=parent.PREP_END,wait_end_epoch=parent.WAIT_END,deadline_epoch=parent.DEADLINE,
        retained_wait_seconds=RETAINED_TOTAL_WAIT,total_wait_cap_seconds=parent.WAIT_CAP,
        prep_cap=parent.PREP,combined_cpu_millis=12000000,old_costs_reset=False)
def validate(body):
    want=expected();extra={'source_commit','source_sha256','retained_sha256','reservation_rows_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra
        and f.encoded({k:body[k] for k in want})==f.encoded(want),'F4CLOCK_REPAIR_ONE_EXACT_CONDITIONAL_CARD')
    for key in extra-{'source_commit'}:f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(v in '0123456789abcdef' for v in body['source_commit']),'F4CLOCK_REPAIR_COMMITTED_SOURCE')
    return body
def authority(db):
    f.require(selected(),'F4CLOCK_REPAIR_EXPLICIT_CONTEXT')
    f.require(parent.authority(db)[1]==OLD_AUTHORITY,'F4CLOCK_REPAIR_SAME_CLOCK_AUTHORITY')
    body,pin=_record(db,TABLE);validate(body);return body,pin
def pending(db,*,now_ms):
    value=authority(db);parent.pending(db,now_ms=now_ms)
    rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
    f.require(hashlib.sha256(f.encoded(rows)).hexdigest()==value[0]['reservation_rows_sha256'],
        'F4CLOCK_REPAIR_ALL_SIX_RESERVATIONS_UNCHANGED')
    return value
def install(db,*,source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    parent.clock(now_ms/1000,initial=True)
    with f.transaction(db):
        f.require(selected() and not exists(db),'F4CLOCK_REPAIR_ONE_UNUSED_CORRECTION')
        f.require(parent.pending(db,now_ms=now_ms)[1]==OLD_AUTHORITY,'F4CLOCK_REPAIR_PARENT_PENDING')
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body=validate(dict(expected(),source_commit=source_commit,source_sha256=source_sha256,
            retained_sha256=retained_sha256,reservation_rows_sha256=hashlib.sha256(f.encoded(rows)).hexdigest()))
        pin=immutable_record(db,TABLE,body)
        f.require(rows==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),
            'F4CLOCK_REPAIR_NO_FINANCIAL_ROW_MUTATION')
    return dict(authority=body,sha256=pin)
def permits_extra_hold(db,**kwargs):return False
def _deadline_records(db):return (*parent._deadline_records(db),(TABLE,_record(db,TABLE)[1]))
def authenticated_deadline(db):
    from tools.okx_overnight.f4_witness_snapshot import deadline
    return deadline(db,cache=_CACHE,read_records=_deadline_records,validate=authority,
        now=__import__('time').monotonic,deadline_epoch=parent.DEADLINE)
def effective_caps(db,previous):
    if selected() and exists(db):authority(db)
    return parent.effective_caps(db,previous)
def effective_stages(db,previous):
    if selected() and exists(db):authority(db)
    return parent.effective_stages(db,previous)
def shared_caps(db,*,now_ms,base,complete):
    if selected() and exists(db):
        body,_=_record(db,TABLE);validate(body)
        f.require(_record(db,parent.TABLE)[1]==OLD_AUTHORITY,'F4CLOCK_REPAIR_SPARSE_PARENT')
    return parent.shared_caps(db,now_ms=now_ms,base=base,complete=complete)
def runtime_binding(db,receipt):
    f.require(authority(db)==(receipt['authority'],receipt['sha256']),'F4CLOCK_REPAIR_RUNTIME_WITNESS')
    return parent.BINDING
def install_executable_join(db,shared_db,*,executable_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    body,pin=pending(db,now_ms=now_ms)
    f.require(_record(shared_db,TABLE)==(body,pin),'F4CLOCK_REPAIR_BOTH_EXACT_WITNESSES')
    for target in (db,shared_db):
        f.require(not target.execute('SELECT 1 FROM sqlite_master WHERE name=?',(JOIN_TABLE,)).fetchone(),
            'F4CLOCK_REPAIR_ONE_QUALIFIED_JOIN')
    result=parent.install_executable_join(db,shared_db,executable_sha256=executable_sha256,
        now_ms=now_ms,qualification_policy=__import__(__name__,fromlist=['pending']))
    value=dict(schema='HMD_F4_CPU_CLOCK_TECHNICAL_JOIN_V1',authority_sha256=pin,
        parent_join_sha256=_record(db,parent.JOIN_TABLE)[1],executable_source_zip_sha256=executable_sha256)
    for target in (db,shared_db):
        with f.transaction(target):immutable_record(target,JOIN_TABLE,value)
    return result
def financial_source(db,*,token,executable_sha256):
    _,pin=authority(db);value,_=_record(db,JOIN_TABLE)
    f.require(value==dict(schema='HMD_F4_CPU_CLOCK_TECHNICAL_JOIN_V1',authority_sha256=pin,
        parent_join_sha256=_record(db,parent.JOIN_TABLE)[1],executable_source_zip_sha256=executable_sha256),
        'F4CLOCK_REPAIR_EXACT_FINANCIAL_JOIN')
    return parent.financial_source(db,token=token,executable_sha256=executable_sha256)
def settle_preparation(db,*,now_ms):
    pending(db,now_ms=now_ms);return parent.settle_preparation(db,now_ms=now_ms)
def prep_roots():return (*parent.prep_roots(),c.CONTROL/ROOT_NAME)

def correction_fit():
    # Retain FULL bounds, including the cancelled native's unused bound.
    # The 1,000s/8GiB/256MiB reserve covers ALL source/tests/begins/queues/
    # failed admission/guards/closeout, old and remaining, not a new grant.
    plan=parent.plan()['actions']
    source=dict(cpu_millis=1000000,read_bytes=8*f.GIB,output_bytes=256*1024**2)
    pieces=[source,plan['freeze_a'],plan['freeze_a'],plan['native_a'],*plan.values()]
    total={k:sum(v[k] for v in pieces) for k in source}
    f.require(all(total[k]<=parent.PREP[k] for k in total),'F4CLOCK_REPAIR_FAILED_PLUS_FULL_REMAINDER_FIT')
    return dict(status='FULL_POSTED_PREMARKET_CORRECTION_FITS_SAME_PREP',
        inclusive_upper=total,unchanged_cap=parent.PREP,source_control_all_included=source,
        cancelled_native_full_bound_retained=True,old_costs_reset=False,new_grants=0)

def retained():
    from tools.okx_overnight.f4cpuclock_control import retained_initial_clock
    from tools.okx_overnight import f4dated_control as old
    older=retained_initial_clock()
    control=c.CONTROL/'f4-cpu-clock-controller-20261127-v1'
    root=c.CONTROL/parent.ROOT_NAME
    wanted=((control,16,'b948f34431d60bf9c6e25dc05d133266b26b9d056fa0b1a6f2cb8e0ec1d46b8f'),
        (root,19,'bc31fcf9989a8b5311287c2e4caae3efccd351111b993a8385c6319dc494a650'))
    facts={}
    for folder,count,pin in wanted:
        values={str(p.relative_to(folder)):old.sha(old.read(p)) for p in sorted(folder.rglob('*')) if p.is_file()}
        f.require(len(values)==count and old.sha(f.encoded(values))==pin,'F4CLOCK_REPAIR_ALL_RETAINED_FILES_EXACT')
        facts[folder.name]=pin
    stop=__import__('json').loads(old.read(control/'STOP.json'))
    f.require(stop['status']=='STOP_RETAINED_PRE_ACTION_TECHNICAL_SAMPLE_SLOT_RACE'
        and stop['sample_age_seconds']>60 and stop['available_bytes']>=8*f.GIB
        and stop['native_starts']==stop['provider_requests']==stop['new_market_starts']==0
        and not (control/'native_a-entry.json').exists() and not (root/'action-native_a-intent.json').exists()
        and not list(root.glob('native-*-*g/native-start-intent.json')),'F4CLOCK_REPAIR_PROVEN_PREMARKET_SOURCE_RACE')
    terminal=__import__('json').loads(old.read(control/'technical-stop-terminal.json'))
    f.require(terminal['actual']['MainPID']=='0' and terminal['actual']['NRestarts']=='0'
        and terminal['cumulative_wait_seconds']==RETAINED_TOTAL_WAIT,'F4CLOCK_REPAIR_OLD_QUEUE_TERMINAL')
    return dict(older=older,retained_aggregates=facts,additional_wait_seconds=RETAINED_TOTAL_WAIT-parent.RETAINED_WAIT,
        retained_total_wait_seconds=RETAINED_TOTAL_WAIT,one_conditional_source_correction=True)
