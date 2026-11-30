"""28 November F4 closeout. Same PREP, same linked worker, additive witness."""
import json
import math
import os
import sys
import time
from collections import OrderedDict

from tools.okx_overnight import f4metadata as parent, f4r_context as c, f_finish_budget as f
from tools.okx_overnight.f4dated_authority import _record
from tools.okx_overnight.f4r_authority import immutable_record

DOC='OKX_F4_CLOSEOUT_REVIEW_20261128.md'
EXECUTION_DOC='OKX_F4_CLOSEOUT_EXECUTION_20261128.md'
CARD_COMMIT='f3aaa37'
PROPOSAL='9a9af9771bca2bdb82b467577286006e0ba20e0af3842d16e3c469aa682f8aae'
OWNER='Duyệt hết nhé'
TABLE='f4_closeout_20261128'
JOIN_TABLE='f4_closeout_join_20261128'
ROOT_NAME='f4-closeout-20261128-v1'
OLD_AUTHORITY='2251710f639956e75e6470bd926f3046a41b9685d3d7a1b5529f8a22ed5ab9e5'
STOP_PIN='7bf06f8ec37f7a604bac11e7b5175135f3ed63e0c134e161626837b56f828c50'
MANIFEST='61e8a87d682bdb69b320932bd9058eeec929165b4af0b2665db094cda07a4a2a'
AUDIT='29595f6d5078ebed64223697494e373211f876640948797aca725c65935f5c3f'
APPROVAL='PRIMUS_HMD_F4_CLOSEOUT_20261128_APPROVED'
WAIT_END,PREP_END,DEADLINE=1795876200,1795882500,parent.DEADLINE
RETAINED_WAIT=RETAINED_TOTAL_WAIT=18001
WAIT_CAP=18301
FINITE_COMPONENT=dict(parent.FINITE_COMPONENT,cpu_millis=5600000)
_CACHE=OrderedDict()


def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY) in c.CLOSEOUT_LINEAGE


def whole_plan():
    # Closed historical actions retain their full posted charges. The new
    # group includes CREATE and control; no concurrent-group exception.
    one=parent.parent.whole_plan()
    f.require((one['cpu_millis'],one['wall_seconds'])==(2830000,5520),
        'F4C28_ORIGINAL_ONE_GROUP_UPPER')
    return dict(one,retained_cpu_millis=2440000,total_cpu_millis=5270000,
        prep_cap=parent.PREP,old_costs_reset=False)


def clock(now,*,initial=False):
    f.require(type(now) in (int,float) and math.isfinite(now)
        and WAIT_END-14.5*3600<=now<PREP_END,'F4C28_FIXED_PREP_END')
    if initial:f.require(now<WAIT_END and now+5520<PREP_END,'F4C28_FIXED_ADMISSION_AND_FIT')


def ram_clock(first,end,now):
    clock(now)
    f.require(all(type(v) in (int,float) and math.isfinite(v) for v in (first,end,now))
        and first<=now<end<=min(first+parent.RAM_WINDOW_SECONDS,PREP_END),
        'F4C28_ORIGINAL_ONE_RAM_WINDOW')


def remaining(now,*,native=2,finite_profile=True,ongoing=True,prep=False):
    return min(native,2)*660+int(finite_profile)*900+int(ongoing)*1200+1320


def prep_roots():return (*parent.prep_roots(),c.CONTROL/ROOT_NAME)


def expected():
    return dict(schema='HMD_F4_CLOSEOUT_20261128_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,parent_authority_sha256=OLD_AUTHORITY,stop_sha256=STOP_PIN,
        read_manifest_sha256=MANIFEST,previous_read_manifest_sha256=parent.MANIFEST,
        audit_sha256=AUDIT,financial_manifest_sha256=parent.parent.cpu.read_pin.OLD,
        prep_token=parent.TOKEN,worker_token=parent.WORKER_TOKEN,prep_cap=parent.PREP,
        admission_end_epoch=WAIT_END,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        retained_wait_seconds=RETAINED_WAIT,wait_cap_seconds=WAIT_CAP,
        native_numbers=[144,145],max_offline_starts=4,retained_test_count=1786,
        finite_component=FINITE_COMPONENT,combined_cpu_millis=12000000,new_gets=0,
        new_market_starts=0,new_holds=0,old_costs_reset=False)


def validate(body):
    exact=expected();extra={'source_commit','source_sha256','retained_sha256'}
    f.require(type(body) is dict and set(body)==set(exact)|extra
        and f.encoded({k:body[k] for k in exact})==f.encoded(exact),'F4C28_EXACT_APPROVAL')
    commit=body['source_commit']
    f.require(type(commit) is str and len(commit)==40 and all(x in '0123456789abcdef' for x in commit),
        'F4C28_COMMITTED_SOURCE')
    for key in extra-{'source_commit'}:f.digest(body[key])
    return body


def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())


def authority(db):
    f.require(selected() and parent.authority(db)[1]==OLD_AUTHORITY,'F4C28_AUTHENTIC_PARENT')
    body,pin=_record(db,TABLE)
    return validate(body),pin


def pending(db,*,now_ms):
    clock(now_ms/1000);parent.retained_preparation(db,now_ms=now_ms)
    return authority(db)


def register(db,shared,*,source_commit,source_sha256,retained_sha256,now_ms):
    clock(now_ms/1000,initial=True)
    body=validate(dict(expected(),source_commit=source_commit,source_sha256=source_sha256,
        retained_sha256=retained_sha256))
    prior=parent.retained_preparation(db,now_ms=now_ms)
    f.require(prior[1]==OLD_AUTHORITY and _record(shared,parent.TABLE)==prior,
        'F4C28_AUTHENTIC_BOTH_PRIOR_LEDGERS')
    f.require(not exists(db) and not exists(shared),'F4C28_ONE_UNUSED_APPEND')
    # Both journals authenticate the exact same append. A torn append is a
    # retained failure (not permission to restart or create a second witness).
    with f.transaction(db):
        with f.transaction(shared):
            pin=immutable_record(db,TABLE,body)
            f.require(immutable_record(shared,TABLE,body)==pin,'F4C28_SHARED_SAME_APPEND')
    return dict(authority=body,sha256=pin)


def authenticated_deadline(db):
    from tools.okx_overnight.f4_witness_snapshot import deadline
    f.require(parent.authenticated_deadline(db)==DEADLINE,'F4C28_ORIGINAL_HARD_END')
    return deadline(db,cache=_CACHE,read_records=lambda target:((TABLE,_record(target,TABLE)[1]),),
        validate=authority,now=time.monotonic,deadline_epoch=DEADLINE)


def effective_caps(db,previous):
    if selected() and exists(db):authority(db)
    return parent.effective_caps(db,previous)


def effective_stages(db,previous):
    if selected() and exists(db):authority(db)
    return parent.effective_stages(db,previous)


def shared_caps(db,*,now_ms,base,complete):
    if selected() and exists(db):
        validate(_record(db,TABLE)[0])
        f.require(_record(db,parent.TABLE)[1]==OLD_AUTHORITY,'F4C28_SHARED_PRIOR_WITNESS')
    return parent.shared_caps(db,now_ms=now_ms,base=base,complete=complete)


def runtime_binding(db,receipt):
    f.require(authority(db)==(receipt['authority'],receipt['sha256']),'F4C28_AUTHENTIC_RUNTIME_BINDING')
    return parent.BINDING


def join_body(db,pin,executable_sha256):
    f.digest(executable_sha256)
    return dict(schema='HMD_F4_CLOSEOUT_EXECUTABLE_JOIN_V1',authority_sha256=pin,
        parent_join_sha256=_record(db,parent.JOIN_TABLE)[1],executable_source_zip_sha256=executable_sha256)


def install_executable_join(db,shared_db,*,executable_sha256,now_ms):
    body,pin=pending(db,now_ms=now_ms)
    f.require(_record(shared_db,TABLE)==(body,pin),'F4C28_SAME_BOTH_LEDGER_WITNESSES')
    for target in (db,shared_db):
        f.require(not target.execute('SELECT 1 FROM sqlite_master WHERE name=?',(JOIN_TABLE,)).fetchone(),
            'F4C28_ONE_EXECUTABLE_JOIN')
    result=parent.install_executable_join(db,shared_db,executable_sha256=executable_sha256,
        now_ms=now_ms,qualification_policy=sys.modules[__name__])
    value=join_body(db,pin,executable_sha256)
    for target in (db,shared_db):
        with f.transaction(target):immutable_record(target,JOIN_TABLE,value)
    return result


def financial_source(db,*,token,executable_sha256):
    _,pin=authority(db)
    f.require(_record(db,JOIN_TABLE)[0]==join_body(db,pin,executable_sha256),'F4C28_EXACT_EXECUTABLE_JOIN')
    return parent.financial_source(db,token=token,executable_sha256=executable_sha256)


def settle_preparation(db,*,now_ms):
    pending(db,now_ms=now_ms);parent.settle_retained_preparation(db,now_ms=now_ms)


def previous(new_raw):
    from tools.okx_overnight import f4full_manifest as m
    value=m.strict(new_raw)
    value['updated_at']='2026-11-27T01:12:40+00:00'
    value['datasets'][5]['audit_sha256']='26dea00a1c3026638da8fef7b8155a6f0545e24335de4373ff7471456ecb4640'
    raw=(json.dumps(value,indent=2,sort_keys=True)+'\n').encode()
    f.require(m.sha(raw)==parent.MANIFEST and m.sha(new_raw)==MANIFEST,'F4C28_EXACT_PIN_PREIMAGES')
    return raw


def bridge(old_raw,new_raw):
    from tools.okx_overnight import f4full_manifest as m
    prior=previous(new_raw)
    parent.bridge(old_raw,prior)
    return m.compare(prior,new_raw,old_pin=parent.MANIFEST,new_pin=MANIFEST)


def reconciliation(old_raw,new_raw,audit_raw,*,now_ms):
    from tools.okx_overnight import f4_daily_audit as audit
    f.require(old_raw==previous(new_raw),'F4C28_EXACT_PRIOR_READ_PIN')
    result=audit.compare(old_raw,new_raw,audit_raw,now_ms=now_ms)
    f.require(result['source_audit_sha256']==AUDIT and result['source_audit_bytes']==4393,
        'F4C28_EXACT_INDEPENDENT_AUDIT_BYTES')
    return result
