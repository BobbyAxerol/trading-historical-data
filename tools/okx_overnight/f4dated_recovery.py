"""Approved append-only correction; same holds, clocks, financial source/caps.

No import-time IO or activation. The failed native124 authority stays exact;
this separately identified qualification may use126/127 once, not125.
"""
import hashlib
import math
import os
import time
from collections import OrderedDict
from tools.okx_overnight import f4dated_authority as parent,f4r_context as c,f_finish_budget as f

DOC='OKX_F4_DATED_QUALIFICATION_RECOVERY_20261126.md'
EXECUTION_DOC='OKX_F4_DATED_DAY_EXECUTION_20261126.md'
CARD_COMMIT='0661263'
PROPOSAL='d7d927fd9f7480238c3e572541182a11e70230e1741c7ec49b8bd72969f6c54c'
OWNER='Duyệt F4 DATED QUALIFICATION RECOVERY đúng card'
ROUTING_DOC='OKX_F4_DATED_BOOTSTRAP_ROUTING_PROPOSAL_20261126.md'
ROUTING_COMMIT='9f6a24d'
ROUTING_PROPOSAL='cd28e18ee9b749b82fa8b8d01217a9c6b3e69b6776435742081008470c7d007d'
ROUTING_OWNER='Duyệt F4 DATED BOOTSTRAP ROUTING đúng card'
TABLE='f4_dated_qualification_correction_20261126'
JOIN_TABLE='f4_dated_qualification_join_witness_20261126'
ROOT_NAME='f4-dated-qualification-recovery-20261126-v1'
OLD_AUTHORITY='416fa0002852345f92f8c4d1e7cda7bf297167d4a47f3344037a84c7de951f03'
FAILURES={'STOP.json':'b4e7486f8a9b4b111b5f8ffd7bccdedfd868a5d7bc8b6e2b9ee3473f9f520b3a',
          'native-124-2g/result.json':'b8635ce80274e3fcece3a4ae1fb138c71444892f8c286e026932867e733eb7d4'}
_CACHE=OrderedDict()


def __getattr__(name):return getattr(parent,name)
def selected():return os.environ.get(c.KEY)==c.DATED_RECOVERY_NAME
def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())


def expected():
    return dict(parent.expected(),schema='HMD_F4_DATED_QUALIFICATION_CORRECTION_V1',
        proposal_sha256=PROPOSAL,owner_approval=OWNER,native_numbers=[126,127],
        parent_dated_authority_sha256=OLD_AUTHORITY,failed_evidence_sha256=FAILURES,
        root_name=ROOT_NAME,new_prep_reservations=0,unused125_barred=True,
        bootstrap_routing_proposal_sha256=ROUTING_PROPOSAL,bootstrap_routing_owner=ROUTING_OWNER,
        retained_failed_bootstrap_upper=dict(cpu_millis=100000,read_bytes=128*1024**2,
            output_bytes=16*1024**2),bootstrap_retry_starts=1)


def validate(body):
    want=expected();extra={'parent_sha256','host_authority_sha256','source_commit','source_sha256',
        'retained_sha256','financial_row_sha256','read_reconciliation_sha256'}
    f.require(type(body) is dict and set(body)==set(want)|extra and
        f.encoded({k:body[k] for k in want})==f.encoded(want),'F4DATED_RECOVERY_EXACT_APPROVED_CARD')
    for key in extra-{'source_commit'}:f.digest(body[key])
    f.require(type(body['source_commit']) is str and len(body['source_commit'])==40
        and all(v in '0123456789abcdef' for v in body['source_commit']),'F4DATED_RECOVERY_COMMITTED_SOURCE')
    return body


def authority(db):
    f.require(selected(),'F4DATED_RECOVERY_EXPLICIT_CONTEXT')
    old,old_pin=parent.authority(db);body,pin=parent._record(db,TABLE);validate(body)
    f.require(old_pin==OLD_AUTHORITY and all(body[k]==old[k] for k in
        ('parent_sha256','host_authority_sha256','financial_row_sha256','read_reconciliation_sha256')),
        'F4DATED_RECOVERY_UNCHANGED_ANCESTRY_AND_FINANCIAL_HOLDS')
    return body,pin


def pending(db, *, now_ms):
    parent.pending(db,now_ms=now_ms)
    return authority(db)


def prep_roots():return (*parent.prep_roots(),c.CONTROL/ROOT_NAME)
def permits_extra_hold(db,**kwargs):return False
def effective_caps(db,previous):
    if selected() and exists(db):authority(db);return dict(parent.FINITE_CAPS)
    return previous
def effective_stages(db,previous):
    if selected() and exists(db):authority(db);return dict(previous,F4=parent.STAGE_CAP)
    return previous


def _deadline_records(db):return (*parent._deadline_records(db),(TABLE,parent._record(db,TABLE)[1]))
def authenticated_deadline(db):
    records,stamp=_deadline_records(db),time.monotonic()
    f.require(type(stamp) in (int,float) and math.isfinite(stamp),'F4DATED_RECOVERY_FINITE_CLOCK')
    prior=_CACHE.get(db)
    if prior is not None:f.require(records==prior[0] and stamp>=prior[2],'F4DATED_RECOVERY_NO_REPIN_OR_REWIND')
    if prior is None or stamp-prior[1]>=15:
        authority(db);f.require(_deadline_records(db)==records,'F4DATED_RECOVERY_STABLE_WITNESS')
        checked=stamp
        if prior is None and len(_CACHE)>=4:_CACHE.popitem(last=False)
    else:checked=prior[1]
    _CACHE[db]=(records,checked,stamp);_CACHE.move_to_end(db)
    return parent.DEADLINE


def shared_caps(db, *, now_ms,base,complete):
    if not selected() or not exists(db):return dict(base)
    body,_=parent._record(db,TABLE);validate(body)
    _,pin=parent._record(db,parent.TABLE)
    f.require(pin==OLD_AUTHORITY,'F4DATED_RECOVERY_SHARED_SAME_OLD_AUTHORITY')
    return parent.shared_caps(db,now_ms=now_ms,base=base,complete=complete)


def runtime_binding(db,receipt):
    body,pin=authority(db)
    f.require(receipt==dict(authority=body,sha256=pin),'F4DATED_RECOVERY_RUNTIME_WITNESS')
    return body['binding']


def install(db, *, source_commit,source_sha256,retained_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    parent.clock(now_ms/1000,initial=True)
    with f.transaction(db):
        f.require(selected() and not exists(db),'F4DATED_RECOVERY_ONE_UNUSED_CORRECTION')
        old,pin=parent.pending(db,now_ms=now_ms)
        f.require(pin==OLD_AUTHORITY,'F4DATED_RECOVERY_EXACT_NATIVE124_ANCESTOR')
        before=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        body=validate(dict(expected(),**{k:old[k] for k in ('parent_sha256','host_authority_sha256',
            'financial_row_sha256','read_reconciliation_sha256')},source_commit=source_commit,
            source_sha256=source_sha256,retained_sha256=retained_sha256))
        result=immutable_record(db,TABLE,body)
        f.require(before==db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall(),
            'F4DATED_RECOVERY_NO_NEW_OR_CHANGED_RESERVATIONS')
    return dict(authority=body,sha256=result)


def install_executable_join(db,shared_db, *, executable_sha256,now_ms):
    from tools.okx_overnight.f4r_authority import immutable_record
    body,pin=pending(db,now_ms=now_ms)
    f.require(parent._record(shared_db,TABLE)==(body,pin),'F4DATED_RECOVERY_IDENTICAL_BOTH_WITNESSES')
    for target in (db,shared_db):f.require(not target.execute(
        'SELECT 1 FROM sqlite_master WHERE name=?',(JOIN_TABLE,)).fetchone(),'F4DATED_RECOVERY_ONE_JOIN')
    result=parent.install_executable_join(db,shared_db,executable_sha256=executable_sha256,now_ms=now_ms)
    value=dict(schema='HMD_F4_DATED_QUALIFICATION_JOIN_WITNESS_V1',authority_sha256=pin,
        original_financial_join_sha256=result['sha256'],executable_source_zip_sha256=executable_sha256)
    for target in (db,shared_db):
        with f.transaction(target):immutable_record(target,JOIN_TABLE,value)
    return result


def financial_source(db, *, token,executable_sha256):
    _,pin=authority(db);join,_=parent._record(db,JOIN_TABLE)
    _,financial_pin=parent._record(db,parent.JOIN_TABLE)
    f.require(join==dict(schema='HMD_F4_DATED_QUALIFICATION_JOIN_WITNESS_V1',authority_sha256=pin,
        original_financial_join_sha256=financial_pin,executable_source_zip_sha256=executable_sha256),
        'F4DATED_RECOVERY_QUALIFIED_CORRECTION_AND_ORIGINAL_FINANCIAL_JOIN')
    return parent._financial_source(db,token=token,executable_sha256=executable_sha256)


def whole_plan():
    # Full upper includes retained bootstrap/begin/freeze/native124, not only
    # this directory. Add the full failed recovery bootstrap; the remaining
    # 35s is NOT permission to retry. Limits/clocks/financial holds unchanged.
    return dict(cpu_millis=3565000,read_bytes=55*1024**3+1024**3//2,
                output_bytes=1536*1024**2,wall_seconds=8400)
