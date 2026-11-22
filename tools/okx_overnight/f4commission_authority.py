"""Explicit stage9 successor; all eight consumed market generations retained."""
import hashlib
import json
import time
from collections import OrderedDict
from tools.okx_overnight import f4union_authority as parent, f4fit_authority as market
from tools.okx_overnight import f_finish_budget as finite, f4commission_preflight as preflight

DOC,CARD_COMMIT,PROPOSAL=preflight.DOC,'17bdf2a',preflight.PROPOSAL
AMEND_DOC='OKX_F4_COMMISSIONING_AUTHORITY_CORRECTION_20261122.md'
AMEND_COMMIT='017e9b3'
AMEND_SHA='d9a600ee20543eb55dfd6a33a5e74472d0f6838524b589e8e3029228be3754f7'
OWNER='Duyệt F4 COMMISSIONING COMPLETION đúng card'
AMEND_OWNER='Giữ stage8 FAILED, cho phép một successor stage9 mới; giữ mọi quota và clock card gốc.'
FIRST,PREP_END,DEADLINE=preflight.FIRST,preflight.PREP_END,preflight.DEADLINE
ROOT_NAME=preflight.ROOT_NAME
TABLE='f4_commissioning_completion_authority_20261122'
TOKEN=hashlib.sha256(b'F4-COMMISSIONING-COMPLETION-20261122-PREP-ONCE').hexdigest()
WORKER_TOKEN=hashlib.sha256(b'F4-COMMISSIONING-COMPLETION-20261122-STAGE9-ONCE').hexdigest()
OBS_TOKEN=hashlib.sha256(b'F4-COMMISSIONING-COMPLETION-20261122-INSTALLED-NETWORK-ACCOUNTING-ONCE').hexdigest()
OBS_NETWORK=finite.costs(requests=410,response_bytes=512*1024**2)
LEGACY_LINK_SHA='7e2760d97e8ac1e095babce9a9adf5b08c41814e7ae1c919413dd79b9d3ae23e'
BINDING,MANIFEST=parent.BINDING,parent.MANIFEST
CLOSEOUT=preflight.CLOSEOUT
FAILED_CLOSEOUT=preflight.FAILED_CLOSEOUT
PRICE='36b312571088e279f3ebcda4e5befc09a569bdc8a08dffb5fbe75947ed14128f'
OLD_WINNING_ZIP='c7ae8948167c7b67f937cac4f9a797ba01c9736e9f8b3d5933475c4c98f80ee0'
PREP=dict(preflight.PREP_OBLIGATION,requests=20,response_bytes=16*1024**2)
PRICING_PREP=dict(PREP)
NEW=finite.costs(cpu_millis=16000000,read_bytes=256*finite.GIB,
    output_bytes=12*finite.GIB,requests=3200,response_bytes=2*finite.GIB)
RETAINED=dict(preflight.BASELINE)
RETAINED_STAGE=finite.costs(cpu_millis=124044812,read_bytes=2136652494132,
    output_bytes=89254789120,requests=91,response_bytes=462893)
RETAINED_WHOLE=finite.costs(cpu_millis=355801473,read_bytes=7395672175924,
    output_bytes=294720110592,requests=91,response_bytes=462893)
CAPS={k:RETAINED[k]+NEW[k] for k in NEW}
FINITE_CAPS=dict(parent.FINITE_CAPS,cpu_millis=214500000,read_bytes=3643206008832)
STAGE_CAP=(140500000,2473901162496,96*finite.GIB)
WHOLE_CAPS=dict(parent.WHOLE_CAPS,cpu_millis=372500000,
    read_bytes=7704097587200,output_bytes=296*finite.GIB)
ENFORCE_NEW_NETWORK=True
OLD_BOUND,MATCHING=parent.OLD_BOUND,parent.MATCHING
PROFILES,INDEX=market.PROFILES,market.INDEX
FINITE_READ_CAP,WHOLE_READ_CAP=FINITE_CAPS['read_bytes'],WHOLE_CAPS['read_bytes']
DAY_CAPS=dict(requests=4000,response_bytes=2*finite.GIB,cpu_millis=16000000,
    read_bytes=256*finite.GIB,output_bytes=16*finite.GIB,wall_millis=57600000)
DATED_CAPS={day:dict(DAY_CAPS) for day in (20779,20780)}
OLD_HISTORY=[('BLOCKED','PRECREATE_DECIMAL_REGISTRATION'),('BLOCKED','PRECREATE_RUNTIME_ORIGIN_BRIDGE'),
    ('BLOCKED','PRECREATE_CONTAINER_NAME_VALIDATION'),('BLOCKED','OWNER_APPROVED_PRE_PROVIDER_HANDOFF'),
    ('FAILED','JOURNAL_ISOLATION_MARKET_FAILURE_RETAINED'),('FAILED','FULL_UNIVERSE_OLD_PHASE_FAILURE_RETAINED'),
    ('FAILED','SOURCE_EMPTY_BNB_NATIVE_METRICS_RETAINED'),('FAILED','OLD_FREEZE_CPU_STOP_BEFORE_PROVIDER_RETAINED')]

# Bounded, process-local witnesses of one exact SQLite connection/immutable
# record. Never cache clock/stop/ACK/lease/resource/growth observations.
_DEADLINE_WITNESSES=OrderedDict()


def authenticated_deadline(db):
    """Exact record every call; full ancestry at first call and <=15s cadence.

    The original hot _meta path must not recursively re-parse the entire
    historical authority chain ~130,000 times per scan. Fresh clock/stop and
    every original guard remain in the caller. A changed/missing record fails
    immediately, not an auto-refresh. New connections never inherit a witness.
    Full headroom/admission APIs still authenticate the complete chain.
    """
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4COMMISSION_ONE_EXACT_DEADLINE_RECORD')
    raw,pin=tuple(rows[0]);stamp=time.monotonic()
    from tools.okx_overnight import f4r_context as c
    if __import__('os').environ.get(c.KEY)==c.COMMISSION_REQUAL_NAME:
        from tools.okx_overnight import f4commission_requal as q
        # Exact appended record on every call too; no new recursive ancestry.
        qraw,qpin=q.witness(db)
        witness_raw=(raw,qraw,qpin)
    else:witness_raw=raw
    prior=_DEADLINE_WITNESSES.get(db)
    if prior is not None:
        finite.require((witness_raw,pin)==prior[:2] and stamp>=prior[2],
            'F4COMMISSION_IMMUTABLE_DEADLINE_WITNESS_NO_AUTO_REPIN')
    if prior is None or stamp-prior[2]>=15:
        body,verified=authority(db)
        finite.require(pin==verified and finite.encoded(body).decode()==raw,
            'F4COMMISSION_FULL_ANCESTRY_VERIFIED_BEFORE_CLOCK_EXTENSION')
        if prior is None and len(_DEADLINE_WITNESSES)>=4:
            _DEADLINE_WITNESSES.popitem(last=False)
        _DEADLINE_WITNESSES[db]=(witness_raw,pin,stamp)
    _DEADLINE_WITNESSES.move_to_end(db)
    return DEADLINE


def health():return parent.health()
def bridge(old_raw,new_raw):return parent.bridge(old_raw,new_raw)
def remaining(now,*,native=4,finite_profile=True,ongoing=True,prep=False):
    return native*660+(1830 if finite_profile else 0)+(2430 if ongoing else 0)+300


def expected():
    return dict(schema='HMD_F4_COMMISSIONING_COMPLETION_V1',proposal_sha256=PROPOSAL,
        authority_correction_sha256=AMEND_SHA,owner_approval=OWNER,authority_correction_owner=AMEND_OWNER,
        binding=BINDING,first_epoch=FIRST,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST,prep_token=TOKEN,worker_token=WORKER_TOKEN,stage_name='f4-stage-9',
        installed_network_accounting_token=OBS_TOKEN,installed_network_accounting_caps=OBS_NETWORK,
        retained_91_link_sha256=LEGACY_LINK_SHA,
        predecessor_closeout_sha256=CLOSEOUT,failed_stage8_closeout_sha256=FAILED_CLOSEOUT,
        qualified_price_sha256=PRICE,old_winning_zip_sha256=OLD_WINNING_ZIP,
        prep_caps=PREP,new_caps=NEW,retained_debit=RETAINED,complete_caps=CAPS,
        finite_caps=FINITE_CAPS,f4_caps=list(STAGE_CAP),whole_caps=WHOLE_CAPS,
        dated_caps={str(k):v for k,v in DATED_CAPS.items()},max_native_starts=4,
        max_matching_starts=2,max_create_only=1,max_finite_market_starts=2,
        max_installed_observations=3,max_actual_starts=11,renewal_gets=20,
        market_retry=False,old_costs_reset=False)


def validate(body):
    want=expected();extra={'source_sha256','parent_authority_sha256'}
    finite.require(type(body) is dict and set(body)==set(want)|extra
        and finite.encoded({k:body[k] for k in want})==finite.encoded(want),
        'F4COMMISSION_EXACT_APPROVED_CARD_CLOCK_CAPS')
    for k in extra:finite.digest(body[k])
    return body


def predecessor(db):
    _,pin=parent.authority(db)
    row=db.execute('SELECT state,actual,gets,response FROM reservations WHERE token=?',(parent.TOKEN,)).fetchone()
    finite.require(row is not None and row[0]=='PASS' and json.loads(row[1])==parent.PREP
        and row[2:]==(0,0),'F4COMMISSION_RETAIN_FULL_PASS_OFFLINE_DEBIT')
    row=db.execute('SELECT state,fault,gets,response,actual,reserved FROM reservations WHERE token=?',
        (market.WORKER_TOKEN,)).fetchone()
    finite.require(row is not None and row[:4]==('FAILED',OLD_HISTORY[-1][1],0,0)
        and json.loads(row[4])==dict(json.loads(row[5]),requests=0,response_bytes=0),
        'F4COMMISSION_STAGE8_FAILED_FULL_COST_NOT_REPLAYED')
    return pin


def exists(db):return bool(db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone())


def authority(db):
    parent_pin=predecessor(db)
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4COMMISSION_ONE_APPEND_ONLY_AUTHORITY')
    raw,pin=rows[0];body=validate(json.loads(raw))
    finite.require(hashlib.sha256(raw.encode()).hexdigest()==pin
        and body['parent_authority_sha256']==parent_pin,'F4COMMISSION_AUTHENTIC_PARENT')
    from tools.okx_overnight import f4r_context as c
    if __import__('os').environ.get(c.KEY)==c.COMMISSION_REQUAL_NAME:
        from tools.okx_overnight import f4commission_requal as q
        q.authenticate(db,pin)
    return body,pin


def install(db,*,proposal_raw,amendment_raw,source_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and hashlib.sha256(amendment_raw).hexdigest()==AMEND_SHA
        and FIRST*1000<=now_ms<(PREP_END-180)*1000,'F4COMMISSION_FIXED_APPROVED_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);pin=predecessor(db)
        finite.require(not exists(db) and not db.execute(
            "SELECT 1 FROM reservations WHERE state='PENDING'").fetchone()
            and not db.execute('SELECT 1 FROM reservations WHERE token=?',(WORKER_TOKEN,)).fetchone(),
            'F4COMMISSION_ZERO_PENDING_ONE_UNUSED_STAGE9_NOT_STAGE8')
        finite.require(finite._totals(db)==RETAINED and finite._totals(db,'F4')==RETAINED_STAGE,
            'F4COMMISSION_EXACT_RETAINED_CHARGED_BASELINES')
        rows=db.execute("SELECT state,fault FROM reservations WHERE stage='F4' AND kind='WORKER' ORDER BY started_ms,rowid").fetchall()
        finite.require(rows==OLD_HISTORY,'F4COMMISSION_EXACT_EIGHT_OLD_GENERATIONS')
        from tools.okx_overnight.f4r_authority import immutable_record
        body=validate(dict(expected(),source_sha256=source_sha256,parent_authority_sha256=pin))
        digest=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=digest)


def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    from tools.okx_overnight import f4r_context as c
    end=c.context()['prep_end'] if __import__('os').environ.get(c.KEY)==c.COMMISSION_REQUAL_NAME else PREP_END
    finite.require(FIRST*1000<=now_ms<(end-60)*1000 and row is not None
        and row[:3]==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4COMMISSION_ORIGINAL_FIXED_PENDING_PREP')
    return body,pin


def permits_successor(db,*,token,stage,kind,previous):
    if (token,stage,kind)!=(WORKER_TOKEN,'F4','WORKER') or not exists(db):return False
    authority(db)
    finite.require([tuple(v) for v in previous]==OLD_HISTORY,'F4COMMISSION_EXACT_RETAINED_MARKET_HISTORY')
    row=db.execute('SELECT state,actual,gets,response FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(row is not None and row[0]=='PASS' and row[2]==20 and 0<row[3]<=PREP['response_bytes']
        and json.loads(row[1])==dict(PREP,requests=20,response_bytes=row[3]),
        'F4COMMISSION_ONE_RENEWAL_AND_FULL_PREP_SETTLED')
    return True


def effective_caps(db,previous):
    if not exists(db):return previous
    authority(db);finite.require(previous==parent.FINITE_CAPS,'F4COMMISSION_EXACT_PREDECESSOR_CAPS')
    return dict(FINITE_CAPS)


def effective_stages(db,previous):
    if not exists(db):return previous
    authority(db);finite.require(tuple(previous['F4'])==parent.STAGE_CAP,'F4COMMISSION_EXACT_PREDECESSOR_STAGE')
    return dict(previous,F4=STAGE_CAP)
