"""Exact SOURCE-GAP card and clock/read-pin amendment; no import-time IO.

This is a new append-only generation, never a stage7 retry or a new ledger.
Financial caps alone do not admit a worker, a provider request or publication.
"""
import hashlib
import json

from tools.okx_overnight import f4pin_authority as parent, f_finish_budget as finite

DOC='OKX_F4_SOURCE_GAP_RECOVERY_PROPOSAL_20261120.md'
CARD_COMMIT='f3c2abf97736c0ad76ecfef91676eeccc743093c'
PROPOSAL='60cd3d0d6bed45044aa28f7d696e296ca89cf89190bc4d57152a84f10fa5d227'
OWNER='Duyệt toàn bộ F4 SOURCE-GAP RECOVERY đúng card'
AMENDMENT='OKX_F4_SOURCE_GAP_CLOCK_PIN_AMENDMENT_20261121.md'
AMENDMENT_COMMIT='9dc26b94e9d593e3cdeb98bfd0d1434ab96333c3'
AMENDMENT_SHA='1f1da4266cdcdfbe010a9672295e56dbad6544fced5d37706e736afbcc80e962'
AMENDMENT_OWNER='Duyệt F4 SOURCE-GAP RECOVERY CLOCK/PIN đúng bản bổ sung'
TABLE='f4_source_gap_authority_20261121'
PARENT_SHA='7b766a3cf99dcf9f05a65e7f5757198d9eedc7cb3c76b02b0ce11e561d1b97f8'
FIRST=1795233591  #21Nov10:59:51 VN, first execution check after amendment approval.
PREP_END=1795258800
DEADLINE=1795330800
MANIFEST='f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad'
OLD_MANIFEST=parent.MANIFEST
BINDING=parent.BINDING
ROOT_NAME='f4-source-gap-recovery-20261120-v1'
PREDECESSOR_CLOSEOUT='911036735cc75c5d2e31e6e7199914f40785119a00a218aba6957d64245c2003'
TOKEN=hashlib.sha256(b'F4-SOURCE-GAP-20261121-PREP-ONCE').hexdigest()
PROBE_TOKEN=hashlib.sha256(b'F4-SOURCE-GAP-20261121-PROBE-ONCE').hexdigest()
WORKER_TOKEN=hashlib.sha256(b'F4-SOURCE-GAP-20261121-RECOVERY-ONCE').hexdigest()
PREP=finite.costs(cpu_millis=7000000,read_bytes=128*finite.GIB,output_bytes=2*finite.GIB)
PROBE=finite.costs(cpu_millis=300000,read_bytes=2*finite.GIB,output_bytes=128*1024**2,
    requests=64,response_bytes=32*1024**2)
NEW=finite.costs(cpu_millis=24000000,read_bytes=512*finite.GIB,output_bytes=16*finite.GIB,
    requests=3200,response_bytes=2*finite.GIB)
FINITE_CAPS=dict(finite.CAPS,cpu_millis=186000000,read_bytes=3009*finite.GIB)
STAGE_CAP=(112000000,1920*finite.GIB,82*finite.GIB)
WHOLE_CAPS=finite.costs(cpu_millis=344000000,read_bytes=7291780726784,
    output_bytes=304942678016,requests=4500,response_bytes=16*finite.GIB)
# Existing production helpers consume these price/cap names. They are not a
# second pool and do not alter the already appended immutable authority body.
CAPS=dict(parent.CAPS,cpu_millis=98300000,read_bytes=1728*finite.GIB,output_bytes=68*finite.GIB)
FINITE_READ_CAP=FINITE_CAPS['read_bytes']
WHOLE_READ_CAP=WHOLE_CAPS['read_bytes']
PRICING_PREP={k:PREP[k]+PROBE[k] for k in PREP}
RETAINED=dict(parent.CAPS)
DAY_CAPS,PROFILES,INDEX=parent.DAY_CAPS,parent.PROFILES,parent.INDEX


def exists(db):
    return db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone() is not None


def expected():
    return dict(schema='HMD_F4_SOURCE_GAP_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,amendment_sha256=AMENDMENT_SHA,amendment_owner_approval=AMENDMENT_OWNER,
        parent_authority_sha256=PARENT_SHA,predecessor_closeout_sha256=PREDECESSOR_CLOSEOUT,
        binding=BINDING,first_epoch=FIRST,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST,predecessor_manifest_sha256=OLD_MANIFEST,
        prep_token=TOKEN,probe_token=PROBE_TOKEN,worker_token=WORKER_TOKEN,
        prep_caps=PREP,probe_caps=PROBE,new_caps=NEW,finite_caps=FINITE_CAPS,
        f4_caps=list(STAGE_CAP),whole_caps=WHOLE_CAPS,
        allowed_native_pairs=[[54,55],[56,57]],max_market_generations=1,
        max_bootstrap_per_instrument=1,bootstrap_buckets=72,watermark_max_age_ms=1800000,
        old_costs_reset=False,market_retry=False,worker_admitted=False,
        scope='CORE5_NATIVE_5M_FOUR_FEATURES_WITH_EXPLICIT_HISTORICAL_GAPS')


def validate(body):
    want=expected();extra={'source_sha256','predecessor_proof_sha256','manifest_bridge_sha256'}
    finite.require(type(body) is dict and set(body)==set(want)|extra
        and finite.encoded({k:body[k] for k in want})==finite.encoded(want),
        'F4GAP_EXACT_APPROVED_CARD_AND_AMENDMENT')
    for key in extra:finite.digest(body[key])
    return body


def closed_old(db):
    row=db.execute('SELECT stage,kind,state,fault,source_sha,reserved,actual,gets,response '
        'FROM reservations WHERE token=?',(parent.WORKER_TOKEN,)).fetchone()
    finite.require(row is not None and tuple(row[:4])==
        ('F4','WORKER','FAILED','SOURCE_EMPTY_BNB_NATIVE_METRICS_RETAINED')
        and row[4]=='19eb883fc55da85fee393351af213f0f949ee7567cdc4242ee19e0e3ab143f16'
        and row[7]==9 and row[8]==137521,'F4GAP_EXACT_SETTLED_STAGE7_NO_RETRY')
    old,actual=json.loads(row[5]),json.loads(row[6])
    finite.require(actual==dict(old,requests=9,response_bytes=137521),
        'F4GAP_FULL_CONSERVATIVE_OLD_DEBIT_RETAINED')


def authority(db):
    _,pin=parent.authority(db)
    finite.require(pin==PARENT_SHA,'F4GAP_EXACT_PARENT_CHAIN')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4GAP_ONE_IMMUTABLE_AUTHORITY')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4GAP_AUTHORITY_HASH')
    closed_old(db)
    return validate(json.loads(raw)),pin


def install(db,*,proposal_raw,amendment_raw,source_sha256,predecessor_proof_sha256,
            manifest_bridge_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and hashlib.sha256(amendment_raw).hexdigest()==AMENDMENT_SHA
        and type(now_ms) is int and FIRST*1000<=now_ms<(PREP_END-180)*1000,
        'F4GAP_AUTHENTICATED_CARDS_FIXED_PREP_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);_,pin=parent.authority(db)
        finite.require(pin==PARENT_SHA and not exists(db)
            and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4GAP_QUIESCENT_ORIGINAL_LEDGER_NO_RESET')
        closed_old(db)
        body=validate(dict(expected(),source_sha256=source_sha256,
            predecessor_proof_sha256=predecessor_proof_sha256,
            manifest_bridge_sha256=manifest_bridge_sha256))
        from tools.okx_overnight.f4r_authority import immutable_record
        pin=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=pin)


def effective_caps(db,previous):
    if not exists(db):return previous
    authority(db)
    finite.require(previous==dict(finite.CAPS,read_bytes=parent.FINITE_READ_CAP),
        'F4GAP_EXACT_FINITE_CAP_PREDECESSOR')
    return dict(FINITE_CAPS)


def effective_stages(db,previous):
    if not exists(db):return previous
    authority(db)
    finite.require(tuple(previous['F4'])==parent.STAGE_CAP,'F4GAP_EXACT_STAGE_CAP_PREDECESSOR')
    return dict(previous,F4=STAGE_CAP)


def permits_probe_hold(db,*,token,stage,kind,budget,source_sha,now_ms):
    if (token,stage,kind)!=(PROBE_TOKEN,'F4','PROBE') or not exists(db):return False
    body,_=authority(db)
    rows=db.execute("SELECT token,stage,kind,reserved,source_sha FROM reservations WHERE state='PENDING'").fetchall()
    finite.require(FIRST*1000<=now_ms<(PREP_END-900)*1000 and budget==PROBE
        and source_sha==body['source_sha256'] and len(rows)==1
        and tuple(rows[0][:3])==(TOKEN,'F4','PREP') and json.loads(rows[0][3])==PREP
        and rows[0][4]==source_sha,'F4GAP_ONLY_ONE_EXACT_PROBE_INSIDE_SAME_PREP')
    return True


def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    probe=db.execute('SELECT state,gets,response FROM reservations WHERE token=?',(PROBE_TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(PREP_END-60)*1000 and row is not None
        and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==PREP
        and probe is not None and probe[0]=='PASS' and 0<probe[1]<=64
        and 0<probe[2]<=PROBE['response_bytes'], 'F4GAP_SAME_PREP_AND_SUCCESSFUL_SOURCE_PROBE')
    import os
    from tools.okx_overnight import f4r_context as context
    if os.environ.get(context.KEY) in (context.GAP_PIN_NAME,context.GAP_ARGV_NAME):
        from tools.okx_overnight import f4gap_native_final
        f4gap_native_final.authority(db,base_pin=pin)
        if os.environ[context.KEY]==context.GAP_ARGV_NAME:
            from tools.okx_overnight import f4gap_argv_authority
            f4gap_argv_authority.authority(db,base_pin=pin)
    return body,pin


def permits_successor(db,*,token,stage,kind,previous):
    if (token,stage,kind)!=(WORKER_TOKEN,'F4','WORKER') or not exists(db):return False
    authority(db)
    expected_previous=[('BLOCKED','PRECREATE_DECIMAL_REGISTRATION'),
        ('BLOCKED','PRECREATE_RUNTIME_ORIGIN_BRIDGE'),('BLOCKED','PRECREATE_CONTAINER_NAME_VALIDATION'),
        ('BLOCKED','OWNER_APPROVED_PRE_PROVIDER_HANDOFF'),('FAILED','JOURNAL_ISOLATION_MARKET_FAILURE_RETAINED'),
        ('FAILED','FULL_UNIVERSE_OLD_PHASE_FAILURE_RETAINED'),('FAILED','SOURCE_EMPTY_BNB_NATIVE_METRICS_RETAINED')]
    finite.require([tuple(v) for v in previous]==expected_previous,
        'F4GAP_EXACT_NEW_STAGE8_NOT_STAGE7_RETRY')
    prep=db.execute('SELECT state,reserved,actual FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    probe=db.execute('SELECT state FROM reservations WHERE token=?',(PROBE_TOKEN,)).fetchone()
    finite.require(prep is not None and prep[0]=='PASS' and json.loads(prep[1])==json.loads(prep[2])==PREP
        and probe==('PASS',), 'F4GAP_SOURCE_AND_FULL_PREP_SETTLED_BEFORE_MARKET_HOLD')
    return True
