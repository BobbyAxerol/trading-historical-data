"""Exact FULL-UNIVERSE successor. Importing is never execution authority.

All original rows/policies remain immutable. This card alone permits the
seventh financial worker and the exact stopped-stage6 administrative closeout.
"""
import hashlib
import json
from tools.okx_overnight import f4journal_authority as parent, f_finish_budget as finite

DOC = 'OKX_F4_FULL_UNIVERSE_RECOVERY_PACKET_20261120.md'
CARD_COMMIT = '9723d97b2184fe2a4fe441c4dffe5fa81e5624ae'
PROPOSAL = '42828c16c950fab9313948f231e1f54463d061ab2c98337565a0f969f35e9738'
OWNER = 'Duyệt toàn bộ F4 FULL-UNIVERSE RECOVERY đúng card.'
TABLE = 'f4_full_universe_authority_20261120'
CLOSE = 'f4_full_universe_stopped_work_20261120'
PARENT_SHA = '9fa5dfcd62354c04c00b4e3f58dc8847ea2b19be89ee42571cd50d7eb03ed173'
FIRST = parent.FIRST
PREP_END = 1795204800  #20Nov20:00UTC; never launch-relative.
DEADLINE = parent.DEADLINE
MANIFEST = 'bed43ab1eec7f7297093e529ba833823f86946a0f702cdb7141f745b382add5e'
OLD_MANIFEST = parent.MANIFEST
BINDING = parent.BINDING
TOKEN = hashlib.sha256(b'F4-FULL-UNIVERSE-20261120-PREP-ONCE').hexdigest()
WORKER_TOKEN = hashlib.sha256(b'F4-FULL-UNIVERSE-20261120-STAGE7-ONCE').hexdigest()
OLD_FINITE = parent.WORKER_TOKEN
OLD_SHARED = 'abc5cfbde848345f0a8c6b7cb8427aa5bebe007e16e680079a6ea51979e52b9a'
OLD_SOURCE = 'f8fb0dc9ecf66843479340ef09d17d83542b551646dfa3ae283869d4ec3002cd'
OLD_CONTAINER = '31aabf8798ab800b7ce4dbf677196fba78a7bff89525dbdfefb54005b566e0f9'
FAULT = 'FULL_UNIVERSE_OLD_PHASE_FAILURE_RETAINED'
OLD_BUDGET = finite.costs(cpu_millis=7257954, read_bytes=145602975300,
    output_bytes=6947864576, requests=3110, response_bytes=1162611750)
OLD_WORK = dict(cpu_millis=1819008, read_bytes=33994042404,
    output_bytes=1706033152, requests=0, response_bytes=0, wall_millis=6957026)
OLD_STARTED = 1795105630924
OLD_STOPPED = 1795105807972  #Exact FinishedAt rounded UP to ms.
OLD_BOOT_ID = '256e89c6-ea8a-4619-bcf8-52181dd05cd5'
PREP = finite.costs(cpu_millis=3500000, read_bytes=64*finite.GIB, output_bytes=2*finite.GIB)
NEW = finite.costs(cpu_millis=12000000, read_bytes=208*finite.GIB, output_bytes=9*finite.GIB)
CAPS = dict(parent.CAPS, cpu_millis=69200000, read_bytes=1120*finite.GIB, output_bytes=49*finite.GIB)
RETAINED = finite.costs(**{k: parent.CAPS[k] for k in ('cpu_millis','read_bytes','output_bytes')})
STAGE_CAP = (88000000, 1408*finite.GIB, 66*finite.GIB)
FINITE_READ_CAP = 2432*finite.GIB
WHOLE_READ_CAP = 6673305436160
DAY_CAPS, PROFILES, INDEX = parent.DAY_CAPS, parent.PROFILES, parent.INDEX


def exists(db):
    return db.execute('SELECT 1 FROM sqlite_master WHERE name=?', (TABLE,)).fetchone() is not None


def expected():
    return dict(schema='HMD_F4_FULL_UNIVERSE_AUTHORITY_V1', proposal_sha256=PROPOSAL,
        owner_approval=OWNER, parent_authority_sha256=PARENT_SHA, binding=BINDING,
        first_epoch=FIRST, prep_end_epoch=PREP_END, deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST, predecessor_manifest_sha256=OLD_MANIFEST,
        manifest_transition_policy='ONLY_BINANCE_DAILY_AUDIT_AND_UPDATED_AT_BEFORE_WORK_V1',
        new_caps=NEW, inclusive_caps=CAPS, prep_reservation=PREP,
        f4_caps=list(STAGE_CAP), finite_read_cap_bytes=FINITE_READ_CAP,
        whole_read_cap_bytes=WHOLE_READ_CAP, day_caps=DAY_CAPS,
        old_finite_token=OLD_FINITE, old_shared_token=OLD_SHARED, old_source_sha256=OLD_SOURCE,
        old_container_id=OLD_CONTAINER, old_boot_id=OLD_BOOT_ID, old_fault=FAULT,
        allowed_native_pairs=[[44,45],[46,47]], max_offline_starts=47,
        measurement_pairs_max=2, measurement_starts_max=4, expanded_source_cap=6*1024**2,
        old_costs_reset=False, market_retry=False, worker_token=WORKER_TOKEN,
        stage_name='f4-stage-7', full_finite_measurement_required=True,
        phase_fences_increased=False)


def validate(body):
    want = expected()
    extra = {'source_sha256','closeout_proof_sha256','manifest_bridge_sha256'}
    finite.require(type(body) is dict and set(body)==set(want)|extra
        and all(body.get(k)==v for k,v in want.items()), 'F4FULL_EXACT_APPROVED_CARD')
    for key in extra: finite.digest(body[key])
    return body


def closed_old(db):
    row = db.execute('SELECT stage,kind,state,fault,source_sha,reserved,actual,gets,response '
        'FROM reservations WHERE token=?', (OLD_FINITE,)).fetchone()
    finite.require(row is not None and tuple(row[:5])==('F4','WORKER','FAILED',FAULT,OLD_SOURCE)
        and json.loads(row[5])==OLD_BUDGET
        and json.loads(row[6])==dict(OLD_BUDGET,requests=0,response_bytes=0)
        and row[7]==row[8]==0, 'F4FULL_FULL_STAGE6_DEBT_ZERO_ACTUAL_NETWORK_RETAINED')


def authority(db):
    _, pin = parent.authority(db)
    finite.require(pin==PARENT_SHA, 'F4FULL_EXACT_AUTHENTICATED_PARENT')
    rows = db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1, 'F4FULL_ONE_IMMUTABLE_AUTHORITY')
    raw, pin = rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384
        and hashlib.sha256(raw.encode()).hexdigest()==pin, 'F4FULL_AUTHORITY_HASH')
    body = validate(json.loads(raw)); closed_old(db)
    return body, pin


def install(db, *, proposal_raw, source_sha256, closeout_proof_sha256,
            manifest_bridge_sha256, now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and FIRST*1000<=now_ms<(PREP_END-180)*1000, 'F4FULL_CARD_FIXED_PREP_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms); _,pin = parent.authority(db)
        finite.require(pin==PARENT_SHA and not exists(db)
            and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4FULL_QUIESCENT_ORIGINAL_LEDGER')
        closed_old(db)
        body = validate(dict(expected(),source_sha256=source_sha256,
            closeout_proof_sha256=closeout_proof_sha256,manifest_bridge_sha256=manifest_bridge_sha256))
        from tools.okx_overnight.f4r_authority import immutable_record
        pin = immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=pin)


def effective_stages(db, previous):
    if not exists(db): return previous
    authority(db)
    finite.require(tuple(previous['F4'])==parent.STAGE_CAP, 'F4FULL_EXACT_STAGE_PREDECESSOR')
    return dict(previous,F4=STAGE_CAP)


def effective_caps(db, previous):
    if not exists(db): return dict(previous)
    authority(db)
    finite.require(previous==dict(finite.CAPS,read_bytes=parent.FINITE_READ_CAP),
        'F4FULL_NO_BLANKET_POLICY_REWRITE')
    return dict(previous,read_bytes=FINITE_READ_CAP)


def pending(db, *, now_ms):
    body,pin = authority(db); finite._meta(db,BINDING,now_ms)
    row = db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(PREP_END-60)*1000 and row is not None
        and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4FULL_FULL_PREP_FIXED_END')
    return body,pin


def permits_successor(db, *, token, stage, kind, previous):
    if (token,stage,kind)!=(WORKER_TOKEN,'F4','WORKER') or not exists(db): return False
    authority(db)
    return len(previous)==6 and tuple(previous[-1])==('FAILED',FAULT)


def stopped_wall(db, *, token, row, actual, proof_sha256, now_ms):
    from tools.okx_overnight import f4r_stop
    finite.require(token==OLD_SHARED and dict(actual)==OLD_WORK
        and row['id']==OLD_SHARED and row['kind']=='work' and row['state']=='PENDING'
        and row['item']==OLD_SOURCE and row['started_ms']==OLD_STARTED
        and json.loads(row['reserved'])==OLD_WORK, 'F4FULL_EXACT_STOPPED_SHARED_WORK_ONLY')
    rows = db.execute('SELECT body,sha256 FROM '+CLOSE).fetchall()
    finite.require(len(rows)==1, 'F4FULL_ONE_STOP_PROOF')
    raw,pin = rows[0]; body = json.loads(raw)
    finite.require(pin==proof_sha256==hashlib.sha256(raw.encode()).hexdigest()
        and body['proposal_sha256']==PROPOSAL and body['container_id']==OLD_CONTAINER
        and body['source_zip_sha256']==OLD_SOURCE and body['stopped_ms']==OLD_STOPPED
        and body['boot_id']==OLD_BOOT_ID
        and body['actual_GET']==body['response_bytes']==0
        and body['worker_exited_1_no_oom_restart_0'] is True
        and body['host_and_waiter_terminal'] is True
        and body['shared_row_sha256']==hashlib.sha256(finite.encoded(dict(row))).hexdigest()
        and OLD_STARTED<OLD_STOPPED<=body['verified_ms']<=now_ms<PREP_END*1000,
        'F4FULL_INDEPENDENT_STOP_PROOF_ORIGINAL_ROWS')
    meta = db.execute('SELECT * FROM meta WHERE id=1').fetchone()
    finite.require(meta['binding']==f4r_stop.SHARED_BINDING and meta['policy']==f4r_stop.SHARED_POLICY,
        'F4FULL_SAME_ORIGINAL_SHARED_POLICY')
    return OLD_STOPPED-OLD_STARTED
