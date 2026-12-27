"""Exact approved journal-recovery successor; append-only, no import IO.

Original policy hashes/CAPS and predecessor receipts stay immutable. A late
administrative settlement is not additional active worker wall time: only the
independently pinned stopped-work receipt below can qualify that exception.
"""
import hashlib
import json
from tools.okx_overnight import f4now_authority as parent, f_finish_budget as finite

DOC='OKX_F4_JOURNAL_RECOVERY_PACKET_20261119.md'
CARD_COMMIT='89c36ed'
PROPOSAL='6d7541b26de0999d31db4e45bd7e261ba82b6a9691a1827cc7581dd68aeb115a'
OWNER='Duyệt hết nhé'
TABLE='f4_journal_recovery_authority_20261119'
CLOSE='f4_journal_recovery_stopped_work_20261119'
PARENT_SHA='c3b87dd108c0d5eab787d0bb3e4f7bdd39a60219a7b05bbe195a4a4cb637bba7'
FIRST=parent.FIRST
PREP_END=1795118400  #19Nov20:00UTC, never launch relative.
DEADLINE=1795316400  #22Nov03:00UTC.
MANIFEST,BINDING=parent.MANIFEST,parent.BINDING
TOKEN=hashlib.sha256(b'F4-JOURNAL-RECOVERY-20261119-PREP-ONCE').hexdigest()
WORKER_TOKEN=hashlib.sha256(b'F4-JOURNAL-RECOVERY-20261119-STAGE6-ONCE').hexdigest()
OLD_FINITE=parent.WORKER_TOKEN
OLD_SHARED='e95f106b8777fa1389852f4dceaefdbcf7b513cdaf5f228da3564c275e6591c1'
OLD_SOURCE='fe4b5821c13d4e7e3c8cebbd01f3630eafbfe75e3b651627a178325a064abb61'
OLD_CONTAINER='b3fea359c421015ef3d0875de3f4cb532d99a35a6a091e3b538727c6dc34a940'
FAULT='JOURNAL_ISOLATION_MARKET_FAILURE_RETAINED'
OLD_BUDGET=finite.costs(cpu_millis=7379200,read_bytes=145602975300,
    output_bytes=6947864576,requests=3110,response_bytes=1162611750)
OLD_WORK=dict(cpu_millis=1876806,output_bytes=1706033152,read_bytes=33994042404,
    requests=0,response_bytes=0,wall_millis=7015762)
OLD_STARTED=1795097138707
OLD_STOPPED=1795097299113  #Docker FinishedAt rounded UP to ms.
PREP,NEW=parent.PREP,parent.NEW
CAPS=dict(parent.CAPS,cpu_millis=57200000,read_bytes=912*finite.GIB,output_bytes=40*finite.GIB)
RETAINED=finite.costs(**{k:parent.CAPS[k] for k in ('cpu_millis','read_bytes','output_bytes')})
STAGE_CAP=(76000000,1200*finite.GIB,57*finite.GIB)
FINITE_READ_CAP=2224*finite.GIB
WHOLE_READ_CAP=6449967136768
DAY_CAPS,PROFILES,INDEX=parent.DAY_CAPS,parent.PROFILES,parent.INDEX

def exists(db):
    return db.execute('SELECT 1 FROM sqlite_master WHERE name=?',(TABLE,)).fetchone() is not None

def expected():
    return dict(schema='HMD_F4_JOURNAL_RECOVERY_AUTHORITY_V1',proposal_sha256=PROPOSAL,
        owner_approval=OWNER,parent_authority_sha256=PARENT_SHA,binding=BINDING,
        first_epoch=FIRST,prep_end_epoch=PREP_END,deadline_epoch=DEADLINE,
        manifest_sha256=MANIFEST,new_caps=NEW,inclusive_caps=CAPS,prep_reservation=PREP,
        f4_caps=list(STAGE_CAP),finite_read_cap_bytes=FINITE_READ_CAP,
        whole_read_cap_bytes=WHOLE_READ_CAP,day_caps=DAY_CAPS,
        old_finite_token=OLD_FINITE,old_shared_token=OLD_SHARED,old_source_sha256=OLD_SOURCE,
        old_container_id=OLD_CONTAINER,old_fault=FAULT,allowed_native_pairs=[[40,41],[42,43]],
        max_offline_starts=43,measurement_starts_max=2,expanded_source_cap=6*1024**2,
        old_costs_reset=False,market_retry=False,sixth_financial_worker_only=WORKER_TOKEN,
        worker_token=WORKER_TOKEN,stage_name='f4-stage-6')

def validate(body):
    want=expected()
    finite.require(type(body) is dict and set(body)==set(want)|{'source_sha256','closeout_proof_sha256'}
        and all(body.get(k)==v for k,v in want.items()),'F4JR_EXACT_APPROVED_CARD')
    for key in ('source_sha256','closeout_proof_sha256'):finite.digest(body[key])
    return body

def closed_old(db):
    row=db.execute('SELECT stage,kind,state,fault,source_sha,reserved,actual,gets,response '
        'FROM reservations WHERE token=?',(OLD_FINITE,)).fetchone()
    finite.require(row is not None and tuple(row[:5])==('F4','WORKER','FAILED',FAULT,OLD_SOURCE)
        and json.loads(row[5])==OLD_BUDGET
        and json.loads(row[6])==dict(OLD_BUDGET,requests=2,response_bytes=54147)
        and row[7]==2 and row[8]==54147,'F4JR_FULL_OLD_DEBT_ACTUAL_TRAFFIC_RETAINED')

def authority(db):
    _,pin=parent.authority(db)
    finite.require(pin==PARENT_SHA,'F4JR_EXACT_AUTHENTICATED_PARENT')
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    finite.require(len(rows)==1,'F4JR_ONE_IMMUTABLE_AUTHORITY')
    raw,pin=rows[0]
    finite.require(type(raw) is str and len(raw.encode())<=16384
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4JR_AUTHORITY_HASH')
    body=validate(json.loads(raw));closed_old(db)
    return body,pin

def install(db,*,proposal_raw,source_sha256,closeout_proof_sha256,now_ms):
    finite.require(hashlib.sha256(proposal_raw).hexdigest()==PROPOSAL
        and FIRST*1000<=now_ms<(PREP_END-180)*1000,'F4JR_CARD_FIXED_PREP_CLOCK')
    with finite.transaction(db):
        finite._meta(db,BINDING,now_ms);_,pin=parent.authority(db)
        finite.require(pin==PARENT_SHA and not exists(db)
            and not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F4JR_QUIESCENT_ORIGINAL_LEDGER')
        closed_old(db)
        body=validate(dict(expected(),source_sha256=source_sha256,closeout_proof_sha256=closeout_proof_sha256))
        from tools.okx_overnight.f4r_authority import immutable_record
        pin=immutable_record(db,TABLE,body)
    return dict(authority=body,sha256=pin)

def effective_stages(db,previous):
    if not exists(db):return previous
    authority(db)
    finite.require(tuple(previous['F4'])==parent.STAGE_CAP,'F4JR_EXACT_STAGE_PREDECESSOR')
    return dict(previous,F4=STAGE_CAP)

def effective_caps(db,previous):
    if not exists(db):return dict(previous)
    authority(db)
    finite.require(previous==finite.CAPS,'F4JR_NO_BLANKET_POLICY_REWRITE')
    return dict(previous,read_bytes=FINITE_READ_CAP)

def pending(db,*,now_ms):
    body,pin=authority(db);finite._meta(db,BINDING,now_ms)
    row=db.execute('SELECT stage,kind,state,reserved FROM reservations WHERE token=?',(TOKEN,)).fetchone()
    finite.require(FIRST*1000<=now_ms<(PREP_END-60)*1000 and row is not None
        and tuple(row[:3])==('F4','PREP','PENDING') and json.loads(row[3])==PREP,
        'F4JR_FULL_PREP_FIXED_END')
    return body,pin

def permits_successor(db,*,token,stage,kind,previous):
    if (token,stage,kind)!=(WORKER_TOKEN,'F4','WORKER') or not exists(db):return False
    authority(db)
    return len(previous)==5 and tuple(previous[-1])==('FAILED',FAULT)

def stopped_wall(db,*,token,row,actual,proof_sha256,now_ms):
    """Validate the ONE independently registered stopped predecessor, not a retry."""
    from tools.okx_overnight import f4r_stop
    finite.require(token==OLD_SHARED and dict(actual)==OLD_WORK
        and row['id']==OLD_SHARED and row['kind']=='work' and row['state']=='PENDING'
        and row['item']==OLD_SOURCE and row['started_ms']==OLD_STARTED
        and json.loads(row['reserved'])==OLD_WORK,'F4JR_EXACT_STOPPED_SHARED_WORK_ONLY')
    rows=db.execute('SELECT body,sha256 FROM '+CLOSE).fetchall()
    finite.require(len(rows)==1,'F4JR_ONE_STOP_PROOF')
    raw,pin=rows[0];body=json.loads(raw)
    finite.require(pin==proof_sha256==hashlib.sha256(raw.encode()).hexdigest()
        and body['proposal_sha256']==PROPOSAL and body['container_id']==OLD_CONTAINER
        and body['source_zip_sha256']==OLD_SOURCE and body['stopped_ms']==OLD_STOPPED
        and body['actual_GET']==2 and body['response_bytes']==54147
        and body['worker_exited_1_no_oom_restart_0'] is True
        and body['host_and_waiter_terminal'] is True
        and body['shared_row_sha256']==hashlib.sha256(finite.encoded(dict(row))).hexdigest()
        and OLD_STARTED<OLD_STOPPED<=body['verified_ms']<=now_ms<PREP_END*1000,
        'F4JR_INDEPENDENT_STOP_PROOF_ORIGINAL_ROWS')
    meta=db.execute('SELECT * FROM meta WHERE id=1').fetchone()
    finite.require(meta['binding']==f4r_stop.SHARED_BINDING and meta['policy']==f4r_stop.SHARED_POLICY,
        'F4JR_SAME_ORIGINAL_SHARED_POLICY')
    return OLD_STOPPED-OLD_STARTED
