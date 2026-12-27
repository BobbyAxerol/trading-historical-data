"""Independent one-attempt metadata closeout; never reopen F3V's ledger."""
import hashlib
import json
import sqlite3
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight import f_finish_f3v_budget as prior
from tools.okx_overnight.f_finish_f3y_runtime import ROOT

GIB,MIB=1024**3,1024**2
APPROVAL=1794928516.0
DEADLINE=1794933916.0
FIRST=prior.FIRST
NATIVE=prior.ROOT/'stage-1'
AUTHORITY='0bd1bb440efda8881086e00894d55515f05ffe6d651c75aded1980e70d30fa7d'
SNAPSHOT='52bf15484ed7c54376c25e97b5418cd055b27ea620ca8ecdafed6ce6464118b5'
PREP_TOKEN=hashlib.sha256(b'F3Y-prep-20261117').hexdigest()
TOKEN=hashlib.sha256(b'F3Y-ENV-CERTIFICATION-ONE-ATTEMPT-20261117').hexdigest()
PREP=f.costs(cpu_millis=150000,read_bytes=GIB,output_bytes=32*MIB)
RESERVATION=f.costs(cpu_millis=1050000,read_bytes=49*GIB,output_bytes=96*MIB)
CAPS=f.costs(cpu_millis=35000000,read_bytes=2466*GIB,output_bytes=23*GIB)
WHOLE_CAPS=prior.WHOLE_CAPS
HISTORICAL=f.costs(cpu_millis=27949234,read_bytes=2594160246784,output_bytes=24156045312)
WHOLE_HISTORICAL=f.costs(cpu_millis=237262809,read_bytes=5223317766144,output_bytes=205515653120)

def authority():
    raw=a.read(ROOT/'authority.json');f.require(hashlib.sha256(raw).hexdigest()==AUTHORITY,'F3Y_EXACT_OWNER_AUTHORITY')
    value=json.loads(raw)
    f.require(value['approval_epoch']==APPROVAL and value['deadline_epoch']==DEADLINE==APPROVAL+90*60
        and DEADLINE<=value['original_phase_end_epoch']==prior.DEADLINE
        and value['max_data_worker_starts']==0 and value['max_certification_attempts']==1 and value['max_diagnostics_per_user']==1
        and value['max_reinstalls']==value['max_manifest_writes']==0
        and value['prep']==PREP and value['closeout']==RESERVATION
        and value['f3_caps']==CAPS and value['whole_caps']==WHOLE_CAPS
        and value['predecessor_sha256']==SNAPSHOT
        and all(value[k] is False for k in ('automatic_retry','old_costs_reset','clock_renewed')),
        'F3Y_NO_NATIVE_START_RETRY_RESET_OR_SLIDING_CLOCK')
    return value

def predecessors():
    from tools.okx_overnight import f_finish_f3x_budget as old
    authority();old.predecessors()
    raw=a.read(ROOT/'predecessor-accounting.json')
    f.require(hashlib.sha256(raw).hexdigest()==SNAPSHOT,'F3Y_EXACT_X_SETTLED_SNAPSHOT')
    witness=json.loads(raw)
    with sqlite3.connect((old.ROOT/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        db.row_factory=sqlite3.Row;db.execute('BEGIN')
        rows={t:[dict(row) for row in db.execute('SELECT * FROM '+t+' ORDER BY rowid')] for t in ('meta','reservations')}
        debit=f._totals(db)
    f.require(rows==witness['sql'] and [r['state'] for r in rows['reservations']]==['PASS','FAILED'],
        'F3Y_X_SQL_IMMUTABLE_FAILED_COSTS_RETAINED')
    for name,pin in witness['pins'].items():
        f.require(hashlib.sha256(a.read(old.ROOT/name)).hexdigest()==pin,'F3Y_X_EXACT_RECEIPT_SOURCE_PIN')
    f.require({k:old.HISTORICAL[k]+debit[k] for k in debit}==witness['f3_before']==HISTORICAL
        and {k:old.WHOLE_HISTORICAL[k]+debit[k] for k in debit}==witness['whole_before']==WHOLE_HISTORICAL,
        'F3Y_NO_DOUBLE_COUNT_OR_HISTORICAL_REFUND')
    return witness


def fits(own):
    return all(HISTORICAL[k]+own[k]<=CAPS[k] and WHOLE_HISTORICAL[k]+own[k]<=WHOLE_CAPS[k] for k in CAPS)

def reserve(db,*,source_sha,now_ms):
    predecessors();f.digest(source_sha)
    with f.transaction(db):
        meta=db.execute('SELECT authority,last_ms,stop_reason FROM meta WHERE id=1').fetchone()
        rows=db.execute('SELECT token,kind,state FROM reservations ORDER BY rowid').fetchall()
        f.require(meta and meta[0]==AUTHORITY and meta[1]<=now_ms and meta[2] is None
            and APPROVAL*1000<=now_ms<(DEADLINE-120)*1000
            and rows==[(PREP_TOKEN,'PREP','PASS')],'F3Y_ONLY_ONE_CLOSEOUT_AFTER_MATCHING_PREP')
        own=f._totals(db)
        f.require(fits({k:own[k]+RESERVATION[k] for k in own}),'F3Y_STAGE_AND_WHOLE_RESERVATION_FIT')
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
            (TOKEN,'F3','CLOSEOUT',source_sha,f.encoded(RESERVATION).decode(),'PENDING',now_ms))
        db.execute('UPDATE meta SET last_ms=? WHERE id=1',(now_ms,))

def settle(db,*,binding,token,actual,outcome,fault,now_ms,temp_peak_bytes=0):
    f.digest(binding);actual=f.costs(**actual)
    f.require(token in {TOKEN,PREP_TOKEN} and outcome in {'PASS','FAILED'}
        and 0<=temp_peak_bytes<=128*MIB and (outcome!='PASS' or fault is None),'F3Y_EXACT_SETTLEMENT')
    with f.transaction(db):
        meta=db.execute('SELECT authority,last_ms FROM meta WHERE id=1').fetchone()
        row=db.execute('SELECT reserved,state FROM reservations WHERE token=?',(token,)).fetchone()
        f.require(meta and meta[0]==AUTHORITY and now_ms>=meta[1] and row and row[1]=='PENDING','F3Y_SETTLE_ONCE_NO_REOPEN')
        cap=json.loads(row[0]);unsafe=any(actual[k]>cap[k] for k in cap)
        db.execute('UPDATE reservations SET actual=?,state=?,fault=?,ended_ms=? WHERE token=?',
            (f.encoded(actual).decode(),outcome,fault,now_ms,token))
        db.execute('UPDATE meta SET last_ms=?,temp_peak=MAX(temp_peak,?),stop_reason=? WHERE id=1',
            (now_ms,temp_peak_bytes,'OVERRUN' if unsafe else ('FAILED_RETAINED' if outcome=='FAILED' else None)))
