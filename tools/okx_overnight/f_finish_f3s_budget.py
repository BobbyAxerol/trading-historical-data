"""One approved clock correction; all historical settlements read-only."""
import hashlib
import json
import sqlite3
import time
from tools.okx_overnight import f_finish_f3r_budget as prior
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f

GIB,MIB=1024**3,1024**2
ROOT=a.RUN.parent/'20261117-F3S-v1'
FIRST,DEADLINE=prior.FIRST,prior.DEADLINE
PREP_STARTED=1794890459.6065955
AUTHORITY='3f8212926a51c50bbd7ea9a336d26feb6cb9a7e6c5b16aa6c7f9e4d03b13b0eb'
SNAPSHOT='343a9a2e147780999e40cb45c790f1d295ecfa8d540791d718436191da8b4614'
PREP_TOKEN='55f056007dda184bfd4cf7f9653abe25e97ef71d98efb3eb6282c16c5fb4f718'
PREP=f.costs(cpu_millis=250000,read_bytes=GIB,output_bytes=32*MIB)
CAPS=f.costs(cpu_millis=30000000,read_bytes=1065*GIB,output_bytes=16*GIB)
HISTORICAL=f.costs(cpu_millis=4965618,read_bytes=int(711.25*GIB),output_bytes=6694109184)

def check_authority(raw):
    value=json.loads(raw)
    f.require(hashlib.sha256(raw).hexdigest()==AUTHORITY
        and value['first_prep_epoch']==FIRST and value['deadline_epoch']==DEADLINE
        and value['correction_preparation_started_epoch']==PREP_STARTED
        and value['added_read_bytes']==345*GIB and value['f3_cumulative_caps']==CAPS
        and value['whole_read_cap_bytes']==4393*GIB
        and value['historical_f3_totals']==HISTORICAL and value['prep_caps']==PREP
        and value['previous_recovery_snapshot_sha256']==SNAPSHOT
        and value['old_settlements_immutable'] is True
        and value['max_new_data_worker_starts']==1 and value['automatic_retry'] is False
        and value['clock_correction_required_sites']==3,'F3S_EXACT_OWNER_APPROVED_CORRECTION')
    return value

def validate_predecessors():
    authority=check_authority(a.read(ROOT/'authority.json'));prior.validate_predecessors()
    raw=a.read(ROOT/'first-recovery-accounting.json')
    f.require(hashlib.sha256(raw).hexdigest()==SNAPSHOT,'F3S_FIRST_RECOVERY_SNAPSHOT_PIN')
    frozen=json.loads(raw)
    with sqlite3.connect((prior.ROOT/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        db.execute('BEGIN')
        current={table:db.execute('SELECT * FROM '+table+' ORDER BY rowid').fetchall()
            for table in ('meta','reservations')}
        f.require(json.loads(json.dumps(current))==frozen
            and all(row[6]!='PENDING' for row in current['reservations'])
            and prior.combined(f._totals(db))==HISTORICAL,'F3S_ALL_FAILED_ROWS_AND_DEBITS_IMMUTABLE')
    for name,pin in authority['original_failure_and_prep_proofs'].items():
        f.require(hashlib.sha256(a.read(name)).hexdigest()==pin,'F3S_ORIGINAL_STOP_AND_NATIVE_PREP_PROOFS')
    return authority

def combined(own):return {key:HISTORICAL[key]+own[key] for key in CAPS}

def fits(own):return all(n<=CAPS[k] for k,n in combined(own).items())

def initialize():
    validate_predecessors();now=int(time.time()*1000)
    f.require(PREP_STARTED*1000<=now<(DEADLINE-120)*1000,'F3S_FIXED_ORIGINAL_WINDOW')
    path=ROOT/'budget.sqlite';f.require(not path.exists(),'F3S_NO_RESET')
    prep=a.document(ROOT/'prep-reservation.json')
    f.require(prep['reserved']==PREP and prep['state']=='PENDING'
        and prep['started_epoch']==PREP_STARTED and prep['token']==PREP_TOKEN,'F3S_PREP_ALREADY_RESERVED')
    with sqlite3.connect(path,isolation_level=None) as db:
        with f.transaction(db):
            db.execute('CREATE TABLE meta(id INTEGER PRIMARY KEY,authority TEXT,last_ms INTEGER,stop_reason TEXT,temp_peak INTEGER)')
            db.execute('CREATE TABLE reservations(token TEXT PRIMARY KEY,stage TEXT,kind TEXT,source_sha TEXT,reserved TEXT,actual TEXT,state TEXT,fault TEXT,started_ms INTEGER,ended_ms INTEGER,gets INTEGER,response INTEGER)')
            db.execute('INSERT INTO meta VALUES(1,?,?,NULL,0)',(AUTHORITY,now))
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
                (PREP_TOKEN,'F3','PREP',AUTHORITY,f.encoded(PREP).decode(),'PENDING',int(PREP_STARTED*1000)))

def _meta(db,now_ms,*,active):
    row=db.execute('SELECT authority,last_ms,stop_reason FROM meta WHERE id=1').fetchone()
    f.require(row and row[0]==AUTHORITY and type(now_ms) is int and now_ms>=row[1],'F3S_MONOTONIC_ACCOUNTING')
    if active:f.require(PREP_STARTED*1000<=now_ms<(DEADLINE-60)*1000 and row[2] is None,'F3S_HARD_END_OR_STOP')

def reserve(db,*,binding,token,stage,kind,source_sha,budget,now_ms,temp_peak_bytes=0):
    validate_predecessors();f.digest(binding);f.digest(token);f.digest(source_sha)
    f.require(stage=='F3' and kind=='WORKER' and 0<=temp_peak_bytes<=GIB,'F3S_FINITE_PRIVATE_WORKER_ONLY')
    with f.transaction(db):
        _meta(db,now_ms,active=True)
        f.require(not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone()
            and not db.execute("SELECT 1 FROM reservations WHERE kind='WORKER'").fetchone(),
            'F3S_ONE_NEW_START_NO_AUTOMATIC_RETRY')
        own=f._totals(db);budget=f.costs(**budget)
        f.require(fits({k:own[k]+budget[k] for k in CAPS}),'F3S_ALL_HISTORY_PLUS_NEW_CAPS')
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
            (token,stage,kind,source_sha,f.encoded(budget).decode(),'PENDING',now_ms))
        db.execute('UPDATE meta SET last_ms=?,temp_peak=MAX(temp_peak,?) WHERE id=1',(now_ms,temp_peak_bytes))

def settle(db,*,binding,token,actual,outcome,fault,now_ms,temp_peak_bytes=0):
    f.digest(binding);actual=f.costs(**actual)
    f.require(outcome in {'PASS','FAILED'} and (outcome!='PASS' or fault is None),'F3S_EXPLICIT_OUTCOME')
    with f.transaction(db):
        _meta(db,now_ms,active=False)
        row=db.execute('SELECT reserved,state FROM reservations WHERE token=?',(token,)).fetchone()
        f.require(row and row[1]=='PENDING','F3S_SETTLE_ONCE')
        unsafe=any(actual[k]>json.loads(row[0])[k] for k in CAPS)
        db.execute('UPDATE reservations SET actual=?,state=?,fault=?,ended_ms=? WHERE token=?',
            (f.encoded(actual).decode(),outcome,fault,now_ms,token))
        db.execute('UPDATE meta SET last_ms=?,temp_peak=MAX(temp_peak,?),stop_reason=? WHERE id=1',
            (now_ms,temp_peak_bytes,'OVERRUN' if unsafe else ('FAILED_RETAINED' if outcome=='FAILED' else None)))

if __name__=='__main__':initialize()
