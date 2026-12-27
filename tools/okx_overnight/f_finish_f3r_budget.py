"""One explicitly approved F3 correction, never a refund of old failures.

Original ledgers are opened read-only. New reservations consume remaining
original F3 CPU/output and only the separately approved +336GiB read cap.
Preparation was reserved before writing any recovery source or running tests.
"""
import hashlib
import json
import sqlite3
import time
from tools.okx_overnight import f_finish_activation as a, f_finish_budget as f

GIB,MIB=1024**3,1024**2
ROOT=a.RUN.parent/'20261117-F3R-v1'
FIRST=1794888433.319444
DEADLINE=1794917233.319444
AUTHORITY='00c603f51aa39518390a20fae76c792feac40a6095309e55814b1a4a0b440d5b'
SNAPSHOT='a55e14a5e6a560a16c27934afbe47725a122ea208713497d25c98f0c0df4281c'
PREP_TOKEN='6adbaa0663c6ba6e1616e0414de346b6d8a3dd03aaee86d9f3c73b32182a2bbf'
PREP=f.costs(cpu_millis=500000,read_bytes=2*GIB,output_bytes=64*MIB)
CAPS=f.costs(cpu_millis=30000000,read_bytes=720*GIB,output_bytes=16*GIB)
HISTORICAL=f.costs(cpu_millis=4445555,read_bytes=383057395712,output_bytes=3397386240)

def check_authority(raw):
    value=json.loads(raw)
    f.require(hashlib.sha256(raw).hexdigest()==AUTHORITY
        and value['first_prep_epoch']==FIRST and value['deadline_epoch']==DEADLINE
        and DEADLINE-FIRST==8*3600 and DEADLINE<=value['hard_stop_epoch']==1794918600
        and value['added_read_bytes']==336*GIB and value['f3_cumulative_caps']==CAPS
        and value['historical_f3_totals']==HISTORICAL and value['prep_caps']==PREP
        and value['original_snapshot_sha256']==SNAPSHOT
        and value['old_settlements_immutable'] is True
        and value['max_new_data_worker_starts']==1 and value['automatic_retry'] is False,
        'F3R_EXACT_OWNER_WINDOW_PIN_AND_ADDITIVE_READ_NOT_CPU')
    return value

def validate_predecessors():
    authority=check_authority(a.read(ROOT/'authority.json'))
    raw=a.read(ROOT/'original-accounting.json')
    f.require(hashlib.sha256(raw).hexdigest()==SNAPSHOT,'F3R_IMMUTABLE_SNAPSHOT_BYTES')
    frozen=json.loads(raw)
    with sqlite3.connect((a.RUN/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as old:
        old.execute('BEGIN')
        rows=old.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        meta=old.execute('SELECT * FROM meta').fetchall()
        f.require(json.loads(json.dumps(rows[:len(frozen['reservations'])]))==frozen['reservations']
            and meta[0][1:3]==tuple(frozen['meta'][0][1:3])
            and all(row[1] in {'F4','F5'} for row in rows[len(frozen['reservations']):])
            and not any(row[6]=='PENDING' for row in rows),'F3R_OLD_SETTLEMENTS_AND_NO_PENDING')
        f.require(f._totals(old,'F3')==HISTORICAL,'F3R_HISTORICAL_F3_COSTS_NOT_REFUNDED')
    for name,pin in authority['original_failure_and_codec_proofs'].items():
        f.require(hashlib.sha256(a.read(name)).hexdigest()==pin,'F3R_ORIGINAL_FAILURE_CODEC_PROOFS')
    return authority

def combined(own):
    return {key:HISTORICAL[key]+own[key] for key in CAPS}

def fits(own):
    return all(value<=CAPS[key] for key,value in combined(own).items())

def initialize():
    validate_predecessors();now=int(time.time()*1000)
    f.require(FIRST*1000<=now<(DEADLINE-120)*1000,'F3R_ALREADY_FIXED_CLOCK')
    path=ROOT/'budget.sqlite';f.require(not path.exists(),'F3R_NO_LEDGER_RESET')
    prep=a.document(ROOT/'prep-reservation.json')
    f.require(prep['reserved']==PREP and prep['state']=='PENDING'
        and prep['started_epoch']==FIRST and prep['token']==PREP_TOKEN,'F3R_PREP_ALREADY_RESERVED')
    with sqlite3.connect(path,isolation_level=None) as db:
        with f.transaction(db):
            db.execute('CREATE TABLE meta(id INTEGER PRIMARY KEY,authority TEXT,last_ms INTEGER,stop_reason TEXT,temp_peak INTEGER)')
            db.execute('CREATE TABLE reservations(token TEXT PRIMARY KEY,stage TEXT,kind TEXT,source_sha TEXT,reserved TEXT,actual TEXT,state TEXT,fault TEXT,started_ms INTEGER,ended_ms INTEGER,gets INTEGER,response INTEGER)')
            db.execute('INSERT INTO meta VALUES(1,?,?,NULL,0)',(AUTHORITY,now))
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
                (PREP_TOKEN,'F3','PREP',AUTHORITY,f.encoded(PREP).decode(),'PENDING',int(FIRST*1000)))

def _meta(db,now_ms,*,active):
    row=db.execute('SELECT authority,last_ms,stop_reason FROM meta WHERE id=1').fetchone()
    f.require(row and row[0]==AUTHORITY and type(now_ms) is int and now_ms>=row[1],
        'F3R_MONOTONIC_AUTHENTICATED_LEDGER')
    if active:f.require(FIRST*1000<=now_ms<(DEADLINE-60)*1000 and row[2] is None,
        'F3R_FIXED_DEADLINE_OR_STOP')

def reserve(db,*,binding,token,stage,kind,source_sha,budget,now_ms,temp_peak_bytes=0):
    validate_predecessors();f.digest(token);f.digest(source_sha);f.digest(binding)
    f.require(stage=='F3' and kind=='WORKER' and 0<=temp_peak_bytes<=GIB,
        'F3R_ONE_PRIVATE_OFFLINE_NATIVE_WORKER_ONLY')
    with f.transaction(db):
        _meta(db,now_ms,active=True)
        f.require(not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone()
            and not db.execute("SELECT 1 FROM reservations WHERE kind='WORKER'").fetchone(),
            'F3R_EXACT_ONE_NEW_START_NO_RETRY_OR_UNRESOLVED_LEASE')
        own=f._totals(db);budget=f.costs(**budget)
        f.require(fits({key:own[key]+budget[key] for key in CAPS}),
            'F3R_CUMULATIVE_OLD_PLUS_NEW_CPU_READ_OUTPUT_CAPS')
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
            (token,stage,kind,source_sha,f.encoded(budget).decode(),'PENDING',now_ms))
        db.execute('UPDATE meta SET last_ms=?,temp_peak=MAX(temp_peak,?) WHERE id=1',
            (now_ms,temp_peak_bytes))

def settle(db,*,binding,token,actual,outcome,fault,now_ms,temp_peak_bytes=0):
    f.digest(binding);actual=f.costs(**actual)
    f.require(outcome in {'PASS','FAILED'} and (outcome!='PASS' or fault is None),'F3R_EXPLICIT_OUTCOME')
    with f.transaction(db):
        _meta(db,now_ms,active=False)
        row=db.execute('SELECT reserved,state FROM reservations WHERE token=?',(token,)).fetchone()
        f.require(row and row[1]=='PENDING','F3R_SETTLE_ONCE_NO_OLD_ROW_REWRITE')
        reserved=json.loads(row[0]);unsafe=any(actual[key]>reserved[key] for key in CAPS)
        db.execute('UPDATE reservations SET actual=?,state=?,fault=?,ended_ms=? WHERE token=?',
            (f.encoded(actual).decode(),outcome,fault,now_ms,token))
        db.execute('UPDATE meta SET last_ms=?,temp_peak=MAX(temp_peak,?),stop_reason=? WHERE id=1',
            (now_ms,temp_peak_bytes,'OVERRUN' if unsafe else ('FAILED_RETAINED' if outcome=='FAILED' else None)))

if __name__=='__main__':initialize()
