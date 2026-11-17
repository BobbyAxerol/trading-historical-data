"""F3U clock-only amendment; authenticate and retain every historical debit.

No mutation of predecessor SQL/receipts, no reset, no implicit start or retry.
New SQL owns only its100CPU preparation and ONE unused finite data-worker.
"""
import hashlib
import json
import sqlite3
import time
from tools.okx_overnight import f_finish_f3t_budget as prior
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f

GIB,MIB=1024**3,1024**2
ROOT=a.RUN.parent/'20261117-F3U-v1'
FIRST=1794888433.319444
DEADLINE=1794936939.0
WORKER_DEADLINE=1794929739.0
AMENDED_AT=1794900939.0
PREP_STARTED=1794901196.5532162
AUTHORITY='bf2519799b469dc8fcf869d0f6b63cfb37bf7385b64e480e18efb28e87cbc929'
ORIGINAL_AUTHORITY='826e08c3a9f8820aa17dea56e4173ba7870a6e29b9838ed23783be5639062234'
SNAPSHOT='7cd712ee69ed332daa0a697a7ff8861661f39b62afd98a19b3ee804a506ab04b'
OLD_SNAPSHOT='397739e840b26a448fbec439aa042ad63c0ff0920a92f71e84f243f963160330'
PREP_TOKEN='dedb1920d80f976bdc588a2ee5cab9db3d52ae530e17fe4be5ef754ff49a88ad'
PREP=f.costs(cpu_millis=100000,read_bytes=256*MIB,output_bytes=8*MIB)
CAPS=f.costs(cpu_millis=30000000,read_bytes=1773*GIB,output_bytes=16*GIB)
HISTORICAL=f.costs(cpu_millis=6557870,read_bytes=1524377845760,output_bytes=13274972160)


def check_authority(raw):
    value=json.loads(raw)
    f.require(hashlib.sha256(raw).hexdigest()==AUTHORITY
        and value['original_authority_sha256']==ORIGINAL_AUTHORITY
        and value['first_prep_epoch']==FIRST and value['recorded_epoch']==AMENDED_AT
        and value['worker_deadline_epoch']==WORKER_DEADLINE==AMENDED_AT+8*3600
        and value['phase_deadline_epoch']==DEADLINE==AMENDED_AT+10*3600
        and value['native_worker_active_wall_max_seconds']==6*3600
        and value['f3_cumulative_caps']==CAPS and value['whole_read_cap_bytes']==5101*GIB
        and value['cumulative_f3_totals_before_continuation']==HISTORICAL
        and value['starts_consumed']==0 and value['max_new_data_worker_starts']==1
        and all(value[k] is False for k in ('first_prep_reset','old_costs_reset',
            'renew_on_wait_or_launch','automatic_retry')),'F3U_EXACT_OWNER_CLOCK_ONLY_AMENDMENT')
    return value


def validate_predecessors():
    authority=check_authority(a.read(ROOT/'clock-amendment-1.json'))
    prior.validate_predecessors()
    raw=a.read(ROOT/'preflight-retained-snapshot.json')
    f.require(hashlib.sha256(raw).hexdigest()==SNAPSHOT,'F3U_EXACT_PREFLIGHT_SNAPSHOT')
    retained=json.loads(raw)
    f.require(set(retained)=={'authority.json','predecessor-accounting.json','prep-reservation.json',
        'preflight-result.json','source-tests.json','source-commit-disposition.json',
        'prep-completion.json','clock-amendment-1.json'},'F3U_EXACT_RETAINED_RECORDS')
    for name,witness in retained.items():
        actual=a.read(ROOT/name)
        f.require(hashlib.sha256(actual).hexdigest()==witness['sha256']
            and json.loads(actual)==witness['document'],'F3U_ALL_OLD_PREFLIGHT_RECEIPTS_IMMUTABLE')
    f.require(retained['authority.json']['sha256']==ORIGINAL_AUTHORITY
        and retained['predecessor-accounting.json']['sha256']==OLD_SNAPSHOT,
        'F3U_ORIGINAL_APPROVAL_AND_ACCOUNTING_PINS')
    frozen=retained['predecessor-accounting.json']['document']
    with sqlite3.connect((prior.ROOT/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        db.execute('BEGIN')
        current={table:db.execute('SELECT * FROM '+table+' ORDER BY rowid').fetchall()
            for table in ('meta','reservations')}
        f.require(json.loads(json.dumps(current))==frozen['sql']
            and all(row[6]!='PENDING' for row in current['reservations']),
            'F3U_FAILED_T_SQL_ROWS_REMAIN_IMMUTABLE')
        total=prior.combined(f._totals(db))
    for name,witness in frozen['side_receipts'].items():
        actual=a.read(prior.ROOT/name)
        f.require(hashlib.sha256(actual).hexdigest()==witness['sha256']
            and json.loads(actual)==witness['document'],'F3U_T_SIDE_RECEIPTS_IMMUTABLE')
        if name.endswith('/completion.json'):
            for key,n in witness['document']['conservative_full_debit'].items():total[key]+=n
    original=retained['authority.json']['document']
    f.require(total==frozen['combined_totals']==original['historical_f3_totals'],
        'F3U_ALL_PREDECESSOR_SIDE_COSTS_RETAINED')
    oldprep=retained['prep-completion.json']['document']
    f.require(oldprep['full_conservative_debit']==original['prep_caps']
        and oldprep['data_worker_starts_consumed']==0
        and oldprep['data_worker_grant_remaining']==1,'F3U_OLD_PREFLIGHT_FULL_DEBIT_NO_DATA_START')
    for key,n in oldprep['full_conservative_debit'].items():total[key]+=n
    f.require(total==oldprep['cumulative_f3_accounted']==HISTORICAL,
        'F3U_EVERY_SETTLED_AND_UNKNOWN_COST_INCLUDED')
    return authority


def combined(own):return {key:HISTORICAL[key]+own[key] for key in CAPS}


def fits(own):return all(n<=CAPS[k] for k,n in combined(own).items())


def initialize():
    validate_predecessors();now=int(time.time()*1000)
    f.require(PREP_STARTED*1000<=now<(WORKER_DEADLINE-120)*1000,'F3U_FIXED_AMENDED_WINDOW')
    path=ROOT/'budget.sqlite';f.require(not path.exists(),'F3U_NO_RESET')
    prep=a.document(ROOT/'prep-r1/reservation.json')
    f.require(prep['reserved']==PREP and prep['status']=='PENDING'
        and prep['started_epoch']==PREP_STARTED and prep['token']==PREP_TOKEN
        and prep['clock_amendment_sha256']==AUTHORITY,'F3U_PREP_ALREADY_RESERVED')
    with sqlite3.connect(path,isolation_level=None) as db:
        with f.transaction(db):
            db.execute('CREATE TABLE meta(id INTEGER PRIMARY KEY,authority TEXT,last_ms INTEGER,stop_reason TEXT,temp_peak INTEGER)')
            db.execute('CREATE TABLE reservations(token TEXT PRIMARY KEY,stage TEXT,kind TEXT,source_sha TEXT,reserved TEXT,actual TEXT,state TEXT,fault TEXT,started_ms INTEGER,ended_ms INTEGER,gets INTEGER,response INTEGER)')
            db.execute('INSERT INTO meta VALUES(1,?,?,NULL,0)',(AUTHORITY,now))
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
                (PREP_TOKEN,'F3','PREP',AUTHORITY,f.encoded(PREP).decode(),'PENDING',int(PREP_STARTED*1000)))


def _meta(db,now_ms,*,active):
    row=db.execute('SELECT authority,last_ms,stop_reason FROM meta WHERE id=1').fetchone()
    f.require(row and row[0]==AUTHORITY and type(now_ms) is int and now_ms>=row[1],'F3U_MONOTONIC_ACCOUNTING')
    if active:f.require(PREP_STARTED*1000<=now_ms<(WORKER_DEADLINE-120)*1000
        and row[2] is None,'F3U_HARD_END_OR_STOP')


def reserve(db,*,binding,token,stage,kind,source_sha,budget,now_ms,temp_peak_bytes=0):
    validate_predecessors();f.digest(binding);f.digest(token);f.digest(source_sha)
    f.require(stage=='F3' and kind=='WORKER' and 0<=temp_peak_bytes<=GIB,'F3U_FINITE_PRIVATE_WORKER_ONLY')
    with f.transaction(db):
        _meta(db,now_ms,active=True)
        f.require(not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone()
            and not db.execute("SELECT 1 FROM reservations WHERE kind='WORKER'").fetchone(),
            'F3U_ONE_NEW_START_NO_AUTOMATIC_RETRY')
        own=f._totals(db);budget=f.costs(**budget)
        f.require(fits({k:own[k]+budget[k] for k in CAPS}),'F3U_ALL_HISTORY_PLUS_NEW_CAPS')
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
            (token,stage,kind,source_sha,f.encoded(budget).decode(),'PENDING',now_ms))
        db.execute('UPDATE meta SET last_ms=?,temp_peak=MAX(temp_peak,?) WHERE id=1',(now_ms,temp_peak_bytes))


def settle(db,*,binding,token,actual,outcome,fault,now_ms,temp_peak_bytes=0):
    f.digest(binding);actual=f.costs(**actual)
    f.require(outcome in {'PASS','FAILED'} and (outcome!='PASS' or fault is None),'F3U_EXPLICIT_OUTCOME')
    with f.transaction(db):
        _meta(db,now_ms,active=False)
        row=db.execute('SELECT reserved,state FROM reservations WHERE token=?',(token,)).fetchone()
        f.require(row and row[1]=='PENDING','F3U_SETTLE_ONCE')
        unsafe=any(actual[k]>json.loads(row[0])[k] for k in CAPS)
        db.execute('UPDATE reservations SET actual=?,state=?,fault=?,ended_ms=? WHERE token=?',
            (f.encoded(actual).decode(),outcome,fault,now_ms,token))
        db.execute('UPDATE meta SET last_ms=?,temp_peak=MAX(temp_peak,?),stop_reason=? WHERE id=1',
            (now_ms,temp_peak_bytes,'OVERRUN' if unsafe else ('FAILED_RETAINED' if outcome=='FAILED' else None)))


if __name__=='__main__':initialize()
