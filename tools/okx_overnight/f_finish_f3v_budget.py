"""One F3V lease; authenticate all predecessor and whole-F costs read-only.

The original185k proposal typo stays in its immutable authority. A separate
exact owner receipt restores the already-approved316k cap, never resets cost.
"""
import hashlib
import json
import sqlite3
import time
from pathlib import Path
from tools.okx_overnight import f_finish_f3u_budget as prior
from tools.okx_overnight import f_finish_activation as a,f_finish_budget as f
from tools.okx_overnight.f3_whole_cost import whole_screen

GIB,MIB=1024**3,1024**2
ROOT=a.RUN.parent/'20261117-F3V-v1'
FIRST=1794888433.319444
AMENDED_AT=PREP_STARTED=1794917129.0
WORKER_DEADLINE=1794953129.0
DEADLINE=1794960329.0
AUTHORITY='5ca0dd081d04dcef2f117f3a9644c69ec82bf3727a5934539fa0ad648d052791'
SNAPSHOT='62530bb61a3e27e0a80064bb00d5b6b06b0939f4194de0b424e9b23315157001'
CLARIFICATION='ded9aa4cdbc1dc75a0564f8537455f4e2519cca5d274217cc373014f378a4678'
GLOBAL='333841f9a10f48b6ae6144011bb712cb14fce652d1af0614c1b4c2e83b937431'
PREP_TOKEN='e4f19863d805897bcb18a4f8a49a86216055b1046349ab392d0c4b71214cffc7'
PREP=f.costs(cpu_millis=250000,read_bytes=GIB,output_bytes=32*MIB)
CAPS=f.costs(cpu_millis=35000000,read_bytes=2159*GIB,output_bytes=20*GIB)
WHOLE_CAPS=f.costs(cpu_millis=316000000,read_bytes=5487*GIB,
    output_bytes=284*GIB,requests=4000,response_bytes=16*GIB)
HISTORICAL=f.costs(cpu_millis=7036379,read_bytes=1903207383040,output_bytes=16514023424)
WHOLE_HISTORICAL=f.costs(cpu_millis=216349954,read_bytes=4532364902400,output_bytes=197873631232)

def pinned(name,pin):
    raw=a.read(ROOT/name)
    f.require(hashlib.sha256(raw).hexdigest()==pin,'F3V_EXACT_IMMUTABLE_AUTHORITY_OR_COST_RECEIPT')
    return json.loads(raw)

def check_authority(raw,clarification_raw):
    value=json.loads(raw);amend=json.loads(clarification_raw)
    f.require(hashlib.sha256(raw).hexdigest()==AUTHORITY
        and hashlib.sha256(clarification_raw).hexdigest()==CLARIFICATION
        and value['original_first_prep_epoch']==FIRST and value['recorded_epoch']==AMENDED_AT
        and value['worker_deadline_epoch']==WORKER_DEADLINE==AMENDED_AT+10*3600
        and value['phase_deadline_epoch']==DEADLINE==AMENDED_AT+12*3600
        and value['native_worker_active_wall_max_seconds']==8*3600
        and value['f3_cumulative_caps']==CAPS and value['historical_f3_totals']==HISTORICAL
        and value['prep_caps']==PREP and value['whole_cpu_cap_seconds']==185000
        and value['whole_read_cap_bytes']==WHOLE_CAPS['read_bytes']
        and value['predecessor_snapshot_sha256']==SNAPSHOT
        and value['max_new_data_worker_starts']==1
        and all(value[k] is False for k in ('first_prep_reset','old_costs_reset',
            'renew_on_wait_or_launch','automatic_retry'))
        and amend['original_authority_sha256']==AUTHORITY
        and amend['preflight_sha256']==GLOBAL
        and amend['effective_whole_cpu_seconds']==316000
        and amend['incorrect_proposal_whole_cpu_seconds']==185000
        and all(amend[k] is False for k in ('old_costs_reset','worker_start_consumed',
            'quotas_other_than_corrected_whole_cpu_changed','clocks_renewed')),
        'F3V_EXACT_OWNER_APPROVAL_AND_CAP_TYPO_CORRECTION_ONLY')
    return value

def validate_predecessors():
    authority=check_authority(a.read(ROOT/'authority.json'),a.read(ROOT/'whole-cpu-clarification-1.json'))
    prior.validate_predecessors();snapshot=pinned('predecessor-accounting.json',SNAPSHOT)
    with sqlite3.connect((prior.ROOT/'budget.sqlite').as_uri()+'?mode=ro',uri=True) as db:
        db.execute('BEGIN')
        rows={table:db.execute('SELECT * FROM '+table+' ORDER BY rowid').fetchall()
            for table in ('meta','reservations')}
        f.require(json.loads(json.dumps(rows))==snapshot['sql']
            and all(row[6]!='PENDING' for row in rows['reservations']),
            'F3V_RETAIN_ALL_STOPPED_U_SQL_ROWS')
        totals=prior.combined(f._totals(db))
    for name,witness in snapshot['side_receipts'].items():
        raw=a.read(prior.ROOT/name)
        f.require(hashlib.sha256(raw).hexdigest()==witness['sha256']
            and json.loads(raw)==witness['document'],'F3V_RETAIN_ALL_U_SIDE_RECEIPTS')
        if name=='closeout-preparation-1/completion.json':
            for key,n in witness['document']['full_conservative_debit'].items():totals[key]+=n
    f.require(totals==snapshot['combined_totals']==HISTORICAL,'F3V_NO_HISTORICAL_REFUND')
    validate_whole_history()
    return authority

def packet_debit(value):
    f.require(type(value) is dict and set(value)=={'cpu_seconds','read_bytes','output_bytes'}
        and all(type(n) is int and n>=0 for n in value.values()),'F3V_EXACT_OFFLINE_SIDE_PACKET_UNITS')
    return f.costs(cpu_millis=value['cpu_seconds']*1000,
        read_bytes=value['read_bytes'],output_bytes=value['output_bytes'])

def validate_whole_history():
    witness=pinned('whole-f-preflight.json',GLOBAL);sql=f.costs();stage=f.costs()
    paths=[entry['path'] for entry in witness['sql']]
    f.require(len(paths)==len(set(paths))==7,'F3V_EXACT_DISTINCT_GLOBAL_LEDGERS')
    for entry in witness['sql']:
        path=Path(entry['path'])
        f.require(path.parent.parent==ROOT.parent and path.name=='budget.sqlite',
            'F3V_ONLY_EXACT_F_PRIVATE_LEDGERS')
        with sqlite3.connect(path.as_uri()+'?mode=ro',uri=True) as db:
            db.row_factory=sqlite3.Row;db.execute('BEGIN')
            rows=[dict(row) for row in db.execute('SELECT * FROM reservations ORDER BY rowid')]
        f.require(rows==entry['rows'] and all(row['state']!='PENDING' for row in rows),
            'F3V_GLOBAL_ROWS_IMMUTABLE_NO_UNKNOWN_CONCURRENT_PACKET')
        for row in rows:
            debit=f.costs(**json.loads(row['actual'] or row['reserved']))
            # Older F2 R/M schema has no traffic columns (offline packets).
            debit['requests']=max(debit['requests'],row.get('gets',0))
            debit['response_bytes']=max(debit['response_bytes'],row.get('response',0))
            for key,n in debit.items():
                sql[key]+=n
                if row.get('stage')=='F3' or path.parent.name.startswith('20261117-F3'):stage[key]+=n
    packets=[]
    for packet_id,item in witness['side_packets'].items():
        raw=a.read(ROOT.parent/packet_id/'settlement.json')
        value=json.loads(raw)
        f.require(hashlib.sha256(raw).hexdigest()==item['settlement_sha256']
            and packet_debit(value['debit'])==item['debit'],'F3V_EACH_NON_SQL_PACKET_COUNTED_ONCE')
        auth=a.read(ROOT.parent/packet_id/'authority.json')
        f.require(hashlib.sha256(auth).hexdigest()==item['authority_sha256'],
            'F3V_AUTHENTICATED_PREVIOUS_WHOLE_CAP_AMENDMENTS')
        packets.append(dict(packet_id=packet_id,debit=item['debit']))
    report=whole_screen(sql_totals=sql,sql_f3_totals=stage,inclusive_f3=HISTORICAL,
        non_sql_packets=packets,new_reservation=f.costs(),whole_caps=WHOLE_CAPS)
    f.require(sql==witness['sql_totals'] and stage==witness['sql_f3_totals']
        and report['whole_before']==WHOLE_HISTORICAL,'F3V_ALL_GLOBAL_DEBITS_RECONCILED')
    return report

def combined(own):return {key:HISTORICAL[key]+own[key] for key in CAPS}

def fits(own):
    return all(n<=CAPS[k] for k,n in combined(own).items()) and all(
        WHOLE_HISTORICAL[k]+own[k]<=WHOLE_CAPS[k] for k in WHOLE_CAPS)

def initialize():
    validate_predecessors();now=int(time.time()*1000)
    f.require(PREP_STARTED*1000<=now<(WORKER_DEADLINE-120)*1000,'F3V_FIXED_WINDOW')
    path=ROOT/'budget.sqlite';f.require(not path.exists(),'F3V_NO_RESET')
    prep=a.document(ROOT/'prep-reservation.json')
    f.require(prep==dict(authority_sha256=AUTHORITY,reserved=PREP,
        started_epoch=PREP_STARTED,state='PENDING',token=PREP_TOKEN),'F3V_EXISTING_PREP_NO_SECOND_RESERVATION')
    with sqlite3.connect(path,isolation_level=None) as db:
        with f.transaction(db):
            db.execute('CREATE TABLE meta(id INTEGER PRIMARY KEY,authority TEXT,last_ms INTEGER,stop_reason TEXT,temp_peak INTEGER)')
            db.execute('CREATE TABLE reservations(token TEXT PRIMARY KEY,stage TEXT,kind TEXT,source_sha TEXT,reserved TEXT,actual TEXT,state TEXT,fault TEXT,started_ms INTEGER,ended_ms INTEGER,gets INTEGER,response INTEGER)')
            db.execute('INSERT INTO meta VALUES(1,?,?,NULL,0)',(AUTHORITY,now))
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
                (PREP_TOKEN,'F3','PREP',AUTHORITY,f.encoded(PREP).decode(),'PENDING',int(PREP_STARTED*1000)))

def _meta(db,now_ms,*,active):
    row=db.execute('SELECT authority,last_ms,stop_reason FROM meta WHERE id=1').fetchone()
    f.require(row and row[0]==AUTHORITY and type(now_ms) is int and now_ms>=row[1],
        'F3V_MONOTONIC_ACCOUNTING')
    if active:f.require(PREP_STARTED*1000<=now_ms<(WORKER_DEADLINE-120)*1000
        and row[2] is None,'F3V_FIXED_END_OR_STOP')

def existing_preparation(db,*,now_ms):
    """Continue technical prep ONLY; never reset SQL or reuse a data start."""
    validate_predecessors();_meta(db,now_ms,active=True)
    rows=db.execute('SELECT token,kind,reserved,actual,state,started_ms FROM reservations').fetchall()
    f.require(rows==[(PREP_TOKEN,'PREP',f.encoded(PREP).decode(),None,'PENDING',int(PREP_STARTED*1000))]
        and not (ROOT/'stage-1').exists() and not (ROOT/'prep-1').exists(),
        'F3V_ONLY_UNSETTLED_ORIGINAL_PREP_ZERO_FIXTURE_OR_WORKER_START')

def reserve(db,*,binding,token,stage,kind,source_sha,budget,now_ms,temp_peak_bytes=0):
    validate_predecessors();f.digest(binding);f.digest(token);f.digest(source_sha)
    f.require(stage=='F3' and kind=='WORKER' and 0<=temp_peak_bytes<=GIB,'F3V_FINITE_PRIVATE_WORKER_ONLY')
    with f.transaction(db):
        _meta(db,now_ms,active=True)
        f.require(not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone()
            and not db.execute("SELECT 1 FROM reservations WHERE kind='WORKER'").fetchone(),
            'F3V_ONE_NEW_START_ZERO_AUTOMATIC_RETRIES')
        own=f._totals(db);budget=f.costs(**budget)
        f.require(fits({k:own[k]+budget[k] for k in CAPS}),'F3V_STAGE_AND_WHOLE_ALL_HISTORY_FIT')
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,NULL,?,NULL,?,NULL,0,0)',
            (token,stage,kind,source_sha,f.encoded(budget).decode(),'PENDING',now_ms))
        db.execute('UPDATE meta SET last_ms=?,temp_peak=MAX(temp_peak,?) WHERE id=1',(now_ms,temp_peak_bytes))

def settle(db,*,binding,token,actual,outcome,fault,now_ms,temp_peak_bytes=0):
    f.digest(binding);actual=f.costs(**actual)
    f.require(outcome in {'PASS','FAILED'} and (outcome!='PASS' or fault is None),'F3V_EXPLICIT_OUTCOME')
    with f.transaction(db):
        _meta(db,now_ms,active=False)
        row=db.execute('SELECT reserved,state FROM reservations WHERE token=?',(token,)).fetchone()
        f.require(row and row[1]=='PENDING','F3V_SETTLE_ONCE')
        unsafe=any(actual[k]>json.loads(row[0])[k] for k in CAPS)
        db.execute('UPDATE reservations SET actual=?,state=?,fault=?,ended_ms=? WHERE token=?',
            (f.encoded(actual).decode(),outcome,fault,now_ms,token))
        db.execute('UPDATE meta SET last_ms=?,temp_peak=MAX(temp_peak,?),stop_reason=? WHERE id=1',
            (now_ms,temp_peak_bytes,'OVERRUN' if unsafe else ('FAILED_RETAINED' if outcome=='FAILED' else None)))

if __name__=='__main__':initialize()
