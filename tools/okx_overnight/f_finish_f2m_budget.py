"""Third F2 generation: additive authority, immutable TWO prior settlements.

Only future reservations use measured conservative upper-bound settlement.
Neither historical ledger is writable or refunded by this module.
"""
import hashlib
import json
from tools.okx_overnight import f_finish_budget as original
from tools.okx_overnight import f_finish_f2r_budget as prior

require,encoded,costs=original.require,original.encoded,original.costs
GIB,MIB=1024**3,1024**2
FIRST=1794818179.4528816
DEADLINE=1794942871
AUTHORITY_SHA='838fcd4a4b031cef17560d6a29e1d255cc5ba830e3cc273de6f7e194517a45bd'
SNAPSHOTS={'original-accounting.json':'f78cfad4449a4675fa40587737b818033526551fc1e7cdeb3bbde86b82c9bc31',
    'first-recovery-accounting.json':'fb62b164ba6181f4fd2b7798f4ccbc0e62168bed84d10609c7cd030bf885dd7e'}
CAPS=costs(cpu_millis=60000000,read_bytes=768*GIB,output_bytes=56*GIB)
WHOLE=costs(cpu_millis=300000000,read_bytes=3584*GIB,output_bytes=272*GIB,
    requests=4000,response_bytes=16*GIB)
PREP=costs(cpu_millis=1500000,read_bytes=8*GIB,output_bytes=256*MIB)
PREP_TOKEN='e6335505f98974584dcd7f2767d5aa7b8abbaff760c03c59068c168eb25a3f14'
MANIFEST=prior.MANIFEST

def sha(raw):return hashlib.sha256(raw).hexdigest()

def check_authority(raw):
    value=json.loads(raw)
    require(sha(raw)==AUTHORITY_SHA and value['added_caps']==CAPS
        and value['amended_whole_caps']==WHOLE and value['first_prep_epoch']==FIRST
        and value['deadline_epoch']==DEADLINE and value['predecessor_snapshot_sha256']==SNAPSHOTS
        and value['max_new_data_worker_starts']==1 and value['old_settlements_immutable'] is True,
        'F2M_EXACT_NEW_APPROVAL_NO_RENEWED_CLOCK_OR_OLD_REFUND')
    return value

def bootstrap():
    return dict(schema='HMD_F2M_PREPARATION_RESERVED_V1',started_epoch=FIRST,
        deadline_epoch=FIRST+3*3600,authority_sha256=AUTHORITY_SHA,budget=PREP,
        temp_peak_bytes=128*MIB,includes_all_source_tests_agents_preflight_failures_and_cleanup=True,
        token=PREP_TOKEN)

def predecessor_totals(dbs,snapshot):
    """Read both ledgers. Original may append its OWN stages, first recovery frozen."""
    require(type(snapshot) is dict and set(snapshot)==set(SNAPSHOTS),'F2M_TWO_RAW_SNAPSHOTS')
    for name,pin in SNAPSHOTS.items():require(sha(snapshot[name].encode())==pin,'F2M_SNAPSHOT_SHA')
    old=json.loads(snapshot['original-accounting.json']);old['meta']=old['meta'][0]
    first=json.loads(snapshot['first-recovery-accounting.json'])
    total=prior.old_prefix(dbs[0],old)
    db=dbs[1];require(not db.in_transaction,'F2M_FIRST_RECOVERY_READ_ONLY_TRANSACTION')
    db.execute('BEGIN')
    try:
        meta=db.execute('SELECT * FROM meta').fetchall()
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        require([list(r) for r in meta]==first['meta'] and [list(r) for r in rows]==first['rows']
            and rows and all(r[5]!='PENDING' for r in rows)
            and len([r for r in rows if r[1]=='WORKER'])==1,
            'F2M_FIRST_RECOVERY_FULL_SETTLED_ROWS_AND_METADATA_IMMUTABLE')
        added=prior.totals(db)
        require(added['cpu_millis']==60000000 and added['read_bytes']==768*GIB,
            'F2M_ALL_OLD_RECOVERY_FULL_DEBITS_RETAINED')
        return {key:total[key]+added[key] for key in total}
    finally:db.execute('ROLLBACK')

def create(db,old,*,authority_raw,snapshot_raw,bootstrap_raw,now_ms):
    check_authority(authority_raw);snapshot=json.loads(snapshot_raw)
    require(encoded(json.loads(bootstrap_raw))==encoded(bootstrap())
        and type(now_ms) is int and FIRST*1000<=now_ms<(FIRST+3*3600)*1000,
        'F2M_ADOPT_ALREADY_RESERVED_PREPARATION')
    predecessor_totals(old,snapshot)
    require(not db.in_transaction and not db.execute("SELECT 1 FROM sqlite_master WHERE type='table'").fetchone(),
        'F2M_NEW_LEDGER_ONLY')
    with original.transaction(db):
        db.execute('CREATE TABLE meta(id INTEGER PRIMARY KEY CHECK(id=1),authority TEXT NOT NULL,'
            'snapshot TEXT NOT NULL,bootstrap TEXT NOT NULL,last_ms INTEGER NOT NULL,stop_reason TEXT,temp_peak INTEGER NOT NULL)')
        db.execute('CREATE TABLE reservations(token TEXT PRIMARY KEY,kind TEXT NOT NULL,source_sha TEXT NOT NULL,'
            'reserved TEXT NOT NULL,actual TEXT,state TEXT NOT NULL,fault TEXT,started_ms INTEGER NOT NULL,ended_ms INTEGER)')
        db.execute('INSERT INTO meta VALUES(1,?,?,?,?,NULL,0)',
            (authority_raw.decode(),snapshot_raw.decode(),bootstrap_raw.decode(),now_ms))
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,NULL,?,NULL,?,NULL)',
            (PREP_TOKEN,'PREP',sha(bootstrap_raw),encoded(PREP).decode(),'PENDING',int(FIRST*1000)))

def _meta(db,now_ms,*,active=True):
    row=db.execute('SELECT authority,snapshot,bootstrap,last_ms,stop_reason,temp_peak FROM meta WHERE id=1').fetchone()
    require(row and type(now_ms) is int and now_ms>=row[3],'F2M_MONOTONIC_WALL_ACCOUNTING')
    check_authority(row[0].encode())
    require(encoded(json.loads(row[2]))==encoded(bootstrap()),'F2M_IMMUTABLE_PREP')
    if active:require(FIRST*1000<=now_ms<DEADLINE*1000 and row[4] is None,'F2M_FIXED_DEADLINE_AND_STOP')
    return row

totals=prior.totals
def within(new,old):return all(new[k]<=CAPS[k] and new[k]+old[k]<=WHOLE[k] for k in CAPS)

def reserve(db,old,*,token,kind,source_sha,budget,now_ms,temp_peak_bytes=0):
    original.digest(token);original.digest(source_sha);budget=costs(**budget)
    require(kind in {'WORKER','PUBLICATION','CONTROL','PREP','PROBE'}
        and budget['requests']==budget['response_bytes']==0,'F2M_OFFLINE_SCOPE')
    require(type(temp_peak_bytes) is int and 0<=temp_peak_bytes<=original.TEMP_CAP,'F2M_TEMP_CAP')
    with original.transaction(db):
        meta=_meta(db,now_ms);prior_total=predecessor_totals(old,json.loads(meta[1]))
        require(not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F2M_PRIOR_RESERVATION_SETTLED')
        require(not db.execute('SELECT 1 FROM reservations WHERE token=?',(token,)).fetchone(),'F2M_NO_TOKEN_REUSE')
        if kind=='WORKER':require(not db.execute("SELECT 1 FROM reservations WHERE kind='WORKER'").fetchone(),
            'F2M_EXACTLY_ONE_ADDITIONAL_DATA_START_NO_RETRY')
        charged=totals(db)
        require(within({k:charged[k]+budget[k] for k in charged},prior_total),'F2M_ADDED_AND_WHOLE_CAPS')
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,NULL,?,NULL,?,NULL)',
            (token,kind,source_sha,encoded(budget).decode(),'PENDING',now_ms))
        db.execute('UPDATE meta SET last_ms=?,temp_peak=? WHERE id=1',(now_ms,max(meta[5],temp_peak_bytes)))

def settle(db,old,*,token,actual,outcome,fault=None,now_ms,temp_peak_bytes=0):
    actual=costs(**actual)
    require(outcome in {'PASS','FAILED','BLOCKED'} and
        (fault is None if outcome=='PASS' else type(fault) is str and 0<len(fault)<=96),'F2M_TERMINAL_OUTCOME')
    require(type(temp_peak_bytes) is int and temp_peak_bytes>=0,'F2M_FINITE_TEMP')
    with original.transaction(db):
        meta=_meta(db,now_ms,active=False)
        row=db.execute('SELECT state,reserved FROM reservations WHERE token=?',(token,)).fetchone()
        require(row and row[0]=='PENDING','F2M_SETTLE_FUTURE_RESERVATION_EXACTLY_ONCE')
        reason=meta[4]
        try:prior_total=predecessor_totals(old,json.loads(meta[1]))
        except original.Refused:prior_total=WHOLE;reason=reason or 'PRIOR_ACCOUNTING_DRIFT'
        if fault in original.HARD_FAILURES:reason=reason or fault
        if now_ms>=DEADLINE*1000:reason=reason or 'DEADLINE'
        if any(actual[k]>json.loads(row[1])[k] for k in CAPS) or temp_peak_bytes>original.TEMP_CAP:
            reason=reason or 'ACCOUNTING_OVERRUN'
        db.execute('UPDATE reservations SET actual=?,state=?,fault=?,ended_ms=? WHERE token=?',
            (encoded(actual).decode(),outcome,fault,now_ms,token))
        if not within(totals(db),prior_total):reason=reason or 'ACCOUNTING_OVERRUN'
        db.execute('UPDATE meta SET last_ms=?,stop_reason=?,temp_peak=? WHERE id=1',
            (now_ms,reason,max(meta[5],temp_peak_bytes)))

def status(db,old,*,now_ms):
    meta=_meta(db,now_ms,active=False);prior_total=predecessor_totals(old,json.loads(meta[1]));charged=totals(db)
    pending=db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]
    return dict(status='STOPPED_RETAINED' if meta[4] or now_ms>=DEADLINE*1000 else
        'PENDING_RESERVED' if pending else 'LEDGER_READY_NOT_WORKER_AUTHORITY',charged=charged,
        prior_charged=prior_total,amended_charged={k:charged[k]+prior_total[k] for k in charged},
        pending=pending,stop_reason=meta[4],deadline_epoch=DEADLINE,authority_sha256=AUTHORITY_SHA,
        new_worker_starts=db.execute("SELECT count(*) FROM reservations WHERE kind='WORKER'").fetchone()[0],
        old_budgets_reset=False,worker_admitted=False,consumer_released=False,raw_deleted=0)
