"""Additive owner-approved F2-R ledger; never edits/relabels the original F DB.

Authority/accounting only, NOT data-worker or publication admission. Original
settled rows must remain an exact prefix; later original-F costs still count.
Independent original/new ceilings also conservatively bound concurrent tails.
"""
import hashlib
import json

from tools.okx_overnight import f_finish_budget as original

require = original.require
encoded = original.encoded
costs = original.costs
GIB = original.GIB
MIB = 1024**2
FIRST = 1794813271
DEADLINE = 1794942871
PACKET = '532721036184de6169504defa4435ef8e7ef5dd91966c99bc3c430de60720054'
MANIFEST = 'c11c2c061cb987a7d3d2c42e3f4f3018c7829eaf78241ebd0ead5d033f83174f'
BINDING = 'c1984a7231ad53b4559ab9fc75f8d6079d44418bc05fd83c472e3aff2a6c12f1'
CAPS = costs(cpu_millis=60000000,read_bytes=768*GIB,output_bytes=56*GIB)
WHOLE = costs(cpu_millis=240000000,read_bytes=2816*GIB,output_bytes=216*GIB,
              requests=4000,response_bytes=16*GIB)
PREP = costs(cpu_millis=1500000,read_bytes=8*GIB,output_bytes=256*MIB)
PREP_TOKEN = '8d67c0890ac9b56474e70a1a042c5e62308a2a51b6fcbaa28ecd9645a2813caf'


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def authority(snapshot_sha):
    original.digest(snapshot_sha)
    return dict(schema='HMD_F2R_OWNER_APPROVED_AUTHORITY_V1',approval='Duyệt hết nhé, bạn làm tiếp',
        approved_packet_sha256=PACKET,first_prep_epoch=FIRST,deadline_epoch=DEADLINE,
        original_deadline_epoch=original.DEADLINE,original_binding=BINDING,
        original_policy_sha256=original.policy_sha(),original_reservations_sha256=snapshot_sha,
        added_caps=CAPS,amended_whole_caps=WHOLE,manifest_sha256=MANIFEST,
        max_new_data_worker_starts=2,raw_delete=False,build_image=False)


def bootstrap():
    return dict(schema='HMD_F2R_FIRST_PREP_RESERVATION_V1',token=PREP_TOKEN,kind='PREP',
        started_epoch=FIRST,deadline_epoch=FIRST+3*3600,budget=PREP,
        temp_peak_bytes=128*MIB,counts_all_prep_tests_agents_failures_and_cleanup=True)


def old_prefix(db,snapshot):
    """Read original accounting only; never market databases or DDL/migration."""
    require(not db.in_transaction,'F2R_ORIGINAL_READ_TRANSACTION_ONLY')
    db.execute('BEGIN')
    try:
        meta=db.execute('SELECT binding,policy,last_ms,stop_reason FROM meta').fetchone()
        require(meta is not None and list(meta[:2])==snapshot['meta'][:2]==
            [BINDING,original.policy_sha()] and meta[2]>=snapshot['meta'][2]
            and snapshot['meta'][3] is None and meta[3] is None,
            'F2R_ORIGINAL_UNCHANGED_AUTHORITY_NOT_STOPPED')
        rows=db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        prefix=snapshot['rows']
        require(prefix and len(rows)>=len(prefix)
            and [list(row) for row in rows[:len(prefix)]]==prefix
            and all(row[6]!='PENDING' for row in prefix),
            'F2R_ORIGINAL_SETTLED_PREFIX_EXACT_NO_REFUNDS_OR_RECLASSIFICATION')
        old_starts=[r for r in rows if r[1:3]==('F2','WORKER')]
        require(len(old_starts)==1 and old_starts[0][6]=='FAILED'
            and old_starts[0][7]=='UNCLASSIFIED_STOP',
            'F2R_ONE_ORIGINAL_FAILED_START_UNCHANGED')
        total=original._totals(db)
        require(original._limits(total) and all(original._limits(original._totals(db,s),s)
            for s in original.STAGES),'F2R_ORIGINAL_CAPS_STILL_ENFORCED')
        return total
    finally:
        db.execute('ROLLBACK')


def create(db,old,*,authority_raw,snapshot_raw,bootstrap_raw,now_ms):
    """Adopt the existing PREP1 receipt verbatim, NEVER start a fresh clock."""
    snapshot=json.loads(snapshot_raw);expected=authority(sha(snapshot_raw))
    require(encoded(json.loads(authority_raw))==encoded(expected)
        and encoded(json.loads(bootstrap_raw))==encoded(bootstrap())
        and type(now_ms) is int and FIRST*1000<=now_ms<(FIRST+3*3600)*1000,
        'F2R_EXACT_APPROVED_AUTHORITY_AND_ALREADY_RESERVED_PREP')
    old_prefix(old,snapshot)
    require(not db.in_transaction and not db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table'").fetchone(),'F2R_NEW_ADDITIVE_DB_ONLY')
    with original.transaction(db):
        db.execute('CREATE TABLE meta(id INTEGER PRIMARY KEY CHECK(id=1),authority TEXT NOT NULL,'
            'snapshot TEXT NOT NULL,bootstrap TEXT NOT NULL,last_ms INTEGER NOT NULL,'
            'stop_reason TEXT,temp_peak INTEGER NOT NULL)')
        db.execute('CREATE TABLE reservations(token TEXT PRIMARY KEY,kind TEXT NOT NULL,'
            'source_sha TEXT NOT NULL,reserved TEXT NOT NULL,actual TEXT,state TEXT NOT NULL,'
            'fault TEXT,started_ms INTEGER NOT NULL,ended_ms INTEGER)')
        db.execute('INSERT INTO meta VALUES(1,?,?,?,?,NULL,0)',
            (authority_raw.decode(),snapshot_raw.decode(),bootstrap_raw.decode(),now_ms))
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,NULL,?,NULL,?,NULL)',
            (PREP_TOKEN,'PREP',sha(bootstrap_raw),encoded(PREP).decode(),'PENDING',FIRST*1000))


def _meta(db,now_ms,*,active=True):
    row=db.execute('SELECT authority,snapshot,bootstrap,last_ms,stop_reason,temp_peak FROM meta WHERE id=1').fetchone()
    require(row is not None and type(now_ms) is int and now_ms>=row[3],'F2R_NO_BACKDATED_CLOCK')
    require(encoded(json.loads(row[0]))==encoded(authority(sha(row[1].encode())))
        and encoded(json.loads(row[2]))==encoded(bootstrap()),
        'F2R_IMMUTABLE_ADDITIVE_AUTHORITY_AND_BOOTSTRAP')
    if active:
        require(FIRST*1000<=now_ms<DEADLINE*1000,'F2R_INCLUSIVE_FIXED_36H_DEADLINE')
        require(row[4] is None,'F2R_HARD_STOP_RETAINED')
    return row


def totals(db):
    result=costs()
    for reserved,actual in db.execute('SELECT reserved,actual FROM reservations'):
        value=costs(**json.loads(actual or reserved))
        for key in result:result[key]+=value[key]
    return result


def within(new,old):
    return all(new[key]<=CAPS[key] and new[key]+old[key]<=WHOLE[key] for key in CAPS)


def reserve(db,old,*,token,kind,source_sha,budget,now_ms,temp_peak_bytes=0):
    original.digest(token);original.digest(source_sha);budget=costs(**budget)
    require(kind in {'WORKER','PUBLICATION','CONTROL','PREP','PROBE'}
        and budget['requests']==budget['response_bytes']==0,'F2R_OFFLINE_KNOWN_RESERVATION_KIND')
    require(type(temp_peak_bytes) is int and 0<=temp_peak_bytes<=original.TEMP_CAP,'F2R_TEMP_CAP')
    with original.transaction(db):
        meta=_meta(db,now_ms);prior=old_prefix(old,json.loads(meta[1]))
        require(not db.execute("SELECT 1 FROM reservations WHERE state='PENDING'").fetchone(),
            'F2R_PREVIOUS_INCLUSIVE_RESERVATION_MUST_SETTLE')
        require(not db.execute('SELECT 1 FROM reservations WHERE token=?',(token,)).fetchone(),
            'F2R_NO_TOKEN_REUSE')
        if kind=='WORKER':
            starts=db.execute("SELECT state,fault FROM reservations WHERE kind='WORKER' ORDER BY started_ms,rowid").fetchall()
            require(len(starts)<2 and (not starts or starts[-1][0]=='FAILED'
                and starts[-1][1] in original.CORRECTIONS),'F2R_AT_MOST_ONE_NEW_SETTLED_TECHNICAL_CORRECTION')
        charged=totals(db)
        for key in charged:charged[key]+=budget[key]
        require(within(charged,prior),'F2R_BOTH_ADDITIVE_AND_AMENDED_AGGREGATE_CAPS')
        db.execute('INSERT INTO reservations VALUES(?,?,?,?,NULL,?,NULL,?,NULL)',
            (token,kind,source_sha,encoded(budget).decode(),'PENDING',now_ms))
        db.execute('UPDATE meta SET last_ms=?,temp_peak=? WHERE id=1',
            (now_ms,max(meta[5],temp_peak_bytes)))


def settle(db,old,*,token,actual,outcome,fault=None,now_ms,temp_peak_bytes=0):
    """Record even late/overrun costs. Invalid ancestry stops, never loses costs."""
    actual=costs(**actual)
    require(outcome in {'PASS','FAILED','BLOCKED'} and
        (fault is None if outcome=='PASS' else type(fault) is str and 0<len(fault)<=96),
        'F2R_EXPLICIT_TERMINAL_OUTCOME')
    require(type(temp_peak_bytes) is int and temp_peak_bytes>=0,'F2R_EXACT_TEMP')
    with original.transaction(db):
        meta=_meta(db,now_ms,active=False)
        row=db.execute('SELECT state,reserved FROM reservations WHERE token=?',(token,)).fetchone()
        require(row and row[0]=='PENDING','F2R_SETTLE_EXACTLY_ONCE')
        reason=meta[4]
        try:prior=old_prefix(old,json.loads(meta[1]))
        except original.Refused:prior=WHOLE;reason=reason or 'ORIGINAL_ACCOUNTING_CHANGED'
        if fault in original.HARD_FAILURES:reason=reason or fault
        if now_ms>=DEADLINE*1000:reason=reason or 'DEADLINE'
        if any(actual[key]>json.loads(row[1])[key] for key in CAPS) or temp_peak_bytes>original.TEMP_CAP:
            reason=reason or 'ACCOUNTING_OVERRUN'
        db.execute('UPDATE reservations SET actual=?,state=?,fault=?,ended_ms=? WHERE token=?',
            (encoded(actual).decode(),outcome,fault,now_ms,token))
        if not within(totals(db),prior):reason=reason or 'ACCOUNTING_OVERRUN'
        db.execute('UPDATE meta SET last_ms=?,stop_reason=?,temp_peak=? WHERE id=1',
            (now_ms,reason,max(meta[5],temp_peak_bytes)))


def status(db,old,*,now_ms):
    require(not db.in_transaction,'F2R_STATUS_READ_ONLY')
    db.execute('BEGIN')
    try:
        meta=_meta(db,now_ms,active=False);prior=old_prefix(old,json.loads(meta[1]));charged=totals(db)
        pending=db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0]
        return dict(status='STOPPED_RETAINED' if meta[4] or now_ms>=DEADLINE*1000 else
            'PENDING_RESERVED' if pending else 'LEDGER_READY_NOT_WORKER_AUTHORITY',
            authority_sha256=sha(meta[0].encode()),charged=charged,original_charged=prior,
            amended_charged={key:charged[key]+prior[key] for key in CAPS},
            added_caps=CAPS,amended_caps=WHOLE,pending=pending,stop_reason=meta[4],
            new_worker_starts=db.execute("SELECT count(*) FROM reservations WHERE kind='WORKER'").fetchone()[0],
            first_prep_epoch=FIRST,deadline_epoch=DEADLINE,old_budgets_reset=False,
            worker_admitted=False,consumer_released=False,raw_deleted=0)
    finally:db.execute('ROLLBACK')
