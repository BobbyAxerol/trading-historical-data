"""Scoped commissioning day amendment; no reset, import IO or global CAPS edit."""
import hashlib
import json
from tools.okx_overnight import f4now_authority as a
from tools.okx_overnight import f4r_context as c

TABLE='f4_finish_now_shared_authority_20261119'
DONE='f4_finish_now_commissioning_complete_20261119'
OBS='f4_finish_now_observations_20261119'
ORDER=('venue','eth-rest','eth-archive')
DEFERS='f4_finish_now_deferrals_20261119'
DEFER_CAP=dict(cpu_millis=80000,read_bytes=2*1024**3,output_bytes=8*1024**2)
if __import__('os').environ.get(c.KEY) in c.JOURNAL_CONTEXTS:
    a=c.authority_module(__import__('os').environ[c.KEY])
    TABLE='f4_journal_recovery_shared_authority_20261119'
    DONE='f4_journal_recovery_commissioning_complete_20261119'
    OBS='f4_journal_recovery_observations_20261119'
    DEFERS='f4_journal_recovery_deferrals_20261119'
if __import__('os').environ.get(c.KEY) in c.UNIVERSE_CONTEXTS:
    a=c.authority_module(__import__('os').environ[c.KEY])
    TABLE='f4_full_universe_shared_authority_20261120'
    DONE='f4_full_universe_commissioning_complete_20261120'
    OBS='f4_full_universe_observations_20261120'
    DEFERS='f4_full_universe_deferrals_20261120'
if __import__('os').environ.get(c.KEY)==c.RECEIPT_NAME:
    TABLE='f4_receipt_shared_authority_20261120'
    DONE='f4_receipt_commissioning_complete_20261120'
    OBS='f4_receipt_observations_20261120'
    DEFERS='f4_receipt_deferrals_20261120'
if __import__('os').environ.get(c.KEY) in c.PIN_CONTEXTS:
    TABLE='f4_pin_shared_authority_20261120'
    DONE='f4_pin_commissioning_complete_20261120'
    OBS='f4_pin_observations_20261120'
    DEFERS='f4_pin_deferrals_20261120'
if __import__('os').environ.get(c.KEY) in c.GAP_CONTEXTS:
    TABLE='f4_source_gap_shared_authority_20261121'
    DONE='f4_source_gap_commissioning_complete_20261121'
    OBS='f4_source_gap_observations_20261121'
    DEFERS='f4_source_gap_deferrals_20261121'
if __import__('os').environ.get(c.KEY)==c.FIT_NAME:
    TABLE='f4_fit_accounting_shared_authority_20261121'
    DONE='f4_fit_accounting_commissioning_complete_20261121'
    OBS='f4_fit_accounting_observations_20261121'
    DEFERS='f4_fit_accounting_deferrals_20261121'
if __import__('os').environ.get(c.KEY) in c.COMMISSION_CONTEXTS:
    a=c.authority_module(__import__('os').environ[c.KEY])
    TABLE='f4_commissioning_shared_authority_20261122'
    DONE='f4_commissioning_complete_20261122'
    OBS='f4_commissioning_observations_20261122'
    DEFERS='f4_commissioning_deferrals_20261122'
if __import__('os').environ.get(c.KEY)==c.PINJOIN_NAME:
    TABLE='f4_pin_join_shared_authority_20261122'
    DONE='f4_pin_join_commissioning_complete_20261122'
    OBS='f4_pin_join_observations_20261122'
    DEFERS='f4_pin_join_deferrals_20261122'
if __import__('os').environ.get(c.KEY) in c.CLOCK_CONTEXTS:
    TABLE='f4_stage9_clock_shared_authority_20261122'
    DONE='f4_stage9_clock_commissioning_complete_20261122'
    OBS='f4_stage9_clock_observations_20261122'
    DEFERS='f4_stage9_clock_deferrals_20261122'

if __import__('os').environ.get(c.KEY) in c.RESCHEDULE_CONTEXTS:
    TABLE='f4_stage9_reschedule_shared_authority_20261123'
    DONE='f4_stage9_reschedule_commissioning_complete_20261123'
    OBS='f4_stage9_reschedule_observations_20261123'
    DEFERS='f4_stage9_reschedule_deferrals_20261123'

def exists(db,name):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(name,)).fetchone() is not None

def selected():return __import__('os').environ.get(c.KEY) in c.NOW_CONTEXTS

def authenticated(db):
    rows=db.execute('SELECT body,sha256 FROM '+TABLE).fetchall()
    a.finite.require(len(rows)==1,'F4NOW_ONE_SHARED_AMENDMENT')
    raw,pin=rows[0]
    a.finite.require(isinstance(raw,str) and len(raw.encode())<=16384
        and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4NOW_SHARED_AMENDMENT_HASH')
    value=json.loads(raw)
    a.finite.require(set(value)=={'authority','finite_authority_sha256'},'F4NOW_SHARED_AMENDMENT_FIELDS')
    # The closeout adds no shared-day quota or witness: authenticate the
    # original immutable RESCHEDULE authority, never rewrite its body.
    if __import__('os').environ.get(c.KEY) in c.CLOSEOUT_CONTEXTS:
        from tools.okx_overnight import f4reschedule_authority as historical
        historical.validate(value['authority'])
        if __import__('os').environ.get(c.KEY) in c.SINGLE_CONTEXTS:a.shared_day_policy(historical)
        else:a.finite.require(a.DATED_CAPS==historical.DATED_CAPS and a.DAY_CAPS==historical.DAY_CAPS,
                'F4CLOSEOUT_NO_NEW_SHARED_DAY_GRANT')
    else:a.validate(value['authority'])
    a.finite.digest(value['finite_authority_sha256'])
    a.finite.require(hashlib.sha256(a.finite.encoded(value['authority'])).hexdigest()
        ==value['finite_authority_sha256'],'F4NOW_SHARED_JOINS_EXACT_FINITE_AUTHORITY')
    return value

def caps(db,*,now_ms,base):
    if not selected() or not exists(db,TABLE):return dict(base)
    authenticated(db)
    if __import__('os').environ.get(c.KEY) in c.DATED_CONTEXTS:
        policy=c.authority_module(__import__('os').environ[c.KEY])
        return policy.shared_caps(db,now_ms=now_ms,base=base,complete=exists(db,DONE))
    if a.FIRST*1000<=now_ms<a.DEADLINE*1000 and not exists(db,DONE):
        if __import__('os').environ.get(c.KEY) in c.COMMISSION_CONTEXTS:
            return dict(a.DATED_CAPS.get(now_ms//86400000,base))
        result=dict(a.DAY_CAPS)
        if __import__('os').environ.get(c.KEY)==c.FIT_NAME and now_ms//86400000==a.DATED_DAY:
            result['read_bytes']=a.DATED_READ
        return result
    return dict(base)

def install(db,receipt):
    a.validate(receipt['authority'])
    a.finite.require(hashlib.sha256(a.finite.encoded(receipt['authority'])).hexdigest()==receipt['sha256']
        and not exists(db,TABLE),'F4NOW_ONE_SHARED_EXACT_AUTHORITY')
    from tools.okx_overnight.f4r_authority import immutable_record
    with a.finite.transaction(db):
        immutable_record(db,TABLE,dict(authority=receipt['authority'],finite_authority_sha256=receipt['sha256']))
        db.execute('CREATE TABLE '+OBS+'(mode TEXT PRIMARY KEY,body TEXT NOT NULL,sha256 TEXT NOT NULL)')
        db.execute('CREATE TRIGGER '+OBS+'_no_update BEFORE UPDATE ON '+OBS+" BEGIN SELECT RAISE(ABORT,'immutable observation'); END")
        db.execute('CREATE TRIGGER '+OBS+'_no_delete BEFORE DELETE ON '+OBS+" BEGIN SELECT RAISE(ABORT,'immutable observation'); END")

def observed(db):
    if not exists(db,OBS):return {}
    authenticated(db);result={}
    for mode,raw,pin in db.execute('SELECT mode,body,sha256 FROM '+OBS):
        a.finite.require(mode in ORDER and len(raw.encode())<=65536
            and hashlib.sha256(raw.encode()).hexdigest()==pin,'F4NOW_IMMUTABLE_OBSERVATION_HASH')
        result[mode]=json.loads(raw)
    return result

def wanted(db):
    seen=observed(db)
    return next((mode for mode in ORDER if mode not in seen),None)

def lease_end(db,*,now_ms,ordinary_end):
    if not selected() or not exists(db,TABLE) or exists(db,DONE):return ordinary_end
    authenticated(db)
    if __import__('os').environ.get(c.KEY)==c.REENTRY_NAME:
        from tools.okx_overnight import f4reentry
        a.finite.require(now_ms<f4reentry.DEADLINE*1000,'F4REENTRY_INCOMPLETE_COMMISSIONING_EXPIRED')
    return min(ordinary_end,a.DEADLINE*1000) if now_ms<a.DEADLINE*1000 else ordinary_end

def checked_prices(prices,limits):
    from tools.okx_overnight import n04_budget as d
    a.finite.require(type(prices) is dict and set(prices)==set(ORDER),'F4NOW_THREE_QUALIFIED_MODE_PRICES')
    for mode,price in prices.items():
        a.finite.require(type(price) is dict and d.costs(**price)==price
            and all(limits[mode][k]==price[k] for k in ('cpu_millis','read_bytes','output_bytes','wall_millis'))
            and all(price[k]<=a.DAY_CAPS[k] for k in d.CAPS),'F4NOW_SAME_PROTECTED_QUALIFIED_TRANSACTION_PRICE')
    return prices

def decision(db,*,state,mode,prices,now_ms,other_cycle=False):
    """Read-only pre-Work admission. WAIT is neither failure nor completion."""
    from tools.okx_overnight import n04_budget as d
    a.finite.require(mode in ORDER and not state['stop_reason'],'F4NOW_NO_STOPPED_LEDGER_ADOPTION')
    if other_cycle:return dict(reason='OTHER_OWN_CYCLE_ACTIVE',not_before_ms=now_ms+60000)
    a.finite.require(state['pending_reservations']==0,'F4NOW_UNKNOWN_PENDING_IS_NOT_A_DEFERRAL')
    if not exists(db,DONE) and now_ms<a.DEADLINE*1000:
        first=wanted(db)
        if mode!=first:return dict(reason='PRIORITIZE_FIRST_REQUIRED_MODE',not_before_ms=now_ms+60000)
    price=prices[mode];end=min((now_ms//d.DAY+1)*d.DAY,lease_end(db,now_ms=now_ms,ordinary_end=(now_ms//d.DAY+1)*d.DAY))
    if (not all(state['charged'][k]+price[k]<=state['caps'][k] for k in d.CAPS)
            or now_ms+price['wall_millis']>end):
        return dict(reason='SHARED_DAY_OR_AUTHORITY_QUOTA',not_before_ms=(now_ms//d.DAY+1)*d.DAY)
    if state['network_backoff_active']:
        return dict(reason='SHARED_NETWORK_BACKOFF',not_before_ms=state['network_retry_not_before_ms'])
    return None

def record_deferral(db,*,key,value,cost):
    authenticated(db)
    a.finite.require(type(cost) is dict and set(cost)==set(DEFER_CAP)
        and all(type(v) is int and v>=0 for v in cost.values()),'F4NOW_MEASURED_PRE_WORK_METADATA_COST')
    with a.finite.transaction(db):
        db.execute('CREATE TABLE IF NOT EXISTS '+DEFERS+'(id TEXT PRIMARY KEY,body TEXT NOT NULL,sha256 TEXT NOT NULL)')
        for op in ('UPDATE','DELETE'):
            db.execute('CREATE TRIGGER IF NOT EXISTS '+DEFERS+'_'+op.lower()+' BEFORE '+op+' ON '+DEFERS+
                " BEGIN SELECT RAISE(ABORT,'immutable deferral'); END")
        rows=db.execute('SELECT body,sha256 FROM '+DEFERS).fetchall();total=dict.fromkeys(DEFER_CAP,0)
        a.finite.require(len(rows)<512,'F4NOW_BOUNDED_METADATA_DEFERRAL_COUNT')
        for raw,pin in rows:
            a.finite.require(hashlib.sha256(raw.encode()).hexdigest()==pin,'F4NOW_DEFERRAL_HASH')
            for k,v in json.loads(raw)['cost'].items():total[k]+=v
        a.finite.require(all(total[k]+cost[k]<=DEFER_CAP[k] for k in total),'F4NOW_CONTROL160_METADATA_SUBCAP')
        raw=a.finite.encoded(dict(value=value,cost=cost)).decode()
        db.execute('INSERT INTO '+DEFERS+' VALUES(?,?,?)',(key,raw,hashlib.sha256(raw.encode()).hexdigest()))

def record_observation(db,*,mode,value):
    """Called only after the root verifier promoted a genuine settled cycle."""
    authenticated(db)
    a.finite.require(mode==wanted(db) and value.get('scheduled_execution_observed') is True
        and value.get('status')=='F4_ACTUAL_SCHEDULED_ONGOING_CYCLE_SETTLED'
        and value.get('mode')==mode,'F4NOW_GENUINE_REQUIRED_OBSERVATION_ONLY')
    raw=a.finite.encoded(value).decode()
    a.finite.require(len(raw.encode())<=65536,'F4NOW_BOUNDED_ACTUAL_OBSERVATION')
    with a.finite.transaction(db):
        db.execute('INSERT INTO '+OBS+' VALUES(?,?,?)',(mode,raw,hashlib.sha256(raw.encode()).hexdigest()))
