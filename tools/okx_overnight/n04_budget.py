"""Prepared shared N04 UTC-day/growth ledger; no scheduler/HTTP/release grant.

The future N04 controller must first prove N03/canaries/authority and provide
measured costs/allocation. This module never discovers files or fetches data.
All REST/archive cycles share ONE ledger. Reservation precedes work/GET; a
missing settlement stays fully charged and blocks another unsafe cycle.
"""
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import sqlite3

from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import require
from collectors.okx.catalog import QualificationError
from tools.okx_overnight import n04_plan

GIB=1024**3
DAY=86400000
CAPS=dict(requests=3000,response_bytes=GIB,cpu_millis=8000000,wall_millis=14400000,
    read_bytes=64*GIB,output_bytes=4*GIB)
GROWTH_CAP=32*GIB
DDL='''
CREATE TABLE IF NOT EXISTS meta(id INTEGER PRIMARY KEY CHECK(id=1),binding TEXT,policy TEXT,
 last_ms INTEGER,latest_day INTEGER,last_get_ms INTEGER,growth_highwater INTEGER,stop_reason TEXT);
CREATE TABLE IF NOT EXISTS reservations(id TEXT PRIMARY KEY,day INTEGER,kind TEXT,cycle TEXT,item TEXT,
 ordinal INTEGER,started_ms INTEGER,deadline_ms INTEGER,reserved TEXT,actual TEXT,state TEXT,
 UNIQUE(kind,cycle,item,ordinal));
CREATE INDEX IF NOT EXISTS day_costs ON reservations(day);
CREATE INDEX IF NOT EXISTS pending ON reservations(state,kind);
CREATE TABLE IF NOT EXISTS archive_days(day INTEGER PRIMARY KEY,bucket_ms INTEGER,
 first_frontiers TEXT,last_frontiers TEXT,created_ms INTEGER);
CREATE TABLE IF NOT EXISTS network_backoff(token TEXT PRIMARY KEY,observed_ms INTEGER,
 until_ms INTEGER,reason TEXT);
'''
BACKOFF_REASONS=frozenset(('HTTP_429','HTTP_5XX','BUSINESS_50011','BUSINESS_50040'))


class SharedBackoff(QualificationError):
    """A durable network admission deferral, not another GET or a retry loop."""
    def __init__(self,until_ms):
        super().__init__('N04_SHARED_NETWORK_BACKOFF_NOT_READY')
        self.until_ms=until_ms

class AdmissionWait(QualificationError):
    """No Work/GET has been admitted. Never catch after a Work has started."""
    def __init__(self,reason,until_ms):
        super().__init__(reason);self.until_ms=until_ms

def effective_caps(db,now_ms):
    from tools.okx_overnight import f4now_day
    return f4now_day.caps(db,now_ms=now_ms,base=CAPS)


def costs(**values):
    require(set(values)<=set(CAPS),'N04_KNOWN_COST_FIELDS_ONLY')
    result={key:values.get(key,0) for key in CAPS}
    require(all(type(value) is int and 0<=value<=2**63-1 for value in result.values()),'N04_EXACT_NONNEGATIVE_COSTS')
    return result


def identifier(value):
    require(isinstance(value,str) and len(value)==64 and all(c in '0123456789abcdef' for c in value),
        'N04_HASHED_SCOPE_ID_NOT_URL_OR_SECRET')
    return value


def policy_sha():
    return hashlib.sha256(encoded(dict(caps=CAPS,growth_cap=GROWTH_CAP,
        interval_ms=1010,max_gets_per_item_cycle=2,scope_sha256=n04_plan.policy_sha(),
        schema='N04_SHARED_DAILY_BUDGET_V2',
        durable_global_backoff=dict(minimum_ms=1000,maximum_ms=DAY,
            reasons=sorted(BACKOFF_REASONS),recovery_uses_original_observed_ms=True)))).hexdigest()


def status(db,*,binding,policy,now_ms):
    """Read one consistent SQLite snapshot, including a stopped ledger."""
    require(type(now_ms) is int and now_ms>=0,'N04_EXACT_UTC_CLOCK');identifier(binding)
    db.execute('BEGIN')
    try:
        meta=db.execute('SELECT * FROM meta WHERE id=1').fetchone()
        require(meta['binding']==binding and meta['policy']==policy,'N04_IMMUTABLE_BINDING_AND_CAPS')
        require(now_ms>=meta['last_ms'],'N04_NO_BACKDATED_DAY_OR_CLOCK_RESET')
        totals=costs()
        for row in db.execute('SELECT reserved,actual FROM reservations WHERE day=?',(now_ms//DAY,)):
            value=json.loads(row['actual'] or row['reserved'])
            for key in totals:totals[key]+=value[key]
        pending=db.execute('SELECT count(*) FROM reservations WHERE state=?',('PENDING',)).fetchone()[0]
        has_backoff=db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='network_backoff'").fetchone()
        retry=db.execute('SELECT coalesce(max(until_ms),0) FROM network_backoff').fetchone()[0] if has_backoff else None
        from tools.okx_overnight.f4r_stop import active_reason, acknowledged
        stop=active_reason(db,meta);historical_ack=acknowledged(db,meta)
    finally:db.execute('ROLLBACK')  # read transaction; never advances ledger clocks
    ceiling=effective_caps(db,now_ms)
    return dict(status='STOPPED_RETAINED_ACCOUNTING' if stop else 'BUDGET_ONLY_NOT_UPDATER_ACCEPTANCE',
        stop_reason=stop,retained_stop_reason=meta['stop_reason'] or None,
        historical_stop_acknowledged=historical_ack,day=now_ms//DAY,charged=totals,caps=ceiling,
        pending_reservations=pending,growth_highwater_bytes=meta['growth_highwater'],growth_cap_bytes=GROWTH_CAP,
        network_retry_not_before_ms=retry,network_backoff_active=retry is not None and now_ms<retry,
        network_backoff_evidence='DURABLE_SHARED_LEDGER' if has_backoff else 'LEGACY_LEDGER_NOT_COMMISSIONABLE',
        network_requests_performed_by_this_module=0,consumer_released=False,permanent_updater=False)


def read_status(path,*,binding,now_ms,policy_digest=None):
    """Operator diagnostics must not activate/create/repair a runtime ledger."""
    path=Path(path)
    require(path.is_absolute() and path.resolve()==path and path.is_file(),'N04_EXISTING_PHYSICAL_LEDGER_ONLY')
    db=sqlite3.connect(path.as_uri()+'?mode=ro',uri=True,timeout=0,isolation_level=None)
    try:
        db.row_factory=sqlite3.Row;db.execute('PRAGMA query_only=ON')
        return status(db,binding=binding,
            policy=policy_sha() if policy_digest is None else identifier(policy_digest),now_ms=now_ms)
    finally:db.close()


class DailyLedger:
    """Explicit path/binding supplied by an approved caller, never defaults.

    output_bytes means NEW retained allocation, not bytes written repeatedly
    to an existing file. growth_bytes supplied at settlement is the measured
    retained allocation above immutable N04 baseline, deduped by inode across
    private/public links. Persist its highwater; deletion can never renew it.
    Temporary spill is separately guarded by the caller's4GiB peak watchdog.
    """
    def __init__(self,path,*,binding,now_ms,policy_digest=None):
        path=Path(path);identifier(binding)
        require(path.is_absolute() and path.resolve()==path and type(now_ms) is int and now_ms>=0,
            'N04_EXPLICIT_PHYSICAL_LEDGER_AND_UTC_CLOCK')
        # A newly approved scope needs a NEW explicit ledger/binding. An
        # existing ledger still refuses any policy change; legacy defaults
        # remain byte-for-byte identical and cannot acquire the new scope.
        self.binding=binding;self.policy=policy_sha() if policy_digest is None else identifier(policy_digest)
        self.db=sqlite3.connect(path,timeout=0,isolation_level=None);self.db.row_factory=sqlite3.Row
        try:
            # Refuse a legacy/different binding BEFORE schema or journal-mode
            # writes. A new source policy is not authority to migrate/reset an
            # old consumed runtime ledger or remove its reservations/costs.
            tables={row[0] for row in self.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if tables:
                require('meta' in tables,'N04_EXISTING_LEDGER_SCHEMA_REQUIRED')
                old=self.db.execute('SELECT * FROM meta WHERE id=1').fetchone()
                require(old is not None and old['binding']==binding and old['policy']==self.policy,
                    'N04_IMMUTABLE_BINDING_AND_CAPS')
                from tools.okx_overnight.f4r_stop import active_reason
                require(not active_reason(self.db,old),'N04_STOPPED_LEDGER_RETAIN_ACCOUNTING')
                require('network_backoff' in tables,'N04_LEGACY_LEDGER_NO_AUTOMATIC_SCHEMA_MIGRATION')
            self.db.execute('PRAGMA journal_mode=DELETE');self.db.execute('PRAGMA synchronous=FULL')
            self.db.execute('PRAGMA cache_size=-4096');self.db.execute('PRAGMA max_page_count=65536')
            self.db.executescript(DDL)
            with self.transaction():
                self.db.execute('INSERT OR IGNORE INTO meta VALUES(1,?,?,?,?,?,?,?)',
                    (binding,self.policy,now_ms,now_ms//DAY,-1010,0,''))
                self.clock(now_ms)
        except BaseException:self.db.close();raise

    def __enter__(self):return self
    def __exit__(self,*args):self.db.close()

    @contextmanager
    def transaction(self):
        self.db.execute('BEGIN IMMEDIATE')
        try:yield
        except BaseException:self.db.execute('ROLLBACK');raise
        else:self.db.execute('COMMIT')

    def clock(self,now_ms):
        require(type(now_ms) is int and now_ms>=0,'N04_EXACT_UTC_CLOCK')
        meta=self.db.execute('SELECT * FROM meta WHERE id=1').fetchone()
        require(meta['binding']==self.binding and meta['policy']==self.policy,'N04_IMMUTABLE_BINDING_AND_CAPS')
        from tools.okx_overnight.f4r_stop import active_reason
        require(not active_reason(self.db,meta),'N04_STOPPED_LEDGER_RETAIN_ACCOUNTING')
        require(now_ms>=meta['last_ms'] and now_ms//DAY>=meta['latest_day'],'N04_NO_BACKDATED_DAY_OR_CLOCK_RESET')
        self.db.execute('UPDATE meta SET last_ms=?,latest_day=? WHERE id=1',(now_ms,now_ms//DAY))
        return meta

    def totals(self,day):
        result=costs()
        for row in self.db.execute('SELECT reserved,actual FROM reservations WHERE day=?',(day,)):
            value=json.loads(row['actual'] or row['reserved'])
            for key in result:result[key]+=value[key]
        return result

    def archive_plan(self,frontiers,*,now_ms):
        """Persist one UTC-day assignment BEFORE any catalogue/transfer.

        Only accepted complete-through frontiers may be supplied. Reopening,
        a smaller plan or completed8groups cannot erase that day's assignment.
        No HTTP is performed or authorized by the returned work proposal.
        """
        with self.transaction():
            self.clock(now_ms);day=now_ms//DAY
            row=self.db.execute('SELECT * FROM archive_days WHERE day=?',(day,)).fetchone()
            assignment=None
            previous=row or self.db.execute('SELECT * FROM archive_days ORDER BY day DESC LIMIT 1').fetchone()
            if previous is not None:
                prior=json.loads(previous['last_frontiers'])
                require(type(frontiers) is dict and set(frontiers)==set(prior)
                    and all(type(value) is int and value>=prior[key] for key,value in frontiers.items()),
                    'N04_ACCEPTED_ARCHIVE_FRONTIER_REGRESSION')
            if row is not None:assignment=dict(utc_day=day,bucket_ms=row['bucket_ms'])
            planned=n04_plan.archive_next(frontiers,now_ms=now_ms,assignment=assignment)
            if planned['status']=='SOURCE_DAY_NOT_CLOSED_PENDING_NOT_EOF':return planned
            current=encoded(frontiers).decode()
            if row is None:
                self.db.execute('INSERT INTO archive_days VALUES(?,?,?,?,?)',
                    (day,planned['assignment']['bucket_ms'],current,current,now_ms))
            else:self.db.execute('UPDATE archive_days SET last_frontiers=? WHERE day=?',(current,day))
        return dict(planned,assignment_durable=True,assignment_day=day,
            shared_daily_and_growth_budget_still_required=True)

    def reserve(self,*,kind,cycle,item,limits,now_ms):
        require(kind in {'get','work'},'N04_EXPLICIT_WORK_OR_GET');identifier(cycle);identifier(item)
        limits=costs(**limits)
        require((kind=='get' and limits['requests']==1 and 0<limits['response_bytes']<=GIB
            and all(limits[key]==0 for key in ('cpu_millis','wall_millis','read_bytes','output_bytes')))
            or (kind=='work' and limits['requests']==limits['response_bytes']==0
                and limits['wall_millis']>60000),'N04_SEPARATE_NETWORK_AND_WORK_RESERVATIONS')
        with self.transaction():
            meta=self.clock(now_ms);day=now_ms//DAY;end=(day+1)*DAY
            if now_ms>=end-60000:
                from tools.okx_overnight import f4now_day
                if f4now_day.selected():raise AdmissionWait('N04_DAY_FINALIZATION_RESERVE_WAIT_NEXT_UTC_DAY',end)
                require(False,'N04_DAY_FINALIZATION_RESERVE_WAIT_NEXT_UTC_DAY')
            pending=self.db.execute('SELECT 1 FROM reservations WHERE kind=? AND state=? LIMIT 1',(kind,'PENDING')).fetchone()
            require(pending is None,'N04_PENDING_RESERVATION_RECOVER_BEFORE_NEW_WORK_OR_GET')
            if kind=='get':
                retry=self.db.execute('SELECT coalesce(max(until_ms),0) FROM network_backoff').fetchone()[0]
                if now_ms<retry:raise SharedBackoff(retry)
            prior=self.db.execute('SELECT count(*) FROM reservations WHERE kind=? AND cycle=? AND item=?',
                (kind,cycle,item)).fetchone()[0]
            require(prior<(2 if kind=='get' else 1),'N04_TWO_GET_ATTEMPTS_MAX_OR_WORK_ALREADY_USED')
            if kind=='get':require(now_ms>=meta['last_get_ms']+1010,'N04_RATE_NOT_READY_NO_BUSY_RETRY')
            total=self.totals(day);ceiling=effective_caps(self.db,now_ms)
            if not all(total[key]+limits[key]<=ceiling[key] for key in CAPS):
                from tools.okx_overnight import f4now_day
                if f4now_day.selected():raise AdmissionWait('N04_SHARED_DAILY_QUOTA_NO_EXTRA_ARCHIVE_POOL',end)
                require(False,'N04_SHARED_DAILY_QUOTA_NO_EXTRA_ARCHIVE_POOL')
            outstanding=sum(json.loads(row[0])['output_bytes'] for row in
                self.db.execute('SELECT reserved FROM reservations WHERE state=?',('PENDING',)))
            require(meta['growth_highwater']+outstanding+limits['output_bytes']<=GROWTH_CAP,'N04_CUMULATIVE32GIB_GROWTH_STOP')
            token=hashlib.sha256(encoded([self.binding,kind,cycle,item,prior])).hexdigest()
            from tools.okx_overnight import f4now_day
            allowed_end=f4now_day.lease_end(self.db,now_ms=now_ms,ordinary_end=end)
            if now_ms+limits['wall_millis']>allowed_end and f4now_day.selected():
                raise AdmissionWait('F4NOW_WHOLE_LEASE_MUST_FIT_DAY_AND_AUTHORITY',end)
            deadline=allowed_end-60000 if kind=='get' else min(allowed_end,now_ms+limits['wall_millis'])-60000
            self.db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?,NULL,?)',
                (token,day,kind,cycle,item,prior,now_ms,deadline,encoded(limits).decode(),'PENDING'))
            if kind=='get':self.db.execute('UPDATE meta SET last_get_ms=? WHERE id=1',(now_ms,))
        return dict(token=token,day=day,deadline_ms=deadline,limits=limits,
            status='RESERVED_DURABLY_NOT_PERMISSION_TO_FETCH',consumer_released=False)

    def defer_get(self,token,*,observed_ms,until_ms,reason,now_ms):
        """Persist a received response's hold BEFORE settling its pending GET.

        The wire must independently verify fsynced request/response/receipt.
        Repeated recovery uses the SAME observation/deadline, never now+delay.
        This does not settle/refund the request or change any series cursor.
        """
        identifier(token)
        require(all(type(v) is int and v>=0 for v in (observed_ms,until_ms,now_ms))
            and observed_ms<=now_ms and 1000<=until_ms-observed_ms<=DAY
            and reason in BACKOFF_REASONS,'N04_BOUNDED_ORIGINAL_RESPONSE_BACKOFF')
        with self.transaction():
            self.clock(now_ms)
            row=self.db.execute('SELECT * FROM reservations WHERE id=?',(token,)).fetchone()
            require(row is not None and row['kind']=='get' and row['started_ms']<=observed_ms,
                'N04_BACKOFF_REQUIRES_ORIGINAL_GET_RESERVATION')
            old=self.db.execute('SELECT * FROM network_backoff WHERE token=?',(token,)).fetchone()
            if old is not None:
                require((old['observed_ms'],old['until_ms'],old['reason'])==(observed_ms,until_ms,reason),
                    'N04_BACKOFF_RECOVERY_CANNOT_CHANGE_OR_REARM')
            else:self.db.execute('INSERT INTO network_backoff VALUES(?,?,?,?)',(token,observed_ms,until_ms,reason))
        return dict(status='ORIGINAL_RESPONSE_SHARED_BACKOFF_DURABLE',until_ms=until_ms,
            requests_performed=0,frontier_advanced=False)

    def settle(self,token,*,actual,growth_bytes,now_ms,stopped_work_proof_sha256=None):
        identifier(token);actual=costs(**actual)
        require(type(growth_bytes) is int and 0<=growth_bytes<=2**63-1,'N04_MEASURED_ALLOCATION_REQUIRED')
        blocked=None
        with self.transaction():
            meta=self.clock(now_ms);row=self.db.execute('SELECT * FROM reservations WHERE id=?',(token,)).fetchone()
            require(row is not None,'N04_UNKNOWN_RESERVATION_NO_COUNTER_RESET')
            limits=json.loads(row['reserved'])
            if row['actual'] is not None:
                require(json.loads(row['actual'])==actual,'N04_SETTLEMENT_MUST_NOT_CHANGE')
                return dict(status='ALREADY_SETTLED_NOT_NEW_CREDIT',day=row['day'])
            if row['kind']=='get':
                require(stopped_work_proof_sha256 is None,'N04_STOPPED_PROOF_NEVER_GET_CREDIT')
                require(actual['requests']==1 and all(actual[key]==0 for key in
                    ('cpu_millis','wall_millis','read_bytes','output_bytes')),'N04_GET_ACCOUNTING_FIELDS')
            else:
                require(actual['requests']==actual['response_bytes']==0,'N04_WORK_ACCOUNTING_FIELDS')
                elapsed=now_ms-row['started_ms']
                if stopped_work_proof_sha256 is not None:
                    from tools.okx_overnight import f4journal_authority, f4full_authority
                    stopped=(f4full_authority if token==f4full_authority.OLD_SHARED else f4journal_authority)
                    elapsed=stopped.stopped_wall(self.db,token=token,row=row,
                        actual=actual,proof_sha256=stopped_work_proof_sha256,now_ms=now_ms)
                actual['wall_millis']=max(actual['wall_millis'],elapsed)
            if any(actual[key]>limits[key] for key in CAPS):blocked='N04_ACTUAL_COST_EXCEEDS_DURABLE_RESERVATION'
            if row['kind']=='work' and (row['started_ms']+elapsed)>(row['day']+1)*DAY:blocked='N04_WORK_CROSSED_UTC_DAY_ACCOUNTING_STOP'
            highwater=max(meta['growth_highwater'],growth_bytes)
            if highwater>GROWTH_CAP:blocked='N04_ACTUAL_CUMULATIVE_GROWTH_EXCEEDED'
            self.db.execute('UPDATE reservations SET actual=?,state=? WHERE id=?',
                (encoded(actual).decode(),'OVERRUN_STOP' if blocked else 'SETTLED',token))
            # An acknowledged historical stop stays visible; a new overrun
            # replaces the active reason and is NEVER covered by the old ack.
            self.db.execute('UPDATE meta SET growth_highwater=?,stop_reason=? WHERE id=1',
                (highwater,blocked or meta['stop_reason'] or ''))
        # Commit the real overrun costs BEFORE reporting failure; rolling back
        # would erase evidence and wrongly restore budget for the next job.
        require(blocked is None,blocked or 'N04_SETTLEMENT')
        return dict(status='SETTLED_ORIGINAL_DAY_NO_CARRY_CREDIT',day=row['day'],growth_highwater_bytes=highwater)

    def report(self,*,now_ms):
        return status(self.db,binding=self.binding,policy=self.policy,now_ms=now_ms)
