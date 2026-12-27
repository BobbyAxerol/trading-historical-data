"""Finite F4 + shared daily accounting adapter; NOT an updater/transport.

Reuse N04's durable rate/backoff/day/growth checks. A finite commissioning
GET needs BOTH admissions. Crash windows retain durable pending evidence;
exact counter receipts permit idempotent accounting, never another GET.
The owner controller still owes actual profile, source/data/reader/alert and
scheduled-cycle evidence before enabling any ongoing service.
"""
import hashlib
import json

from collectors.okx.venue_bars import require
from tools.okx_overnight import f_finish_budget as finite,n04_budget as daily

SCHEMA='HMD_F4_FINITE_SHARED_DAY_ACCOUNTING_V1'
DDL='''CREATE TABLE f4_finite_links(
 token TEXT PRIMARY KEY,finite_token TEXT NOT NULL,before_gets INTEGER NOT NULL,
 state TEXT NOT NULL,response_before INTEGER,response_bytes INTEGER)'''


def binding(activation,scope):
    finite.digest(activation);finite.digest(scope)
    return hashlib.sha256(finite.encoded([SCHEMA,activation,scope])).hexdigest()


def policy(scope):
    finite.digest(scope)
    return hashlib.sha256(finite.encoded(dict(schema=SCHEMA,scope_sha256=scope,
        shared_daily_policy_sha256=daily.policy_sha(),finite_policy_sha256=finite.policy_sha()))).hexdigest()


class CommissionLedger:
    """N04 ledger protocol, with an already reserved finite F4 WORKER.

    Caller supplies a NEW explicit scoped daily ledger, never the withdrawn
    N204 ledger. Unknown partial admissions block subsequent work. This class
    cannot launch work, settle the whole F worker or certify commissioning.
    """
    def __init__(self,shared,db,*,activation,token,scope,now_ms):
        self.shared=shared;self.db=shared.db;self.fdb=db
        self.activation=finite.digest(activation);self.token=finite.digest(token)
        require(shared.binding==binding(activation,scope) and shared.policy==policy(scope),
            'F4_NEW_SCOPE_BOUND_SHARED_LEDGER_NOT_N204_REUSE')
        self._finite(now_ms)
        tables={row[0] for row in self.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if 'f4_finite_links' not in tables:self.db.execute(DDL)

    def _finite(self,now_ms):
        finite._meta(self.fdb,self.activation,now_ms)
        row=self.fdb.execute('SELECT stage,kind,state,gets,response,reserved FROM reservations WHERE token=?',
            (self.token,)).fetchone()
        require(row is not None and row[:3]==('F4','WORKER','PENDING'),
            'F4_ACTUAL_RESERVED_FINITE_WORKER_REQUIRED')
        limits=json.loads(row[5])
        from tools.okx_overnight import f4cpu
        if f4cpu.selected() and self.token==f4cpu.WORKER_TOKEN:limits=f4cpu.worker_limit(self.fdb)
        return dict(gets=row[3],response=row[4],limits=limits)

    def _link(self,token):
        daily.identifier(token)
        row=self.db.execute('SELECT * FROM f4_finite_links WHERE token=?',(token,)).fetchone()
        require(row is not None and row['finite_token']==self.token,'F4_ORIGINAL_DUAL_ADMISSION_LINK_REQUIRED')
        return row

    def reserve(self,*,kind,cycle,item,limits,now_ms):
        original=self._finite(now_ms)
        # A work lease's resource ceiling must fit BOTH ledgers, not a new pool.
        checked=daily.costs(**limits)
        require(all(checked[key]<=original['limits'][key] for key in
            ('cpu_millis','read_bytes','output_bytes','requests','response_bytes')),
            'F4_DAILY_RESERVATION_INSIDE_FINITE_TOTAL')
        if kind=='get':
            require(original['gets']<original['limits']['requests']
                and checked['response_bytes']<=original['limits']['response_bytes']-original['response'],
                'F4_REMAINING_FINITE_GET_AND_RESPONSE_CAP_BEFORE_DAILY_ADMISSION')
        result=self.shared.reserve(kind=kind,cycle=cycle,item=item,limits=checked,now_ms=now_ms)
        if kind=='get':
            # Daily pending is durable FIRST. Failure below never returns an
            # admission to JsonWire and cannot refund this daily reservation.
            with self.shared.transaction():
                self.db.execute('INSERT INTO f4_finite_links VALUES(?,?,?,?,NULL,NULL)',
                    (result['token'],self.token,original['gets'],'RESERVED'))
            self.resume_admission(result['token'],now_ms=now_ms)
        return result

    def resume_admission(self,token,*,now_ms):
        """Only the SAME counter admission, with no transport or new GET."""
        link=self._link(token);current=self._finite(now_ms)
        record=self.db.execute('SELECT kind,state FROM reservations WHERE id=?',(token,)).fetchone()
        require(record is not None and record['kind']=='get','F4_ORIGINAL_SHARED_GET_REQUIRED')
        if link['state']!='RESERVED':return
        require(record['state']=='PENDING' and current['gets'] in
            (link['before_gets'],link['before_gets']+1),'F4_EXACT_PENDING_COUNTER_NOT_LATEST_REPIN')
        if current['gets']==link['before_gets']:
            finite.note_get(self.fdb,binding=self.activation,token=self.token,now_ms=now_ms)
        with self.shared.transaction():
            self.db.execute("UPDATE f4_finite_links SET state='ADMITTED' WHERE token=?",(token,))

    def defer_get(self,token,**kwargs):
        self._link(token)
        return self.shared.defer_get(token,**kwargs)

    def settle(self,token,*,actual,growth_bytes,now_ms):
        """Finite response debit before daily settlement; exact repeat is safe.

        JsonWire independently verifies fsynced raw/request/response hashes.
        Supplied costs alone cannot attest a real response or source coverage.
        """
        current=self._finite(now_ms);checked=daily.costs(**actual)
        record=self.db.execute('SELECT kind FROM reservations WHERE id=?',(token,)).fetchone()
        require(record is not None,'F4_ORIGINAL_SHARED_RESERVATION_REQUIRED')
        if record['kind']=='get':
            link=self._link(token)
            require(link['state'] in {'ADMITTED','RESPONSE_INTENT','RESPONSE_DEBITED'}
                and checked['requests']==1,'F4_BOTH_GET_ADMISSIONS_BEFORE_RESPONSE')
            size=checked['response_bytes']
            if link['state']=='ADMITTED':
                with self.shared.transaction():
                    self.db.execute("UPDATE f4_finite_links SET state='RESPONSE_INTENT',response_before=?,response_bytes=? WHERE token=?",
                        (current['response'],size,token))
                link=self._link(token)
            require(link['response_bytes']==size,'F4_ORIGINAL_RESPONSE_CANNOT_CHANGE')
            if link['state']=='RESPONSE_INTENT':
                require(current['response'] in (link['response_before'],link['response_before']+size),
                    'F4_RESPONSE_COUNTER_DRIFT_NO_REFUND')
                if current['response']==link['response_before']:
                    finite.note_response(self.fdb,binding=self.activation,token=self.token,size=size,now_ms=now_ms)
                with self.shared.transaction():
                    self.db.execute("UPDATE f4_finite_links SET state='RESPONSE_DEBITED' WHERE token=?",(token,))
        return self.shared.settle(token,actual=checked,growth_bytes=growth_bytes,now_ms=now_ms)
