"""Generated two-ledger crash/rate/day tests, no IO transport or commissioning."""
from contextlib import contextmanager
import hashlib
import sqlite3
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_budget as f,n04_budget as d,f_finish_f4_meter as p

NOW=(f.ACTIVATED+100)*1000;ACT='a'*64;SCOPE='b'*64;TOKEN='c'*64


@contextmanager
def ledgers():
    with tempfile.TemporaryDirectory() as directory:
        db=sqlite3.connect(':memory:',isolation_level=None)
        try:
            f.create(db,binding=ACT,now_ms=NOW)
            f.reserve(db,binding=ACT,token=TOKEN,stage='F4',kind='WORKER',source_sha='d'*64,
                budget=f.costs(cpu_millis=1000000,read_bytes=1024**3,output_bytes=1024**2,
                    requests=4,response_bytes=1024**2),now_ms=NOW)
            with d.DailyLedger(Path(directory)/'shared.sqlite',binding=p.binding(ACT,SCOPE),
                    policy_digest=p.policy(SCOPE),now_ms=NOW) as shared:
                yield p.CommissionLedger(shared,db,activation=ACT,token=TOKEN,scope=SCOPE,now_ms=NOW)
        finally:db.close()


def get(meter,index=1,now=NOW):
    return meter.reserve(kind='get',cycle='e'*64,item=hashlib.sha256(str(index).encode()).hexdigest(),
        limits=d.costs(requests=1,response_bytes=4096),now_ms=now)


class CommissionMeterTests(unittest.TestCase):
    def test_no_old_scope_or_wrong_finite_stage_admission(self):
        with ledgers() as m:
            with self.assertRaises(QualificationError):
                p.CommissionLedger(m.shared,m.fdb,activation=ACT,token=TOKEN,scope='0'*64,now_ms=NOW)
            m.fdb.execute("UPDATE reservations SET stage='F3' WHERE token=?",(TOKEN,))
            with self.assertRaises(QualificationError):
                p.CommissionLedger(m.shared,m.fdb,activation=ACT,token=TOKEN,scope=SCOPE,now_ms=NOW)

    def test_both_admissions_and_exact_idempotent_response_settlement(self):
        with ledgers() as m:
            r=get(m);self.assertEqual(m._finite(NOW)['gets'],1)
            m.resume_admission(r['token'],now_ms=NOW)
            self.assertEqual(m._finite(NOW)['gets'],1)
            args=dict(actual=d.costs(requests=1,response_bytes=200),growth_bytes=400,now_ms=NOW)
            m.settle(r['token'],**args);m.settle(r['token'],**args)
            self.assertEqual(m._finite(NOW)['response'],200)
            self.assertEqual(m.shared.totals(NOW//d.DAY)['requests'],1)
            self.assertEqual(m.shared.totals(NOW//d.DAY)['response_bytes'],200)
            self.assertEqual(m.fdb.execute('SELECT state FROM reservations WHERE token=?',(TOKEN,)).fetchone()[0],'PENDING')

    def test_daily_admitted_finite_failure_retains_pending_no_transport_grant(self):
        with ledgers() as m,patch.object(f,'note_get',side_effect=RuntimeError('fixture crash')):
            with self.assertRaisesRegex(RuntimeError,'fixture crash'):get(m)
            self.assertEqual(m._finite(NOW)['gets'],0)
            self.assertEqual(m.db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0],1)
            with self.assertRaises(QualificationError):get(m,2,NOW+1010)

    def test_crash_after_finite_get_commit_does_not_charge_another_get(self):
        with ledgers() as m:
            original=f.note_get
            def crash(*args,**kwargs):original(*args,**kwargs);raise RuntimeError('after commit')
            with patch.object(f,'note_get',side_effect=crash),self.assertRaises(RuntimeError):get(m)
            token=m.db.execute('SELECT token FROM f4_finite_links').fetchone()[0]
            m.resume_admission(token,now_ms=NOW+1010)
            self.assertEqual(m._finite(NOW+1010)['gets'],1)
            m.settle(token,actual=d.costs(requests=1,response_bytes=100),growth_bytes=100,now_ms=NOW+1010)

    def test_response_commit_crash_recovers_without_double_debit(self):
        with ledgers() as m:
            r=get(m);original=f.note_response
            def crash(*args,**kwargs):original(*args,**kwargs);raise RuntimeError('after response commit')
            args=dict(actual=d.costs(requests=1,response_bytes=200),growth_bytes=400,now_ms=NOW)
            with patch.object(f,'note_response',side_effect=crash),self.assertRaises(RuntimeError):m.settle(r['token'],**args)
            self.assertEqual(m._finite(NOW)['response'],200)
            m.settle(r['token'],**args);self.assertEqual(m._finite(NOW)['response'],200)

    def test_changed_response_or_counter_cannot_be_accepted(self):
        with ledgers() as m:
            r=get(m);m.settle(r['token'],actual=d.costs(requests=1,response_bytes=200),growth_bytes=0,now_ms=NOW)
            with self.assertRaises(QualificationError):
                m.settle(r['token'],actual=d.costs(requests=1,response_bytes=201),growth_bytes=0,now_ms=NOW)
        with ledgers() as m,patch.object(f,'note_response',side_effect=RuntimeError('before commit')):
            r=get(m)
            with self.assertRaises(RuntimeError):m.settle(r['token'],actual=d.costs(requests=1,response_bytes=200),growth_bytes=0,now_ms=NOW)
            m.fdb.execute('UPDATE reservations SET response=201 WHERE token=?',(TOKEN,))
            with self.assertRaises(QualificationError):m.settle(r['token'],actual=d.costs(requests=1,response_bytes=200),growth_bytes=0,now_ms=NOW)

    def test_pending_get_survives_utc_rollover_and_blocks_next_request(self):
        with ledgers() as m:
            get(m);tomorrow=(NOW//d.DAY+1)*d.DAY
            with self.assertRaises(QualificationError):get(m,2,tomorrow)
            self.assertEqual(m._finite(tomorrow)['gets'],1)
            self.assertEqual(m.shared.totals(tomorrow//d.DAY)['requests'],0)

    def test_finite_request_and_response_remaining_precede_daily_admission(self):
        for field,value in (('gets',4),('response',1024**2-4095)):
            with self.subTest(field=field),ledgers() as m:
                m.fdb.execute('UPDATE reservations SET '+field+'=? WHERE token=?',(value,TOKEN))
                with self.assertRaisesRegex(QualificationError,'REMAINING_FINITE_GET_AND_RESPONSE_CAP'):get(m)
                self.assertEqual(m.db.execute('SELECT count(*) FROM reservations').fetchone()[0],0)

    def test_shared_rate_and_backoff_apply_before_finite_next_debit(self):
        with ledgers() as m:
            r=get(m);m.defer_get(r['token'],observed_ms=NOW,until_ms=NOW+10000,reason='HTTP_429',now_ms=NOW)
            m.settle(r['token'],actual=d.costs(requests=1,response_bytes=20),growth_bytes=0,now_ms=NOW)
            with self.assertRaises(d.SharedBackoff):get(m,2,NOW+1010)
            self.assertEqual(m._finite(NOW+1010)['gets'],1)
        with ledgers() as m:
            r=get(m);m.settle(r['token'],actual=d.costs(requests=1,response_bytes=20),growth_bytes=0,now_ms=NOW)
            with self.assertRaises(QualificationError):get(m,2,NOW+1000)
            self.assertEqual(m._finite(NOW+1000)['gets'],1)

    def test_finite_deadline_and_work_ceiling_remain_independent(self):
        with ledgers() as m:
            with self.assertRaises(f.Refused):get(m,1,f.DEADLINE*1000)
            with self.assertRaises(QualificationError):
                m.reserve(kind='work',cycle='e'*64,item='f'*64,
                    limits=d.costs(cpu_millis=1000001,wall_millis=120000),now_ms=NOW)
            self.assertEqual(m.db.execute('SELECT count(*) FROM reservations').fetchone()[0],0)


if __name__=='__main__':unittest.main()
