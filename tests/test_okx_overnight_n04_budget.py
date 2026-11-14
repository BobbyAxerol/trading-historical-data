"""Tiny synthetic SQLite ledger fixtures; never activate N04 or contact OKX."""
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight.n04_budget import DailyLedger,CAPS,GROWTH_CAP,DAY,costs,read_status,SharedBackoff
from tools.okx_overnight import n04_plan

BINDING='a'*64
CYCLE='b'*64
ITEM='c'*64


class N04BudgetTests(unittest.TestCase):
    def open(self,root,now=DAY+10000):return DailyLedger(root/'budget.sqlite',binding=BINDING,now_ms=now)
    def get(self,db,now=DAY+10000,cycle=CYCLE,**limits):
        return db.reserve(kind='get',cycle=cycle,item=ITEM,limits=costs(requests=1,response_bytes=100,**limits),now_ms=now)

    def test_reservation_durable_before_io_and_unknown_response_fully_charged(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            with self.open(root) as db:
                receipt=self.get(db);self.assertEqual(receipt['status'],'RESERVED_DURABLY_NOT_PERMISSION_TO_FETCH')
                with sqlite3.connect(root/'budget.sqlite') as independent:
                    self.assertEqual(independent.execute('SELECT state FROM reservations').fetchone()[0],'PENDING')
                report=db.report(now_ms=DAY+10000);self.assertEqual(report['charged']['response_bytes'],100)
                with self.assertRaisesRegex(QualificationError,'PENDING_RESERVATION'):
                    self.get(db,now=DAY+12000)

    def test_settle_refunds_only_unused_same_origin_reservation_and_attempts_not_reset(self):
        with tempfile.TemporaryDirectory() as folder,self.open(Path(folder)) as db:
            first=self.get(db);db.settle(first['token'],actual=costs(requests=1,response_bytes=21),growth_bytes=4096,now_ms=DAY+10001)
            with self.assertRaisesRegex(QualificationError,'RATE_NOT_READY'):self.get(db,now=DAY+10500)
            second=self.get(db,now=DAY+11010);db.settle(second['token'],actual=costs(requests=1,response_bytes=22),
                growth_bytes=8192,now_ms=DAY+11011)
            with self.assertRaisesRegex(QualificationError,'TWO_GET_ATTEMPTS'):self.get(db,now=DAY+13000)
            self.assertEqual(db.report(now_ms=DAY+13000)['charged']['response_bytes'],43)

    def test_utc_rollover_keeps_old_pending_and_prior_origin_costs(self):
        with tempfile.TemporaryDirectory() as folder,self.open(Path(folder)) as db:
            receipt=self.get(db)
            with self.assertRaisesRegex(QualificationError,'PENDING_RESERVATION'):
                self.get(db,now=2*DAY+10000,cycle='d'*64)
            db.settle(receipt['token'],actual=costs(requests=1,response_bytes=23),growth_bytes=4096,now_ms=2*DAY+10001)
            self.assertEqual(db.totals(1)['response_bytes'],23)
            self.assertEqual(db.report(now_ms=2*DAY+10002)['charged']['requests'],0)
            self.get(db,now=2*DAY+10003,cycle='d'*64)
            with self.assertRaisesRegex(QualificationError,'BACKDATED'):db.report(now_ms=DAY+20000)

    def test_rest_and_archive_share_same_cpu_response_and_output_quota(self):
        with tempfile.TemporaryDirectory() as folder,self.open(Path(folder)) as db:
            reservation=db.reserve(kind='work',cycle=CYCLE,item=ITEM,
                limits=costs(cpu_millis=CAPS['cpu_millis'],wall_millis=120000,output_bytes=4096),now_ms=DAY+10000)
            db.settle(reservation['token'],actual=costs(cpu_millis=CAPS['cpu_millis'],wall_millis=1000,output_bytes=4096),
                growth_bytes=4096,now_ms=DAY+11000)
            with self.assertRaisesRegex(QualificationError,'SHARED_DAILY_QUOTA'):
                db.reserve(kind='work',cycle='d'*64,item=ITEM,limits=costs(cpu_millis=1,wall_millis=120000),now_ms=DAY+12000)

    def test_growth_highwater_is_not_renewed_by_new_day_reopen_or_smaller_allocation(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            with self.open(root) as db:
                first=self.get(db);db.settle(first['token'],actual=costs(requests=1,response_bytes=20),
                    growth_bytes=GROWTH_CAP-4096,now_ms=DAY+10001)
            with self.open(root,now=2*DAY+10000) as db:
                next_get=self.get(db,now=2*DAY+10000,cycle='d'*64)
                db.settle(next_get['token'],actual=costs(requests=1,response_bytes=20),growth_bytes=0,now_ms=2*DAY+10001)
                self.assertEqual(db.report(now_ms=2*DAY+10002)['growth_highwater_bytes'],GROWTH_CAP-4096)
                with self.assertRaisesRegex(QualificationError,'CUMULATIVE32GIB_GROWTH'):
                    db.reserve(kind='work',cycle='e'*64,item=ITEM,limits=costs(wall_millis=120000,output_bytes=8192),
                        now_ms=2*DAY+12000)

    def test_overrun_persists_actual_costs_and_stops_instead_of_refunding_budget(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            with self.open(root) as db:
                first=self.get(db)
                with self.assertRaisesRegex(QualificationError,'EXCEEDS_DURABLE_RESERVATION'):
                    db.settle(first['token'],actual=costs(requests=1,response_bytes=101),growth_bytes=4096,now_ms=DAY+10001)
            with sqlite3.connect(root/'budget.sqlite') as raw:
                self.assertEqual(json.loads(raw.execute('SELECT actual FROM reservations').fetchone()[0])['response_bytes'],101)
                self.assertTrue(raw.execute('SELECT stop_reason FROM meta').fetchone()[0])
            self.assertEqual(read_status(root/'budget.sqlite',binding=BINDING,now_ms=2*DAY)['status'],
                'STOPPED_RETAINED_ACCOUNTING')
            with self.assertRaisesRegex(QualificationError,'STOPPED_LEDGER'):
                with self.open(root,now=2*DAY+10000):pass

    def test_work_cannot_spill_into_new_utc_day_and_borrow_new_allowance(self):
        with tempfile.TemporaryDirectory() as folder,self.open(Path(folder)) as db:
            reservation=db.reserve(kind='work',cycle=CYCLE,item=ITEM,limits=costs(wall_millis=120000),now_ms=DAY+10000)
            with self.assertRaisesRegex(QualificationError,'CROSSED_UTC_DAY'):
                db.settle(reservation['token'],actual=costs(wall_millis=1000),growth_bytes=0,now_ms=2*DAY+1)

    def test_unknown_negative_float_bool_changed_binding_and_late_day_refused(self):
        for values in (dict(requests=True),dict(cpu_millis=-1),dict(wall_millis=1.0),dict(unknown=1)):
            with self.assertRaises(QualificationError):costs(**values)
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            with self.open(root) as db:
                with self.assertRaisesRegex(QualificationError,'DAY_FINALIZATION'):
                    self.get(db,now=2*DAY-59000)
            with self.assertRaisesRegex(QualificationError,'IMMUTABLE_BINDING'):
                with DailyLedger(root/'budget.sqlite',binding='f'*64,now_ms=DAY+20000):pass

    def test_status_is_read_only_and_cannot_create_missing_runtime_state(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=root/'budget.sqlite'
            with self.assertRaisesRegex(QualificationError,'EXISTING_PHYSICAL_LEDGER'):
                read_status(path,binding=BINDING,now_ms=DAY)
            self.assertFalse(path.exists())
            with self.open(root) as db:self.get(db)
            before=(path.stat().st_size,path.stat().st_mtime_ns,path.read_bytes())
            report=read_status(path,binding=BINDING,now_ms=3*DAY)
            self.assertEqual(report['pending_reservations'],1)
            self.assertEqual(before,(path.stat().st_size,path.stat().st_mtime_ns,path.read_bytes()))
            with self.open(root,now=DAY+11000) as db:
                self.assertEqual(db.report(now_ms=DAY+11000)['charged']['requests'],1)

    def test_archive_assignment_durable_reopen_complete_and_next_day_no_reset(self):
        now=20*DAY+10000;frontiers={n04_plan.group_id(group):10*DAY for group in n04_plan.ARCHIVE_SCOPE}
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            with self.open(root,now=now) as db:
                first=db.archive_plan(frontiers,now_ms=now)
                self.assertTrue(first['assignment_durable'])
                end=first['assignment']['bucket_ms']+DAY
                complete={key:end for key in frontiers}
                done=db.archive_plan(complete,now_ms=now+1)
                self.assertEqual(done['status'],'UTC_DAY_ARCHIVE_ASSIGNMENT_COMPLETE_NO_SECOND_DAY')
            with self.open(root,now=now+2) as db:
                again=db.archive_plan(complete,now_ms=now+2)
                self.assertEqual(again['tasks'],[])
                self.assertEqual(db.db.execute('SELECT count(*) FROM archive_days').fetchone()[0],1)
                with self.assertRaisesRegex(QualificationError,'FRONTIER_REGRESSION'):
                    db.archive_plan(frontiers,now_ms=now+3)
                with self.assertRaisesRegex(QualificationError,'FRONTIER_REGRESSION'):
                    db.archive_plan(frontiers,now_ms=now+DAY)
                following=db.archive_plan(complete,now_ms=now+DAY)
                self.assertEqual(following['assignment']['bucket_ms'],end)
                self.assertEqual(db.db.execute('SELECT count(*) FROM archive_days').fetchone()[0],2)

    def test_archive_open_bucket_does_not_consume_assignment_or_pretend_eof(self):
        now=20*DAY+10000;frontiers={n04_plan.group_id(group):20*DAY for group in n04_plan.ARCHIVE_SCOPE}
        with tempfile.TemporaryDirectory() as folder,self.open(Path(folder),now=now) as db:
            result=db.archive_plan(frontiers,now_ms=now)
            self.assertEqual(result['status'],'SOURCE_DAY_NOT_CLOSED_PENDING_NOT_EOF')
            self.assertEqual(db.db.execute('SELECT count(*) FROM archive_days').fetchone()[0],0)

    def test_global_backoff_survives_reopen_and_blocks_new_cycle_without_get_charge(self):
        now=DAY+10000
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            with self.open(root,now=now) as db:
                receipt=self.get(db,now=now)
                db.defer_get(receipt['token'],observed_ms=now,until_ms=now+3000,reason='HTTP_429',now_ms=now)
                db.settle(receipt['token'],actual=costs(requests=1,response_bytes=20),growth_bytes=4096,now_ms=now)
            with self.open(root,now=now+1010) as db:
                with self.assertRaises(SharedBackoff) as caught:self.get(db,now=now+1010,cycle='d'*64)
                self.assertEqual(caught.exception.until_ms,now+3000)
                status=db.report(now_ms=now+1010)
                self.assertTrue(status['network_backoff_active']);self.assertEqual(status['charged']['requests'],1)
                self.assertEqual(status['pending_reservations'],0)
                self.get(db,now=now+3000,cycle='d'*64)

    def test_backoff_recovery_cannot_extend_or_shorten_original_deadline(self):
        now=DAY+10000
        with tempfile.TemporaryDirectory() as folder,self.open(Path(folder)) as db:
            receipt=self.get(db);args=dict(observed_ms=now,until_ms=now+3000,reason='HTTP_429')
            db.defer_get(receipt['token'],**args,now_ms=now)
            db.defer_get(receipt['token'],**args,now_ms=now+2000)
            for changed in (dict(until_ms=now+4000),dict(until_ms=now+2000),dict(reason='HTTP_5XX')):
                with self.assertRaisesRegex(QualificationError,'CANNOT_CHANGE_OR_REARM'):
                    db.defer_get(receipt['token'],**dict(args,**changed),now_ms=now+2001)
            self.assertEqual(db.report(now_ms=now+2001)['network_retry_not_before_ms'],now+3000)
            self.assertEqual(db.report(now_ms=now+2001)['pending_reservations'],1)

    def test_backoff_crosses_utc_without_resetting_old_day_costs(self):
        now=2*DAY-61001
        with tempfile.TemporaryDirectory() as folder,self.open(Path(folder),now=now) as db:
            receipt=self.get(db,now=now)
            db.defer_get(receipt['token'],observed_ms=now,until_ms=now+120000,reason='HTTP_429',now_ms=now)
            db.settle(receipt['token'],actual=costs(requests=1,response_bytes=20),growth_bytes=4096,now_ms=now)
            with self.assertRaises(SharedBackoff):self.get(db,now=2*DAY+10000,cycle='d'*64)
            self.assertEqual(db.totals(1)['requests'],1);self.assertEqual(db.totals(2)['requests'],0)
            self.get(db,now=now+120000,cycle='d'*64)

    def test_network_hold_does_not_invent_gets_or_forbid_bounded_offline_work(self):
        now=DAY+10000
        with tempfile.TemporaryDirectory() as folder,self.open(Path(folder)) as db:
            receipt=self.get(db)
            db.defer_get(receipt['token'],observed_ms=now,until_ms=now+3000,reason='HTTP_429',now_ms=now)
            db.settle(receipt['token'],actual=costs(requests=1,response_bytes=20),growth_bytes=0,now_ms=now)
            work=db.reserve(kind='work',cycle='d'*64,item=ITEM,limits=costs(wall_millis=120000),now_ms=now+1010)
            self.assertEqual(work['status'],'RESERVED_DURABLY_NOT_PERMISSION_TO_FETCH')
            self.assertTrue(db.report(now_ms=now+1010)['network_backoff_active'])
            self.assertEqual(db.report(now_ms=now+1010)['charged']['requests'],1)

    def test_backoff_requires_bounded_original_get_and_never_settles_pending_itself(self):
        now=DAY+10000
        with tempfile.TemporaryDirectory() as folder,self.open(Path(folder)) as db:
            receipt=self.get(db)
            for changed in (dict(token='e'*64),dict(observed_ms=now-1),dict(observed_ms=True),
                    dict(until_ms=now+DAY+1),dict(reason='arbitrary source error text')):
                args=dict(token=receipt['token'],observed_ms=now,until_ms=now+1000,reason='HTTP_429',now_ms=now)
                with self.assertRaises(QualificationError):db.defer_get(**dict(args,**changed))
            self.assertEqual(db.report(now_ms=now)['pending_reservations'],1)
            self.assertEqual(db.db.execute('SELECT count(*) FROM network_backoff').fetchone()[0],0)

    def test_legacy_policy_or_schema_is_refused_before_any_database_mutation(self):
        for kind in ('policy','schema'):
            with self.subTest(kind=kind),tempfile.TemporaryDirectory() as folder:
                root=Path(folder);path=root/'budget.sqlite'
                with self.open(root) as db:
                    self.get(db)
                    if kind=='policy':db.db.execute("UPDATE meta SET policy=? WHERE id=1",('f'*64,))
                    else:db.db.execute('DROP TABLE network_backoff')
                before=(path.read_bytes(),path.stat().st_mtime_ns,path.stat().st_size)
                with self.assertRaisesRegex(QualificationError,'IMMUTABLE_BINDING|NO_AUTOMATIC_SCHEMA_MIGRATION'):
                    with self.open(root,now=DAY+11000):pass
                self.assertEqual(before,(path.read_bytes(),path.stat().st_mtime_ns,path.stat().st_size))

    def test_durable_backoff_is_a_new_immutable_policy_not_silent_old_authority(self):
        import hashlib
        from collectors.okx.history_ingest import encoded
        from tools.okx_overnight.n04_budget import policy_sha
        legacy=hashlib.sha256(encoded(dict(caps=CAPS,growth_cap=GROWTH_CAP,
            interval_ms=1010,max_gets_per_item_cycle=2,scope_sha256=n04_plan.policy_sha(),
            schema='N04_SHARED_DAILY_BUDGET_V1'))).hexdigest()
        self.assertNotEqual(legacy,policy_sha())

    def test_legacy_ledger_diagnostic_labels_missing_backoff_as_unqualified_not_zero(self):
        from tools.okx_overnight.n04_budget import policy_sha
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            with self.open(root) as db:db.db.execute('DROP TABLE network_backoff')
            result=read_status(root/'budget.sqlite',binding=BINDING,now_ms=DAY+10001,policy_digest=policy_sha())
            self.assertIsNone(result['network_retry_not_before_ms'])
            self.assertEqual(result['network_backoff_evidence'],'LEGACY_LEDGER_NOT_COMMISSIONABLE')


if __name__=='__main__':unittest.main()
