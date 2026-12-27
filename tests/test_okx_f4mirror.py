"""Generated sparse ledgers. No originals, providers, payload or containers."""
from contextlib import contextmanager, ExitStack
import hashlib
import json
import os
import sqlite3
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4mirror as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight import n04_budget as daily,f4now_day as day
from tools.okx_overnight.f4r_authority import immutable_record
from tests.test_okx_f4dated_authority import fixture_body,read_receipt
from tests.test_okx_f4dated_recovery import body as recovery_body
from tests.test_okx_f4fastpath import body as fastpath_body
from tests import test_okx_f4reschedule as reschedule_fixture


def digest(value):return hashlib.sha256(f.encoded(value)).hexdigest()
def body():return dict(a.expected(),source_commit='a'*40,source_sha256='b'*64,
    retained_sha256='c'*64,reservation_rows_sha256='d'*64)


@contextmanager
def sparse():
    """Generated hashes are fixture identities, never production pin bypasses."""
    with ExitStack() as stack:
        stack.enter_context(patch.dict(os.environ,{c.KEY:c.MIRROR_NAME}))
        # Imports in a mixed-context test process may predate this fixture.
        # Select the real policy object; no validator/report is replaced.
        stack.enter_context(patch.object(day,'a',a))
        db=sqlite3.connect(':memory:',isolation_level=None);stack.callback(db.close)
        dated=a.parent.parent;recovery=a.parent.previous
        immutable_record(db,dated.read_pin.TABLE,read_receipt())
        dated_pin=immutable_record(db,dated.TABLE,fixture_body())
        stack.enter_context(patch.object(recovery,'OLD_AUTHORITY',dated_pin))
        recovery_pin=immutable_record(db,recovery.TABLE,recovery_body())
        stack.enter_context(patch.object(a.parent,'OLD_AUTHORITY',recovery_pin))
        fast_pin=immutable_record(db,a.parent.TABLE,fastpath_body())
        stack.enter_context(patch.object(a,'OLD_AUTHORITY',fast_pin))
        immutable_record(db,a.TABLE,body())
        db.executescript(daily.DDL)
        db.execute('INSERT INTO meta VALUES(1,?,?,?,?,?,?,?)',
            ('a'*64,'b'*64,dated.terms.START_MS,dated.terms.START_MS//daily.DAY,-1010,0,''))
        witness=reschedule_fixture.RescheduleTests().body()
        immutable_record(db,day.TABLE,dict(authority=witness,finite_authority_sha256=digest(witness)))
        db.row_factory=sqlite3.Row
        yield db


class Mirror(unittest.TestCase):
    def test_one_ram_clock_never_restarts_for_second_profile(self):
        first=a.PREP_END-15000
        a.ram_clock(first,first+900,first+899)
        for end,now in ((first+901,first),(first+900,first+900),(first+900,first-1),
                        (float('inf'),first),(first+900,True)):
            with self.assertRaises(f.Refused):a.ram_clock(first,end,now)

    def test_same_four_holds_no_new_finance_and_two_replacement_ids(self):
        with patch.dict(os.environ,{c.KEY:c.MIRROR_NAME}):
            self.assertIs(c.authority_module(c.MIRROR_NAME),a)
            self.assertEqual(c.context()['native_pair'],('native-130-2g','native-131-1g'))
            self.assertEqual(c.context()['worker_token'],a.parent.WORKER_TOKEN)
            self.assertEqual(c.context()['token'],a.parent.TOKEN)
            self.assertFalse(a.permits_extra_hold(None))
        for key in ('PREP','FINITE_CAPS','WHOLE_CAPS','PRICING_PREP','STAGE_CAP','DATED_CAPS'):
            self.assertEqual(getattr(a,key),getattr(a.parent,key))
        self.assertEqual(a.expected()['new_work_quota'],0)
        self.assertEqual(a.expected()['barred_unused_native_numbers'],[128,129])

    def test_exact_correction_rejects_all_mutated_fields(self):
        a.validate(body())
        for key,value in (('new_work_quota',1),('max_actual_native_starts',3),
            ('old_costs_reset',True),('native_numbers',[128,129]),('prep_end_epoch',a.PREP_END+1),
            ('retained_wait_debit_seconds',0),('new_financial_reservations',False)):
            wrong=body();wrong[key]=value
            with self.subTest(key=key),self.assertRaises(f.Refused):a.validate(wrong)

    def test_complete_retained_and_remaining_bounds_fit_original_prep(self):
        for key in ('cpu_millis','read_bytes','output_bytes'):
            self.assertLessEqual(a.whole_plan()[key],a.PREP[key])
        self.assertGreaterEqual(a.whole_plan()['cpu_millis'],a.parent.whole_plan()['cpu_millis']+500000)
        self.assertEqual(a.whole_plan()['wall_seconds'],10800)
        a.clock(a.PREP_END-10801,initial=True)
        with self.assertRaises(f.Refused):a.clock(a.PREP_END-10800,initial=True)

    def test_real_full_shared_report_selects_existing_exception(self):
        with sparse() as db:
            state=daily.status(db,binding='a'*64,policy='b'*64,now_ms=a.parent.parent.terms.START_MS)
            self.assertEqual(state['caps'],a.parent.parent.terms.EXCEPTION)
            self.assertEqual(state['charged'],daily.costs())
            self.assertEqual(state['pending_reservations'],0)
            tables={r[0] for r in db.execute('SELECT name FROM sqlite_master')}
            self.assertNotIn('f4_cache_prefreeze_path_correction_20261125',tables)

    def test_full_report_expiry_and_complete_revert_without_refund(self):
        terms=a.parent.parent.terms
        with sparse() as db:
            value=daily.costs(cpu_millis=123)
            db.execute('INSERT INTO reservations VALUES(?,?,?,?,?,?,?,?,?,?,?)',
                ('c'*64,terms.START_MS//daily.DAY,'work','d'*64,'e'*64,0,terms.START_MS,
                 terms.START_MS+1000,f.encoded(value).decode(),None,'PENDING'))
            db.execute('CREATE TABLE '+day.DONE+'(body)')
            state=daily.status(db,binding='a'*64,policy='b'*64,now_ms=terms.START_MS)
            self.assertEqual(state['caps'],terms.ORDINARY)
            self.assertEqual((state['charged']['cpu_millis'],state['pending_reservations']),(123,1))
        with sparse() as db:
            state=daily.status(db,binding='a'*64,policy='b'*64,now_ms=terms.END_MS)
            self.assertEqual(state['caps'],terms.ORDINARY)

    def test_missing_each_record_fails_closed(self):
        for table in (a.TABLE,a.parent.TABLE,a.parent.previous.TABLE,a.parent.parent.TABLE,a.parent.read_pin.TABLE):
            with self.subTest(table=table),sparse() as db:
                db.execute('DROP TABLE '+table)
                if table==a.TABLE:
                    # Before append-only activation the unchanged parent still
                    # authenticates; absence cannot create new financial rights.
                    self.assertEqual(daily.effective_caps(db,a.parent.parent.terms.START_MS),a.parent.parent.terms.EXCEPTION)
                else:
                    with self.assertRaises(Exception):daily.effective_caps(db,a.parent.parent.terms.START_MS)

    def test_hash_mutations_and_rehashed_wrong_financial_identity_refused(self):
        for table in (a.TABLE,a.parent.TABLE,a.parent.previous.TABLE,a.parent.parent.TABLE,a.parent.read_pin.TABLE):
            with self.subTest(table=table),sparse() as db:
                old=json.loads(db.execute('SELECT body FROM '+table).fetchone()[0])
                db.execute('DROP TABLE '+table)
                db.execute('CREATE TABLE '+table+'(body,sha256)')
                db.execute('INSERT INTO '+table+' VALUES(?,?)',('{}',digest(old)))
                with self.assertRaises(Exception):daily.effective_caps(db,a.parent.parent.terms.START_MS)
        with sparse() as db:
            wrong=fastpath_body();wrong['financial_row_sha256']='f'*64
            db.execute('DROP TABLE '+a.parent.TABLE)
            immutable_record(db,a.parent.TABLE,wrong)
            with self.assertRaises(f.Refused):daily.effective_caps(db,a.parent.parent.terms.START_MS)

    def test_full_report_keeps_stop_clock_backoff_growth_and_pending_visible(self):
        now=a.parent.parent.terms.START_MS
        with sparse() as db:
            db.execute("UPDATE meta SET stop_reason='new-stop',growth_highwater=?",(daily.GROWTH_CAP+1,))
            db.execute('INSERT INTO network_backoff VALUES(?,?,?,?)',('c'*64,now,now+10000,'HTTP_429'))
            state=daily.status(db,binding='a'*64,policy='b'*64,now_ms=now)
            self.assertEqual(state['stop_reason'],'new-stop')
            self.assertEqual(state['growth_highwater_bytes'],daily.GROWTH_CAP+1)
            self.assertTrue(state['network_backoff_active'])
            for args in (dict(binding='f'*64,policy='b'*64,now_ms=now),
                         dict(binding='a'*64,policy='f'*64,now_ms=now),
                         dict(binding='a'*64,policy='b'*64,now_ms=now-1)):
                with self.assertRaises(Exception):daily.status(db,**args)

    def test_append_only_correction_never_mutates_reservations(self):
        with sqlite3.connect(':memory:',isolation_level=None) as db,patch.dict(os.environ,{c.KEY:c.MIRROR_NAME}),\
                patch.object(a.parent,'pending',return_value=({},a.OLD_AUTHORITY)):
            db.execute('CREATE TABLE reservations(token,state)')
            db.execute("INSERT INTO reservations VALUES('old','PENDING')")
            before=db.execute('SELECT * FROM reservations').fetchall()
            args=dict(source_commit='a'*40,source_sha256='b'*64,retained_sha256='c'*64,now_ms=(a.PREP_END-10801)*1000)
            a.install(db,**args)
            self.assertEqual(db.execute('SELECT * FROM reservations').fetchall(),before)
            with self.assertRaises(f.Refused):a.install(db,**args)
            with self.assertRaises(sqlite3.IntegrityError):db.execute('DELETE FROM '+a.TABLE)


if __name__=='__main__':unittest.main()
