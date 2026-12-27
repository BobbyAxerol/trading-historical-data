"""Generated immutable argv-recovery fixtures; no runtime/market IO."""
from contextlib import contextmanager
import sqlite3
import unittest
from unittest.mock import patch
from tests import test_okx_f4gap as fixture,test_okx_f4gap_native_final as final_fixture
from tools.okx_overnight import f4gap_argv_authority as r,f4gap_authority as a
from tools.okx_overnight import f4r_context as c,f_finish_budget as f


@contextmanager
def ledger():
    with fixture.ledger() as (meter,path):
        installed=final_fixture.install(meter.fdb)
        with patch.object(r,'PARENT',installed['sha256']):yield meter.fdb


def install(db):
    with patch.object(r,'sha',return_value=r.PROPOSAL):
        return r.install(db,proposal_raw=b'generated approved fixture',source_sha256='c'*64,
            shared_prep_sha256='d'*64,now_ms=fixture.NOW)


class ArgvRecoveryTests(unittest.TestCase):
    def test_append_does_not_reset_any_original_reservation_or_authority(self):
        with ledger() as db:
            before=list(db.execute('SELECT * FROM reservations'));old=a.authority(db)
            installed=install(db);body,pin=r.authority(db)
            self.assertEqual(installed,dict(authority=body,sha256=pin))
            self.assertEqual(list(db.execute('SELECT * FROM reservations')),before)
            self.assertEqual(a.authority(db),old)
            with self.assertRaises(sqlite3.IntegrityError):db.execute('DELETE FROM '+r.TABLE)

    def test_no_second_recovery_or_clock_extension(self):
        with ledger() as db:
            install(db)
            with self.assertRaises(f.Refused):install(db)
        with ledger() as db,patch.object(r,'sha',return_value=r.PROPOSAL),self.assertRaises(f.Refused):
            r.install(db,proposal_raw=b'fixture',source_sha256='c'*64,shared_prep_sha256='d'*64,
                now_ms=a.PREP_END*1000)

    def test_missing_previous_count_or_wrong_card_refuses(self):
        with fixture.ledger() as (meter,_):
            final_fixture.probe_pass(meter.fdb)
            with self.assertRaises(f.Refused):r.authority(meter.fdb)
        with ledger() as db,self.assertRaises(f.Refused):
            r.install(db,proposal_raw=b'wrong card',source_sha256='c'*64,shared_prep_sha256='d'*64,
                now_ms=fixture.NOW)

    def test_exact_failed58_forfeit59_and_unchanged_financial_clocks(self):
        value=dict(r.expected('a'*64,'b'*64),source_sha256='c'*64,shared_prep_sha256='d'*64)
        r.validate(value,'a'*64,'b'*64)
        self.assertEqual(value['additional_native_pair'],[60,61]);self.assertEqual(value['forfeited_attempts'],[59])
        self.assertEqual(value['prep_caps'],a.PREP);self.assertEqual(value['prep_end_epoch'],a.PREP_END)
        for change in (dict(max_native_starts=8),dict(forfeited_attempts=[]),dict(failed58_sha256='e'*64),
                dict(additional_native_pair=[58,59]),dict(deadline_epoch=a.DEADLINE+1),
                dict(old_costs_reset=True),dict(market_authority_changed=True)):
            with self.subTest(change=change),self.assertRaises(f.Refused):r.validate(dict(value,**change),'a'*64,'b'*64)

    def test_fixed_context_profiles_forbid58_59_and_wrong_memory(self):
        from tools.okx_overnight import f4_production18_native as native
        with patch.dict('os.environ',{c.KEY:c.GAP_ARGV_NAME}):
            selected=c.context();self.assertEqual(selected['native_pair'],('native-60-2g','native-61-1g'))
            self.assertEqual(selected['manifest'],a.MANIFEST)
            with patch.object(native,'CONTEXT',selected):
                self.assertEqual(native.folder_for(60,2).name,'native-60-2g')
                self.assertEqual(native.folder_for(61,1).name,'native-61-1g')
                for attempt,memory in ((58,2),(59,1),(60,1),(61,2),(62,2)):
                    with self.subTest(attempt=attempt),self.assertRaises(AssertionError):native.folder_for(attempt,memory)

    def test_pending_argv_context_requires_its_own_record(self):
        with ledger() as db:
            with patch.dict('os.environ',{c.KEY:c.GAP_ARGV_NAME}),self.assertRaises(f.Refused):
                a.pending(db,now_ms=fixture.NOW)
            install(db)
            with patch.dict('os.environ',{c.KEY:c.GAP_ARGV_NAME}):a.pending(db,now_ms=fixture.NOW)

    def test_all_seven_native_four_matching_fit_original_prep(self):
        self.assertLessEqual(7*315000+4*330000+650000+10000,a.PREP['cpu_millis'])
        self.assertLessEqual((7*2+4*12+8)*f.GIB,a.PREP['read_bytes'])
        self.assertLessEqual((7*8+4*392+32)*1024**2,a.PREP['output_bytes'])


if __name__=='__main__':unittest.main()
