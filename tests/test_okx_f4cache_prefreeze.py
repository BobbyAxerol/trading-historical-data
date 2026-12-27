"""Generated-ledger and explicit-route tests; no live runtime access."""
import inspect
import json
import math
import os
import subprocess
import sys
import unittest
from unittest.mock import patch
from tests import test_okx_f4cache_authority as fixtures
from tests import test_okx_f4utc_authority as old_fixtures
from tools.okx_overnight import f4cache_prefreeze as a, f4r_context as c, f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record


class PreFreezeTests(unittest.TestCase):
    def setUp(self):
        a._DEADLINE_WITNESSES.clear(); self.addCleanup(a._DEADLINE_WITNESSES.clear)
        env = patch.dict(os.environ, {c.KEY: c.PREFREEZE_NAME})
        env.start(); self.addCleanup(env.stop)

    def fixture(self, *, installed=True):
        db = fixtures.CacheAuthorityTests.fixture(self)
        pin = db.execute('SELECT sha256 FROM '+a.parent.TABLE).fetchone()[0]
        p = patch.object(a, 'OLD_AUTHORITY', pin); p.start(); self.addCleanup(p.stop)
        if installed:
            immutable_record(db, a.TABLE, dict(a.expected(), parent_sha256=pin,
                source_commit='e'*40, source_sha256='f'*64, retained_sha256='a'*64))
        return db

    def test_zero_new_hold_network_and_byte_equal_envelopes(self):
        for field in ('TOKEN','PREP','EXTRA_TOKEN','EXTRA','NEW','CAPS','INCLUSIVE','FINITE_CAPS',
                      'WHOLE_CAPS','STAGE_CAP','PRICING_PREP','DAY_CAPS','DATED_CAPS','DEADLINE','PREP_END'):
            self.assertEqual(getattr(a, field), getattr(a.parent, field), field)
        self.assertFalse(a.permits_extra_hold(None))

    def test_retains_failed_freeze_and_fits_full_existing_quota(self):
        p = a.plan()
        self.assertEqual(p['offline_corrective_upper'], dict(cpu_millis=3240000,
            read_bytes=60397977600, output_bytes=1526726656))
        self.assertEqual(p['retained_posted']['failed_cache_freeze'], a.parent.plan()['actions']['freeze_a'])
        self.assertEqual(p['full_wall_upper_seconds'],19370)
        self.assertEqual((a.OLD_ROOT_NAME,a.UTC_ROOT_NAME),(a.parent.OLD_ROOT_NAME,a.parent.parent.ROOT_NAME))

    def test_install_only_appends_immutable_witness_not_reservation(self):
        db = self.fixture(installed=False)
        before = db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall()
        result = a.install(db, source_commit='e'*40, source_sha256='f'*64,
                           retained_sha256='a'*64, now_ms=1795611000000)
        self.assertEqual(before, db.execute('SELECT * FROM reservations ORDER BY rowid').fetchall())
        self.assertEqual(a.runtime_binding(db,result),a.BINDING)
        self.assertEqual(len(a.hold_rows(db)),7)
        with self.assertRaises(f.Refused):
            a.install(db,source_commit='e'*40,source_sha256='f'*64,retained_sha256='a'*64,now_ms=1795611000000)
        with self.assertRaises(Exception): db.execute('DELETE FROM '+a.TABLE)

    def test_refuses_spent_original_utc_renewal_before_append(self):
        db = self.fixture(installed=False)
        db.execute('UPDATE reservations SET gets=1 WHERE token=?',(a.TOKEN,))
        with self.assertRaises(f.Refused):
            a.install(db,source_commit='e'*40,source_sha256='f'*64,retained_sha256='a'*64,now_ms=1795611000000)
        self.assertFalse(a.exists(db))

    def test_all_nine_hashes_checked_each_call_with_bounded_deep_validation(self):
        db = self.fixture()
        with patch.object(a.time,'monotonic',return_value=100) as clock, patch.object(a,'authority',wraps=a.authority) as deep:
            for _ in range(100): self.assertEqual(a.authenticated_deadline(db),a.DEADLINE)
            self.assertEqual(len(a._deadline_records(db)),9); self.assertEqual(deep.call_count,1)
            clock.return_value=115; a.authenticated_deadline(db); self.assertEqual(deep.call_count,2)
            clock.return_value=114
            with self.assertRaises(f.Refused):a.authenticated_deadline(db)

    def test_each_rehashed_ancestor_and_new_witness_change_refused_inside_ttl(self):
        for index in range(9):
            db=self.fixture(); a.authenticated_deadline(db)
            old_fixtures.UTCDeadlineCacheTests.mutable_record(self,db,a._deadline_records(db)[index][0],rehash=True)
            with self.subTest(index=index),self.assertRaises(f.Refused):a.authenticated_deadline(db)

    def test_context_and_nonfinite_clock_never_bypass_live_stop(self):
        db=self.fixture();a.authenticated_deadline(db)
        for value in (True,math.inf,math.nan):
            with patch.object(a.time,'monotonic',return_value=value),self.assertRaises(f.Refused):a.authenticated_deadline(db)
        with patch.dict(os.environ,{c.KEY:c.CACHE_NAME}),self.assertRaises(f.Refused):a.authenticated_deadline(db)
        db.execute("UPDATE meta SET stop_reason='KEEP' WHERE id=1")
        with self.assertRaisesRegex(f.Refused,'STOPPED_RETAINED'):f._meta(db,a.BINDING,1795611000000)

    def test_fixed_preparation_window_and_three_consumed_renewals(self):
        a.clock(1795611000,initial=True)
        for value in (a.PREP_END,1795631830,True):
            with self.assertRaises(f.Refused):a.clock(value,initial=True)
        db=self.fixture()
        self.assertEqual(db.execute('SELECT gets,response FROM reservations WHERE token=?',(a.TOKEN,)).fetchone(),(0,0))
        db.execute('UPDATE reservations SET gets=20,response=100000 WHERE token=?',(a.TOKEN,))
        self.assertEqual(sum(v['requests'] for _,v in a.prep_holds(db)),80)

    def test_actual_fresh_import_routes_all_stages_and_unused_numbers(self):
        code='''
import json
from tools.okx_overnight import f4r_context as c,f4_production18_native as n,f4fit_renewal as r,f4now_waiter as w,f4rewindow_control as k,f4single_control as s,f4_m5_precreate as m
print(json.dumps(dict(pair=c.context()['native_pair'],root=c.context()['root'].name,doc=n.DOC,
 folder=n.folder_for(122,2).name,renewal=r.CONFIG,waiter=w.UNIT,single=s.a.__name__,common=k.a.__name__,
 command=k.command('freeze_a'),create=m.candidate_name(),tests=n.NEW,roots=n.SOURCE_ROOTS)))
'''
        value=json.loads(subprocess.check_output([sys.executable,'-B','-c',code],
            env=dict(os.environ,**{c.KEY:c.PREFREEZE_NAME}),timeout=20))
        self.assertEqual(value['pair'],['native-122-2g','native-123-1g'])
        self.assertEqual(value['root'],a.ROOT_NAME);self.assertEqual(value['doc'],a.EXECUTION_DOC)
        self.assertEqual(value['common'],a.__name__);self.assertEqual(value['single'],a.__name__)
        self.assertEqual(value['command'],['f4_production18_native','freeze','122','2'])
        self.assertEqual(value['renewal'],'configs/okx_f4_cache_prefreeze_renewal_20261125.json')
        self.assertEqual(value['waiter'],'primus-hmd-okx-f4-cache-prefreeze-waiter-20261125.service')
        self.assertEqual(value['create'],'primus-hmd-okx-f4-cache-prefreeze25-precreate')
        self.assertIn('tests.test_okx_f4cache_prefreeze',value['tests'])
        self.assertIn('tools/okx_overnight/f4cache_prefreeze_control.py',value['roots'])

    def test_controller_preserves_failure_and_has_no_reserve_or_delete(self):
        from tools.okx_overnight import f4cache_prefreeze_control as ctl
        source=inspect.getsource(ctl.begin)
        self.assertNotIn('f.reserve(',source);self.assertNotIn('unlink(',source)
        self.assertIn('a.parent.hold_rows(db)',source)
        self.assertIn('before == db.execute',source)
        self.assertLess(source.index('facts = retained()'),source.index('root.mkdir'))


if __name__=='__main__':unittest.main()
