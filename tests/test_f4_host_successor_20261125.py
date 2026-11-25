"""Tiny stdlib host contract and dual-debit fixtures; no provider/container."""
from copy import deepcopy
from pathlib import Path
import json
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock,patch
from tools import f4_host_recovery_20261125 as r
from tools import f4_host_successor_20261125 as s


class Successor(unittest.TestCase):
    def config(self):
        return dict(finite_token=r.WORKER,source_zip_sha256=r.ZIP,
            first_preparation_epoch=r.FIRST,deadline_epoch=r.DEADLINE,
            manifest_sha256=r.MANIFEST,source_gap_probe_proof={'old':True},
            phase_limits={'worker_old':240},native_profiles={'finite':'native-122-2g'})

    def test_only_allowed_config_fields(self):
        old=self.config();new=dict(old,source_gap_probe_proof={'new':True},host_prestart_recovery={'witness':'x'})
        s.allowed_config(old,new)
        self.assertEqual(old,self.config())
        for key,value in [('finite_token','a'*64),('source_zip_sha256','b'*64),
            ('first_preparation_epoch',r.FIRST+1),('deadline_epoch',r.DEADLINE+1),
            ('manifest_sha256','c'*64),('phase_limits',{'worker_old':241}),
            ('native_profiles',{}),('new_field','x')]:
            with self.subTest(key=key),self.assertRaises(RuntimeError):
                s.allowed_config(old,dict(new,**{key:value}))

    def test_config_cannot_omit_witness_or_existing_field(self):
        old=self.config()
        with self.assertRaises(RuntimeError):s.allowed_config(old,dict(old))
        new=dict(old,host_prestart_recovery={});del new['phase_limits']
        with self.assertRaises(RuntimeError):s.allowed_config(old,new)

    def test_new_prep_does_not_change_worker_or_day_caps(self):
        from tools.okx_overnight import f4cache_prefreeze as old
        policy=s.policy()
        self.assertEqual(policy.PRICING_PREP,{k:old.PRICING_PREP[k]+r.PREP[k] for k in r.PREP})
        self.assertEqual(policy.NEW['requests'],3220)
        self.assertEqual(policy.CAPS['requests'],3331)
        self.assertEqual(policy.DAY_CAPS,old.DAY_CAPS)
        self.assertEqual(policy.DATED_CAPS,old.DATED_CAPS)
        self.assertEqual(policy.WORKER_TOKEN,r.WORKER)

    def test_wrong_shared_scope_refused(self):
        with self.assertRaises(RuntimeError):s.RenewalMeter(Mock(binding='x',policy='y'),Mock(),Path('/tmp'))

    def fixture(self,root):
        from tools.okx_overnight import f_finish_budget as f,f4cache_prefreeze as old,f4r_stop,n04_budget as daily
        stamp=f.ACTIVATED*1000+1000
        finite=sqlite3.connect(':memory:',isolation_level=None)
        f.create(finite,binding=old.BINDING,now_ms=stamp)
        f.reserve(finite,binding=old.BINDING,token=r.TOKEN,stage='F4',kind='PREP',
            source_sha='d'*64,budget=r.PREP,now_ms=stamp)
        shared=daily.DailyLedger(root/'daily.sqlite',binding=f4r_stop.SHARED_BINDING,
            policy_digest=f4r_stop.SHARED_POLICY,now_ms=stamp)
        folder=root/'links';folder.mkdir()
        return f,finite,shared,s.RenewalMeter(shared,finite,folder),stamp

    def test_real_ledger_dual_debits_no_worker_link_or_counter_reset(self):
        from tools.okx_overnight import n04_budget as daily
        with tempfile.TemporaryDirectory() as folder:
            f,finite,shared,meter,stamp=self.fixture(Path(folder).resolve())
            try:
                limits=daily.costs(requests=1,response_bytes=100)
                lease=meter.reserve(kind='get',cycle='a'*64,item='b'*64,limits=limits,now_ms=stamp+1011)
                actual=daily.costs(requests=1,response_bytes=43)
                result=meter.settle(lease['token'],actual=actual,growth_bytes=0,now_ms=stamp+1012)
                self.assertEqual(result['status'],'SETTLED_ORIGINAL_DAY_NO_CARRY_CREDIT')
                self.assertEqual(finite.execute('SELECT gets,response FROM reservations').fetchone(),(1,43))
                self.assertEqual(shared.db.execute('SELECT state,actual FROM reservations').fetchone()['state'],'SETTLED')
                self.assertFalse(shared.db.execute("SELECT 1 FROM sqlite_master WHERE name='f4_finite_links'").fetchone())
                self.assertFalse(finite.execute('SELECT 1 FROM reservations WHERE token=?',(r.WORKER,)).fetchone())
                with self.assertRaises(RuntimeError):meter.settle(lease['token'],actual=actual,growth_bytes=0,now_ms=stamp+1013)
            finally:shared.db.close();finite.close()

    def test_non_get_and_oversized_response_refuse_before_shared_reserve(self):
        from tools.okx_overnight import n04_budget as daily
        with tempfile.TemporaryDirectory() as folder:
            f,finite,shared,meter,stamp=self.fixture(Path(folder).resolve())
            try:
                for kind,limits in [('work',daily.costs(wall_millis=120000)),
                    ('get',daily.costs(requests=1,response_bytes=r.PREP['response_bytes']+1)),
                    ('get',daily.costs(requests=1,response_bytes=10,read_bytes=1))]:
                    with self.subTest(kind=kind,limits=limits),self.assertRaises(RuntimeError):
                        meter.reserve(kind=kind,cycle='a'*64,item='b'*64,limits=limits,now_ms=stamp+1011)
                self.assertEqual(shared.db.execute('SELECT count(*) FROM reservations').fetchone()[0],0)
                self.assertEqual(finite.execute('SELECT gets,response FROM reservations').fetchone(),(0,0))
            finally:shared.db.close();finite.close()

    def test_twentieth_get_consumed_no_twenty_first(self):
        from tools.okx_overnight import n04_budget as daily
        with tempfile.TemporaryDirectory() as folder:
            f,finite,shared,meter,stamp=self.fixture(Path(folder).resolve())
            try:
                for number in range(20):
                    lease=meter.reserve(kind='get',cycle='a'*64,item=f'{number:064x}',
                        limits=daily.costs(requests=1,response_bytes=100),now_ms=stamp+(number+1)*1011)
                    meter.settle(lease['token'],actual=daily.costs(requests=1,response_bytes=1),
                        growth_bytes=0,now_ms=stamp+(number+1)*1011+1)
                with self.assertRaises(RuntimeError):meter.reserve(kind='get',cycle='a'*64,
                    item='f'*64,limits=daily.costs(requests=1,response_bytes=100),now_ms=stamp+22*1011)
                self.assertEqual(finite.execute('SELECT gets,response FROM reservations').fetchone(),(20,20))
            finally:shared.db.close();finite.close()


if __name__=='__main__':unittest.main()
