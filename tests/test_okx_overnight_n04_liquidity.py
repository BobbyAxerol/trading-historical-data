"""Tiny SQLite orchestration fixtures; no HTTP, Arrow or actual pilot access."""
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import n04_liquidity as c


class FakeStore:
    def __init__(self):
        self.db=sqlite3.connect(':memory:');self.lock=threading.RLock()
        self.db.executescript('''CREATE TABLE records(id INTEGER PRIMARY KEY,dataset TEXT,
            instrument TEXT,event_ms INTEGER,record_key TEXT,revision TEXT,payload BLOB,part TEXT);
            CREATE TABLE requests(reserved INTEGER,actual INTEGER);
            CREATE TABLE raw(id INTEGER PRIMARY KEY,bytes INTEGER);
            INSERT INTO requests VALUES(100,20);INSERT INTO raw VALUES(1,20);
            INSERT INTO records VALUES(1,'nitro_candles','ETH-USDT_ETH-USDT-SWAP',100,'key1','v1','{}','old');
            INSERT INTO records VALUES(2,'nitro_candles','ETH-USDT_ETH-USDT-SWAP',200,'key2','v2','{}',NULL);''')
        self.meta=dict(packet_identity='a'*64,started=1,network_charged=20,last_request=2,ws_connections=0)
    def get(self,key):return self.meta.get(key)


class LiquidityTests(unittest.TestCase):
    def setUp(self):self.store=FakeStore();self.addCleanup(self.store.db.close)

    def drain(self,compact,frozen=None):
        return c.drain_pending(self.store,frozen=frozen or c.watermarks(self.store),
            guard=lambda:None,compact=compact)

    def test_exact_pending_watermark_reuses_existing_compactor_without_old_quota_reset(self):
        frozen=c.watermarks(self.store);calls=[]
        def compact(store,guard,*,force,through_id):
            calls.append((force,through_id));guard()
            with store.db:store.db.execute("UPDATE records SET part='new' WHERE part IS NULL AND id<=?",(through_id,))
            return True
        result=self.drain(compact,frozen)
        self.assertEqual(calls,[(True,2)]);self.assertEqual(result['rows_materialized'],1)
        self.assertEqual(result['new_provider_requests'],0);self.assertFalse(result['consumer_released'])
        self.assertTrue(result['source_audit_still_required'])

    def test_changed_watermark_pending_growth_or_old_request_quota_fail_closed(self):
        original=c.watermarks(self.store)
        self.store.meta['network_charged']=0
        with self.assertRaisesRegex(QualificationError,'RECHECK_EXACT'):self.drain(lambda *args,**kw:True,original)
        self.store.meta['network_charged']=20
        def changed(store,*args,**kw):
            store.meta['last_request']=0
            with store.db:store.db.execute("UPDATE records SET part='new' WHERE part IS NULL")
            return True
        with self.assertRaisesRegex(QualificationError,'NO_OLD_QUOTA_RESET'):self.drain(changed)

    def test_no_progress_does_not_spin_or_claim_empty_eof(self):
        for value in (False,True):
            with self.subTest(value=value),self.assertRaisesRegex(QualificationError,'MUST_MAKE_PROGRESS'):
                self.drain(lambda *args,**kw:value)

    def test_already_materialized_no_compaction_or_get(self):
        self.store.db.execute("UPDATE records SET part='old'")
        result=self.drain(lambda *args,**kw:self.fail('no compaction'))
        self.assertEqual(result['compact_calls'],0)

    def test_revision_of_touched_key_compares_prior_public_row_too(self):
        self.assertEqual(c.revision_keys(self.store,through_id=2),[])
        self.store.db.execute("INSERT INTO records VALUES(3,'nitro_candles','ETH-USDT_ETH-USDT-SWAP',100,'key1','revision','{}',NULL)")
        rows=c.revision_keys(self.store,through_id=3,after_id=2)
        self.assertEqual(len(rows),1);self.assertEqual(rows[0]['variants'],2)
        self.assertEqual(rows[0]['action'],'PAUSE_SERIES_NO_AUTOMATIC_PUBLICATION')
        self.assertEqual(c.revision_keys(self.store,through_id=2,after_id=1),[])

    def test_incremental_store_cannot_accidentally_use_consumed_legacy_client_grants(self):
        store=object.__new__(c.IncrementalLiquidityStore)
        for method in ('reserve_request','charge','settle_request'):
            with self.assertRaises(QualificationError):getattr(store,method)()


if __name__=='__main__':unittest.main()
