"""Small stdlib-only private capture query-plan/equality regression."""
import sqlite3
from types import SimpleNamespace
import unittest

from tools.okx_overnight.f_finish_f4_cycle_liquidity import _rows,SELECT
from tools.okx_overnight.f_finish_f4_native_page import NativePage


class PrivateCaptureScanTests(unittest.TestCase):
    def test_primary_key_order_without_payload_sort_and_same_native_selection(self):
        with sqlite3.connect(':memory:') as db:
            db.executescript('CREATE TABLE records(id INTEGER PRIMARY KEY,dataset TEXT,instrument TEXT,'
                'event_ms INTEGER,record_key TEXT,revision TEXT,payload BLOB,part TEXT);'
                'CREATE INDEX dataset_time ON records(dataset,event_ms);')
            for i in (7,2,9,1,6):
                dataset='rfq_package' if i%2 else 'rfq_leg'
                db.execute('INSERT INTO records VALUES(?,?,?,?,?,?,?,?)',
                    (i,dataset,'ETH_PACKAGE',100+i,'key-'+str(i),'revision',b'{}','original.parquet'))
            db.execute('INSERT INTO records VALUES(20,?,?,?,?,?,?,?)',
                ('nitro_candle','ETH-USDT_ETH-USDT-SWAP',100,'other','rev',b'{}','other.parquet'))
            actual,size=_rows(SimpleNamespace(db=db),NativePage('rfq_packages','ETH',1,1000))
            self.assertEqual([r[0] for r in actual],[1,2,6,7,9]);self.assertEqual(size,10)
            query=SELECT+'NOT INDEXED WHERE dataset IN (?,?,?) ORDER BY id LIMIT 16385'
            args=('rfq_package','rfq_leg','rfq_cursor_anomaly')
            self.assertEqual(actual,db.execute(query,args).fetchall())
            plan=db.execute('EXPLAIN QUERY PLAN '+query,args).fetchall()
            self.assertTrue(any('SCAN records' in r[-1] for r in plan))
            self.assertFalse(any('TEMP B-TREE' in r[-1] or 'dataset_time' in r[-1] for r in plan))


if __name__=='__main__':unittest.main()
