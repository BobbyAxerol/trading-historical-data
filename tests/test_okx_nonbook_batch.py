"""Differential private converter fixtures. Not market-wide acceptance."""
import hashlib
from pathlib import Path
import random
import sqlite3
import tempfile
import unittest

from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE
from collectors.okx.nonbook_batch import BatchLedger, encode_zip
from collectors.okx.nonbook_archive import encode_zip as legacy
from tests import test_okx_nonbook_archive as fixture

MIB = 1024**2


class BatchLedgerTests(unittest.TestCase):
    def test_randomized_sequential_equivalence_across_batch_boundaries(self):
        rng = random.Random(42)
        records = [(hashlib.sha256(str(rng.randrange(12)).encode()).digest(),
                    hashlib.sha256(str(rng.randrange(4)).encode()).digest(), i+1)
                   for i in range(513)]
        for width in (1, 7, 128, 4096):
            with self.subTest(width=width), sqlite3.connect(':memory:') as db:
                ledger = BatchLedger(db); states = {}; revisions = []; duplicate = conflict = 0
                for key, digest, ordinal in records:
                    if key in states:
                        old = states[key][0]
                        if old == digest:
                            duplicate += 1
                        else:
                            conflict += 1; revisions.append((key,old,digest,ordinal))
                    states[key] = digest,ordinal
                for pos in range(0,len(records),width):
                    ledger.append(records[pos:pos+width])
                self.assertEqual((ledger.duplicates,ledger.conflicts),(duplicate,conflict))
                self.assertEqual(dict((k,(v,i)) for k,v,i in db.execute('SELECT * FROM events')),states)
                self.assertEqual(db.execute('SELECT * FROM revisions ORDER BY ordinal').fetchall(),revisions)

    def test_return_to_original_value_is_still_two_revisions(self):
        with sqlite3.connect(':memory:') as db:
            ledger = BatchLedger(db); k=b'k'*32; a=b'a'*32; b=b'b'*32
            ledger.append([(k,a,1)])
            ledger.append([(k,b,2),(k,a,3),(k,a,4)])
            self.assertEqual((ledger.duplicates,ledger.conflicts),(1,2))
            self.assertEqual(db.execute('SELECT ordinal FROM revisions ORDER BY ordinal').fetchall(),[(2,),(3,)])

    def test_group_cap_before_staging(self):
        with sqlite3.connect(':memory:') as db:
            ledger = BatchLedger(db)
            for values in ([],[(b'k'*32,b'd'*32,1)]*4097,[(b'bad',b'd'*32,1)]):
                with self.assertRaises(ValueError):ledger.append(values)
            self.assertEqual(db.execute('SELECT count(*) FROM events').fetchone(),(0,))


class BatchedCodecTests(unittest.TestCase):
    def run_pair(self, root, rows, *, kind='SWAP', scope='ETH-USDT', profile=fixture.TRADE, **options):
        helper=fixture.NonbookArchiveTests()
        path,item=helper.source(root,rows,kind=kind,scope=scope,profile=profile)
        common=dict(start_ms=fixture.STAMP,end_ms=fixture.STAMP+86400000,
                    observed_ms=fixture.OBSERVED,guard=lambda:None,output_cap=32*MIB,ledger_cap_bytes=4*MIB)
        old=legacy(path,item,root/'old',profile,numeric_profile=NONBOOK_NUMERIC_PROFILE,**common)
        new=encode_zip(path,item,root/'new',profile,**common,**options)
        import pyarrow.parquet as pq
        def values(folder,report):
            result=[]
            for p in report['parts']:
                with pq.ParquetFile(root/folder/p['path']) as reader:
                    result.extend(reader.read(use_threads=False).to_pylist())
            return result
        self.assertEqual(values('old',old),values('new',new))
        for field in ('source_rows','selected_rows','outside_window_rows','expanded_bytes',
                      'same_value_duplicate_rows','conflicting_revision_rows','members','window'):
            self.assertEqual(old[field],new[field],field)
        for table in ('events','revisions'):
            with sqlite3.connect(root/'old/events.sqlite') as left,sqlite3.connect(root/'new/events.sqlite') as right:
                self.assertEqual(left.execute(f'SELECT * FROM {table} ORDER BY 1,4' if table=='revisions'
                    else f'SELECT * FROM {table} ORDER BY 1').fetchall(),
                    right.execute(f'SELECT * FROM {table} ORDER BY 1,4' if table=='revisions'
                    else f'SELECT * FROM {table} ORDER BY 1').fetchall())
        self.assertLessEqual(new['peak_retained_arrow_bytes'],32*MIB)
        self.assertFalse(new['consumer_released']);self.assertFalse(new['source_proof_verified'])
        return old,new

    def test_exact_units_precision_same_ms_ids_and_cross_group_revisions(self):
        h=fixture.NonbookArchiveTests()
        rows=[h.trade(trade='9007199254740993',size='0.0060349999999999996'),
              h.trade(trade='9007199254740994'),h.trade(trade='9007199254740993',size='0.0060349999999999996'),
              h.trade(trade='9007199254740993',price='2600'),h.trade(trade='9007199254740993')]
        with tempfile.TemporaryDirectory() as folder:self.run_pair(Path(folder),rows,group_rows=2)

    def test_pack_groups_without_changing_rows(self):
        h=fixture.NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            old,new=self.run_pair(Path(folder),[h.trade(trade=str(i+1)) for i in range(4097)],group_rows=512)
            self.assertLess(len(new['parts']),len(old['parts']))
            self.assertGreater(new['parts'][0]['row_groups'],1)
            self.assertEqual(new['durable_part_commits'],len(new['parts']))

    def test_zero_volume_causal_dated_bars(self):
        row=['ETH-USD-261225',str(fixture.STAMP),'2500','2502','2499','2501','0','1']
        with tempfile.TemporaryDirectory() as folder:
            self.run_pair(Path(folder),[row],kind='FUTURES',scope='ETH-USD',profile=fixture.BAR)

    def test_native_products_and_outside_window_rows(self):
        h=fixture.NonbookArchiveTests()
        for kind,scope,identity in [('SPOT','BETH-ETH','BETH-ETH'),('SWAP','ETH-USD','ETH-USD-SWAP'),
                                  ('OPTION','ETH-USD','ETH-USD-261225-2500-C')]:
            with self.subTest(kind=kind),tempfile.TemporaryDirectory() as folder:
                self.run_pair(Path(folder),[h.trade(identity=identity,stamp=fixture.STAMP-1),h.trade(identity=identity)],
                              kind=kind,scope=scope)

    def test_failure_never_emits_success_or_reuses_destination(self):
        h=fixture.NonbookArchiveTests()
        for point in ('after_part_before_archive_eof','after_eof_before_file_commit'):
            with self.subTest(point=point),tempfile.TemporaryDirectory() as folder:
                root=Path(folder);path,item=h.source(root,[h.trade()])
                def fault(actual):
                    if actual==point:raise RuntimeError('injected stop')
                options=dict(start_ms=fixture.STAMP,end_ms=fixture.STAMP+60000,observed_ms=fixture.OBSERVED,
                    guard=lambda:None,output_cap=32*MIB,ledger_cap_bytes=4*MIB)
                with self.assertRaisesRegex(RuntimeError,'injected stop'):
                    encode_zip(path,item,root/'candidate',fixture.TRADE,**options,fault=fault)
                self.assertFalse((root/'candidate/candidate.json').exists())
                self.assertTrue(path.is_file())
                with self.assertRaises(ValueError):encode_zip(path,item,root/'candidate',fixture.TRADE,**options)

    def test_invalid_and_crc_sources_reject(self):
        h=fixture.NonbookArchiveTests()
        for bad in ('precision','instrument','crc','header'):
            with self.subTest(bad=bad),tempfile.TemporaryDirectory() as folder:
                root=Path(folder)
                rows=[h.trade(price='NaN') if bad=='precision' else h.trade(identity='BTC-USDT-SWAP')
                      if bad=='instrument' else h.trade()]
                path,item=h.source(root,rows)
                if bad in {'crc','header'}:
                    path.write_bytes(path.read_bytes().replace(b'2500.123',b'2501.123',1)
                        if bad=='crc' else path.read_bytes().replace(b'instId',b'instXX',1))
                    from collectors.okx.numeric_archive import sha
                    item['content_sha256']=sha(path)
                with self.assertRaises(ValueError):
                    encode_zip(path,item,root/'new',fixture.TRADE,start_ms=fixture.STAMP,end_ms=fixture.STAMP+60000,
                        observed_ms=fixture.OBSERVED,guard=lambda:None,output_cap=32*MIB,ledger_cap_bytes=4*MIB)
                self.assertFalse((root/'new/candidate.json').exists())


if __name__=='__main__':unittest.main()
