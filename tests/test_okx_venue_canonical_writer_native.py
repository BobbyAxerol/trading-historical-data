"""Native fixture gate: use normal primus-build, never bypass a busy slot.

Generated payloads only. These tests are NOT original-source/global/lifecycle
acceptance, even when the real Arrow readback passes.
"""
from copy import deepcopy
from pathlib import Path
import tempfile
import unittest

from collectors.okx.venue_canonical_writer import write_batch
from collectors.okx.venue_canonical_candidate import Candidate, initialize
from collectors.okx.venue_canonical_batches import MinuteBatches
from collectors.okx.venue_page_acceptance import request_binding
from tests.test_okx_venue_canonical_batches import complete_chain, add, result
from tests.test_okx_venue_canonical_writer import fixture
from tools.okx_overnight.night_n2_release_data import create_index


class CanonicalWriterNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import pyarrow
        cls.arrow_version=pyarrow.__version__

    def test_bounded_typed_parquet_readback_no_overwrite(self):
        request,batches=fixture();charges=[]
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);(root/request_binding(request)[0]).mkdir()
            reports=[write_batch(root,b,request,guard=lambda:None,
                charge=lambda kind,n:charges.append((kind,n))) for b in batches]
            self.assertEqual(sum(r['rows'] for r in reports),5)
            self.assertTrue(all(r['native_codec_validated'] for r in reports))
            self.assertTrue(all(not r['data_accepted'] and not r['consumer_released'] for r in reports))
            self.assertTrue(all((root/r['relative_path']).stat().st_size==r['bytes'] for r in reports))
            with self.assertRaises(FileExistsError):
                write_batch(root,batches[0],request,guard=lambda:None,charge=lambda *args:None)
            self.assertEqual(len(list(root.rglob('*.parquet'))),3)
        self.assertEqual(sum(kind=='output_bytes' for kind,n in charges),3)

    def test_guard_failure_before_codec_or_output(self):
        request,batches=fixture()
        def blocked():raise RuntimeError('guard failed')
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);(root/request_binding(request)[0]).mkdir()
            with self.assertRaisesRegex(RuntimeError,'guard failed'):
                write_batch(root,batches[0],request,guard=blocked,charge=lambda *args:None)
            self.assertFalse(list(root.rglob('*.parquet')))

    def test_symlink_private_folder_refused(self):
        request,batches=fixture()
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);(root/'destination').mkdir()
            (root/request_binding(request)[0]).symlink_to(root/'destination',target_is_directory=True)
            with self.assertRaises(OSError):
                write_batch(root,batches[0],request,guard=lambda:None,charge=lambda *args:None)
            self.assertFalse(list((root/'destination').iterdir()))

    def test_real_shards_close_the_existing_index_without_release(self):
        parts=complete_chain();request=parts[0][3]
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);(root/request_binding(request)[0]).mkdir()
            db=create_index(root/'candidate.sqlite')
            try:
                initialize(db)
                candidate=Candidate(db,
                    prefix='crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=F-native-fixture',
                    write=lambda batch,bound:write_batch(root,batch,bound,
                        guard=lambda:None,charge=lambda *args:None),guard=lambda:None)
                candidate.begin(request)
                sink=MinuteBatches(request,emit=candidate.add,max_rows=2)
                for part in parts:add(sink,part)
                window=result(parts);candidate.close(window,sink.finish(window))
                summary=candidate.summary()
                self.assertEqual((summary['parts'],summary['rows']),(3,5))
                self.assertFalse(summary['data_accepted'])
                self.assertEqual(db.execute('SELECT expected,observed,missing FROM coverage')
                    .fetchall(),[(5,5,0)])
                import pyarrow.parquet as pq
                schema=None;rows=[]
                for path in sorted(root.rglob('*.parquet')):
                    table=pq.read_table(path)
                    if schema is None:schema=table.schema
                    self.assertTrue(table.schema.equals(schema,check_metadata=True))
                    rows.extend(table.to_pylist())
                self.assertEqual(len({row['time'] for row in rows}),5)
                self.assertTrue(all(row['symbol']=='ETH-USDT-SWAP' for row in rows))
                from tools.okx_overnight.f_finish_f2_qualification import query_windows
                report=query_windows(root,db,[dict(binding=request_binding(request)[0],
                    symbol='ETH-USDT-SWAP',start_ms=request.start_ms,end_ms=request.end_ms,rows=5)],
                    guard=lambda:None,charge=lambda *args:None,scratch=root/'duckdb-temp')
                self.assertEqual((report[0]['count'],report[0]['sample_rows']),(5,5))
                self.assertFalse(report[0]['installed_reader_tested'])
            finally:db.close()


if __name__ == '__main__':unittest.main()
