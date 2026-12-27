import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.numeric_archive import sha
from loaders.okx_nonbook import OkxNonbookHistory
from tests import test_okx_nonbook_acceptance as fixture


class NonbookReaderTests(unittest.TestCase):
    def setUp(self):
        self.fixture = fixture.NonbookAcceptanceTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.root = self.fixture.root/'shadow'
        self.report = self.fixture.prepare([self.fixture.artifact()])
        # Synthetic publication fixture only. Production source stays private.
        self.report.update(status='ACCEPTED_PUBLIC_NONBOOK_SNAPSHOT', source_proof_verified=True,
                           consumer_released=True)
        self.path = self.root/'releases/test/release.json'
        self.path.write_text(json.dumps(self.report))
        self.entry = dict(release_index_reference=dict(path='releases/test/release.json', sha256=sha(self.path)))
        self.patch = patch('loaders.okx_nonbook.assert_loader_compatible', return_value=self.entry)
        self.patch.start();self.addCleanup(self.patch.stop)

    def reader(self):
        return OkxNonbookHistory(storage_root=self.root)

    def test_half_open_pagination_same_snapshot_owned_byte_limit(self):
        reader = self.reader()
        args = dict(kind='bars', instrument='ETH-USDT', bar='1m', start_ms=0, end_ms=120000,
                    max_rows=1, max_bytes=65536)
        first = reader.page(**args)
        second = reader.page(**args, cursor=first['cursor'])
        self.assertEqual([first['table'][0][0].as_py(), second['table'][0][0].as_py()], ['OKX', 'OKX'])
        self.assertEqual(first['table']['event_ts_ms'].to_pylist(), [0])
        self.assertEqual(second['table']['event_ts_ms'].to_pylist(), [60000])
        self.assertIsNone(second['cursor'])
        self.assertLessEqual(first['table'].get_total_buffer_size(), 65536)

    def test_cursor_rejects_different_query_and_malformed_token(self):
        reader = self.reader()
        args = dict(kind='bars', instrument='ETH-USDT', bar='1m', start_ms=0, end_ms=180000, max_rows=1)
        token = reader.page(**args)['cursor']
        with self.assertRaisesRegex(ValueError, 'cursor'):
            reader.page(**dict(args, end_ms=120000), cursor=token)
        with self.assertRaises(ValueError):
            reader.page(**args, cursor='this is not a cursor')

    def test_private_candidate_and_unproven_source_refused(self):
        self.report['source_proof_verified'] = False
        self.path.write_text(json.dumps(self.report));self.entry['release_index_reference']['sha256'] = sha(self.path)
        with self.assertRaisesRegex(ValueError, 'not accepted'):
            self.reader()

    def test_checksums_and_index_mutation_fail_closed(self):
        reader = self.reader()
        part = next((self.root/'releases/test').glob('part-*.parquet'))
        part.write_bytes(part.read_bytes()+b'bad')
        with self.assertRaisesRegex(ValueError, 'SHA'):
            reader.page(kind='bars', instrument='ETH-USDT', bar='1m', start_ms=0, end_ms=180000)
        index = self.root/self.report['index']['path']
        index.write_bytes(index.read_bytes()+b'bad')
        with self.assertRaisesRegex(ValueError, 'index changed'):
            reader.coverage(kind='bars', instrument='ETH-USDT', bar='1m')

    def test_explicit_bounds_and_empty_coverage_quality(self):
        reader = self.reader()
        for kwargs in (dict(start_ms=True, end_ms=5), dict(start_ms=1, end_ms=1)):
            with self.assertRaises(ValueError):
                reader.page(kind='trades', instrument='ETH-USDT', **kwargs)
        coverage = reader.coverage(kind='trades', instrument='ETH-USDT')
        self.assertEqual(coverage['rows'], 0)
        self.assertFalse(coverage['continuity_certified'])
        batches = list(reader.iter_batches(kind='bars', instrument='ETH-USDT', bar='1m', start_ms=0,
                                           end_ms=180000, max_rows=1, max_bytes=65536))
        self.assertEqual([b.num_rows for b in batches], [1, 1, 1])

    def test_reader_does_not_import_collectors(self):
        import inspect
        import loaders.okx_nonbook as module
        self.assertNotIn('from collectors', inspect.getsource(module))

    def test_hash_and_decode_share_one_bounded_physical_read_per_shard(self):
        import os
        import pyarrow as pa
        import pyarrow.parquet as pq
        from loaders import okx_nonbook_io
        reader = self.reader();opened=[];decoded=[]
        real_open=os.open;real_parquet=pq.ParquetFile
        def opening(path,*args,**kwargs):
            opened.append(str(path));return real_open(path,*args,**kwargs)
        def decoding(source,*args,**kwargs):
            self.assertIsInstance(source,pa.BufferReader)
            decoded.append(source.size());return real_parquet(source,*args,**kwargs)
        with patch.object(okx_nonbook_io.os,'open',side_effect=opening),patch.object(pq,'ParquetFile',side_effect=decoding):
            result=reader.page(kind='bars',instrument='ETH-USDT',bar='1m',start_ms=0,end_ms=180000)
        self.assertEqual(result['table']['event_ts_ms'].to_pylist(),[0,60000,120000])
        self.assertEqual(len(opened),len(set(opened)));self.assertEqual(len(opened),len(decoded))
        self.assertGreater(len(opened),0);self.assertLessEqual(max(decoded),16*1024**2)
