"""Exact semantic/physical equivalence, not synthetic production qualification."""
import copy
import json
from pathlib import Path
import random
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx import numeric_archive as old, derivative_fastpath as fast, derivative_batch as batch
from collectors.okx.core30 import BookEvidence
from tests import test_okx_derivative_batch as fixtures


class FastParserTests(unittest.TestCase):
    def row(self, **changes):
        return json.dumps(dict(dict(instId='ETH-USD-261127-2000-C', action='snapshot',
            ts='1793491200007', bids=[['0.100','1.0','1']], asks=[['0.2','2','2']]), **changes)).encode()+b'\n'

    def test_valid_numeric_exactness_and_encodings(self):
        for raw in (self.row(), self.row(action='update', bids=[], asks=[]),
                    self.row(bids=[['0','0','0']]), self.row(bids=[['0.000000001','9223372036.854775807','1']])):
            for encoding in ('i64', 'decimal'):
                expected = old.parse_message(raw, 'ETH-USD-261127-2000-C', encoding)
                for body in (raw, b'\xef\xbb\xbf'+raw, raw.decode().encode('utf-16'), raw.decode()):
                    self.assertEqual(fast.parse_message(body, 'ETH-USD-261127-2000-C', encoding), expected)

    def test_malformed_and_duplicate_fields_never_accepted(self):
        cases = [self.row(instId='WRONG'), self.row(action='delta'), self.row(extra=1),
            self.row(ts=1793491200007), self.row(ts='1e12'), self.row(bids=[['1','2']]),
            self.row(bids=[['1','2','9223372036854775808']]), self.row(bids=[['1','2','-1']]),
            self.row(bids=[['0.0000000001','1','1']]), self.row(bids=[['NaN','1','1']]),
            self.row(bids=[['1e5','1','1']]), self.row(bids=[['1', [], '1']]),
            self.row(bids=[['1', '1', '1']]*401), self.row()[:-2],
            b'{"instId":"X","instId":"X"}', b'[]', b'null']
        for raw in cases:
            for implementation in (old.parse_message, fast.parse_message):
                with self.subTest(raw=raw[:90], implementation=implementation.__module__), self.assertRaises(Exception):
                    implementation(raw, 'ETH-USD-261127-2000-C')

    def test_one_json_decode_per_message_and_bounded_cache(self):
        with patch.object(fast, 'DECODER', wraps=fast.DECODER) as decoder:
            fast.parse_message(self.row(), 'ETH-USD-261127-2000-C')
            self.assertEqual(decoder.decode.call_count, 1)
        self.assertEqual(fast.cached_numeric.cache_info().maxsize, 65536)

    def test_fresh_worker_installs_at_actual_local_monitor_lookup_idempotently(self):
        from collectors.okx import core30
        with patch.object(batch, 'encode_archive'), patch.object(batch, 'BookEvidence'), \
             patch.object(core30, 'MonitorGate'):
            for parallel in (True, False, False):
                fast.install(parallel=parallel)
                self.assertIs(batch.encode_archive.func, fast.encode_archive)
                self.assertEqual(batch.encode_archive.keywords, dict(parallel=parallel))
                self.assertIs(batch.BookEvidence, fast.FastBookEvidence)
                self.assertIs(core30.MonitorGate.func, fast.OriginalMonitorGate)
                self.assertEqual(core30.MonitorGate.keywords, dict(patience=660))

    def test_empty_update_evidence_matches_original_including_crossed_and_missing_bootstrap(self):
        for crossed in (False, True):
            left, right = BookEvidence(), fast.FastBookEvidence()
            rows = [(0,0,'X',1,1,[],[]), (0,1,'X',0,2,[(100,1,1)],[(90 if crossed else 110,1,1)])]
            rows += [(0,i,'X',1,3+i//2,[],[]) for i in range(2,100)]
            for row in rows:
                left.accept(row, 0, row[1]); right.accept(row, 0, row[1])
                self.assertEqual(left.__dict__, right.__dict__)
        for row in ((0,0,'X',1,100,[],[]), (0,100,'X',1,0,[],[])):
            for obj in (left,right):
                with self.assertRaises(old.ArchiveError): obj.accept(row,0,0)


class FastTransportTests(unittest.TestCase):
    def test_exact_groups_payload_native_audit_and_crc(self):
        fixture = fixtures.NativeBatchTests()
        for bound in (600, 8*old.MIB):
            with tempfile.TemporaryDirectory() as tmp:
                root=Path(tmp); raw,item=fixture.source(root)
                baseline=batch.normalize_day(raw,item,root/'old',dict(expanded=0,expanded_cap=old.MIB),lambda:None)
                with patch.object(batch,'encode_archive',fast.encode_archive), patch.object(batch,'BookEvidence',fast.FastBookEvidence):
                    optimized=batch.normalize_day(raw,item,root/'new',dict(expanded=0,expanded_cap=old.MIB),lambda:None)
                self.assertEqual(baseline['members'],optimized['members'])
                self.assertEqual(baseline['groups'],optimized['groups'])
                self.assertEqual(baseline['part'],optimized['part'])
                for label,encoder in (('a',old.encode_archive),('b',fast.encode_archive)):
                    encoder(raw,item,root/label,dict(expanded=0,expanded_cap=old.MIB),lambda:None,
                            variants=(('i64',6),),max_group_bytes=bound)
                def stable(path):
                    d=json.loads(path.read_text())
                    for key in ('seconds','cpu_seconds','peak_rss_kib'): d.pop(key)
                    return d
                self.assertEqual(stable(root/'a/result.json'),stable(root/'b/result.json'))

    def test_crc_and_invalid_book_still_fail_closed(self):
        fixture=fixtures.NativeBatchTests()
        for mode in ('crc','crossed','bootstrap'):
            with tempfile.TemporaryDirectory() as tmp:
                root=Path(tmp);raw,item=fixture.source(root,crossed=mode=='crossed',missing_bootstrap=mode=='bootstrap')
                if mode=='crc':
                    raw.write_bytes(raw.read_bytes()[:-8]);item.update(raw_sha256=old.sha(raw),raw_bytes=raw.stat().st_size)
                with patch.object(batch,'encode_archive',fast.encode_archive),patch.object(batch,'BookEvidence',fast.FastBookEvidence):
                    with self.assertRaises((old.ArchiveError,OSError,EOFError)):
                        batch.normalize_day(raw,item,root/'out',dict(expanded=0,expanded_cap=old.MIB),lambda:None)
                self.assertFalse((root/'out/qualified.json').exists())
                self.assertTrue(raw.exists())

    def test_guard_refusal_preserves_source_and_no_complete_receipt(self):
        fixture=fixtures.NativeBatchTests()
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);raw,item=fixture.source(root)
            def refuse(): raise old.ArchiveError('monitor/disk/pause')
            with self.assertRaises(old.ArchiveError):
                fast.encode_archive(raw,item,root/'out',dict(expanded=0,expanded_cap=old.MIB),refuse)
            self.assertTrue(raw.exists());self.assertFalse((root/'out/result.json').exists())


if __name__=='__main__': unittest.main()
