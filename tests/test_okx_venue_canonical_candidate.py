"""Tiny generated SQLite/injected receipts, NOT physical or codec proof."""
from copy import deepcopy
from dataclasses import replace
import sqlite3
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_canonical_batches import MinuteBatches
from collectors.okx.venue_canonical_candidate import Candidate,initialize
from collectors.okx.venue_canonical_writer import input_digest,validate_batch
from collectors.okx.venue_page_acceptance import request_binding
from tests.test_okx_venue_canonical_batches import complete_chain,add,result
from tools.okx_overnight.night_n2_release_data import create_index


def receipt(batch,request):
    checked = validate_batch(batch,request)
    return dict(checked,status='PRIVATE_MINUTE_SHARD_TYPED_READBACK_NOT_ACCEPTANCE',
        relative_path=f"{checked['binding']}/part-{checked['ordinal']:08d}.parquet",
        sha256='a'*64,bytes=4096,input_sha256=input_digest(batch['rows']),native_codec_validated=True,
        amount_scale=24,schema_contract='hmd-okx-venue-consumer-v1',source_proof_verified=False,
        lifecycle_proof_verified=False,global_overlap_reconciled=False)


class CanonicalCandidateTests(unittest.TestCase):
    def setUp(self):
        # Actual production table layout is reused, not copied into a test schema.
        import tempfile
        from pathlib import Path
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup)
        self.db=create_index(Path(temporary.name)/'candidate.sqlite');self.addCleanup(self.db.close)
        initialize(self.db)
        self.c=Candidate(self.db,prefix='crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=F-fixture',
            write=receipt,guard=lambda:None)

    def fill(self):
        parts=complete_chain();request=parts[0][3];self.c.begin(request)
        sink=MinuteBatches(request,emit=self.c.add,max_rows=2)
        for part in parts:add(sink,part)
        window=result(parts);closed=sink.finish(window);self.c.close(window,closed)
        return request,window,closed

    def test_complete_window_indexes_every_owned_row_and_keeps_private_flags(self):
        self.fill();report=self.c.summary()
        self.assertEqual((report['windows'],report['series'],report['parts'],report['rows']),(1,1,3,5))
        self.assertFalse(report['data_accepted']);self.assertFalse(report['source_proof_verified'])
        self.assertEqual(self.db.execute('SELECT rows,source_complete FROM series').fetchall(),[(5,0)])
        self.assertEqual(self.db.execute('SELECT expected,observed,missing FROM coverage').fetchall(),[(5,5,0)])
        parts=self.db.execute('SELECT rows,first_ms,last_ms FROM parts ORDER BY first_ms').fetchall()
        self.assertEqual([p[0] for p in parts],[1,2,2])
        self.assertTrue(all(a[2]<b[1] for a,b in zip(parts,parts[1:])))

    def test_duplicate_or_overlapping_window_never_becomes_more_coverage(self):
        request,_,_=self.fill()
        with self.assertRaisesRegex(QualificationError,'IMPLICIT_WINDOW_REPLAY'):self.c.begin(request)
        changed=replace(request,end_ms=request.end_ms+60000)
        with self.assertRaisesRegex(QualificationError,'OVERLAPPING_REQUESTS'):self.c.begin(changed)
        self.assertEqual(self.db.execute('SELECT sum(rows) FROM series').fetchone()[0],5)

    def test_partial_window_not_reported_as_coverage(self):
        parts=complete_chain();request=parts[0][3];self.c.begin(request)
        sink=MinuteBatches(request,emit=self.c.add,max_rows=1)
        add(sink,parts[0])
        with self.assertRaisesRegex(QualificationError,'PARTIAL_WINDOW'):self.c.summary()
        self.assertEqual(self.db.execute('SELECT count(*) FROM coverage').fetchone()[0],0)

    def test_bad_writer_receipt_is_sticky_and_never_indexed(self):
        original=receipt
        def corrupt(batch,request):return dict(original(batch,request),input_sha256='f'*64)
        self.c.write=corrupt
        parts=complete_chain();self.c.begin(parts[0][3]);sink=MinuteBatches(parts[0][3],emit=self.c.add,max_rows=1)
        with self.assertRaisesRegex(QualificationError,'TYPED_SHARD_RECEIPT'):add(sink,parts[0])
        self.assertEqual(self.db.execute('SELECT count(*) FROM parts').fetchone()[0],0)
        with self.assertRaisesRegex(QualificationError,'STICKY'):self.c.summary()

    def test_altered_window_close_cannot_claim_complete(self):
        parts=complete_chain();self.c.begin(parts[0][3]);sink=MinuteBatches(parts[0][3],emit=self.c.add,max_rows=2)
        for part in parts:add(sink,part)
        window=result(parts);closed=sink.finish(window);window=deepcopy(window)
        window['grid_coverage']['missing_grid_points']=1
        with self.assertRaisesRegex(QualificationError,'ORIGINAL_COMPLETE'):self.c.close(window,closed)
        self.assertEqual(self.db.execute('SELECT count(*) FROM coverage').fetchone()[0],0)

    def test_private_index_reinitialization_and_unsafe_prefix_refused(self):
        with self.assertRaises(sqlite3.OperationalError):initialize(self.db)
        for prefix in ('../private','/tmp/x','crypto/okx/ohlcv/dataset=x/snapshot=F'):
            with self.subTest(prefix=prefix),self.assertRaises(QualificationError):
                Candidate(self.db,prefix=prefix,write=receipt,guard=lambda:None)


if __name__ == '__main__':unittest.main()
