"""Actual codecs required; executed in the ONE DR1 worker before real IO."""
import json
from pathlib import Path
import tempfile
import os
import subprocess
import sys
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.numeric_archive import sha
from tools.okx_overnight.a1_db_prefix import VerifiedPrefix,clone_pair
from tools.okx_overnight.a1_pipeline import build


class PrefixTests(unittest.TestCase):
    def fixture(self,root,*,bad=None):
        import duckdb
        from tests.test_okx_nonbook_archive import NonbookArchiveTests
        from tests.test_okx_overnight_a1_pipeline import A1PipelineTests
        helper=NonbookArchiveTests();fixture=A1PipelineTests()
        artifact,report=fixture.artifact(root,'input',[helper.trade(trade=str(n)) for n in range(1,5)])
        # Create an exact closed tiny retained DB using the very same pipeline.
        build([artifact],root/'retained',prefix='r',guard=lambda:None)
        original=root/'retained/_scratch/reconciliation.duckdb'
        with duckdb.connect(str(original)) as db:
            db.execute('DELETE FROM events WHERE _ingest_ordinal>=2')
            if bad=='value':db.execute("UPDATE events SET source_endpoint='altered' WHERE _ingest_ordinal=0")
            elif bad=='ordinal':db.execute('UPDATE events SET _ingest_ordinal=9 WHERE _ingest_ordinal=0')
            elif bad=='boundary':db.execute('DELETE FROM events WHERE _ingest_ordinal=1')
            elif bad=='schema':db.execute('ALTER TABLE events DROP COLUMN _trade_len')
            db.execute('CHECKPOINT')
        return artifact,original

    def test_exact_copy_prefix_resume_preserves_original_and_decimal(self):
        from tests.test_okx_overnight_a1_pipeline import A1PipelineTests
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);artifact,original=self.fixture(root);pin=sha(original);called=[]
            recovery=VerifiedPrefix(original,input_pin='a'*64,proof_path=root/'proof.json',guard=lambda:None,
                charge=lambda n:None,fit=lambda proof:called.append(proof),copy_limit=16*1024**2)
            result=build([artifact],root/'recovered',prefix='r',guard=lambda:None,recovery=recovery)
            self.assertEqual((result['source_rows'],result['rows'],result['recovered_prefix_rows']),(4,4,2))
            self.assertEqual(sha(original),pin);self.assertEqual(len(called),1)
            self.assertEqual(json.loads((root/'proof.json').read_bytes())['rows'],2)
            values=A1PipelineTests().values(root/'recovered',result)
            self.assertEqual([r['trade_id'] for r in values],['1','2','3','4'])

    def test_mismatch_schema_ordinal_or_boundary_never_appends(self):
        for bad in ('value','ordinal','boundary','schema'):
            with self.subTest(bad=bad),tempfile.TemporaryDirectory() as directory:
                root=Path(directory);artifact,original=self.fixture(root,bad=bad);pin=sha(original);called=[]
                recovery=VerifiedPrefix(original,input_pin='a'*64,proof_path=root/'proof.json',guard=lambda:None,
                    charge=lambda n:None,fit=lambda proof:called.append(proof),copy_limit=16*1024**2)
                with self.assertRaises(Exception):build([artifact],root/'recovered',prefix='r',guard=lambda:None,recovery=recovery)
                self.assertEqual(sha(original),pin);self.assertFalse(called)
                self.assertFalse((root/'recovered/r/candidate.json').exists())

    def test_fit_failure_has_durable_proof_but_no_forward_insert(self):
        import duckdb
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);artifact,original=self.fixture(root)
            def fail(proof):raise QualificationError('FIXTURE_FIT_FAILURE')
            recovery=VerifiedPrefix(original,input_pin='a'*64,proof_path=root/'proof.json',guard=lambda:None,
                charge=lambda n:None,fit=fail,copy_limit=16*1024**2)
            with self.assertRaisesRegex(QualificationError,'FIT_FAILURE'):
                build([artifact],root/'recovered',prefix='r',guard=lambda:None,recovery=recovery)
            self.assertTrue((root/'proof.json').exists())
            with duckdb.connect(str(root/'recovered/_scratch/reconciliation.duckdb'),read_only=True) as db:
                self.assertEqual(db.execute('SELECT count(*) FROM events').fetchone()[0],2)

    def test_copy_refuses_mutation_cap_and_overwrite(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);source=root/'source';source.write_bytes(b'original')
            with self.assertRaisesRegex(QualificationError,'SIZE_CAP'):
                clone_pair(source,root/'copy',guard=lambda:None,charge=lambda n:None,limit=1)
            (root/'copy').write_bytes(b'keep')
            with self.assertRaisesRegex(QualificationError,'NEW_COPY'):
                clone_pair(source,root/'copy',guard=lambda:None,charge=lambda n:None,limit=100)
            self.assertEqual(source.read_bytes(),b'original')

    def test_crash_wal_is_replayed_only_on_hash_verified_copy(self):
        import duckdb
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory);original=root/'retained.duckdb'
            with duckdb.connect(str(original)) as db:
                db.execute('CREATE TABLE events(i BIGINT)');db.execute('INSERT INTO events VALUES(1)')
                db.execute('CHECKPOINT')
            code=('import duckdb,os,sys;db=duckdb.connect(sys.argv[1]);'
                "db.execute('INSERT INTO events VALUES(2)');os._exit(0)")
            subprocess.run([sys.executable,'-I','-B','-c',code,str(original)],check=True,timeout=15)
            wal=original.with_name(original.name+'.wal');self.assertTrue(wal.exists())
            pins=(sha(original),sha(wal));copied=root/'copy.duckdb'
            proofs=clone_pair(original,copied,guard=lambda:None,charge=lambda n:None,limit=16*1024**2)
            self.assertEqual(len(proofs),2)
            with duckdb.connect(str(copied)) as db:
                self.assertEqual(db.execute('SELECT * FROM events ORDER BY i').fetchall(),[(1,),(2,)])
            self.assertEqual((sha(original),sha(wal)),pins)


if __name__=='__main__':unittest.main()
