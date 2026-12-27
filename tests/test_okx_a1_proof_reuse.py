"""Generated actual-codec fixtures; no production prefix/data acceptance."""
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.numeric_archive import sha
from tools.okx_overnight.a1_db_prefix import VerifiedPrefix
from tools.okx_overnight.a1_pipeline import build
from tools.okx_overnight.a1_proof_reuse import AuthenticatedPrefix

SEMANTICS = ('tools/okx_overnight/a1_pipeline.py', 'tools/okx_overnight/a1_exact.py',
    'tools/okx_overnight/a1_db_prefix.py', 'collectors/okx/nonbook_archive.py',
    'collectors/okx/nonbook_input.py', 'collectors/okx/history_storage.py', 'collectors/okx/core_history.py')


class ReuseTests(unittest.TestCase):
    def fixture(self, root):
        from tests.test_okx_a1_db_prefix import PrefixTests
        artifact, original = PrefixTests().fixture(root)
        proof = root/'old-proof.json'
        previous = VerifiedPrefix(original, input_pin='a'*64, proof_path=proof,
            guard=lambda: None, charge=lambda n: None, fit=lambda p: None, copy_limit=16*1024**2)
        build([artifact], root/'old-proved', prefix='r', guard=lambda: None, recovery=previous)
        return artifact, original, proof

    def reuse(self, root, original, proof, *, fit=None):
        project = Path.cwd()
        return AuthenticatedPrefix(original, proof=proof, proof_sha256=sha(proof), input_pin='a'*64,
            semantic_pins={name: sha(project/name) for name in SEMANTICS}, source_root=project,
            proof_path=root/'new-proof.json', guard=lambda: None, charge=lambda n: None,
            fit=(lambda p: None) if fit is None else fit, copy_limit=16*1024**2)

    def test_exact_authentic_reuse_and_native_values(self):
        from tests.test_okx_overnight_a1_pipeline import A1PipelineTests
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); artifact, original, proof = self.fixture(root)
            before = sha(original); called = []
            recovery = self.reuse(root, original, proof, fit=called.append)
            result = build([artifact], root/'resumed', prefix='r', guard=lambda: None, recovery=recovery)
            self.assertEqual((result['source_rows'], result['rows'], result['recovered_prefix_rows']), (4, 4, 2))
            self.assertEqual(sha(original), before); self.assertEqual(len(called), 1)
            new = json.loads((root/'new-proof.json').read_bytes())
            self.assertFalse(new['new_db_full_row_comparison'])
            self.assertEqual(new['prior_prefix_proof_sha256'], sha(proof))
            self.assertEqual([r['trade_id'] for r in A1PipelineTests().values(root/'resumed', result)], ['1','2','3','4'])

    def test_same_count_changed_db_is_not_proof(self):
        import duckdb
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); artifact, original, proof = self.fixture(root)
            with duckdb.connect(str(original)) as db:
                db.execute("UPDATE events SET source_endpoint='corrupt' WHERE _ingest_ordinal=0")
                db.execute('CHECKPOINT')
            recovery = self.reuse(root, original, proof)
            with self.assertRaisesRegex(Exception, 'DB_WAL_BYTES_CHANGED'):
                build([artifact], root/'resumed', prefix='r', guard=lambda: None, recovery=recovery)
            self.assertFalse((root/'new-proof.json').exists())

    def test_changed_input_prefix_part_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); artifact, original, proof = self.fixture(root)
            report = json.loads((Path(artifact['root'])/'candidate.json').read_bytes())
            part = Path(artifact['root'])/report['parts'][0]['path']
            part.write_bytes(b'not the proved source')
            with self.assertRaises(Exception):
                build([artifact], root/'resumed', prefix='r', guard=lambda: None,
                    recovery=self.reuse(root, original, proof))
            self.assertFalse((root/'new-proof.json').exists())

    def test_durable_new_proof_but_fit_failure_never_appends(self):
        import duckdb
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); artifact, original, proof = self.fixture(root)
            def stop(p): raise ValueError('FIT_STOP')
            with self.assertRaisesRegex(ValueError, 'FIT_STOP'):
                build([artifact], root/'resumed', prefix='r', guard=lambda: None,
                    recovery=self.reuse(root, original, proof, fit=stop))
            self.assertTrue((root/'new-proof.json').exists())
            with duckdb.connect(str(root/'resumed/_scratch/reconciliation.duckdb'), read_only=True) as db:
                self.assertEqual(db.execute('SELECT count(*) FROM events').fetchone()[0], 2)

    def test_unknown_input_pin_or_semantics_cannot_reuse(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory); _, original, proof = self.fixture(root)
            for change in ('input', 'semantics', 'proof'):
                with self.subTest(change=change):
                    args = dict(proof=proof, proof_sha256=sha(proof), input_pin='a'*64,
                        semantic_pins={name: sha(Path.cwd()/name) for name in SEMANTICS}, source_root=Path.cwd(),
                        proof_path=root/'new-proof.json', guard=lambda: None, charge=lambda n: None,
                        fit=lambda p: None, copy_limit=16*1024**2)
                    if change == 'input': args['input_pin'] = 'c'*64
                    if change == 'proof': args['proof_sha256'] = 'c'*64
                    if change == 'semantics': args['semantic_pins'][SEMANTICS[0]] = 'c'*64
                    with self.assertRaises(Exception): AuthenticatedPrefix(original, **args)


if __name__ == '__main__': unittest.main()
