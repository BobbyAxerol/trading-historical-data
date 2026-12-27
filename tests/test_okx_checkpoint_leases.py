import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.checkpoint_orchestration import metadata_pin,pause_guard,CheckpointPause
from collectors.okx.numeric_archive import ArchiveError,atomic_json


class CheckpointLeaseTests(unittest.TestCase):
    def fixture(self):
        audit=json.dumps(dict(status='pass',errors=[])).encode()
        before=dict(updated_at='old',datasets=[dict(dataset_id='binance_daily_matrix',
            audit_sha256='old',schema='unchanged'),dict(dataset_id='other',schema='unchanged')],
            release_id='unchanged')
        after=copy.deepcopy(before);after['updated_at']='new'
        after['datasets'][0]['audit_sha256']=hashlib.sha256(audit).hexdigest()
        return before,after,audit
    def test_only_two_known_metadata_changes_allowed(self):
        before,after,audit=self.fixture()
        current=json.dumps(after).encode()
        self.assertEqual(metadata_pin(json.dumps(before).encode(),current,audit),hashlib.sha256(current).hexdigest())
    def test_schema_release_and_other_dataset_changes_rejected(self):
        before,after,audit=self.fixture()
        for field in ('release','schema','new_dataset'):
            bad=copy.deepcopy(after)
            if field=='release':bad['release_id']='different'
            elif field=='schema':bad['datasets'][1]['schema']='different'
            else:bad['datasets'].append(dict(dataset_id='new'))
            with self.assertRaises(ArchiveError):metadata_pin(json.dumps(before).encode(),json.dumps(bad).encode(),audit)
    def test_failed_or_tampered_audit_never_repins(self):
        before,after,audit=self.fixture()
        for proof in (b'tampered',json.dumps(dict(status='fail',errors=['bad'])).encode()):
            with self.assertRaises((ArchiveError,ValueError)):
                metadata_pin(json.dumps(before).encode(),json.dumps(after).encode(),proof)
    def test_exact_cooperative_pause_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);packet=dict(checkpoint_orchestration_sha256='exact')
            pause_guard(p,packet)
            atomic_json(p/'checkpoint-pause.request.json',dict(reason='OWNER_REQUESTED',grant_sha256='exact'))
            with self.assertRaises(CheckpointPause):pause_guard(p,packet)
    def test_invalid_pause_never_becomes_scheduled_success(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp);atomic_json(p/'checkpoint-pause.request.json',dict(reason='OWNER_REQUESTED',grant_sha256='wrong'))
            with self.assertRaises(ArchiveError):pause_guard(p,dict(checkpoint_orchestration_sha256='exact'))
    def test_native_normalizer_profile_and_reader_remain_frozen(self):
        import ast
        source=Path(__file__).resolve().parents[1]/'collectors/okx/derivative_batch.py'
        tree=ast.parse(source.read_text());run=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='run_batch')
        text=ast.unparse(run)
        self.assertIn('newly_committed',text);self.assertIn('CheckpointLeaseYield',text)
        self.assertLess(text.index('ledger.commit('),text.index("raise CheckpointLeaseYield"))


if __name__=='__main__':unittest.main()
