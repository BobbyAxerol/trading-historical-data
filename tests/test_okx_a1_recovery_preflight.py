"""Tiny synthetic metadata fixtures; no actual payload/DB/container access."""
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from tests import test_okx_overnight_a1_inventory as fixtures
from tools.okx_overnight import a1_inventory as inv
from tools.okx_overnight.a1_recovery_preflight import MetadataBudget, retained_inputs, recovery_accounting


class RecoveryTests(unittest.TestCase):
    def fixture(self, root):
        original, result, ready = fixtures.A1InventoryTests().fixture(root)
        bound = inv.bind(root, original, result, ready, guard=lambda: None)
        return bound, result

    def audit(self, root, bound, cp, **kwargs):
        return retained_inputs(root, bound, cp, budget=MetadataBudget(), guard=lambda: None, **kwargs)

    def test_full248_metadata_match_does_not_accept_payload_or_prefix(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); bound, cp = self.fixture(root)
            before = copy.deepcopy(bound)
            report = self.audit(root, bound, cp)
            self.assertEqual((report['files'], report['parts'], report['rows']), (248, 248, 496))
            self.assertEqual(report['receipts_sha256_verified'], 248)
            self.assertEqual(report['payload_read_bytes'], 0)
            self.assertFalse(report['payload_sha256_verified'])
            self.assertFalse(report['database_prefix_verified'])
            self.assertFalse(report['database_opened'])
            self.assertFalse(report['acceptance_pass'])
            self.assertEqual(bound, before)

    def test_checkpoint_binding_or_order_change_fails(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); bound, cp = self.fixture(root)
            cp['files'][0], cp['files'][1] = cp['files'][1], cp['files'][0]
            with self.assertRaisesRegex(QualificationError, 'CHECKPOINT_BINDING'):
                self.audit(root, bound, cp)

    def test_missing_or_duplicate_artifact_fails_before_open(self):
        for bound, cp in ((dict(artifacts=[]), dict(files=[])),
                         (dict(artifacts=[dict(relative='same')]*248),
                          dict(files=[dict(logical_file_key=str(n)) for n in range(248)]))):
            with self.assertRaisesRegex(QualificationError, 'EXACT248'):
                self.audit(Path('/tmp').resolve(), bound, cp)

    def test_raw_and_ledger_identity_changes_fail(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); bound, cp = self.fixture(root)
            for field in ('raw_signature', 'ledger_signature'):
                changed = copy.deepcopy(bound)
                changed['artifacts'][0][field][1] += 1
                with self.assertRaisesRegex(QualificationError, 'RAW_LEDGER_IDENTITY'):
                    self.audit(root, changed, cp)

    def test_missing_or_size_changed_part_fails(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); bound, cp = self.fixture(root)
            path = root/bound['artifacts'][0]['relative']/'part-00000.parquet'
            path.write_bytes(b'changed')
            with self.assertRaisesRegex(QualificationError, 'PART_SIZE_DEVICE'):
                self.audit(root, bound, cp)
            path.unlink()
            with self.assertRaisesRegex(QualificationError, 'PHYSICAL_FILE'):
                self.audit(root, bound, cp)

    def test_same_size_modified_part_is_explicitly_not_payload_verification(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); bound, cp = self.fixture(root)
            (root/bound['artifacts'][0]['relative']/'part-00000.parquet').write_bytes(b'BAD')
            result = self.audit(root, bound, cp)
            self.assertFalse(result['payload_sha256_verified'])
            self.assertIn('SIZE_DEVICE_ONLY', result['part_checks'])

    def test_part_symlink_and_traversal_fail(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); bound, cp = self.fixture(root)
            path = root/bound['artifacts'][0]['relative']/'part-00000.parquet'
            path.unlink(); path.symlink_to(root/'download')
            with self.assertRaisesRegex(QualificationError, 'PHYSICAL_FILE'):
                self.audit(root, bound, cp)
            bound['artifacts'][0]['relative'] = cp['files'][0]['candidate_relative'] = '../escape'
            with self.assertRaisesRegex(QualificationError, 'RELATIVE_PATH'):
                self.audit(root, bound, cp)

    def test_changed_receipt_fails_before_parse_and_hash(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder); bound, cp = self.fixture(root)
            receipt = root/bound['artifacts'][0]['relative']/'candidate.json'
            receipt.write_text('{}')
            with self.assertRaisesRegex(QualificationError, 'RECEIPT_IDENTITY'):
                self.audit(root, bound, cp)

    def test_metadata_budget_is_pre_reserved_no_refund_and_pin_required(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'receipt.json'; path.write_bytes(b'{"ok":true}')
            budget = MetadataBudget(100)
            with self.assertRaisesRegex(QualificationError, 'METADATA_HASH'):
                budget.read(path, pin='a'*64)
            self.assertEqual(budget.reserved, path.stat().st_size+1)
            self.assertEqual(budget.observed, path.stat().st_size)
            small = MetadataBudget(1)
            with self.assertRaisesRegex(QualificationError, 'METADATA_CAP'):
                small.read(path)
            self.assertEqual(small.observed, 0)
            self.assertEqual(budget.read(path, pin=hashlib.sha256(path.read_bytes()).hexdigest())[0], dict(ok=True))

    def test_metadata_rejects_duplicate_nonfinite_and_symlink(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)/'receipt.json'
            for raw in (b'{"x":1,"x":2}', b'{"x":NaN}'):
                path.write_bytes(raw)
                with self.assertRaises(QualificationError): MetadataBudget().read(path)
            link = Path(folder)/'link.json'; link.symlink_to(path)
            with self.assertRaisesRegex(QualificationError, 'PHYSICAL_METADATA'):
                MetadataBudget().read(link)

    def test_stale_within_caps_and_positive_headroom_never_grant_start(self):
        before = dict(controller=dict(process_tree_cpu_seconds=56.633722,
            process_io=dict(rchar=538036277)), cpu_seconds_charged=10843.050663,
            read_bytes_charged=223616157541, within_caps=True)
        original = copy.deepcopy(before)
        result = recovery_accounting(before, additional_read_bytes=100, additional_cpu_seconds=1)
        self.assertEqual(result['read_bytes_charged_at_least'], 223617323006)
        self.assertGreater(result['read_headroom_upper_bound_bytes'], 0)
        self.assertEqual(result['provable_remaining_read_budget_bytes'], 0)
        self.assertFalse(result['new_worker_admissible'])
        self.assertFalse(result['accounting_settled_for_resume'])
        self.assertFalse(result['quota_changed'])
        self.assertEqual(before, original)


if __name__ == '__main__': unittest.main()
