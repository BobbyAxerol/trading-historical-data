"""Native fixture gate: use normal primus-build, never bypass a busy slot.

Generated payloads only. These tests are NOT original-source/global/lifecycle
acceptance, even when the real Arrow readback passes.
"""
from copy import deepcopy
from pathlib import Path
import tempfile
import unittest

from collectors.okx.venue_canonical_writer import write_batch
from collectors.okx.venue_page_acceptance import request_binding
from tests.test_okx_venue_canonical_writer import fixture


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


if __name__ == '__main__':unittest.main()
