"""Matching admitted native/slot ONLY. Generated data, not exchange evidence."""
import hashlib
from pathlib import Path
import tempfile
import unittest
import pyarrow.parquet as pq

from tools.okx_overnight import f_finish_f4_canonical as c
from loaders.okx_venue import expected_schema
from tests.test_okx_finish_f4_canonical import tail


class NativeCanonicalTailTests(unittest.TestCase):
    def test_actual_minute_daily18_and_full_metrics24_same_fd_readback(self):
        for kind,scale in (('minute',24),('daily',18),('open_interest',24)):
            with self.subTest(kind=kind),tempfile.TemporaryDirectory() as directory:
                root=Path(directory).resolve();(root/'tail').mkdir();windows,rows=tail(kind);charges=[]
                value=c.write_tail(root,'tail/part-00000000.parquet',windows,rows,
                    guard=lambda:None,charge=lambda *args:charges.append(args))
                path=root/value['relative_path'];actual=pq.read_table(path)
                self.assertEqual(actual.to_pylist(),rows)
                self.assertTrue(actual.schema.equals(expected_schema('metrics' if kind=='open_interest' else 'bars',scale),
                    check_metadata=True))
                self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(),value['sha256'])
                self.assertEqual(value['old_rows_rewritten'],0);self.assertFalse(value['consumer_released'])
                self.assertTrue(any(key=='output_bytes' and size>0 for key,size in charges))

    def test_second_write_never_overwrites_first_native_or_changes_hash(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory).resolve();(root/'tail').mkdir();windows,rows=tail('daily')
            kwargs=dict(guard=lambda:None,charge=lambda *a:None)
            c.write_tail(root,'tail/part-00000000.parquet',windows,rows,**kwargs)
            path=root/'tail/part-00000000.parquet';before=path.read_bytes()
            with self.assertRaises(FileExistsError):c.write_tail(root,'tail/part-00000000.parquet',windows,rows,**kwargs)
            self.assertEqual(path.read_bytes(),before)

    def test_symbolic_parent_refuses_without_writing_target(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory).resolve();(root/'outside').mkdir();(root/'tail').symlink_to(root/'outside',target_is_directory=True)
            windows,rows=tail('open_interest')
            with self.assertRaises(OSError):c.write_tail(root,'tail/part-00000000.parquet',windows,rows,
                guard=lambda:None,charge=lambda *a:None)
            self.assertEqual(list((root/'outside').iterdir()),[])


if __name__=='__main__':unittest.main()
