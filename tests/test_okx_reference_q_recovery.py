import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest, collect
from collectors.okx.numeric_archive import sha
from collectors.okx.reference_q_recovery import DEBIT, NumericPages, remaining_pages
from tests.test_okx_reference_q import Client


class RecoveryTests(unittest.TestCase):
    def test_remaining_quota_is_not_reset(self):
        self.assertEqual(remaining_pages(433, {'pages': [None]*305}), 128)
        self.assertEqual(600-DEBIT['attempts'], 294)
        self.assertEqual(240-DEBIT['cpu_seconds'], 222)
        self.assertEqual(900-DEBIT['wall_seconds'], 590)
        with self.assertRaises(QualificationError):
            remaining_pages(2, {'pages': [None]*3})

    def setup(self, root):
        request = HistoryRequest('index', 'ETH-USD', 60000, 240000)
        def row(ts):
            return [str(ts),'100','101','99','100.125','1']
        client = Client([[row(180000)], [row(120000),row(60000)]])
        state = collect(client,request,root/'source',observed_clock=lambda: 300000,
                        guard=lambda: None,max_pages=1)
        return request,client,state

    def test_old_page_numeric_before_new_capture_and_incremental_no_rewrite(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder);request,client,state = self.setup(root)
            sink = NumericPages(root/'source',root/'numeric',lambda: None)
            result = sink.drain(state)
            self.assertEqual(result['rows'],1)
            first = Path(result['parts'][0]['path']); before = (first.stat().st_ino,sha(first))
            state = collect(client,request,root/'source',observed_clock=lambda: 300001,
                            guard=lambda: None,max_pages=1)
            result = sink.drain(state)
            self.assertEqual((result['rows'],len(result['parts']),len(result['source_pages'])),(3,2,2))
            self.assertEqual((first.stat().st_ino,sha(first)),before)
            sink.drain(state)  # Re-observe same checkpoint: zero duplicate writes.
            self.assertEqual((first.stat().st_ino,sha(first)),before)
            self.assertEqual(len(list((root/'numeric').glob('*.parquet'))),2)
            self.assertEqual(json.loads((root/'numeric/result.json').read_text())['rows'],3)

    def test_changed_source_or_prefix_rejects_without_overwrite(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder);_,_,state = self.setup(root)
            source = root/'source/page-000000.json';source.write_bytes(source.read_bytes()+b' ')
            sink = NumericPages(root/'source',root/'numeric',lambda: None)
            with self.assertRaises(QualificationError):
                sink.drain(state)
            self.assertFalse(list((root/'numeric').glob('*.parquet')))

    def test_existing_unreceipted_part_is_retained_not_trusted(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder);_,_,state = self.setup(root)
            sink = NumericPages(root/'source',root/'numeric',lambda: None)
            old = root/'numeric/page-000000.parquet';old.write_bytes(b'partial evidence')
            with self.assertRaises(QualificationError):
                sink.drain(state)
            self.assertEqual(old.read_bytes(),b'partial evidence')

    def test_empty_source_keeps_unresolved_status_no_fake_part(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder);request = HistoryRequest('index','ETH-USD',60000,240000)
            state = collect(Client([[]]),request,root/'source',observed_clock=lambda: 300000,
                            guard=lambda: None,max_pages=1)
            sink = NumericPages(root/'source',root/'numeric',lambda: None)
            result = sink.drain(state)
            self.assertEqual(result['rows'],0)
            self.assertEqual(result['acquisition_status'],'SOURCE_EMPTY_UNRESOLVED')
            self.assertFalse(list((root/'numeric').glob('*.parquet')))


if __name__=='__main__':
    unittest.main()
