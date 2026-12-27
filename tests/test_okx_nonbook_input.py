"""Real-codec mixed transport regression, never a live-store audit."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from collectors.okx.catalog import QualificationError
from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE, schema
from collectors.okx.nonbook_archive import verify_completed
from collectors.okx.nonbook_batch import encode_zip
from collectors.okx.nonbook_input import (BATCH_STATUS, BATCH_TRANSPORT, groups,
    layout, measurement_key, validate_ref)
from collectors.okx.numeric_archive import sha
from tests.test_okx_nonbook_archive import NonbookArchiveTests, TRADE, STAMP, OBSERVED
from tools.okx_overnight.a1_pipeline import build

MIB = 1024**2


class VersionedInputTests(unittest.TestCase):
    def batch(self, root, rows, *, group_rows=2):
        raw, item = NonbookArchiveTests().source(root, rows)
        report = encode_zip(raw, item, root/'batch', TRADE, start_ms=STAMP,
            end_ms=STAMP+60000, observed_ms=OBSERVED, guard=lambda:None,
            output_cap=32*MIB, ledger_cap_bytes=4*MIB, group_rows=group_rows)
        return dict(root=root/'batch', report_sha256=sha(root/'batch/candidate.json')), report, raw

    def test_mixed_legacy_and_batch_exact_dedupe_and_canonical_bounds(self):
        import pyarrow.parquet as pq
        helper = NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder); left=root/'old';left.mkdir(); right=root/'new';right.mkdir()
            old,_,_=helper.run_fixture(left,[helper.trade(trade='9007199254740993',size='0.0060349999999999996')],
                encode_options=dict(numeric_profile=NONBOOK_NUMERIC_PROFILE))
            legacy=dict(root=left/'candidate',report_sha256=sha(left/'candidate/candidate.json'))
            batch,report,raw=self.batch(right,[helper.trade(trade=str(n+1)) for n in range(7)]
                +[helper.trade(trade='9007199254740993',size='0.0060349999999999996')])
            pins=(legacy['report_sha256'],batch['report_sha256'])
            out=build([legacy,batch],root/'out',prefix='r',guard=lambda:None)
            self.assertEqual((out['source_rows'],out['rows'],out['same_value_duplicates']),(9,8,1))
            self.assertEqual(pins,(sha(legacy['root']/'candidate.json'),sha(batch['root']/'candidate.json')))
            self.assertEqual(verify_completed(batch['root'],raw,expected_report_sha256=batch['report_sha256'],
                guard=lambda:None),json.loads(json.dumps(report)))
            for path in (root/'out/r').glob('part-*.parquet'):
                with pq.ParquetFile(path) as reader:
                    self.assertEqual(reader.num_row_groups,1)
                    self.assertLessEqual(reader.metadata.num_rows,4096)
            self.assertFalse(out['consumer_released'])

    def test_shard_larger_than_4096_read_one_group_at_a_time(self):
        import pyarrow.parquet as pq
        helper=NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            artifact,report,_=self.batch(root,[helper.trade(trade=str(n+1)) for n in range(4097)],group_rows=512)
            ref=report['parts'][0];self.assertGreater(ref['rows'],4096)
            with pq.ParquetFile(artifact['root']/ref['path']) as reader:
                proxy=Mock(wraps=reader)
                proxy.schema_arrow=reader.schema_arrow;proxy.metadata=reader.metadata
                proxy.num_row_groups=reader.num_row_groups
                self.assertEqual(sum(t.num_rows for t in groups(report,proxy,ref,
                    numeric_profile=NONBOOK_NUMERIC_PROFILE)),4097)
                proxy.read.assert_not_called()
                self.assertEqual(proxy.read_row_group.call_count,ref['row_groups'])

    def test_pilot_group_only_and_original_receipt_immutable(self):
        helper=NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifact,report,_=self.batch(root,[helper.trade(trade=str(n+1)) for n in range(7)])
            ref=dict(report['parts'][0],row_group=1)
            result=build([artifact],root/'pilot',prefix='r',guard=lambda:None,
                measurement_parts={measurement_key(artifact['report_sha256'],ref)})
            self.assertEqual(result['source_rows'],2)
            self.assertEqual(result['status'],'MEASUREMENT_ONLY_NOT_ACCEPTANCE')
            self.assertFalse((root/'pilot/r/candidate.json').exists())
            self.assertEqual(sha(artifact['root']/'candidate.json'),artifact['report_sha256'])

    def test_batch_group_count_bounded_even_with_tiny_groups(self):
        helper=NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            _,report,_=self.batch(Path(folder),[helper.trade(trade=str(n+1)) for n in range(257)],group_rows=1)
            self.assertEqual([p['row_groups'] for p in report['parts']],[128,128,1])

    def test_disguised_unknown_or_missing_transport_rejected(self):
        report=dict(status=BATCH_STATUS,transport_profile=BATCH_TRANSPORT,numeric_profile=NONBOOK_NUMERIC_PROFILE)
        self.assertEqual(layout(report),(65536,128,'selected_rows'))
        for changed in (dict(report,status='ZIP_EOF_EXACT_NUMERIC_PRIVATE_CANDIDATE'),
                dict(report,transport_profile=None),dict(report,status='OTHER'),
                dict(report,numeric_profile='legacy')):
            with self.subTest(changed=changed),self.assertRaises(QualificationError):layout(changed)

    def test_footer_bound_checked_before_allocation(self):
        report=dict(status=BATCH_STATUS,transport_profile=BATCH_TRANSPORT,numeric_profile=NONBOOK_NUMERIC_PROFILE)
        ref=dict(rows=2,bytes=100,row_groups=2,row_group_rows=[1,1])
        reader=Mock(schema_arrow=schema(NONBOOK_NUMERIC_PROFILE),num_row_groups=2)
        reader.metadata.num_rows=2
        reader.metadata.row_group.side_effect=[Mock(num_rows=1,total_byte_size=100),
            Mock(num_rows=1,total_byte_size=8*MIB+1)]
        with self.assertRaisesRegex(QualificationError,'FOOTER_BOUND'):
            next(groups(report,reader,ref,numeric_profile=NONBOOK_NUMERIC_PROFILE,selected=0))
        reader.read_row_group.assert_not_called()

    def test_invalid_group_counts_are_not_old_transport_success(self):
        report=dict(status=BATCH_STATUS,transport_profile=BATCH_TRANSPORT,numeric_profile=NONBOOK_NUMERIC_PROFILE)
        base=dict(rows=2,bytes=100,row_groups=2,row_group_rows=[1,1])
        for changes in (dict(row_group_rows=[2]),dict(row_groups=True),dict(rows=65537),dict(row_group_rows=[0,2]),
                dict(row_group_rows=[4097,1]),dict(bytes=16*MIB+1)):
            with self.subTest(changes=changes),self.assertRaises(QualificationError):validate_ref(report,dict(base,**changes))

    def test_mixed_conflict_fails_and_does_not_publish(self):
        helper=NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);left=root/'a';left.mkdir();right=root/'b';right.mkdir()
            first,_,_=helper.run_fixture(left,[helper.trade()],encode_options=dict(numeric_profile=NONBOOK_NUMERIC_PROFILE))
            artifact,_report,_raw=self.batch(right,[helper.trade(price='2600')])
            old=dict(root=left/'candidate',report_sha256=sha(left/'candidate/candidate.json'))
            with self.assertRaisesRegex(QualificationError,'CONFLICTING_REVISION'):
                build([old,artifact],root/'bad',prefix='r',guard=lambda:None)
            self.assertFalse((root/'bad/r/candidate.json').exists())

    def test_ambiguous_or_out_of_range_pilot_selector_fails(self):
        helper=NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifact,report,_=self.batch(root,[helper.trade()])
            key=(artifact['report_sha256'],report['parts'][0]['path'])
            for n,selectors in enumerate(({key,(*key,0)},{(*key,2)})):
                with self.subTest(selectors=selectors),self.assertRaises(QualificationError):
                    build([artifact],root/f'bad{n}',prefix='r',guard=lambda:None,measurement_parts=selectors)


if __name__=='__main__':unittest.main()
