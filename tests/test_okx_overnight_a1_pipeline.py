"""Prepared actual Arrow/DuckDB parity fixtures; run only after N01 writer exits."""
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.nonbook_acceptance import prepare_release,_exact
from collectors.okx.history_storage import LEGACY_NUMERIC_PROFILE,NONBOOK_NUMERIC_PROFILE,numeric_row,schema
from collectors.okx.numeric_archive import sha
from tools.okx_overnight.a1_pipeline import build,exact_checker,promote_checked_table


class A1PipelineTests(unittest.TestCase):
    def test_checked_v2_promotion_reuses_arrow_buffers_without_decimal_reconstruction(self):
        import pyarrow as pa
        from tests.test_okx_overnight_a1_exact import A1ExactTests
        report,row=A1ExactTests().fixture();exact_checker(report)(row)
        table=pa.Table.from_pylist([row],schema=schema(NONBOOK_NUMERIC_PROFILE))
        promoted=promote_checked_table(table,NONBOOK_NUMERIC_PROFILE)
        self.assertIs(promoted,table)
        self.assertEqual(promoted.to_pylist(),[row])

    def test_checked_legacy_promotion_is_lossless_and_refuses_amount_overflow(self):
        import pyarrow as pa
        from tests.test_okx_overnight_a1_exact import A1ExactTests
        _,row=A1ExactTests().fixture()
        row['quantity']=Decimal('0.006035')
        table=pa.Table.from_pylist([numeric_row(row)],schema=schema())
        expected=pa.Table.from_pylist([numeric_row(row,numeric_profile=NONBOOK_NUMERIC_PROFILE)],
            schema=schema(NONBOOK_NUMERIC_PROFILE))
        self.assertTrue(promote_checked_table(table,LEGACY_NUMERIC_PROFILE).equals(expected,check_metadata=True))
        row['quantity']=Decimal('100000000000000')
        overflow=pa.Table.from_pylist([numeric_row(row)],schema=schema())
        with self.assertRaises(pa.ArrowInvalid):promote_checked_table(overflow,LEGACY_NUMERIC_PROFILE)

    def test_promotion_rejects_wrong_profile_metadata_and_unknown_schema(self):
        import pyarrow as pa
        table=pa.Table.from_pylist([],schema=schema(NONBOOK_NUMERIC_PROFILE))
        for changed,profile in ((table,'unknown'),(table,LEGACY_NUMERIC_PROFILE),
                (table.replace_schema_metadata({}),NONBOOK_NUMERIC_PROFILE)):
            with self.subTest(profile=profile),self.assertRaisesRegex(QualificationError,'PROMOTION_SOURCE_SCHEMA'):
                promote_checked_table(changed,profile)

    def artifact(self,root,name,rows):
        from tests.test_okx_nonbook_archive import NonbookArchiveTests
        helper=NonbookArchiveTests();folder=root/name;folder.mkdir()
        report,_,_=helper.run_fixture(folder,rows,encode_options=dict(numeric_profile=NONBOOK_NUMERIC_PROFILE,group_rows=2))
        return dict(root=folder/'candidate',report_sha256=sha(folder/'candidate/candidate.json')),report

    def values(self,root,report):
        import pyarrow.parquet as pq
        return [r for path in sorted((root/Path(report['index']['path']).parent).glob('part-*.parquet'))
            for r in pq.read_table(path).to_pylist()]

    def test_bulk_sort_exact_values_match_legacy_engine_and_source_checks(self):
        from tests.test_okx_nonbook_archive import NonbookArchiveTests
        helper=NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            first,report=self.artifact(root,'one',[helper.trade(trade='9007199254740994'),
                helper.trade(trade='9',size='0.0060349999999999996'),helper.trade(trade='9007199254740993'),helper.trade(trade='9',size='0.0060349999999999996')])
            expected=prepare_release([first],root/'legacy',prefix='r',guard=lambda:None)
            actual=build([first],root/'new',prefix='r',guard=lambda:None)
            self.assertEqual(self.values(root/'new',actual),self.values(root/'legacy',expected))
            self.assertEqual((actual['rows'],actual['same_value_duplicates']),(3,1))
            checker=exact_checker(report)
            for row in self.values(root/'new',actual):
                checker(row);_exact(row,report)
            self.assertEqual(self.values(root/'new',actual)[0]['quantity'],Decimal('0.0060349999999999996'))

    def test_conflicts_are_not_overwritten_by_sql_sort(self):
        from tests.test_okx_nonbook_archive import NonbookArchiveTests
        helper=NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);first,_=self.artifact(root,'one',[helper.trade()])
            second,_=self.artifact(root,'two',[helper.trade(price='2600')])
            with self.assertRaisesRegex(QualificationError,'CONFLICTING_REVISION'):
                build([first,second],root/'bad',prefix='r',guard=lambda:None)
            self.assertFalse((root/'bad/r/candidate.json').exists())

    def test_arrow_reuse_still_revalidates_every_original_row(self):
        from unittest.mock import patch
        from tests.test_okx_nonbook_archive import NonbookArchiveTests
        helper=NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifact,_=self.artifact(root,'one',
                [helper.trade(trade=str(n+1)) for n in range(5)])
            checked=[]
            def factory(report):
                native=exact_checker(report)
                def check(row):
                    checked.append(row['trade_id']);native(row)
                return check
            with patch('tools.okx_overnight.a1_pipeline.exact_checker',side_effect=factory):
                result=build([artifact],root/'new',prefix='r',guard=lambda:None)
            self.assertEqual(checked,['1','2','3','4','5'])
            self.assertEqual(result['source_rows'],5)

    def test_pilot_keeps_original_receipt_and_never_writes_candidate(self):
        from tests.test_okx_nonbook_archive import NonbookArchiveTests
        helper=NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifact,report=self.artifact(root,'one',[helper.trade(trade=str(n+1)) for n in range(4)])
            result=build([artifact],root/'pilot',prefix='r',guard=lambda:None,
                measurement_parts={(artifact['report_sha256'],report['parts'][0]['path'])})
            self.assertEqual(result['status'],'MEASUREMENT_ONLY_NOT_ACCEPTANCE')
            self.assertEqual(result['source_part_read_bytes'],3*report['parts'][0]['bytes'])
            self.assertGreaterEqual(result['read_charged_bytes'],result['source_part_read_bytes'])
            self.assertEqual(result['rows'],2);self.assertFalse((root/'pilot/r/candidate.json').exists())
            self.assertEqual(sha(artifact['root']/'candidate.json'),artifact['report_sha256'])
            self.assertFalse(result['source_proof_verified']);self.assertFalse(result['consumer_released'])

    def test_read_cap_and_part_mutation_refuse(self):
        from tests.test_okx_nonbook_archive import NonbookArchiveTests
        helper=NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifact,report=self.artifact(root,'one',[helper.trade()])
            with self.assertRaisesRegex(QualificationError,'READ_CAP'):
                build([artifact],root/'small',prefix='r',guard=lambda:None,read_cap=1)
            path=artifact['root']/report['parts'][0]['path'];path.write_bytes(path.read_bytes()+b'x')
            with self.assertRaises(QualificationError):build([artifact],root/'bad',prefix='r',guard=lambda:None)


if __name__=='__main__':unittest.main()
