"""Matching-codec generated oracle fixtures; no original payload or runtime."""
from copy import deepcopy
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight.a1_digest_measurement import PreparedIncoming,measure


class PreparedIncomingTests(unittest.TestCase):
    def table(self):
        import pyarrow as pa
        from collectors.okx.history_storage import schema,NONBOOK_NUMERIC_PROFILE
        from tests.test_okx_overnight_a1_exact import A1ExactTests
        report,row=A1ExactTests().fixture()
        return report,pa.Table.from_pylist([row],schema=schema(NONBOOK_NUMERIC_PROFILE))

    def test_exact_reference_all_columns_across_groups_and_ordinals(self):
        from tools.okx_overnight.a1_normalization import incoming
        report,table=self.table();compiled=PreparedIncoming(report);calls=[]
        for ordinal in (0,1,4096,9007199254740993):
            prepared=compiled(table,ordinal,lambda:calls.append('guard'))
            self.assertTrue(prepared.equals(incoming(table,report,ordinal,lambda:None),check_metadata=True))
        self.assertEqual(len(calls),4)

    def test_every_source_row_still_checked_after_template_exists(self):
        import pyarrow as pa
        report,table=self.table();compiled=PreparedIncoming(report)
        compiled(table,0,lambda:None)
        changed=table.to_pylist();changed[0]['quantity']+=1
        bad=pa.Table.from_pylist(changed,schema=table.schema)
        with self.assertRaisesRegex(QualificationError,'EXACT_SOURCE_ROW'):
            compiled(bad,1,lambda:None)

    def test_wrong_schema_bad_ordinal_empty_and_guard_failure_stop(self):
        report,table=self.table();compiled=PreparedIncoming(report)
        for ordinal in (-1,True,1.5):
            with self.assertRaises(QualificationError):compiled(table,ordinal,lambda:None)
        with self.assertRaises(QualificationError):compiled(table.slice(0,0),0,lambda:None)
        with self.assertRaises(QualificationError):compiled(table.replace_schema_metadata({}),0,lambda:None)
        def stop():raise TimeoutError('fixture')
        with self.assertRaises(TimeoutError):compiled(table,0,stop)

    def artifact(self,root):
        from tests.test_okx_a1_normalization import NormalizationTests
        return NormalizationTests().artifact(root)

    def test_whole_part_parity_writes_no_database_or_new_payload(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifact,report=self.artifact(root)
            before=set(root.rglob('*'));charges=[]
            ref=report['parts'][0]
            result=measure(dict(artifact=artifact,part=ref),guard=lambda:None,charge=charges.append)
            self.assertEqual(result['rows'],ref['rows'])
            self.assertTrue(result['all_output_columns_compared'])
            self.assertTrue(result['original_exact_checker_on_every_row'])
            self.assertFalse(result['source_accepted']);self.assertFalse(result['db_opened'])
            self.assertFalse(result['payload_written']);self.assertTrue(charges)
            self.assertEqual(set(root.rglob('*')),before)

    def test_part_row_hash_or_receipt_mutation_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);artifact,report=self.artifact(root)
            item=dict(artifact=artifact,part=report['parts'][0])
            for key,value in [('rows',1),('sha256','0'*64),('bytes',1)]:
                changed=deepcopy(item);changed['part'][key]=value
                with self.assertRaises(QualificationError):measure(changed,guard=lambda:None,charge=lambda n:None)
            changed=deepcopy(item);changed['artifact']['report_sha256']='0'*64
            with self.assertRaises(QualificationError):measure(changed,guard=lambda:None,charge=lambda n:None)

    def test_compact_selector_uses_full_pinned_batched_receipt_not_projection(self):
        from tests import test_okx_nonbook_input as batch_fixture
        from tests import test_okx_nonbook_archive as archive_fixture
        from collectors.okx.numeric_archive import sha
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);helper=archive_fixture.NonbookArchiveTests()
            artifact,report,_=batch_fixture.VersionedInputTests().batch(root,
                [helper.trade(trade=str(n+1)) for n in range(7)],group_rows=2)
            full=report['parts'][0];compact={k:full[k] for k in ('path','sha256','bytes','rows')}
            self.assertNotIn('row_group_rows',compact);self.assertGreater(full['row_groups'],1)
            before=set(root.rglob('*'));pin=sha(artifact['root']/'candidate.json')
            actual=measure(dict(artifact=artifact,part=compact),guard=lambda:None,charge=lambda n:None)
            self.assertEqual((actual['rows'],actual['batches']),(7,4))
            self.assertEqual(actual['part'],compact);self.assertTrue(actual['all_output_columns_compared'])
            self.assertEqual(sha(artifact['root']/'candidate.json'),pin)
            self.assertEqual(set(root.rglob('*')),before)
