"""Actual-codec normalization parity, not synthetic full-store acceptance."""
import copy
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.numeric_archive import sha
from tools.okx_overnight.a1_normalization import incoming, measure


class NormalizationTests(unittest.TestCase):
    def artifact(self, root):
        from tests.test_okx_overnight_a1_pipeline import A1PipelineTests
        from tests.test_okx_nonbook_archive import NonbookArchiveTests
        helper = NonbookArchiveTests()
        return A1PipelineTests().artifact(root, 'one', [helper.trade(trade=str(n+1)) for n in range(5)])

    def test_incoming_matches_unchanged_pipeline_including_ordinals(self):
        import pyarrow.parquet as pq
        from collectors.okx.nonbook_input import groups
        from tools.okx_overnight.a1_pipeline import build
        with tempfile.TemporaryDirectory() as name:
            root = Path(name); artifact, report = self.artifact(root); captured = []
            class Receiver:
                count = 0
                def prepare(self, *_): pass
                def open(self, *_): pass
                def consume(self, db, table, ordinal):
                    if not captured:
                        db.register('_empty_fixture', table.slice(0, 0))
                        db.execute('CREATE TABLE events AS SELECT * FROM _empty_fixture')
                        db.unregister('_empty_fixture')
                    captured.append(table); return False
                def finish(self): pass
            build([artifact], root/'out', prefix='r', guard=lambda: None, recovery=Receiver())
            compared = []; ordinal = 0
            for ref in report['parts']:
                with pq.ParquetFile(artifact['root']/ref['path']) as part:
                    for table in groups(report, part, ref, numeric_profile=report['numeric_profile']):
                        result = incoming(table, report, ordinal, lambda: None)
                        compared.append(result); ordinal += result.num_rows
            self.assertEqual(len(compared), len(captured)); self.assertEqual(ordinal, 5)
            for left, right in zip(compared, captured):
                self.assertTrue(left.equals(right, check_metadata=True))

    def test_measure_whole_file_keeps_source_and_writes_no_database(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name); artifact, report = self.artifact(root)
            ref = report['parts'][0]; charged = []
            item = dict(artifact=artifact, part={k: ref[k] for k in ('path','sha256','bytes','rows')})
            result = measure(item, guard=lambda: None, charge=charged.append)
            self.assertEqual(result['rows'], ref['rows']); self.assertFalse(result['db_opened'])
            self.assertEqual(result['inserted_rows'], 0); self.assertFalse(result['source_accepted'])
            self.assertEqual(sha(artifact['root']/'candidate.json'), artifact['report_sha256'])
            self.assertFalse(list(root.rglob('*.duckdb')))

    def test_wrong_part_or_hash_refused_before_rows(self):
        with tempfile.TemporaryDirectory() as name:
            root = Path(name); artifact, report = self.artifact(root); ref = report['parts'][0]
            item = dict(artifact=artifact, part={k: ref[k] for k in ('path','sha256','bytes','rows')})
            for key, value in [('rows', ref['rows']+1), ('sha256', '0'*64)]:
                changed = copy.deepcopy(item); changed['part'][key] = value
                with self.assertRaisesRegex(QualificationError, 'EXACT_WHOLE_PART'):
                    measure(changed, guard=lambda: None, charge=lambda _: None)

    def test_bad_original_row_is_not_skipped_by_arrow_reuse(self):
        import pyarrow as pa
        from collectors.okx.history_storage import schema, NONBOOK_NUMERIC_PROFILE
        from tests.test_okx_overnight_a1_exact import A1ExactTests
        report, row = A1ExactTests().fixture(); row['capacity_observed'] = True
        table = pa.Table.from_pylist([row], schema=schema(NONBOOK_NUMERIC_PROFILE))
        with self.assertRaisesRegex(QualificationError, 'ROW_PROVENANCE'):
            incoming(table, report, 0, lambda: None)

    def test_bad_ordinal_refused(self):
        with self.assertRaisesRegex(QualificationError, 'START_ORDINAL'):
            incoming(None, {}, -1, lambda: None)


if __name__ == '__main__': unittest.main()
