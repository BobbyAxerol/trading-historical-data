"""Exact source-lexeme regression; synthetic publication, no live-store access."""
from decimal import Decimal, localcontext
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.history_storage import (
    LEGACY_NUMERIC_PROFILE as V1, NONBOOK_NUMERIC_PROFILE as V2, numeric_row, schema,
)
from collectors.okx.nonbook_acceptance import prepare_release
from collectors.okx.numeric_archive import sha
from loaders.okx_nonbook import OkxNonbookHistory
from tests import test_okx_nonbook_archive as archive_fixture

EXACT_SIZE = '0.0060349999999999996'


class NonbookPrecisionTests(unittest.TestCase):
    def test_source_size_is_exact_not_cleaned_as_float_artifact(self):
        with self.assertRaises(QualificationError):
            numeric_row(dict(quantity=EXACT_SIZE))
        self.assertEqual(numeric_row(dict(quantity=EXACT_SIZE), numeric_profile=V2)['quantity'],
                         Decimal(EXACT_SIZE))
        self.assertNotEqual(Decimal(EXACT_SIZE), Decimal('0.006035'))
        for field in ('quantity', 'volume', 'volume_ccy', 'volume_quote'):
            with self.subTest(field=field):
                self.assertEqual(numeric_row({field: '1e-24'}, numeric_profile=V2)[field], Decimal('1e-24'))

    def test_default_legacy_schema_and_price_rate_limits_unchanged(self):
        self.assertEqual(schema(), schema(V1))
        self.assertEqual(schema().metadata[b'exact_numeric'], V1.encode())
        self.assertEqual(schema().field('quantity').type.scale, 18)
        self.assertEqual(schema(V2).field('quantity').type.scale, 24)
        self.assertEqual(schema(V2).field('price').type.scale, 18)
        self.assertEqual(schema(V2).field('native_rate').type.scale, 24)
        self.assertEqual(schema(V2).metadata[b'contract'], b'hmd-okx-nonbook-history-v1')
        self.assertTrue(all(f.type.precision == 38 for f in schema(V2) if str(f.type).startswith('decimal')))

    def test_no_silent_rescale_overflow_float_or_unknown_profile(self):
        for value in ('1e-25', '1e14', 'NaN', 'Infinity', '1e1000', 0.006035, True):
            with self.subTest(value=value), self.assertRaises(QualificationError):
                numeric_row(dict(quantity=value), numeric_profile=V2)
        with self.assertRaises(QualificationError):
            numeric_row(dict(price=EXACT_SIZE), numeric_profile=V2)
        with self.assertRaises(QualificationError):
            numeric_row({}, numeric_profile='guessed')
        with self.assertRaises(ValueError):
            schema('guessed')
        # Lower ambient Decimal precision must not corrupt the exact profile.
        with localcontext() as context:
            context.prec = 6
            self.assertEqual(numeric_row(dict(quantity=EXACT_SIZE), numeric_profile=V2)['quantity'],
                             Decimal(EXACT_SIZE))
        self.assertEqual(numeric_row(dict(quantity='1e19'))['quantity'], Decimal('1e19'))

    def artifact(self, root, name, size, profile=V2, trade='1'):
        helper = archive_fixture.NonbookArchiveTests()
        folder = root/name;folder.mkdir()
        report, raw, item = helper.run_fixture(folder, [helper.trade(identity='BETH-ETH', size=size, trade=trade)],
            kind='SPOT', scope='BETH-ETH', encode_options=dict(numeric_profile=profile))
        return dict(root=folder/'candidate', report_sha256=sha(folder/'candidate/candidate.json')), report, raw, item

    def test_zip_readback_raw_lexeme_receipt_and_legacy_reuse(self):
        from collectors.okx.nonbook_archive import verify_completed
        import pyarrow.parquet as pq
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            artifact, report, raw, item = self.artifact(root, 'exact', EXACT_SIZE)
            with pq.ParquetFile(artifact['root']/report['parts'][0]['path']) as part:
                self.assertEqual(part.schema_arrow, schema(V2))
                row = part.read(use_threads=False).to_pylist()[0]
            self.assertEqual(row['quantity'], Decimal(EXACT_SIZE))
            self.assertEqual(json.loads(row['raw_json'])['sz'], EXACT_SIZE)
            self.assertEqual((row['native_quantity_unit'], report['numeric_profile']), ('BETH', V2))
            checked = verify_completed(artifact['root'], raw,
                expected_report_sha256=artifact['report_sha256'], guard=lambda: None)
            self.assertEqual(checked['selected_rows'], 1)
            # Pre-profile receipts did not carry numeric_profile; reuse remains legal.
            old, old_report, old_raw, _ = self.artifact(root, 'legacy', '0.01', V1)
            old_report.pop('numeric_profile')
            receipt = old['root']/'candidate.json';receipt.write_text(json.dumps(old_report))
            self.assertEqual(verify_completed(old['root'], old_raw,
                expected_report_sha256=sha(receipt), guard=lambda: None)['selected_rows'], 1)

    def test_mixed_profiles_do_not_hide_conflicting_revision(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            old, _, _, _ = self.artifact(root, 'old', '0.01', V1)
            new, _, _, _ = self.artifact(root, 'new', EXACT_SIZE)
            shadow = root/'shadow'
            # Same event key, different size is a conflict, NEVER last-file-wins.
            with self.assertRaisesRegex(QualificationError, 'CONFLICTING_REVISION'):
                prepare_release([old, new], shadow, prefix='r', guard=lambda: None)

    def test_mixed_profile_equal_values_dedupe_and_exact_reader(self):
        import duckdb
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            old, _, _, _ = self.artifact(root, 'old', '0.01', V1)
            new, _, _, _ = self.artifact(root, 'new', '0.010', V2)
            exact, _, _, _ = self.artifact(root, 'exact', EXACT_SIZE)
            shadow = root/'shadow'
            report = prepare_release([old, new], shadow, prefix='r', guard=lambda: None)
            self.assertEqual((report['rows'], report['same_value_duplicates'], report['numeric_profile']), (1, 1, V2))
            # Separate exact snapshot, public status only in fixture.
            shadow = root/'exact-shadow'
            report = prepare_release([exact], shadow, prefix='r', guard=lambda: None)
            report.update(status='ACCEPTED_PUBLIC_NONBOOK_SNAPSHOT', source_proof_verified=True,
                          consumer_released=True)
            path = shadow/'r/release.json';path.write_text(json.dumps(report))
            entry = dict(release_index_reference=dict(path='r/release.json', sha256=sha(path)))
            with patch('loaders.okx_nonbook.assert_loader_compatible', return_value=entry):
                reader = OkxNonbookHistory(storage_root=shadow)
                result = reader.page(kind='trades', instrument='BETH-ETH',
                    start_ms=archive_fixture.STAMP, end_ms=archive_fixture.STAMP+1,
                    max_rows=1, max_bytes=65536)
                self.assertEqual(result['table']['quantity'].to_pylist(), [Decimal(EXACT_SIZE)])
                self.assertIsNone(result['cursor'])
                empty = reader.page(kind='trades', instrument='BETH-ETH',
                    start_ms=archive_fixture.STAMP+1, end_ms=archive_fixture.STAMP+2)
                self.assertEqual(empty['table'].schema, schema(V2))
                with duckdb.connect(':memory:') as db:
                    db.execute("SET threads=1");db.execute("SET memory_limit='128MB'")
                    db.register('exact_page', result['table'])
                    self.assertEqual(db.execute('SELECT quantity,typeof(quantity) FROM exact_page').fetchone(),
                                     (Decimal(EXACT_SIZE), 'DECIMAL(38,24)'))

    def test_profile_change_is_not_permission_to_round_large_legacy_amounts(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            old, _, _, _ = self.artifact(root, 'old', '1e14', V1)
            new, _, _, _ = self.artifact(root, 'new', '0.01', V2, trade='2')
            with self.assertRaisesRegex(QualificationError, 'new exact precision profile'):
                prepare_release([old, new], root/'shadow', prefix='r', guard=lambda: None)
            self.assertFalse((root/'shadow/r/candidate.json').exists())
