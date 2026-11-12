"""Tiny stdlib-only contract checks; NOT a substitute for Arrow regression."""
import ast
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_storage import numeric_row
from collectors.okx.nonbook_archive import normalize_record
from loaders.okx_nonbook import OkxNonbookHistory
from loaders.okx_nonbook_schema import market_digest
from tests import test_okx_nonbook_archive as archive_fixture


class NonbookContractTests(unittest.TestCase):
    def test_exact_numeric_and_precision_refusal_not_float_rounding(self):
        self.assertEqual(numeric_row({'price': '1.123456789012345678'})['price'], Decimal('1.123456789012345678'))
        for value in ('1.1234567890123456789', 'NaN', 'Infinity', '1e30'):
            with self.subTest(value=value), self.assertRaises(QualificationError):
                numeric_row({'price': value})

    def test_shared_digest_is_legacy_compatible_and_ignores_capture_not_price(self):
        row = dict(price=Decimal('2.000'), quantity=Decimal('0.010'), event_ts_ms=5,
                   source_sha256='a'*64, observed_at_ms=50, raw_json='{}')
        expected = hashlib.sha256(json.dumps(dict(price='2', quantity='0.01', event_ts_ms=5),
            sort_keys=True, separators=(',', ':')).encode()).hexdigest()
        self.assertEqual(market_digest(row), expected)
        self.assertEqual(market_digest(row), market_digest(dict(row, observed_at_ms=60)))
        self.assertNotEqual(market_digest(row), market_digest(dict(row, price=Decimal('3'))))

    def test_native_units_all_five_product_shapes(self):
        helper = archive_fixture.NonbookArchiveTests()
        for kind, scope, instrument, unit in (
            ('SPOT', 'BETH-ETH', 'BETH-ETH', 'BETH'), ('SPOT', 'ETH-USDT', 'ETH-USDT', 'ETH'),
            ('SWAP', 'ETH-USDT', 'ETH-USDT-SWAP', 'CONTRACTS'),
            ('FUTURES', 'ETH-USD', 'ETH-USD-261225', 'CONTRACTS'),
            ('OPTION', 'ETH-USD', 'ETH-USD-261225-2500-C', 'CONTRACTS')):
            with self.subTest(kind=kind, scope=scope):
                item = dict(inst_type=kind, scope=scope, logical_file_key='a'*64,
                            bucket_ms=archive_fixture.STAMP-8*3600000)
                row = normalize_record(helper.trade(identity=instrument), archive_fixture.TRADE, item,
                    observed_ms=archive_fixture.OBSERVED, raw_sha256='b'*64, member_name='x.csv',
                    member_row_ordinal=1, source_row_ordinal=1)
                self.assertEqual(row['native_quantity_unit'], unit)
                self.assertEqual(row['known_from_ms'], row['event_ts_ms'])
                self.assertEqual(row['mechanism'], 'UNKNOWN_ARCHIVE_EXECUTION_MECHANISM')

    def test_public_reader_has_no_collector_import_and_requires_explicit_query(self):
        root = Path(__file__).resolve().parents[1]
        tree = ast.parse((root/'loaders/okx_nonbook.py').read_text())
        self.assertFalse(any(isinstance(n, ast.ImportFrom) and (n.module or '').startswith('collectors')
                             for n in ast.walk(tree)))
        with self.assertRaises(ValueError):
            OkxNonbookHistory._query('trades', None, None)
        with self.assertRaises(ValueError):
            OkxNonbookHistory._query('bars', 'ETH-USDT', None)
        OkxNonbookHistory._query('trades', 'ETH-USDT', None)

    def test_schema_mirror_has_identical_factory_ast_and_columns(self):
        from collectors.okx import history_storage as legacy
        from loaders import okx_nonbook_schema as reader
        import inspect
        self.assertEqual(legacy.TEXT, reader.TEXT)
        self.assertEqual(legacy.NUMERIC, reader.NUMERIC)
        self.assertEqual(ast.dump(ast.parse(inspect.getsource(legacy.schema))),
                         ast.dump(ast.parse(inspect.getsource(reader.schema))))
