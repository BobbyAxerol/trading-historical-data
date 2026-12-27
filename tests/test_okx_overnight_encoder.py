"""Bounded actual Arrow fixtures, not historical-source acceptance."""
from decimal import Decimal
from pathlib import Path
import tempfile
import unittest
from collectors.okx.catalog import QualificationError
from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE
from tests.test_okx_nonbook_archive import NonbookArchiveTests

MIB=1024**2


class OvernightEncoderTests(unittest.TestCase):
    def options(self):return dict(output_cap=4096*MIB,ledger_cap_bytes=1024*MIB,
        ledger_profile='OWNER_APPROVED_N01_20261113',sqlite_cache_kib=32768,numeric_profile=NONBOOK_NUMERIC_PROFILE)

    def test_explicit_n01_ledger_and_cache_preserve_exact_rows(self):
        helper=NonbookArchiveTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            report,_,_=helper.run_fixture(root,[helper.trade(size='0.0060349999999999996')],encode_options=self.options())
            self.assertEqual(helper.values(root,report)[0]['quantity'],Decimal('0.0060349999999999996'))
            self.assertEqual(report['private_ledger_cap_bytes'],1024*MIB)
            self.assertEqual(report['private_sqlite_cache_kib'],32768)
            self.assertTrue(all(m['crc_eof_checked'] for m in report['members']))

    def test_unapproved_large_ledger_cache_or_profile_refused_before_output(self):
        helper=NonbookArchiveTests()
        for change in ({'ledger_profile':None},{'ledger_profile':'OTHER'},
            {'sqlite_cache_kib':32769},{'ledger_cap_bytes':2048*MIB},{'output_cap':4096*MIB+1}):
            with self.subTest(change=change),tempfile.TemporaryDirectory() as folder:
                root=Path(folder)
                with self.assertRaises(QualificationError):helper.run_fixture(root,encode_options=dict(self.options(),**change))
                self.assertFalse((root/'candidate').exists())


if __name__=='__main__':unittest.main()
