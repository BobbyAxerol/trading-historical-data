"""Tiny stdlib parity fixtures; no codec import or actual archive access."""
from dataclasses import asdict
from decimal import Decimal
import json
import subprocess
import sys
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest, normalize
from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE, numeric_row
from collectors.okx.nonbook_acceptance import _exact
from collectors.okx.nonbook_archive import normalize_record
from tests.test_okx_nonbook_archive import TRADE, STAMP, OBSERVED
from tools.okx_overnight.a1_exact import exact_checker


class A1ExactTests(unittest.TestCase):
    def fixture(self):
        item = dict(logical_file_key='a'*64, module='1', inst_type='SWAP',
            scope='ETH-USDT', bucket_ms=STAMP-8*3600000)
        report = dict(status='ZIP_EOF_EXACT_NUMERIC_PRIVATE_CANDIDATE',
            all_source_rows_validated=True, members=[dict(crc_eof_checked=True)],
            profile=asdict(TRADE), profile_sha256=TRADE.sha256,
            numeric_profile=NONBOOK_NUMERIC_PROFILE, source=item,
            observed_at_ms=OBSERVED, raw_sha256='b'*64)
        row = normalize_record(['ETH-USDT-SWAP', str(STAMP), '9007199254740993',
            '2500.123456789123456789', '0.0060349999999999996', 'buy', 'native 中文'],
            TRADE, item, observed_ms=OBSERVED, raw_sha256='b'*64,
            member_name='ticks.csv', member_row_ordinal=1, source_row_ordinal=1,
            numeric_profile=NONBOOK_NUMERIC_PROFILE)
        return report, row

    def test_same_native_values_and_profile_hash_once(self):
        from unittest.mock import patch, PropertyMock
        report, row = self.fixture()
        with patch.object(type(TRADE), 'sha256', new_callable=PropertyMock,
                   return_value=report['profile_sha256']) as profile_hash:
            check = exact_checker(report)
            for _ in range(3): check(row)
            self.assertEqual(profile_hash.call_count, 1)
        _exact(row, report)
        self.assertEqual(row['quantity'], Decimal('0.0060349999999999996'))
        self.assertEqual(row['trade_id'], '9007199254740993')

    def test_value_precision_clock_and_lineage_tamper_match_old_rejection(self):
        report, row = self.fixture(); check = exact_checker(report)
        variants = [dict(row, quantity=Decimal('0.006035')),
            dict(row, price=1.0), dict(row, capacity_observed=True),
            dict(row, known_from_ms=STAMP-1), dict(row, source_sha256='c'*64)]
        raw = json.loads(row['raw_json']); raw['__hmd_archive_lineage']['logical_file_key']='d'*64
        variants.append(dict(row, raw_json=json.dumps(raw)))
        for changed in variants:
            with self.subTest(changed=changed['raw_json']):
                with self.assertRaises(QualificationError): check(changed)
                with self.assertRaises(QualificationError): _exact(changed, report)

    def test_authentic_receipt_crc_and_profile_required_before_any_row(self):
        report, _ = self.fixture()
        for changed in [dict(report, status='PARTIAL'), dict(report, all_source_rows_validated=False),
            dict(report, members=[dict(crc_eof_checked=False)]), dict(report, profile_sha256='e'*64)]:
            with self.assertRaises(QualificationError): exact_checker(changed)

    def test_checker_captures_immutable_source_and_profile(self):
        report, row = self.fixture(); check=exact_checker(report)
        report['source']['logical_file_key']='f'*64; report['profile']['header']=('wrong',)
        report['raw_sha256']='0'*64; report['observed_at_ms']=1
        check(row)

    def test_api_fixed_snapshot_uses_existing_normalizer(self):
        request=HistoryRequest('mark','ETH-USDT-SWAP',STAMP,STAMP+60000,bar='1m')
        raw=[str(STAMP),'2500','2502','2499','2501','1']
        row=numeric_row(normalize(raw,request,observed_ms=OBSERVED,source_sha256='b'*64))
        report=dict(status='PRIVATE_FIXED_REVISION_SNAPSHOT_NOT_RELEASED',request=asdict(request))
        exact_checker(report)(row); _exact(row,report)
        with self.assertRaises(QualificationError): exact_checker(report)(dict(row,close=Decimal('2500')))

    def test_no_codec_import_for_native_checker(self):
        # Other suites may already have imported codecs. Prove this helper's
        # import contract in a fresh stdlib process, not global test order.
        code = ("import sys;sys.path.insert(0,'.');"
            "from tools.okx_overnight.a1_exact import exact_checker;"
            "assert 'pyarrow' not in sys.modules and 'duckdb' not in sys.modules")
        subprocess.run([sys.executable,'-I','-B','-c',code],check=True,timeout=10)


if __name__ == '__main__': unittest.main()
