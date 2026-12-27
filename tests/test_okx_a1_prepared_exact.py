"""Generated stdlib differential oracle, not native/actual-data acceptance."""
from copy import deepcopy
from dataclasses import asdict
import datetime as dt
from decimal import Decimal,localcontext,ROUND_FLOOR
import json
import random
import unittest

from collectors.okx import nonbook_archive as archive
from collectors.okx.catalog import QualificationError
from collectors.okx.history_storage import (numeric_row,NUMERIC,LEGACY_NUMERIC_PROFILE,
    NONBOOK_NUMERIC_PROFILE)
from collectors.okx.nonbook_input import API_STATUS
from tests.test_okx_nonbook_archive import TRADE,BAR,STAMP,OBSERVED
from tools.okx_overnight.a1_exact import exact_checker
from tools.okx_overnight.a1_prepared_exact import (PreparedNumericRow,BoundedDates,
    PreparedArchiveChecker,prepared_checker)


class PreparedExactTests(unittest.TestCase):
    def outcome(self,fn,*args,**kwargs):
        try:return ('VALUE',fn(*args,**kwargs))
        except Exception as exc:return ('ERROR',type(exc))

    def fixture(self,kind='SWAP',module='1',profile=NONBOOK_NUMERIC_PROFILE):
        source=dict(logical_file_key='a'*64,module=module,inst_type=kind,
            scope='ETH-USDT' if kind in ('SWAP','SPOT') else 'ETH-USD',bucket_ms=STAMP-8*3600000)
        instrument={'SWAP':'ETH-USDT-SWAP','SPOT':'ETH-USDT','FUTURES':'ETH-USD-261127',
            'OPTION':'ETH-USD-261127-2500-C'}[kind]
        csv=TRADE if module=='1' else BAR
        values=([instrument,str(STAMP),'9007199254740993','2500.123456789123456789',
            '0.0060349999999999996' if profile==NONBOOK_NUMERIC_PROFILE else '0.006035',
            'buy','native 中文'] if module=='1' else [instrument,str(STAMP),'2500','2502',
            '2499','2501','1.123456789','1'])
        report=dict(status='ZIP_EOF_EXACT_NUMERIC_PRIVATE_CANDIDATE',all_source_rows_validated=True,
            members=[dict(crc_eof_checked=True)],profile=asdict(csv),profile_sha256=csv.sha256,
            numeric_profile=profile,source=source,observed_at_ms=OBSERVED,raw_sha256='b'*64)
        row=archive.normalize_record(values,csv,source,observed_ms=OBSERVED,raw_sha256='b'*64,
            member_name='unicode-中.csv',member_row_ordinal=1,source_row_ordinal=1,numeric_profile=profile)
        return report,row

    def test_all_product_series_and_precision_profiles_match(self):
        for profile in (LEGACY_NUMERIC_PROFILE,NONBOOK_NUMERIC_PROFILE):
            for kind in ('SWAP','SPOT','FUTURES','OPTION'):
                for module in ('1','2'):
                    with self.subTest(profile=profile,kind=kind,module=module):
                        report,row=self.fixture(kind,module,profile)
                        old=exact_checker(report);new=prepared_checker(report)
                        self.assertEqual(self.outcome(old,row),self.outcome(new,row))
                        self.assertEqual(self.outcome(new,row),('VALUE',None))

    def test_each_schema_field_tamper_still_rejected_or_matches_reference(self):
        for module in ('1','2'):
            report,row=self.fixture('OPTION',module);old=exact_checker(report);new=prepared_checker(report)
            for key,value in row.items():
                if key=='raw_json':changed='{}'
                elif value is None:changed='UNEXPECTED'
                elif type(value) is bool:changed=not value
                elif type(value) is int:changed=value+1
                elif isinstance(value,Decimal):changed=value+Decimal(1)
                else:changed=value+'x'
                with self.subTest(module=module,key=key):
                    bad=dict(row);bad[key]=changed
                    self.assertEqual(self.outcome(old,bad),self.outcome(new,bad))

    def test_malformed_numeric_raw_scope_date_clock_or_lineage(self):
        report,row=self.fixture('OPTION');old=exact_checker(report);new=prepared_checker(report)
        original=json.loads(row['raw_json']);profile=archive.CsvProfile(**dict(report['profile'],
            header=tuple(report['profile']['header']),columns=tuple(report['profile']['columns'])))
        for column,value in (('instrument','ETH-USD-261132-2500-C'),('instrument','BTC-USD-261127-2500-C'),
            ('price','NaN'),('quantity','1e-30'),('event_ts_ms','0'),('aggressor_side','unknown')):
            raw=deepcopy(original);raw[profile.header[profile.columns.index(column)]]=value
            bad=dict(row,raw_json=archive.encoded(raw).decode())
            self.assertEqual(self.outcome(old,bad),self.outcome(new,bad))
            self.assertNotEqual(self.outcome(new,bad)[0],'VALUE')
        raw=deepcopy(original);raw['__hmd_archive_lineage']['logical_file_key']='0'*64
        bad=dict(row,raw_json=archive.encoded(raw).decode())
        self.assertEqual(self.outcome(old,bad),self.outcome(new,bad))

    def test_precise_numeric_boundaries_flags_and_nonfinite_match(self):
        fast=PreparedNumericRow()
        values=(None,True,1.5,'bad','0','-0','1e-18','1e-24','1e-25','1e14','1e20',
            'NaN','Infinity',Decimal('0E-200'),Decimal('1.0000000000000000000000001'),10**100)
        for profile in (LEGACY_NUMERIC_PROFILE,NONBOOK_NUMERIC_PROFILE):
            for field in NUMERIC:
                for value in values:
                    row={field:value,'instrument':'sample'}
                    with localcontext() as ctx:
                        ctx.prec=7;ctx.rounding=ROUND_FLOOR
                        before=ctx.copy()
                        left=self.outcome(numeric_row,row,numeric_profile=profile)
                        right=self.outcome(fast,row,numeric_profile=profile)
                        self.assertEqual(left,right,(profile,field,value))
                        self.assertEqual(ctx.flags,before.flags)
        for profile in ('unknown',[],{},None):
            self.assertEqual(self.outcome(numeric_row,{},numeric_profile=profile),
                self.outcome(fast,{},numeric_profile=profile))

    def test_no_module_monkeypatch_or_original_function_replacement(self):
        original=archive.normalize_record;numeric=original.__globals__['numeric_row'];date_module=archive.dt
        report,row=self.fixture('OPTION');checker=prepared_checker(report);checker(row)
        self.assertIs(archive.normalize_record,original)
        self.assertIs(archive.normalize_record.__globals__['numeric_row'],numeric)
        self.assertIs(archive.dt,date_module)
        self.assertIs(checker.normalizer.__code__,original.__code__)
        self.assertIsNot(checker.normalizer.__globals__,original.__globals__)

    def test_date_cache_is_bounded_and_never_accepts_invalid_date(self):
        cache=BoundedDates()
        for day in range(1,29):
            text=f'2611{day:02d}'
            self.assertEqual(cache(text,'%y%m%d'),dt.datetime.strptime(text,'%y%m%d'))
        self.assertEqual(len(cache.values),16)
        for _ in range(2):
            with self.assertRaises(ValueError):cache('261132','%y%m%d')
        self.assertNotIn('261132',cache.values)
        self.assertEqual(cache('2026-11-01','%Y-%m-%d'),dt.datetime(2026,11,1))

    def test_captured_profile_and_source_do_not_follow_report_mutation(self):
        report,row=self.fixture('OPTION');checker=prepared_checker(report)
        report['profile']['header']=('invalid',);report['source']['logical_file_key']='0'*64
        report['observed_at_ms']=1;report['raw_sha256']='0'*64
        checker(row)

    def test_bad_crc_profile_or_report_still_fail_before_rows(self):
        report,row=self.fixture()
        for changed in (dict(report,status='PARTIAL'),dict(report,all_source_rows_validated=False),
            dict(report,members=[dict(crc_eof_checked=False)]),dict(report,profile_sha256='e'*64)):
            self.assertEqual(self.outcome(exact_checker,changed),self.outcome(prepared_checker,changed))

    def test_source_sha_equality_preserves_every_row_hex_predicate(self):
        report,row=self.fixture();old=exact_checker(report);new=prepared_checker(report)
        class PretendEqual:
            def __eq__(self,other):return True
        class BadIteration(str):
            def __iter__(self):return iter('z'*64)
        for value in (None,False,123,'x'*64,'b'*63,'c'*64,'B'*64,PretendEqual(),BadIteration('b'*64)):
            bad=dict(row,source_sha256=value)
            self.assertEqual(self.outcome(old,bad),self.outcome(new,bad))

    def test_generated_changing_events_have_no_row_or_instrument_history_cache(self):
        report,_=self.fixture('OPTION');old=exact_checker(report);new=prepared_checker(report)
        rng=random.Random(11);csv=new.profile;source=new.source
        for number in range(256):
            instrument=f'ETH-USD-2611{number%28+1:02d}-{rng.randint(1000,4000)}-C'
            values=[instrument,str(STAMP+number),str(9007199254740993+number),
                f'{rng.randint(1,4000)}.123456789123456789','0.0060349999999999996','buy','中\\"x']
            row=archive.normalize_record(values,csv,source,observed_ms=OBSERVED,raw_sha256='b'*64,
                member_name='ticks.csv',member_row_ordinal=number+1,source_row_ordinal=number+1,
                numeric_profile=NONBOOK_NUMERIC_PROFILE)
            self.assertEqual(self.outcome(old,row),self.outcome(new,row))
        self.assertLessEqual(len(new.dates.values),16)
        self.assertFalse(hasattr(new,'rows'));self.assertFalse(hasattr(new,'instruments'))

    def test_api_checker_uses_unchanged_reference_path(self):
        from dataclasses import asdict
        from collectors.okx.core_history import HistoryRequest,normalize
        req=HistoryRequest('mark','ETH-USDT-SWAP',STAMP,STAMP+60000,bar='1m')
        report=dict(status=API_STATUS,request=asdict(req))
        row=numeric_row(normalize([str(STAMP),'2500','2502','2499','2501','1'],req,
            observed_ms=OBSERVED,source_sha256='b'*64))
        new=prepared_checker(report)
        self.assertNotIsInstance(new,PreparedArchiveChecker)
        self.assertEqual(self.outcome(exact_checker(report),row),self.outcome(new,row))


if __name__=='__main__':unittest.main()
