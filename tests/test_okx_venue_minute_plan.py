from decimal import Decimal
import hashlib
import unittest

from collectors.okx.catalog import QualificationError, bucket_ms, decode_catalog
from collectors.okx.venue_bars import Instrument, MINUTE
from collectors.okx.venue_minute_plan import (AcceptedInterval, CORE5, DAY,
    catalog_requests, capture_catalog_requests, minute_scope, normalize_archive_minute, plan_backfill,
    proposed_packet_limits, subtract_intervals)

START = int(bucket_ms('2026-10-01', '2'))
END = int(bucket_ms('2026-11-01', '2'))
SWAP = Instrument('ETH-USDT-SWAP', 'SWAP', 'ETH', 'USDT')
HEADER = ('instrument_name','open','high','low','close','vol','vol_ccy',
          'vol_quote','open_time','confirm')


def document(kind='SWAP', scope='ETH-USDT', *, monthly=True, day='2026-10-01'):
    aggregation = 'monthly' if monthly else 'daily'
    params = dict(module='2', instType=kind, dateAggrType=aggregation,
        begin=bucket_ms(day,'2'), end=bucket_ms(day,'2'))
    params['instIdList' if kind == 'SPOT' else 'instFamilyList'] = scope
    filename = scope + '-candles-' + day + '.zip'
    group = dict(instType=kind, groupDetails=[dict(dateTs=bucket_ms(day,'2'),
        filename=filename, sizeMB='0.23', url='https://static.okx.com/data/' + filename)])
    group['instId' if kind == 'SPOT' else 'instFamily'] = scope
    raw = [dict(dateAggrType=aggregation, details=[group])]
    return dict(request=dict(params=params), raw=raw, result=decode_catalog(raw, params))


def receipt(symbol='ETH-USDT-SWAP', start=START, end=END, **changes):
    return AcceptedInterval(**(dict(symbol=symbol, inst_type='SWAP', start_ms=start,
        end_ms=end, receipt_sha256='a'*64, snapshot_sha256='b'*64,
        full_interval_audited=True, native_base_and_quote_verified=True,
        precision_lossless=True) | changes))


class VenueMinutePlanTests(unittest.TestCase):
    def test_core5_concrete_delivery_and_deterministic_priority(self):
        delivery=Instrument('ETH-USD-261225','FUTURES','ETH','USD',1798185600000)
        values=[delivery,SWAP,Instrument('BTC-USDT-SWAP','SWAP','BTC','USDT')]
        self.assertEqual([x.inst_id for x in minute_scope(values)],
            ['BTC-USDT-SWAP','ETH-USDT-SWAP','ETH-USD-261225'])
        self.assertEqual(len(CORE5),5)
        for bad in [values+[SWAP],[Instrument('XRP-USDT-SWAP','SWAP','XRP','USDT')]]:
            with self.assertRaises(QualificationError):minute_scope(bad)

    def test_catalog_requests_reuse_exact_grammar_no_current_registry_pit(self):
        requests=catalog_requests([SWAP],start_ms=START,end_ms=END)
        self.assertEqual(len(requests),1)
        self.assertEqual(requests[0]['params']['instFamilyList'],'ETH-USDT')
        self.assertEqual(requests[0]['params']['dateAggrType'],'monthly')
        self.assertFalse(requests[0]['download_allowed'])
        # UTC window crosses two UTC+8 file dates, even for a single UTC day.
        utc=START+16*60*MINUTE
        daily=catalog_requests([SWAP],start_ms=utc,end_ms=utc+DAY,monthly=False)
        self.assertEqual(int(daily[0]['params']['end'])-int(daily[0]['params']['begin']),DAY)

    def test_long_inventory_split_to_ten_months_not_claim_source_exists(self):
        start=int(bucket_ms('2017-01-01','2'))
        requests=catalog_requests([SWAP],start_ms=start,end_ms=END)
        self.assertEqual(len(requests),12)
        self.assertTrue(all(x['availability_not_proven'] for x in requests))

    def test_capture_uses_months_then_last_partial_month_daily(self):
        end=int(bucket_ms('2026-11-12','2'))+8*60*MINUTE
        requests=capture_catalog_requests([SWAP],start_ms=START,end_ms=end)
        self.assertEqual([x['params']['dateAggrType'] for x in requests],['monthly','daily','daily'])
        self.assertEqual(requests[0]['params']['end'],bucket_ms('2026-10-01','2'))
        self.assertEqual(requests[-1]['params']['end'],bucket_ms('2026-11-12','2'))

    def test_interval_union_and_exact_reuse_no_refetch_or_reencode(self):
        self.assertEqual(subtract_intervals(START,START+10*MINUTE,
            [(START,START+3*MINUTE),(START+2*MINUTE,START+5*MINUTE),
             (START+5*MINUTE,START+8*MINUTE)]),[(START+8*MINUTE,START+10*MINUTE)])
        plan=plan_backfill([SWAP],start_ms=START,end_ms=END,
            catalog_documents=[document()],accepted=[receipt()])
        self.assertEqual(plan['tasks'],[])
        self.assertEqual(plan['unresolved_intervals'],[])
        self.assertEqual(plan['reused_receipt_sha256'],['a'*64])
        self.assertFalse(plan['full_history_verified'])

    def test_partial_reuse_cuts_selection_without_copying_old_window(self):
        mid=START+DAY
        plan=plan_backfill([SWAP],start_ms=START,end_ms=END,
            catalog_documents=[document()],accepted=[receipt(end=mid)])
        self.assertEqual(plan['tasks'][0]['selections'][0]['start_ms'],mid)
        self.assertEqual(plan['accepted_intervals_reencoded'],0)
        self.assertEqual(plan['file_count'],1)

    def test_monthly_archive_preferred_and_duplicate_daily_not_scheduled(self):
        docs=[document(monthly=False),document()]
        plan=plan_backfill([SWAP],start_ms=START,end_ms=END,catalog_documents=docs)
        self.assertEqual(plan['file_count'],1)
        self.assertEqual(plan['tasks'][0]['file']['aggregation'],'monthly')
        other=plan_backfill([SWAP],start_ms=START,end_ms=END,catalog_documents=docs[::-1])
        self.assertEqual(plan,other)

    def test_delivery_family_file_shared_once_and_expiry_bounded(self):
        end=START+2*DAY
        a=Instrument('ETH-USD-261001','FUTURES','ETH','USD',START+DAY)
        b=Instrument('ETH-USD-261002','FUTURES','ETH','USD',end)
        plan=plan_backfill([a,b],start_ms=START,end_ms=END,
            catalog_documents=[document('FUTURES','ETH-USD')])
        self.assertEqual(plan['file_count'],1)
        self.assertEqual([s['end_ms'] for s in plan['tasks'][0]['selections']],
                         [START+DAY,end])
        self.assertFalse(plan['source_coverage_verified'])

    def test_empty_catalogue_and_batch_cap_remain_gaps_not_eof(self):
        plan=plan_backfill([SWAP],start_ms=START,end_ms=END)
        self.assertEqual(len(plan['unresolved_intervals']),1)
        self.assertIn('NOT_SOURCE_EOF',plan['unresolved_intervals'][0]['status'])
        plan=plan_backfill([SWAP],start_ms=START,end_ms=START+2*DAY,
            catalog_documents=[document(monthly=False),document(monthly=False,day='2026-10-02')],max_files=1)
        self.assertEqual(plan['file_count'],1)
        self.assertEqual(plan['unresolved_intervals'][0]['start_ms'],START+DAY)

    def test_unqualified_receipt_does_not_skip_work(self):
        for changes in [dict(full_interval_audited=False),dict(native_base_and_quote_verified=False),
                        dict(precision_lossless=False),dict(receipt_sha256='x'*64),dict(inst_type='SPOT')]:
            with self.subTest(changes=changes),self.assertRaises(QualificationError):
                plan_backfill([SWAP],start_ms=START,end_ms=END,accepted=[receipt(**changes)])

    def test_catalogue_raw_redecode_required_and_other_modules_rejected(self):
        bad=document();bad['result']['files'][0]['estimated_size_mb']='999'
        other=document();other['request']['params']['module']='4'
        for doc in [bad,other]:
            with self.assertRaises(QualificationError):
                plan_backfill([SWAP],start_ms=START,end_ms=END,catalog_documents=[doc])

    def test_listing_observation_not_silently_trims_old_source_request(self):
        listed=Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT',listed_ms=START+DAY)
        plan=plan_backfill([listed],start_ms=START,end_ms=END,catalog_documents=[document()])
        self.assertEqual(plan['tasks'][0]['selections'][0]['start_ms'],START)
        self.assertTrue(plan['current_ids_are_not_delisted_or_pit_proof'])

    def test_archive_normalizer_keeps_native_contract_base_quote_distinct(self):
        values=['ETH-USDT-SWAP','2','3','1','2.5','17','0.17','0.41234567890123456789',str(START),'1']
        row=normalize_archive_minute(values,HEADER,SWAP,observed_ms=END,
            source_sha256='c'*64,file_start_ms=START,file_end_ms=START+DAY)
        self.assertEqual(row['volume'],Decimal('0.17'))
        self.assertEqual(row['volume_native'],Decimal('17'))
        self.assertEqual(row['quote_volume'],Decimal('0.41234567890123456789'))
        self.assertEqual(row['volume_native_unit'],'CONTRACTS')
        self.assertIsNone(row['number_of_trades'])
        self.assertEqual(row['known_from_ms'],START+MINUTE)

    def test_spot_volume_is_native_base_and_quote_is_not_close_times_base(self):
        spot=Instrument('BTC-USDT','SPOT','BTC','USDT')
        values=['BTC-USDT','2','3','1','2.5','7','18.4','18.4',str(START),'1']
        row=normalize_archive_minute(values,HEADER,spot,observed_ms=END,
            source_sha256='c'*64,file_start_ms=START,file_end_ms=START+DAY)
        self.assertEqual(row['volume'],Decimal(7))
        self.assertEqual(row['quote_volume'],Decimal('18.4'))

    def test_observed_july2023_missing_quantities_are_not_zero_or_derived(self):
        # The retained V03 ZIP's first row, exact text; no source float parse.
        stamp=1688140800000
        values=['BTC-USDT-SWAP','30066.400000000001455192','30069',
            '30022.099999999998544808','30028.799999999999272404',
            '22959','None','None',str(stamp),'1']
        inst=Instrument('BTC-USDT-SWAP','SWAP','BTC','USDT')
        message='V03_ARCHIVE_NATIVE_VOLUME_UNAVAILABLE:vol_ccy,vol_quote'
        with self.assertRaisesRegex(QualificationError,message):
            normalize_archive_minute(values,HEADER,inst,observed_ms=END,
                source_sha256='c'*64,file_start_ms=stamp,file_end_ms=stamp+DAY)
        from collectors.okx.venue_minute_capture import _check_generic
        with self.assertRaisesRegex(QualificationError,message):
            _check_generic(values,dict(inst_type='SWAP',scope='BTC-USDT'),stamp,stamp+DAY,END)
        self.assertEqual(values[6:8],['None','None'])

    def test_missing_amount_sentinels_still_fail_but_native_zero_is_valid(self):
        for absent in ('', 'None', 'null', ' NULL '):
            values=['ETH-USDT-SWAP','2','3','1','2.5','0',absent,'0',str(START),'1']
            with self.subTest(absent=absent),self.assertRaisesRegex(QualificationError,
                    'V03_ARCHIVE_NATIVE_VOLUME_UNAVAILABLE:vol_ccy'):
                normalize_archive_minute(values,HEADER,SWAP,observed_ms=END,
                    source_sha256='c'*64,file_start_ms=START,file_end_ms=START+DAY)
        values=['ETH-USDT-SWAP','2','3','1','2.5','0','0','0',str(START),'1']
        row=normalize_archive_minute(values,HEADER,SWAP,observed_ms=END,
            source_sha256='c'*64,file_start_ms=START,file_end_ms=START+DAY)
        self.assertEqual((row['volume_native'],row['volume'],row['quote_volume']),
                         (Decimal(0),Decimal(0),Decimal(0)))

    def test_schema_unconfirmed_time_identity_and_expiry_fail_closed(self):
        values=['ETH-USDT-SWAP','2','3','1','2.5','17','0.17','0.42',str(START),'1']
        variants=[(values,HEADER[:-1]),(values[:-1]+['0'],HEADER),
            (['BTC-USDT']+values[1:],HEADER),
            (values[:8]+[str(START+DAY),'1'],HEADER)]
        for row,header in variants:
            with self.assertRaises(QualificationError):
                normalize_archive_minute(row,header,SWAP,observed_ms=END,
                    source_sha256='c'*64,file_start_ms=START,file_end_ms=START+DAY)

    def test_budget_is_separate_proposal_and_no_side_effect_claims(self):
        plan=plan_backfill([SWAP],start_ms=START,end_ms=END)
        cap=proposed_packet_limits()
        self.assertEqual(cap['http_attempts'],160)
        self.assertEqual(cap['cpu_count'],1)
        self.assertEqual(cap['memory_bytes'],1024**3)
        self.assertIn('SEPARATE_NUMERICAL',cap['status'])
        self.assertEqual(plan['provider_gets'],plan['runtime_writes'],0)
        self.assertFalse(plan['old_quotas_reused'])
        original=dict(plan);digest=original.pop('plan_sha256')
        self.assertEqual(digest,hashlib.sha256(__import__('json').dumps(original,
            sort_keys=True,separators=(',',':')).encode()).hexdigest())


if __name__ == '__main__':unittest.main()
