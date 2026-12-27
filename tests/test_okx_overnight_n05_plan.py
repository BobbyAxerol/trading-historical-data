"""Tiny synthetic catalogue/calendar/byte fixtures, no data download/codecs."""
import copy
import json
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.raw_batch import CaptureError
from tools.okx_overnight import n05_plan as n


class N05PlanTests(unittest.TestCase):
    def documents(self):
        result=[]
        for request in n.catalogue_requests():
            params=request['params'];kind=params['instType']
            field='instId' if kind=='SPOT' else 'instFamily'
            scope=params[field+'List'];files=[]
            for day in range(1,8):
                date=f'2025-01-{day:02d}';filename=f'{request["product"]}-L2orderbook-400lv-{date}.tar.gz'
                files.append(dict(dateTs=n.bucket_ms(date,'4'),filename=filename,sizeMB='12.50',
                    url=f'https://static.okx.com/cdn/okx/match/orderbook/L2/400lv/daily/202501{day:02d}/{filename}'))
            data=[dict(dateAggrType='daily',details=[dict(instType=kind,**{field:scope},groupDetails=files)])]
            result.append(dict(path=request['path'],params=params,
                response_bytes=json.dumps(dict(code='0',data=data)).encode()))
        return result

    def test_reuses_exact_module4_native_grammar_utc_and_only_one_day_capture(self):
        requests=n.catalogue_requests();self.assertEqual(len(requests),6)
        self.assertTrue(all(item['params']['module']=='4' and not item['download_allowed'] for item in requests))
        report=n.review_catalogue(self.documents())
        self.assertEqual(len(report['inventory']),42);self.assertEqual(len(report['capture']),6)
        self.assertEqual({item['day'] for item in report['capture']},{'2025-01-01'})
        self.assertEqual({item['bucket_ms'] for item in report['capture']},{1735689600000})
        self.assertEqual(len(report['source_response_sha256']),6)
        self.assertFalse(report['actual_source_qualified']);self.assertFalse(report['consumer_released'])
        self.assertEqual(report['network_requests'],0)

    def test_response_order_does_not_change_pinned_inventory(self):
        documents=self.documents();before=copy.deepcopy(documents)
        first=n.review_catalogue(documents);second=n.review_catalogue(list(reversed(documents)))
        self.assertEqual(first,second);self.assertEqual(documents,before)

    def test_missing_scope_day_empty_or_ambiguous_source_never_confirmed_empty(self):
        documents=self.documents()
        with self.assertRaises(QualificationError):n.review_catalogue(documents[:-1])
        for change in ('missing_day','empty','duplicate'):
            changed=copy.deepcopy(documents);source=json.loads(changed[0]['response_bytes'])
            files=source['data'][0]['details'][0]['groupDetails']
            if change=='missing_day':files.pop()
            elif change=='empty':files.clear()
            else:files.append(dict(files[0],filename='ambiguous-other-file.tar.gz'))
            changed[0]['response_bytes']=json.dumps(source).encode()
            with self.assertRaises((CaptureError,QualificationError)):n.review_catalogue(changed)

    def test_outside_inventory_day_wrong_calendar_locator_or_host_refused(self):
        for key,value in [('dateTs','1735689600001'),('dateTs','1736294400000'),
            ('url','https://evil.invalid/book.tar.gz'),('filename','unexpected-depth-archive.tar.gz')]:
            changed=self.documents();source=json.loads(changed[0]['response_bytes'])
            source['data'][0]['details'][0]['groupDetails'][0][key]=value
            changed[0]['response_bytes']=json.dumps(source).encode()
            with self.assertRaises((CaptureError,QualificationError)):n.review_catalogue(changed)

    def test_no_book_module_switch_btc_expansion_extra_response_or_url_override(self):
        documents=self.documents()
        for params in (dict(documents[0]['params'],module='6'),
            dict(documents[0]['params'],instFamilyList='BTC-USD')):
            changed=copy.deepcopy(documents);changed[0]['params']=params
            with self.assertRaises(QualificationError):n.review_catalogue(changed)
        changed=copy.deepcopy(documents);changed[0]['url']='https://static.okx.com/other'
        with self.assertRaises(QualificationError):n.review_catalogue(changed)
        changed=copy.deepcopy(documents);changed[-1]=copy.deepcopy(changed[0])
        with self.assertRaises(QualificationError):n.review_catalogue(changed)

    def test_original_bytes_required_estimates_not_promoted_to_measurements(self):
        documents=self.documents();documents[0]['response_bytes']={}
        with self.assertRaises(QualificationError):n.review_catalogue(documents)
        report=n.review_catalogue(self.documents())
        self.assertTrue(report['size_estimates_are_not_download_or_decode_measurements'])
        self.assertTrue(all(item['estimated_size_mb']=='12.50' for item in report['capture']))

    def test_capacity_ratios_are_measured_arithmetic_not_full_history_fit_or_prune_grant(self):
        report=n.sensitivity(actual_raw_bytes=1000,actual_parquet_bytes=1230,usable_bytes=100000)
        self.assertEqual(report['parquet_to_compressed_raw_ratio'],'1.23')
        self.assertEqual([item['days'] for item in report['projections']],[1,7,30,365,650])
        self.assertEqual(report['projections'][-1]['keep_raw_bytes'],650*2230)
        self.assertTrue(report['projections'][-1]['exceeds_usable_with_raw'])
        self.assertFalse(report['full2025_fit_certified']);self.assertFalse(report['raw_prune_assumed'])
        self.assertFalse(report['next_batch_authorized'])
        for raw in (True,0,1.5,-1):
            with self.assertRaises(QualificationError):
                n.sensitivity(actual_raw_bytes=raw,actual_parquet_bytes=1230,usable_bytes=100000)


if __name__=='__main__':unittest.main()
