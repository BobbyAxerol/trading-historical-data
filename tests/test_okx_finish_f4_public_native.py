"""Actual TEMP SDK/Parquet probes; generated accepted-looking snapshots ONLY.

Matching admitted image/slot required. Not actual exchange/native-scope/host
predecessor/profile/user/publication acceptance. Do not run as stdlib tests.
"""
import hashlib
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from loaders.okx_venue import OHLCV_ID,DAILY_ID,METRICS_ID,CryptoOKX1m
from tools.okx_overnight import f_finish_f4_public as p
from tools.okx_overnight.f_finish_f4_venue import next_window
from tests.test_okx_finish_f4_venue_group import run_model
from tests.test_okx_venue_reader import VenueReaderTests


class NativePublicTailTests(unittest.TestCase):
    def prepare(self,kind='minute',*,mutate=None):
        case=VenueReaderTests();case.setUp();self.addCleanup(case.doCleanups)
        kinds=(kind,) if kind in {'minute','daily'} else ('open_interest','account_long_short','top_account_long_short','top_position_long_short')
        windows,output,_=run_model(kinds);rows=output['rows']
        if mutate:mutate(rows)
        dataset=OHLCV_ID if kind=='minute' else DAILY_ID if kind=='daily' else METRICS_ID
        case.publish([[rows]],dataset=dataset,kind='metrics' if kind not in {'minute','daily'} else 'bars',
            scale=18 if kind=='daily' else 24)
        pin=hashlib.sha256((case.root/'_primus_metadata/release_manifest.json').read_bytes()).hexdigest()
        return case,windows[0].frontier.instrument,pin

    def probe(self,case,inst,pin,kind='minute'):
        charges=[]
        result=p.probe(case.root.resolve(),kind,inst,manifest_sha256=pin,
            guard=lambda:None,charge=lambda kind,size:charges.append((kind,size)))
        self.assertTrue(result['physical']['original_sdk_exercised'])
        self.assertTrue(any(kind=='decode_bytes' and size>0 for kind,size in charges))
        return result

    def test_actual_minute_daily18_and_all_native_metrics_sdk_tail_are_typed_and_bound(self):
        for kind in ('minute','daily','open_interest','account_long_short','top_account_long_short','top_position_long_short'):
            with self.subTest(kind=kind):
                case,inst,pin=self.prepare(kind);result=self.probe(case,inst,pin,kind)
                self.assertEqual(len(result['rows']),5 if kind=='minute' else 1)
                self.assertFalse(result['report']['consumer_released'])

    def test_actual_missing_tail_minute_or_native_feature_refuses_without_fill(self):
        for kind in ('minute','open_interest'):
            def mutate(rows):
                if kind=='minute':rows.pop(-2)
                else:rows[-1]['count_long_short_ratio']=None
            case,inst,pin=self.prepare(kind,mutate=mutate)
            with self.assertRaises(QualificationError):self.probe(case,inst,pin,kind)

    def test_changed_manifest_pin_or_physical_shard_never_uses_private_fallback(self):
        case,inst,pin=self.prepare()
        with self.assertRaises(QualificationError):self.probe(case,inst,'0'*64)
        path=next((case.root/'crypto/okx/ohlcv').rglob('*.parquet'));path.write_bytes(b'GENERATED_CORRUPT_SHARD')
        with self.assertRaises((QualificationError,ValueError)):self.probe(case,inst,pin)

    def test_instance_green_page_cannot_replace_original_sdk_physical_read(self):
        case,inst,pin=self.prepare();reader=CryptoOKX1m(storage_root=case.root)
        with patch.object(reader,'page',side_effect=AssertionError('INSTANCE_GREEN_PAGE_USED')) as green,\
                patch.object(p,'_reader',return_value=reader):
            result=self.probe(case,inst,pin)
            self.assertFalse(green.called);self.assertEqual(len(result['rows']),5)

    def test_actual_four_feature_frozen_overlap_performs_one_sdk_read_without_new_source_or_publication(self):
        case,inst,pin=self.prepare('open_interest');initial=self.probe(case,inst,pin,'open_interest')
        body=initial['certificate'];windows=[]
        for kind in ('open_interest','account_long_short','top_account_long_short','top_position_long_short'):
            frontier,_=p._certificate(kind,inst,body['series_summary'],initial['rows'],
                snapshot=body['snapshot_sha256'],index=body['index'],witness=initial['physical'])
            windows.append(next_window(frontier,now_ms=frontier.certified_end_ms+20*5*p.MINUTE,count=8))
        with patch.object(p,'_rows',wraps=p._rows) as query:
            result=p.overlap(case.root.resolve(),tuple(windows),manifest_sha256=pin,guard=lambda:None,charge=lambda *a:None)
            self.assertEqual(query.call_count,1);self.assertEqual(result['rows'],initial['rows'])
            self.assertEqual(len(result['certificates']),4);self.assertFalse(result['report']['consumer_released'])


if __name__=='__main__':unittest.main()
