"""Synthetic stdlib source-proof/reference fixtures; NOT production acceptance."""
import datetime as dt
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1_capture import crosscheck_params,compare_overlap
from collectors.okx.numeric_archive import sha
from loaders.okx_history import OkxHistoryUnavailable
from tools.okx_overnight import n02_worker as w


class N02WorkerProofTests(unittest.TestCase):
    def fixture(self,root):
        original=dict(tasks=[]);qualification=dict(proofs=[])
        for ordinal in range(8):
            key=f'{ordinal:064x}';item=dict(logical_file_key=key,module='1',inst_type='SPOT',scope='ETH-USDT')
            sample=dict(instrument_name='ETH-USDT',trade_id=str(9007199254740993+ordinal),side='buy',
                price='2500.123456789123456789',size='0.0060349999999999996',created_time='1791158400000',source='0')
            response=dict(instId=sample['instrument_name'],tradeId=sample['trade_id'],side=sample['side'],
                px=sample['price'],sz=sample['size'],ts=sample['created_time'],source=sample['source'])
            raw=root/f'crosscheck-{ordinal+1:04d}.json';raw.write_bytes(encoded(dict(code='0',data=[response])))
            route,params=crosscheck_params(item,sample)
            proof=compare_overlap(item,sample,[response]);proof.update(attempt_id=ordinal+1,
                response_bytes=raw.stat().st_size,response_sha256=sha(raw),request=dict(path=route,params=params))
            path=root/('overlap-'+key+'.json');path.write_bytes(encoded(proof))
            original['tasks'].append(item);qualification['proofs'].append(dict(logical_file_key=key,overlap_sha256=sha(path)))
        return original,qualification

    def test_re_evaluates_all_eight_exact_native_bodies_without_fetch(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);original,qualification=self.fixture(root);charges=[]
            actual=w.native_overlap(root,original,qualification,guard=lambda:None,charge=charges.append)
            self.assertEqual(len(actual),8);self.assertTrue(all(p['native_unit']=='ETH' for p in actual))
            self.assertGreater(sum(charges),0)

    def test_changed_response_or_proof_hash_cannot_be_accepted(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);original,qualification=self.fixture(root)
            (root/'crosscheck-0001.json').write_bytes(b'changed')
            with self.assertRaisesRegex(QualificationError,'RESPONSE_PIN'):
                w.native_overlap(root,original,qualification,guard=lambda:None,charge=lambda n:None)

    def test_re_pinned_bad_request_or_values_still_fail_native_equality(self):
        for variation in ('request','value'):
            with self.subTest(variation=variation),tempfile.TemporaryDirectory() as folder:
                root=Path(folder);original,qualification=self.fixture(root);ref=qualification['proofs'][0]
                proofpath=root/('overlap-'+ref['logical_file_key']+'.json');proof=json.loads(proofpath.read_bytes())
                if variation=='request':proof['request']['params']['limit']='1'
                else:
                    raw=root/'crosscheck-0001.json';body=json.loads(raw.read_bytes());body['data'][0]['sz']='0.006035'
                    raw.write_bytes(encoded(body));proof.update(response_sha256=sha(raw),response_bytes=raw.stat().st_size)
                proofpath.write_bytes(encoded(proof));ref['overlap_sha256']=sha(proofpath)
                with self.assertRaises(QualificationError):
                    w.native_overlap(root,original,qualification,guard=lambda:None,charge=lambda n:None)

    def test_seven_proofs_never_substitute_for_all_eight(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);original,qualification=self.fixture(root);qualification['proofs'].pop()
            with self.assertRaisesRegex(QualificationError,'EIGHT_REAL_OVERLAPS'):
                w.native_overlap(root,original,qualification,guard=lambda:None,charge=lambda n:None)


class N02WorkerReferenceTests(unittest.TestCase):
    def reader(self,*,future=False,bridge=False,continuous=False):
        class Reader:
            def __init__(self,**kwargs):pass
            def coverage(self,**kwargs):
                return dict(intervals=[dict(start_ms=1735689540000,end_ms=1736294400000),
                    dict(start_ms=1791158340000,end_ms=1793750400000)],continuous_between_intervals=continuous)
            def index_asof(self,**kwargs):
                point=int(dt.datetime.fromisoformat(kwargs['as_of']).timestamp()*1000)
                return dict(known_ms=point,event_ms=point if future else point-1)
            def iter_batches(self,**kwargs):
                if not bridge:raise OkxHistoryUnavailable('OUTSIDE_ACCEPTED_CORE_HISTORY_COVERAGE')
                yield 'synthetic wrongly bridged data'
        return Reader

    def test_two_separate_past_only_intervals_and_gap_denial(self):
        charges=[]
        with patch('loaders.okx_history.OkxMarketHistory',self.reader()):
            result=w.reference_probe(Path('/synthetic'),guard=lambda:None,charge=charges.append)
        self.assertFalse(result['new_reference_capture']);self.assertEqual(len(charges),2)
        self.assertFalse(result['coverage']['continuous_between_intervals'])

    def test_future_reference_or_silent_gap_bridge_or_flattened_interval_rejected(self):
        for kwargs in (dict(future=True),dict(bridge=True),dict(continuous=True)):
            with self.subTest(kwargs=kwargs),patch('loaders.okx_history.OkxMarketHistory',self.reader(**kwargs)):
                with self.assertRaises(QualificationError):
                    w.reference_probe(Path('/synthetic'),guard=lambda:None,charge=lambda n:None)


if __name__=='__main__':unittest.main()
