import unittest
import hashlib
import json
from pathlib import Path
import tempfile
from unittest.mock import patch
from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import Instrument
from collectors.okx.venue_v03_packet import CAPS,PREP_DEBIT,check_budget,overlap_compare


class V03PacketTests(unittest.TestCase):
    def test_owner_caps_separate_and_prep_charged(self):
        self.assertEqual(CAPS['attempts'],600)
        self.assertEqual(CAPS['cpu_seconds'],7200)
        self.assertEqual(CAPS['cpus'],2)
        self.assertEqual(CAPS['wall_seconds'],14400)
        self.assertGreater(PREP_DEBIT,0)

    def test_all_hard_caps_fail_closed(self):
        base=dict(now=100,deadline=200,cpu=300,reads=10,output=10)
        check_budget(**base)
        for key,value in [('now',181),('cpu',7200),('reads',CAPS['read_bytes']+1),
                          ('output',CAPS['output_bytes']+1)]:
            with self.subTest(key=key),self.assertRaises(QualificationError):
                check_budget(**(base|{key:value}))

    def test_exact_archive_rest_overlap_no_float(self):
        instrument=Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT')
        native=[[str(t),'2','3','1','2.5','10','0.1','0.25','1'] for t in (60000,120000,180000)]
        samples=[dict(symbol=instrument.inst_id,native_candle=row) for row in native]
        proof=overlap_compare(samples,native,instrument,observed_ms=240000,source_sha256='a'*64)
        self.assertEqual(proof['matched'],3)
        changed=[list(row) for row in native];changed[0][7]='0.25000000000000000001'
        with self.assertRaises(QualificationError):
            overlap_compare(samples,changed,instrument,observed_ms=240000,source_sha256='a'*64)
        with self.assertRaises(QualificationError):
            overlap_compare(samples,[],instrument,observed_ms=240000,source_sha256='a'*64)

    def test_public_exports_same_objects_not_binance_replacement(self):
        from data_loader import CryptoOKX1m,CryptoBinance1m
        from primus.historical_market_data import CryptoOKX1m as public
        self.assertIs(CryptoOKX1m,public)
        self.assertIsNot(CryptoOKX1m,CryptoBinance1m)

    def test_exact_docker_envelope_and_no_mutable_checkout(self):
        from tools.run_okx_venue_v03_20261113 import docker_argv,IMAGE
        argv=docker_argv('a'*64)
        for option,value in [('--cpus','2'),('--memory','2g'),('--memory-swap','2g'),
                             ('--pids-limit','128'),('--pull','never'),('--restart','no')]:
            self.assertEqual(argv[argv.index(option)+1],value)
        self.assertIn('--read-only',argv)
        self.assertIn(IMAGE,argv)
        self.assertFalse(any('src=/srv/primus/src/' in value for value in argv))
        self.assertEqual(sum('dst=/lease' in value for value in argv),5)
        self.assertFalse(any('env-file' in value for value in argv))

    def test_r2_name_replacement_and_pin_drift_refused(self):
        from tools import run_okx_venue_v03_20261113 as launcher
        doc=dict(Id='old-cid',Image=launcher.IMAGE,RestartCount=0,State=dict(Running=True,OOMKilled=False))
        with tempfile.TemporaryDirectory() as tmp,patch.object(launcher,'R2_ROOT',Path(tmp)):
            root=Path(tmp);(root/'registration.json').write_bytes(b'{}')
            binding=dict(container_id='old-cid',registration_sha256=hashlib.sha256(b'{}').hexdigest())
            with patch.object(launcher.subprocess,'check_output',return_value=json.dumps([doc])):
                self.assertIsNone(launcher.r2_settled(binding))
                (root/'registration.json').write_bytes(b'{"changed":true}')
                with self.assertRaises(QualificationError):launcher.r2_settled(binding)
                doc['Id']='replacement-cid'
                with self.assertRaises(QualificationError):launcher.r2_settled(binding)

    def test_current_registry_carries_delivery_quarantine_not_fake_pit(self):
        from tools import okx_venue_v03_worker as worker
        records={kind:[] for kind in ('SPOT','SWAP','FUTURES')}
        for base in ('BTC','ETH','SOL','BNB','DOGE'):
            records['SWAP'].append(dict(instId=base+'-USDT-SWAP',instType='SWAP',
                instFamily=base+'-USDT',instCategory='1',state='live',listTime='1'))
        records['SPOT']=[dict(instId='BTC-USDT',instType='SPOT',instCategory='1',state='live',listTime='1')]
        records['FUTURES']=[dict(instId='BTC-USD-261225',instType='FUTURES',instFamily='BTC-USD',
            instCategory='1',state='live',listTime='1',expTime='1798185600000')]
        class Fake:
            def json(self,path,params):return json.dumps(dict(code='0',data=records[params['instType']])).encode(),123
        with tempfile.TemporaryDirectory() as tmp,patch.object(worker,'ROOT',Path(tmp)):
            selected=worker.public_instruments(Fake(),{'BTC-USD-261225'})
            self.assertNotIn('BTC-USD-261225',{item.inst_id for item in selected})
            report=json.loads((Path(tmp)/'inventory.json').read_bytes())
            self.assertFalse(report['historical_pit_proved'])
            self.assertEqual(report['unresolved_r2_listing_conflicts'],['BTC-USD-261225'])

    def test_catalogue_integration_uses_completed_source_months(self):
        from tools import okx_venue_v03_worker as worker
        requests=[]
        class Fake:
            def json(self,path,params):
                requests.append(params);return b'{"code":"0","data":[]}',123
        with tempfile.TemporaryDirectory() as tmp,patch.object(worker,'ROOT',Path(tmp)):
            documents,urls=worker.source_catalog(Fake(),[Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT')])
            self.assertEqual(urls,{})
            self.assertEqual(len(documents),len(requests))
            self.assertTrue(any(item['dateAggrType']=='daily' for item in requests))
            self.assertTrue(all(int(item['end'])<1793462400000
                for item in requests if item['dateAggrType']=='monthly'))


if __name__=='__main__':unittest.main()
