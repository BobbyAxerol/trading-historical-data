"""Prepared actual lifecycle-codec fixtures; NOT_RUN while N01 writer active."""
import datetime as dt
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.supplement_plan import START,END
from collectors.okx.supplement_s1 import lifecycle_capture
from collectors.okx.history_ingest import encoded
from tools.okx_overnight.n02_worker import lifecycle_audit


class N02WorkerCodecTests(unittest.TestCase):
    def fixture(self,root):
        result=dict(lifecycle=[])
        for kind in ('OPTION','FUTURES'):
            def group(stamp):
                day=dt.datetime.fromtimestamp(stamp/1000,dt.timezone.utc).strftime('%y%m%d')
                instrument='ETH-USD-'+day+('-2500-C' if kind=='OPTION' else '')
                return dict(ts=str(stamp),details=[dict(insId=instrument,
                    type='exercised' if kind=='OPTION' else 'delivery',px='2235.7612653382866148')])
            class Client:
                pages=[[group(END-86400000)],[group(START-86400000)]]
                def get(self,*args):return self.pages.pop(0)
            item=dict(path='/api/v5/public/delivery-exercise-history',params=dict(instType=kind,instFamily='ETH-USD'),max_pages=2)
            actual=lifecycle_capture(Client(),item,root/('lifecycle-'+kind),guard=lambda:None)
            result['lifecycle'].append(dict(inst_type=kind,**actual))
        return result

    def test_fresh_source_normalization_exact_readback_both_native_lifecycle_kinds(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);result=self.fixture(root);charges=[]
            actual=lifecycle_audit(root,result,guard=lambda:None,charge=charges.append)
            self.assertEqual([x['rows'] for x in actual],[1,1]);self.assertGreater(sum(charges),0)
            self.assertTrue(all(x['native_readback'] and not x['payoff_or_account_cashflow'] for x in actual))

    def test_raw_source_revision_does_not_silently_keep_old_numeric_values(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);result=self.fixture(root);path=root/'lifecycle-OPTION/page-00.json'
            body=json.loads(path.read_bytes());body['rows'][0]['details'][0]['px']='2236';path.write_bytes(encoded(body))
            with self.assertRaisesRegex(QualificationError,'EXACT_NATIVE_READBACK'):
                lifecycle_audit(root,result,guard=lambda:None,charge=lambda n:None)


if __name__=='__main__':unittest.main()
