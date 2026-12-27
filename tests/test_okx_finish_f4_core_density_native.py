"""Generated maximum native pages through ORIGINAL capture/audit/projector.

No real provider or market cadence claim. In particular dense funding/borrow
timestamps are synthetic stress, not evidence of natural source frequency.
"""
import json
import resource
import time
import unittest

from collectors.okx.history_operations import CycleLimits
from collectors.okx.history_storage import numeric_row
from collectors.okx.venue_journal import encoded
from tools.okx_overnight.a1_meter import process_io
from tools.okx_overnight import n04_cycle
from tests.test_okx_finish_f4_acceptance import START,CYCLE
from tests.test_okx_finish_f4_core_acceptance import source
from tests.test_okx_finish_f4_core_bridge import fixture
from tests.test_okx_finish_f4_trades import fixture as trades_fixture,trade
from tests.test_okx_finish_f4_core_candidate_native import NativeCoreCandidateTests as Original


class NativeCoreDensityTests(unittest.TestCase):
    def projected(self,bridge,rows,old_end,limits):
        base,public,profile,charges,old=Original.public(self,rows,bridge.request,old_end)
        result=Original.prepare(self,bridge,public,profile,base/'delta',charges,limits)
        self.assertEqual(result['overlap_rows'],1)
        self.assertEqual(result['new_rows'],len(rows)-1)
        self.assertEqual(result['new_profile']['parts'][0],profile['parts'][0])
        self.assertFalse(result['consumer_released'])
        import pyarrow.parquet as pq
        actual=[]
        for ref in result['projection']['parts']:
            actual.extend(pq.read_table(base/'delta'/ref['path']).to_pylist())
        self.assertEqual(actual,[numeric_row(r) for r in rows[1:]])
        self.assertEqual(old,[numeric_row(rows[0]) | dict(
            observed_at_ms=rows[0]['observed_at_ms']-1000,source_sha256='a'*64)])
        return result

    def measure(self,kind,call):
        cpu=time.process_time();wall=time.monotonic();reads=process_io()['rchar']
        result=call()
        print('F4_CORE_DENSITY '+json.dumps(dict(kind=kind,source_rows=result['new_rows']+1,
            new_rows=result['new_rows'],cpu_seconds=time.process_time()-cpu,
            wall_seconds=time.monotonic()-wall,rchar_bytes=process_io()['rchar']-reads,
            peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            provider_requests=0,consumer_released=False)),flush=True)

    def nontrade(self,kind,identity,count,step):
        with fixture(kind,identity,span_minutes=300) as (model,wire,journal,request,bridge,binding,get):
            # captured() already observed real generated venue pages. Never
            # backdate their shared durable clock for this new native scope.
            model.now=max(model.now,request.end_ms+60000)
            width=count//3
            values=[source(kind,identity,START+i*step) for i in reversed(range(count))]
            pages=[values[i:i+width] for i in range(0,count,width)]
            def transport(*args):
                model.calls.append(args)
                return encoded(dict(code='0',data=pages.pop(0))),dict(http_status=200)
            wire.transport=transport
            limits=CycleLimits(3,6*1024**2,model.now+60000)
            def sleep(seconds):model.now+=round(seconds*1000)
            n04_cycle.stage(bridge.journal,request,cycle_id=CYCLE,limits=limits,wire=bridge.wire,
                guard=lambda:None,emit=lambda v:None,now_ms=lambda:model.now,sleep=sleep)
            self.assertEqual(pages,[]);self.assertEqual(len(model.calls),5)
            rows=bridge.audit_source(limits=limits)['rows'];self.assertEqual(len(rows),count)
            # One OLD observation with a valid native interval: index must
            # end at a whole minute; sparse event windows retain ms bounds.
            return self.projected(bridge,rows,START+step,limits)

    def test_three_index_pages_300_exact_minutes(self):
        self.measure('index',lambda:self.nontrade('index','ETH-USD',300,60000))

    def test_three_funding_pages_1200_exact_events(self):
        self.measure('funding',lambda:self.nontrade('funding','ETH-USDT-SWAP',1200,1))

    def test_three_borrow_pages_300_exact_events(self):
        self.measure('borrow',lambda:self.nontrade('borrow','ETH',300,1))

    def test_three_trade_pages_strict_boundary_all_ids(self):
        def run():
            with trades_fixture() as (model,journal,request,bridge,box,factory):
                values=[trade(i,START+i-2) for i in range(300,1,-1)]+[trade(1,START-1)]
                for offset in range(0,300,100):
                    model.now+=1010;model.body=encoded(dict(code='0',data=values[offset:offset+100]))
                    bridge.step()
                rows=bridge.audit_source()['rows'];self.assertEqual(len(rows),299)
                self.assertEqual(len(model.calls),5)
                return self.projected(bridge,rows,START+1,None)
        self.measure('trades',run)
