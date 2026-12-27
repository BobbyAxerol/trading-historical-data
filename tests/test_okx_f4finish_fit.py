"""MODELED arithmetic only, not authenticated costs or commissioning."""
from copy import deepcopy
import unittest
from tools.okx_overnight import f4finish_fit as f,f4finish_authority as a,n04_budget as d


class Fit(unittest.TestCase):
    def value(self,cpu=100000,wall=200000):
        return dict(cpu_millis=cpu,wall_millis=wall,read_bytes=1024**3,output_bytes=1024**2,
            requests=0,response_bytes=0,temp_peak_bytes=1024**2)

    def arguments(self):
        return dict(finite_cycles=self.value(),modes={m:dict(worker=self.value(),
            transaction=self.value(),evidence_sha256='a'*64) for m in d_modes()},
            prep=a.PREP,finalization=self.value(),now_ms=a.FIRST*1000)

    def test_host_cpu_is_not_compared_to_worker_capacity_but_is_fully_charged(self):
        args=self.arguments();record=args['modes']['venue']
        record['transaction']=self.value(cpu=3700000,wall=5300000)
        result=f.screen(**args)
        self.assertEqual(result['modes']['venue']['status'],'FIT_BOUND_NOT_COMMISSIONING')
        self.assertEqual(result['inclusive_new_price']['cpu_millis'],6100000)
        self.assertFalse(result['new_market_reservation_allowed'])

    def test_worker_and_transaction_clocks_fail_independently_no_truncation(self):
        for side,wall,field in (('worker',3600001,'worker.wall_millis'),
                ('transaction',5400001,'transaction.wall_millis')):
            args=self.arguments();args['modes']['venue'][side]['wall_millis']=wall
            if side=='worker':args['modes']['venue']['transaction']['wall_millis']=wall
            result=f.screen(**args)
            self.assertIn('mode.venue.'+field,result['exceeded_fields'])
            self.assertEqual(result['modes']['venue'][side]['wall_millis'],wall)
            with self.assertRaises(Exception):f.require_fit(result)

    def test_missing_mode_or_worker_omission_cannot_be_green(self):
        args=self.arguments();del args['modes']['eth-archive']
        with self.assertRaises(Exception):f.screen(**args)
        args=self.arguments();args['modes']['venue']['worker']['read_bytes']+=1
        with self.assertRaises(Exception):f.screen(**args)

    def test_all_remaining_costs_prep_failures_and_fixed_end_count(self):
        args=self.arguments();args['finite_cycles']['cpu_millis']=8000000
        result=f.screen(**args)
        self.assertIn('new_inclusive.cpu_millis',result['exceeded_fields'])
        self.assertGreater(result['inclusive_new_price']['cpu_millis'],8000000)
        args=self.arguments();args['now_ms']=a.DEADLINE*1000-200000
        self.assertIn('fixed_end.wall_millis',f.screen(**args)['exceeded_fields'])


def d_modes():return ('eth-rest','eth-archive','venue')


if __name__=='__main__':unittest.main()
