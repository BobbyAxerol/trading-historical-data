"""Tiny stdlib arithmetic fixtures, not runtime ledger authentication."""
import unittest
from tools.okx_overnight.f_finish_budget import costs
from tools.okx_overnight.f3_whole_cost import whole_screen

GIB = 1024**3


class WholeCostTests(unittest.TestCase):
    def screen(self, **changes):
        args = dict(sql_totals=costs(cpu_millis=199879954,read_bytes=4393583771648,
                output_bytes=184941543424),
            sql_f3_totals=costs(cpu_millis=6566379,read_bytes=1901865205760,
                output_bytes=16466837504),
            inclusive_f3=costs(cpu_millis=7036379,read_bytes=1903207383040,
                output_bytes=16514023424),
            non_sql_packets=[dict(packet_id='F2P',debit=costs(cpu_millis=8000000,
                    read_bytes=48*GIB,output_bytes=6*GIB)),
                dict(packet_id='N3',debit=costs(cpu_millis=8000000,
                    read_bytes=80*GIB,output_bytes=6*GIB))],
            new_reservation=costs(cpu_millis=27750000,read_bytes=int(385.5*GIB),
                output_bytes=3*GIB+40*1024**2),
            whole_caps=costs(cpu_millis=185000000,read_bytes=5487*GIB,
                output_bytes=284*GIB,requests=4000,response_bytes=16*GIB))
        args.update(changes)
        return whole_screen(**args)

    def test_f3_fit_does_not_hide_failed_whole_cpu_cap(self):
        result = self.screen()
        self.assertEqual(result['status'], 'WHOLE_F_SCREEN_STOP')
        self.assertEqual(result['exceeded_fields'], ['cpu_millis'])
        self.assertEqual(result['whole_before']['cpu_millis'],216349954)
        self.assertEqual(result['whole_if_reserved']['cpu_millis'],244099954)

    def test_prior_cap_would_fit_but_is_not_automatically_selected(self):
        cap=costs(cpu_millis=316000000,read_bytes=5487*GIB,output_bytes=284*GIB,
            requests=4000,response_bytes=16*GIB)
        result=self.screen(whole_caps=cap)
        self.assertEqual(result['exceeded_fields'],[])
        self.assertEqual(result['whole_caps'],cap)
        self.assertEqual(self.screen()['whole_caps']['cpu_millis'],185000000)
        self.assertFalse(result['worker_admitted'])

    def test_side_packets_and_inclusive_f3_are_counted_exactly_once(self):
        result=self.screen()
        self.assertEqual(result['whole_before']['read_bytes'],4532364902400)
        self.assertEqual(result['whole_before']['output_bytes'],197873631232)
        self.assertEqual(result['whole_if_reserved']['read_bytes'],4946292375552)

    def test_duplicate_global_packet_is_refused(self):
        entry=dict(packet_id='N3',debit=costs(cpu_millis=1))
        with self.assertRaises(RuntimeError):self.screen(non_sql_packets=[entry,entry])

    def test_inclusive_history_cannot_be_lower_than_already_settled_sql(self):
        with self.assertRaises(RuntimeError):self.screen(inclusive_f3=costs())

    def test_missing_unknown_or_boolean_cost_is_refused(self):
        for cost in ({'cpu_millis':1},{**costs(),'extra':1},{**costs(),'cpu_millis':True}):
            with self.subTest(cost=cost),self.assertRaises(RuntimeError):
                self.screen(new_reservation=cost)

    def test_read_and_output_still_gate_independently(self):
        result=self.screen(whole_caps=costs(cpu_millis=316000000,read_bytes=1,
            output_bytes=1,requests=4000,response_bytes=16*GIB))
        self.assertEqual(result['exceeded_fields'],['output_bytes','read_bytes'])

    def test_planning_never_claims_authentication_or_release(self):
        result=self.screen()
        self.assertFalse(result['inputs_authenticated_by_this_helper'])
        self.assertFalse(result['consumer_released'])
        self.assertFalse(result['old_costs_reset'])


if __name__=='__main__':unittest.main()
