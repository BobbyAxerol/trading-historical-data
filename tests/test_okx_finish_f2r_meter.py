"""Generated pure accounting/transport plan fixtures, no real sockets/native."""
import unittest
from tools.okx_overnight import f_finish_f2r_meter as m,f_finish_f2r_budget as b


class ControllerMeterTests(unittest.TestCase):
    def values(self):
        return dict(started=b.FIRST,now=b.FIRST+1,cpu_seconds=1,rchar_bytes=100,
            logical_bytes=200,output_bytes=100,deadline=b.DEADLINE)

    def test_cpu_read_clock_are_distinct_and_saved_before_refusal(self):
        for field,value,reason in [('cpu_seconds',2500,'CPU'),('rchar_bytes',m.CAPS['read_bytes']+1,'READ'),
            ('now',b.DEADLINE,'CLOCK'),('output_bytes',m.CAPS['output_bytes'],'OUTPUT')]:
            values=self.values();values[field]=value;receipts=[]
            with self.subTest(field=field),self.assertRaisesRegex(b.original.Refused,reason):
                m.checked(persist=receipts.append,**values)
            self.assertEqual(len(receipts),1)
            self.assertEqual(receipts[0]['operands']['now_epoch' if field=='now' else field],value)
            self.assertEqual(receipts[0]['refusal_reasons'],['F2R_CONTROL_'+reason])

    def test_multiple_operands_preserved_not_combined_unknown(self):
        values=self.values();values.update(cpu_seconds=2500,rchar_bytes=m.CAPS['read_bytes']+1,now=b.DEADLINE)
        report=m.operands(**values)
        self.assertEqual(set(report['refusal_reasons']),{'F2R_CONTROL_CPU','F2R_CONTROL_READ','F2R_CONTROL_CLOCK'})

    def test_socket_read_and_actual_parent_children_both_counted(self):
        result=m.operands(**self.values());self.assertEqual(result['read_bytes_charged'],300)
        self.assertTrue(result['forward_allowed']);self.assertFalse(result['consumer_released'])

    def test_nonfinite_bool_or_fractional_byte_counter_fails_closed(self):
        for field,value in [('now',float('nan')),('cpu_seconds',True),('logical_bytes',1.2),('rchar_bytes',-1)]:
            changed=self.values();changed[field]=value
            self.assertEqual(m.operands(**changed)['refusal_reasons'],['F2R_CONTROL_INVALID_MEASUREMENT'])

    def plan(self,**updates):
        values=dict(measurements=[dict(name='all_fast_guards',period_seconds=15,
            samples=[dict(cpu_seconds=.01,read_bytes=65536),dict(cpu_seconds=.02,read_bytes=131072)])],
            window_seconds=27*3600,setup_cpu=50,setup_read=16*m.MIB)
        values.update(updates);return m.remaining_plan(**values)

    def test_whole_lifetime_endpoint_and_uncertainty_margin_included(self):
        result=self.plan();self.assertEqual(result['probes'][0]['calls'],6481)
        self.assertEqual(result['uncertainty_multiplier'],2)
        self.assertEqual(result['status'],'F2R_CONTROLLER_MEASURED_PLAN_FITS_NOT_RUNTIME_ADMISSION')

    def test_cold_read_spike_can_stop_before_worker(self):
        result=self.plan(measurements=[dict(name='slow',period_seconds=60,samples=[
            dict(cpu_seconds=1,read_bytes=16*m.MIB),dict(cpu_seconds=.1,read_bytes=m.MIB)])])
        self.assertEqual(result['status'],'F2R_CONTROLLER_FIT_STOP')

    def test_no_single_sample_zero_missing_or_backdated_lifetime_proof(self):
        for samples in ([],[dict(cpu_seconds=.1,read_bytes=1)],
            [dict(cpu_seconds=.1,read_bytes=0)]*2,[dict(cpu_seconds=0,read_bytes=1)]*2):
            with self.assertRaises(b.original.Refused):
                self.plan(measurements=[dict(name='x',period_seconds=15,samples=samples)])


if __name__=='__main__':unittest.main()
