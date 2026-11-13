"""Tiny metadata heartbeat fixtures; no live file or process access."""
import unittest
from collectors.okx.catalog import QualificationError
from tools.okx_overnight.status import report,capture_costs


class StatusTests(unittest.TestCase):
    def value(self,running=True,oom=False,code=0):
        return report({},dict(activation_sha256='a'*64,head='commit',source_zip_sha256='c'*64,
            deadline_amendment=dict(prior_cpu_seconds_charged=16685,deadline_epoch=1794561873)),
            dict(container_id='b'*64),dict(Running=running,OOMKilled=oom,Dead=False,Error='',Restarting=False,ExitCode=code),
            dict(total_cpu_seconds_charged=17000,completed_files=168,output_bytes=10,updated_at='time'),
            dict(http_attempts=177,response_charged_bytes=375836283,captured_files=169),now=1)

    def test_progress_is_not_full_acceptance(self):
        value=self.value();self.assertEqual(value['completed_files'],168)
        self.assertFalse(value['consumer_released']);self.assertEqual(value['new_worker_starts'],1)
        self.assertEqual(value['n02_status'],'WAIT_CLEAN248_GATE')

    def test_terminal_zero_is_not_claimed_complete(self):
        self.assertIn('REQUIRES_248',self.value(False)['status'])

    def test_oom_or_nonzero_cannot_auto_retry(self):
        for value in (self.value(False,True,137),self.value(False,False,1)):
            self.assertEqual(value['status'],'STOPPED_N01_RETAIN_CHECKPOINT_AND_COSTS')

    def costs(self,*,running=False,code=0,oom=False,progress=17000,receipt=None):
        return capture_costs(dict(Running=running,ExitCode=code,OOMKilled=oom,Dead=False,
            Error='',Restarting=False),dict(total_cpu_seconds_charged=progress),receipt,prior_cpu=16685)

    def test_live_process_does_not_settle_early_receipt(self):
        value=self.costs(running=True,receipt=dict(status='N01_ALL248_PRIVATE_NUMERIC_CANDIDATES',
            total_cpu_seconds_charged=18000))
        self.assertEqual(value['cpu_seconds_charged'],17000)
        self.assertFalse(value['terminal_accounting_complete'])
        self.assertEqual(value['cpu_accounting_basis'],'LIVE_PROCESS_PROGRESS_LOWER_BOUND')

    def test_clean_terminal_uses_final_receipt_and_finalization_reserve(self):
        value=self.costs(receipt=dict(status='N01_ALL248_PRIVATE_NUMERIC_CANDIDATES',
            total_cpu_seconds_charged=18000.25))
        self.assertEqual(value['cpu_seconds_charged'],18003)
        self.assertTrue(value['terminal_accounting_complete'])

    def test_guard_failure_cannot_refund_later_progress(self):
        value=self.costs(code=1,progress=19000.5,receipt=dict(status='STOPPED_RETAINED_NO_IMPLICIT_RETRY',
            total_cpu_seconds_charged=18000))
        self.assertEqual(value['cpu_seconds_charged'],19003)
        self.assertTrue(value['terminal_accounting_complete'])

    def test_missing_mismatched_or_nonfinite_terminal_costs_charge_unknown_ceiling(self):
        for receipt in (None,{},dict(status='STOPPED_RETAINED_NO_IMPLICIT_RETRY',total_cpu_seconds_charged=18000),
            dict(status='N01_ALL248_PRIVATE_NUMERIC_CANDIDATES',total_cpu_seconds_charged=float('nan')),
            dict(status='N01_ALL248_PRIVATE_NUMERIC_CANDIDATES',total_cpu_seconds_charged=True)):
            with self.subTest(receipt=receipt):
                value=self.costs(receipt=receipt)
                self.assertEqual(value['cpu_seconds_charged'],60000)
                self.assertFalse(value['terminal_accounting_complete'])
                self.assertIn('NOT_MEASURED',value['cpu_accounting_basis'])

    def test_oom_accounting_is_not_qualified_from_a_written_receipt(self):
        value=self.costs(oom=True,code=137,receipt=dict(status='STOPPED_RETAINED_NO_IMPLICIT_RETRY',
            total_cpu_seconds_charged=18000))
        self.assertEqual(value['cpu_seconds_charged'],60000)
        self.assertFalse(value['terminal_accounting_complete'])

    def test_invalid_progress_costs_never_become_zero(self):
        for value in (float('nan'),float('inf'),True,16684):
            with self.assertRaisesRegex(QualificationError,'FINITE_MONOTONIC_PROGRESS_CPU'):
                self.costs(running=True,progress=value)


if __name__=='__main__':unittest.main()
