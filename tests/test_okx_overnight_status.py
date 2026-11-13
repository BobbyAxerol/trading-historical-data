"""Tiny metadata heartbeat fixtures; no live file or process access."""
import unittest
from tools.okx_overnight.status import report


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


if __name__=='__main__':unittest.main()
