"""Synthetic coordinator clocks/commands only; no Docker, runtime or queue."""
import unittest
from collectors.okx.catalog import QualificationError
from tools.okx_overnight import n02_waiter as c


class WaiterTests(unittest.TestCase):
    def setUp(self):self.now=100;self.events=[];self.guards=0
    def guard(self):self.guards+=1
    def sleep(self,value):self.now+=value
    def wait(self,reader,deadline=200):
        return c.wait_clean(reader,now=lambda:self.now,sleep=self.sleep,guard=self.guard,emit=self.events.append,deadline=deadline)
    def queue(self,run,deadline=200):
        return c.normal_queue(run,now=lambda:self.now,sleep=self.sleep,guard=self.guard,emit=self.events.append,deadline=deadline)

    def test_same_live_handle_waits_then_only_actual_ready_can_advance(self):
        values=iter([dict(status='WAIT_248_AND_ACTUAL_CLEAN_EXIT')]*2+[dict(status=c.READY)])
        self.assertEqual(self.wait(lambda:next(values))['status'],c.READY)
        self.assertEqual(self.now,160);self.assertEqual(len(self.events),2)

    def test_terminal_failure_never_becomes_ready_or_auto_retry(self):
        with self.assertRaisesRegex(QualificationError,'PREDECESSOR_NOT_CLEAN_STOP'):
            self.wait(lambda:dict(status='FAILED_N01'))
        self.assertEqual(self.now,100)

    def test_original_wait_deadline_never_renewed(self):
        with self.assertRaisesRegex(QualificationError,'ORIGINAL_N01_DEADLINE'):
            self.wait(lambda:dict(status='WAIT_248_AND_ACTUAL_CLEAN_EXIT'),deadline=160)
        self.assertEqual(self.now,160)

    def test_only_refusal75_can_retry_without_an_actual_worker_start(self):
        values=iter([75,75,0]);self.queue(lambda:next(values))
        self.assertEqual(self.now,130);self.assertEqual(len(self.events),2)
        for value in (1,124,137,-9):
            with self.subTest(value=value),self.assertRaisesRegex(QualificationError,'TEST_OR_A1_FAILED'):
                self.queue(lambda:value)

    def test_queue_cap_cannot_be_bypassed_or_renewed(self):
        with self.assertRaisesRegex(QualificationError,'QUEUE15MIN_EXHAUSTED'):self.queue(lambda:75,deadline=130)
        self.assertEqual(self.now,130)

    def test_preparation_guard_failure_never_invokes_forward_command(self):
        def guard():raise RuntimeError('cap')
        with self.assertRaisesRegex(RuntimeError,'cap'):
            c.normal_queue(lambda:self.fail('must not launch'),now=lambda:self.now,sleep=self.sleep,
                guard=guard,emit=self.events.append,deadline=200)

    def test_actual_forward_entry_always_uses_bobby_ordinary_launcher_never_sudo_bypass(self):
        command=c.normal_command()
        self.assertEqual(command[:2],['/usr/local/bin/primus-build','--'])
        self.assertEqual(command[-1],'--inside-normal-slot')
        self.assertNotIn('sudo',command)


if __name__=='__main__':unittest.main()
