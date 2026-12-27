"""Tiny stdlib SQL cancellation fixtures; no codec or market-data IO."""
import threading
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight.a1_queries import QueryInterrupts


class Connection:
    def __init__(self):self.calls=0
    def interrupt(self):self.calls+=1


class A1QueryTests(unittest.TestCase):
    def test_watchdog_interrupts_every_active_connection_and_stop_is_sticky(self):
        interrupts=QueryInterrupts();first=Connection();second=Connection()
        with interrupts.connection(first),interrupts.connection(second):
            thread=threading.Thread(target=interrupts.stop,args=('A1_CPU_FINALIZATION_RESERVE',))
            thread.start();thread.join(1);self.assertFalse(thread.is_alive())
            self.assertEqual((first.calls,second.calls),(1,1))
            with self.assertRaisesRegex(QualificationError,'CPU_FINALIZATION'):
                interrupts.check()
        with self.assertRaisesRegex(QualificationError,'CPU_FINALIZATION'):
            with interrupts.connection(Connection()):self.fail('must not reopen')

    def test_unregister_before_caller_closes_and_no_stale_interrupt(self):
        interrupts=QueryInterrupts();first=Connection()
        with interrupts.connection(first):interrupts.check()
        interrupts.stop('A1_WALL_FINALIZATION_RESERVE');self.assertEqual(first.calls,0)

    def test_original_stop_reason_retained_and_broken_interrupt_never_allows_pass(self):
        class Broken:
            def interrupt(self):raise RuntimeError('synthetic closed connection')
        interrupts=QueryInterrupts()
        with interrupts.connection(Broken()):
            interrupts.stop('A1_HOST_FLOOR');interrupts.stop('LATER_REASON')
            self.assertEqual(interrupts.reason,'A1_HOST_FLOOR')
            with self.assertRaisesRegex(QualificationError,'HOST_FLOOR'):interrupts.check()

    def test_duplicate_registration_or_invalid_reason_refused(self):
        interrupts=QueryInterrupts();db=Connection()
        with interrupts.connection(db):
            with self.assertRaisesRegex(QualificationError,'ALREADY_REGISTERED'):
                with interrupts.connection(db):pass
        for reason in ('','x'*201,None):
            with self.assertRaises(QualificationError):interrupts.stop(reason)


if __name__=='__main__':unittest.main()
