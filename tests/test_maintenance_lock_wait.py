"""Bounded lock waiting is live, but cannot erase actual collector errors."""
import fcntl
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.common.locks import FileLock


class FileLockWaitTests(unittest.TestCase):
    def test_legacy_default_still_uses_blocking_flock(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, STATE_ROOT=tmp):
            with patch('collectors.common.locks.fcntl.flock') as flock:
                with FileLock('fixture'):
                    self.assertEqual(flock.call_args.args[1], fcntl.LOCK_EX)

    def test_wait_keeps_heartbeat_over_twenty_minutes_then_acquires(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, STATE_ROOT=tmp):
            waits=[]; now=[0.0]; calls=[0]
            def flock(fd, flags):
                if flags == fcntl.LOCK_UN: return
                calls[0]+=1
                if calls[0] <= 50: raise BlockingIOError()
            def sleep(delay): now[0]+=delay
            with patch('collectors.common.locks.fcntl.flock',side_effect=flock), \
                    patch('collectors.common.locks.time.monotonic',side_effect=lambda:now[0]), \
                    patch('collectors.common.locks.time.sleep',side_effect=sleep):
                with FileLock('maintenance/single_heavy',on_wait=waits.append,timeout_seconds=1800):
                    self.assertEqual(len(waits),50)
                    self.assertGreater(now[0],1200)
                    self.assertLessEqual(max(b-a for a,b in zip(waits,waits[1:])),30)

    def test_timeout_and_callback_failure_close_fd(self):
        for callback in (lambda _:None, lambda _:(_ for _ in ()).throw(RuntimeError('heartbeat failed'))):
            with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, STATE_ROOT=tmp):
                lock=FileLock('fixture',on_wait=callback,poll_seconds=.001,timeout_seconds=.002)
                with patch('collectors.common.locks.fcntl.flock',side_effect=BlockingIOError):
                    with self.assertRaises((TimeoutError,RuntimeError)): lock.__enter__()
                self.assertIsNone(lock.fd)

    def test_actual_kernel_contention_and_no_writer_overlap(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, STATE_ROOT=tmp):
            with FileLock('fixture'):
                lock=FileLock('fixture',on_wait=lambda _:None,poll_seconds=.001,timeout_seconds=.003)
                with self.assertRaises(TimeoutError): lock.__enter__()
            with FileLock('fixture',on_wait=lambda _:None): pass

    def test_invalid_wait_limits_rejected(self):
        for kwargs in ({'poll_seconds':0},{'poll_seconds':float('inf')},{'timeout_seconds':-1}):
            with self.assertRaises(ValueError): FileLock('fixture',**kwargs)


class MaintenanceHeartbeatWaitTests(unittest.TestCase):
    def test_wait_reports_liveness_without_success_and_preserves_error(self):
        from collectors.data_health_maintenance import maintenance_lock
        from collectors.common.manifest import Heartbeat
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, STATE_ROOT=tmp):
            hb=Heartbeat('maintenance_vn_daily')
            hb.beat(status='ok')
            callback=maintenance_lock(hb,'maintenance/single_heavy').on_wait
            callback(1500)
            state=hb.state.read()
            self.assertEqual(state['status'],'sleeping')
            self.assertEqual(state['activity'],'waiting_for_lock')
            self.assertEqual(state['waited_seconds'],1500)
            self.assertNotIn('completed',state)
            hb.beat(status='error',error_type='SourceUnavailable')
            callback(1530)
            self.assertEqual(hb.state.read()['status'],'error')
            self.assertEqual(hb.state.read()['error_type'],'SourceUnavailable')


if __name__=='__main__': unittest.main()
