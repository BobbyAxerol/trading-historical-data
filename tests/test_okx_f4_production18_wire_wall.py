"""Generated SQLite/timer tests only; no provider, original DB or raw IO."""
import signal
import sqlite3
import time
import unittest
from types import SimpleNamespace
from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f4_production18_wire_wall as w


class WireWallTests(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:',isolation_level=None)
        self.addCleanup(self.db.close);self.clock=[0.0]
    def meter(self):return w.WireWall(self.db,'a'*64,clock=lambda:self.clock[0])
    def operation(self,seconds):
        def call(timeout):
            self.assertLessEqual(timeout,10);self.clock[0]+=seconds
            return 'generated'
        return call

    def test_import_and_construction_do_not_mutate_any_ledger(self):
        self.meter()
        self.assertFalse(self.db.execute('SELECT 1 FROM sqlite_master').fetchall())

    def test_reopening_source_adapters_never_renews_shared_cycle_wall(self):
        self.assertEqual(self.meter().run(self.operation(550)),'generated')
        self.assertEqual(self.meter().run(self.operation(550)),'generated')
        self.assertEqual(self.meter().state(),(1100000,0,0))
        with self.assertRaisesRegex(QualificationError,'STOP_RETAINED'):
            self.meter().run(self.operation(101))
        with self.assertRaisesRegex(QualificationError,'STOP_RETAINED'):
            self.meter().run(self.operation(0))

    def test_unknown_inflight_after_crash_cannot_be_adopted_or_reset(self):
        self.meter().state()
        self.db.execute('UPDATE '+w.TABLE+' SET active=1')
        with self.assertRaisesRegex(QualificationError,'STOP_RETAINED'):
            self.meter().run(self.operation(0))
        self.assertEqual(self.meter().state(),(0,1,0))

    def test_transport_error_is_retained_and_same_cycle_cannot_retry(self):
        def error(_):self.clock[0]+=3;raise OSError('generated')
        with self.assertRaises(OSError):self.meter().run(error)
        self.assertEqual(self.meter().state(),(3000,0,1))
        with self.assertRaises(QualificationError):self.meter().run(self.operation(0))

    def test_original_venue_adapter_uses_same_durable_meter_across_instances(self):
        from tools.okx_overnight.f_finish_f4_venue import VenueWire,MAX_CYCLE_GETS
        self.assertEqual(MAX_CYCLE_GETS,675)
        wire=object.__new__(VenueWire);wire.ledger=SimpleNamespace(db=self.db)
        wire.cycle='a'*64;calls=[]
        wire.transport=lambda url,timeout,maximum:calls.append((url,timeout,maximum)) or b'generated'
        self.assertEqual(wire._transport_response('https://generated.invalid',16),b'generated')
        self.assertEqual(calls,[('https://generated.invalid',10,16)])
        self.db.execute('UPDATE '+w.TABLE+' SET used_ms=?,failed=1',(w.LIMIT_MS,))
        other=object.__new__(VenueWire);other.ledger=wire.ledger;other.cycle=wire.cycle
        other.transport=wire.transport
        with self.assertRaises(QualificationError):other._transport_response('https://generated.invalid',16)
        self.assertEqual(len(calls),1)

    def test_hard_cumulative_timer_stops_inside_blocking_io(self):
        meter=w.WireWall(self.db,'a'*64)
        meter.state();self.db.execute('UPDATE '+w.TABLE+' SET used_ms=?',(w.LIMIT_MS-20,))
        started=time.monotonic()
        with self.assertRaises((TimeoutError,QualificationError)):
            meter.run(lambda _:time.sleep(.2))
        self.assertLess(time.monotonic()-started,.15)
        self.assertEqual(meter.state()[2],1)

    def test_existing_outer_deadline_is_preserved_not_restarted(self):
        old_handler=signal.getsignal(signal.SIGALRM);old_timer=signal.getitimer(signal.ITIMER_REAL)
        try:
            signal.setitimer(signal.ITIMER_REAL,5)
            self.meter().run(self.operation(2))
            remaining=signal.getitimer(signal.ITIMER_REAL)[0]
            self.assertGreater(remaining,4.8);self.assertLessEqual(remaining,5)
            self.assertEqual(signal.getsignal(signal.SIGALRM),old_handler)
        finally:
            signal.setitimer(signal.ITIMER_REAL,0)
            signal.signal(signal.SIGALRM,old_handler)
            if old_timer[0]:signal.setitimer(signal.ITIMER_REAL,*old_timer)


if __name__=='__main__':unittest.main()
