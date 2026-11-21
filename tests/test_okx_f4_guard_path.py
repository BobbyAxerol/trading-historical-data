"""Generated guard fixtures; never market/actual commissioning evidence."""
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f4_guard_path as g, f4r_context as c
from tools.okx_overnight import f4guard_authority as authority
from tests.test_okx_finish_f4_worker import session_model,RELATIVE,NOW
from tools.okx_overnight import f_finish_f4_worker as w


class ScheduleTests(unittest.TestCase):
    def model(self):
        state=SimpleNamespace(last=float('-inf'),last_host=float('-inf'))
        calls=[];clock=[0.]
        args=dict(reserved=0,force=False,quick=lambda:calls.append('quick'),
            allocate=lambda:(calls.append('allocation') or dict(output_bytes=10,temp_bytes=0)),
            check=lambda sizes:calls.append('resource'),host=lambda:calls.append('host'))
        return state,calls,clock,args

    def test_hundred_read_checks_do_not_walk_or_fsync_hundred_times(self):
        state,calls,clock,args=self.model()
        with patch.object(g.time,'monotonic',side_effect=lambda:clock[0]):
            for _ in range(100):g.run(state,**args)
        self.assertEqual(calls.count('allocation'),1);self.assertEqual(calls.count('host'),1)
        self.assertGreaterEqual(calls.count('quick'),100);self.assertGreaterEqual(calls.count('resource'),100)

    def test_force_output_and_network_reservations_recheck_all_paths(self):
        for change in (dict(force=True),dict(reserved=1)):
            state,calls,clock,args=self.model()
            with patch.object(g.time,'monotonic',return_value=0.):
                g.run(state,**args);g.run(state,**dict(args,**change))
            self.assertEqual(calls.count('allocation'),2);self.assertEqual(calls.count('host'),2)

    def test_completion_cadence_cannot_rewalk_after_slow_allocation(self):
        state,calls,clock,args=self.model()
        def walk():clock[0]+=1.;calls.append('allocation');return dict(output_bytes=2,temp_bytes=0)
        args['allocate']=walk
        with patch.object(g.time,'monotonic',side_effect=lambda:clock[0]):
            g.run(state,**args);g.run(state,**args)
            clock[0]+=.6;g.run(state,**args)
        self.assertEqual(calls.count('allocation'),2)

    def test_exceptions_never_cache_success_or_skip_next_required_walk(self):
        state,calls,clock,args=self.model()
        args['check']=lambda sizes:(_ for _ in ()).throw(ValueError('STOP'))
        with self.assertRaises(ValueError):g.run(state,**args)
        self.assertFalse(hasattr(state,'_guard_sizes'))

    def test_progress_fsync_cadence_and_terminal_force(self):
        state=SimpleNamespace();clock=[0.];calls=[]
        with patch.object(g.time,'monotonic',side_effect=lambda:clock[0]):
            for _ in range(100):g.progress(state,write=lambda:calls.append(1))
            clock[0]+=.6;g.progress(state,write=lambda:calls.append(1))
            g.progress(state,write=lambda:calls.append(1),force=True)
        self.assertEqual(len(calls),3)

    def test_offline_context_never_joins_market_contexts_or_changes_phase_caps(self):
        from tools.okx_overnight.f4_production18_phase import CAPS
        self.assertTrue(set(c.OFFLINE_CONTEXTS).isdisjoint(c.FULL_CONTEXTS))
        self.assertIsNone(authority.WORKER_TOKEN)
        self.assertEqual(CAPS['worker_old'],(92.677285,3528086653))

    def test_offline_metadata_context_is_complete_but_has_no_market_origin(self):
        import os
        for name in c.OFFLINE_CONTEXTS:
            with patch.dict(os.environ,{c.KEY:name}):
                value=c.context()
                self.assertIsNone(value['worker_token'])
                self.assertEqual(value['origin'],value['root']/'NO-MARKET-ORIGIN.json')
                self.assertEqual(value['stage'],value['root']/'NO-MARKET')

    def test_matching_has_no_new_baseline_or_work_lease_factory(self):
        import inspect
        from tools.okx_overnight.f4guard_measure import Guard
        source=inspect.getsource(Guard)
        self.assertIn("baseline['allocation_bytes']",source)
        self.assertIn("self.prior['allocation_baseline_bytes']",source)
        self.assertNotIn('.reserve(',source)
        self.assertNotIn('self.baseline=self.allocate()',source)


class ProductionSessionTests(unittest.TestCase):
    def test_repeated_read_decode_charges_still_charge_every_byte(self):
        with session_model() as m,w.Session(RELATIVE,m.pin) as s,patch.object(w,'allocation',wraps=w.allocation) as alloc:
            with patch.object(g.time,'monotonic',return_value=s.last):
                for _ in range(100):s.charge_decode(123)
            self.assertEqual(s.logical,12300);alloc.assert_not_called()

    def test_read_limit_is_immediate_inside_allocation_cadence(self):
        with session_model() as m,w.Session(RELATIVE,m.pin) as s:
            with self.assertRaisesRegex(QualificationError,'CPU_READ_TEMP_OUTPUT_GROWTH_OR_TIME_STOP'):
                s.charge_decode(2*w.GIB)

    def test_stale_ack_is_immediate_inside_allocation_cadence(self):
        with session_model() as m,w.Session(RELATIVE,m.pin) as s:
            m.ack['epoch']=NOW-90;(m.folder/'guard.json').write_bytes(w.finite.encoded(m.ack))
            with self.assertRaises(QualificationError):s.charge_decode(1)

    def test_expired_or_revoked_lease_is_immediate(self):
        with session_model() as m,w.Session(RELATIVE,m.pin) as s:
            s.fdb.execute("UPDATE reservations SET state='FAILED'")
            with self.assertRaises(QualificationError):s.charge_decode(1)

    def test_force_pin_or_mount_change_fails_before_forward_work(self):
        for fault in ('pin','mount'):
            with self.subTest(fault=fault),session_model() as m,w.Session(RELATIVE,m.pin) as s:
                if fault=='pin':(m.folder/'request-plan.json').write_bytes(b'{}')
                else:s.reg['storage_identity']=[0,0]
                with self.assertRaises(QualificationError):s.guard(force=True)

    def test_allocation_highwater_survives_a_smaller_following_scan(self):
        with session_model() as m,w.Session(RELATIVE,m.pin) as s:
            high=s.output_highwater
            with patch.object(w,'allocation',return_value=dict(output_bytes=0,temp_bytes=0)):
                s.guard(force=True)
            self.assertGreaterEqual(s.output_highwater,high)


if __name__=='__main__':unittest.main()
