"""Generated guard fixtures; never market/actual commissioning evidence."""
import json
import io
import os
from pathlib import Path
import tempfile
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
    def test_cpu_limit_is_immediate_inside_allocation_cadence(self):
        with session_model() as m,w.Session(RELATIVE,m.pin) as s:
            (s.cgroup/'cpu.stat').write_text('usage_usec 1000000000000\n')
            with self.assertRaises(QualificationError):s.charge_decode(1)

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


class AckSnapshotTests(unittest.TestCase):
    def test_atomic_replace_reproduces_old_reader_and_new_snapshot_survives(self):
        real=os.fdopen
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'guard.json';next_path=Path(directory)/'next.json'
            old=b'{"epoch":1}';new=b'{"epoch":2}'
            def replace(fd,*args,**kwargs):
                os.replace(next_path,path)
                return real(fd,*args,**kwargs)
            for reader,fails in ((w.bounded,True),(g.ack_snapshot,False)):
                path.write_bytes(old);next_path.write_bytes(new)
                with patch.object(os,'fdopen',side_effect=replace):
                    if fails:
                        with self.assertRaises(QualificationError):reader(path)
                    else:self.assertEqual(reader(path),old)
                self.assertEqual(path.read_bytes(),new)

    def test_unlinked_open_snapshot_survives(self):
        real=os.fdopen
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'guard.json';path.write_bytes(b'{}')
            def unlink(fd,*args,**kwargs):
                path.unlink();return real(fd,*args,**kwargs)
            with patch.object(os,'fdopen',side_effect=unlink):self.assertEqual(g.ack_snapshot(path),b'{}')

    def test_in_place_mutation_fails_even_same_size(self):
        real=os.fdopen
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'guard.json';path.write_bytes(b'{"a":1}')
            def mutate(fd,*args,**kwargs):
                before=path.stat();path.write_bytes(b'{"a":2}')
                os.utime(path,ns=(before.st_atime_ns,before.st_mtime_ns+1000000))
                return real(fd,*args,**kwargs)
            with patch.object(os,'fdopen',side_effect=mutate):
                with self.assertRaises(QualificationError):g.ack_snapshot(path)

    def test_oversize_symlink_and_partial_read_fail(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'guard.json';path.write_bytes(b'{}')
            alias=path.with_name('alias');alias.symlink_to(path)
            with self.assertRaises(QualificationError):g.ack_snapshot(alias)
            with self.assertRaises(QualificationError):g.ack_snapshot(path,1)
            with patch.object(os,'fdopen',return_value=io.BytesIO(b'{')):
                with self.assertRaises(QualificationError):g.ack_snapshot(path)

    def test_hardlink_and_fifo_fail(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'guard.json';path.write_bytes(b'{}')
            os.link(path,path.with_name('alias'))
            with self.assertRaises(QualificationError):g.ack_snapshot(path)
            fifo=path.with_name('fifo');os.mkfifo(fifo)
            with self.assertRaises(QualificationError):g.ack_snapshot(fifo)

    def test_every_snapshot_still_checks_freshness_cid_and_pins(self):
        for change in ({'epoch':NOW-90},{'epoch':NOW+1},{'container_id':'0'*64},
                {'manifest_sha256':'0'*64},{'registration_sha256':'0'*64},
                {'profile_qualified':False}):
            with self.subTest(change=change),session_model() as m,w.Session(RELATIVE,m.pin) as s:
                m.ack.update(change);(m.folder/'guard.json').write_bytes(w.finite.encoded(m.ack))
                with self.assertRaises(QualificationError):s.charge_decode(1)

    def test_cached_resource_fence_runs_once_and_after_expensive_work(self):
        state=SimpleNamespace(last=0.,last_host=0.,_guard_sizes={'output_bytes':0,'temp_bytes':0})
        calls=[]
        with patch.object(g.time,'monotonic',return_value=0.):
            g.run(state,reserved=0,force=False,quick=lambda:calls.append('q'),
                allocate=lambda:None,check=lambda sizes:calls.append('r'),host=lambda:None)
        self.assertEqual(calls,['q','r'])
        with patch.object(g.time,'monotonic',return_value=0.):
            g.run(state,reserved=0,force=True,quick=lambda:calls.append('q'),
                allocate=lambda:(calls.append('walk') or state._guard_sizes),
                check=lambda sizes:calls.append('r'),host=lambda:calls.append('host'))
        self.assertEqual(calls[-8:],['q','r','walk','q','r','host','q','r'])


class MatchingNameTests(unittest.TestCase):
    def test_names_include_packet_not_repeated_subfolder_and_do_not_mutate(self):
        from tools.okx_overnight import f4full_measure as m
        first=Path('/private/f4-ack-snapshot-repair-20261121-v1')
        second=Path('/private/f4-matching-name-isolation-20261121-v1')
        values=[m.container_name(p,packet_root=root) for root in (first,second) for p in m.PROFILES]
        self.assertEqual(len(set(values)),4)
        self.assertTrue(all(root.name in m.container_name('finite',packet_root=root) for root in (first,second)))
        self.assertEqual(first,Path('/private/f4-ack-snapshot-repair-20261121-v1'))

    def test_invalid_identity_or_profile_refused(self):
        from tools.okx_overnight import f4full_measure as m
        for root in ('relative','/private/Bad Name','/private/'+'x'*129):
            with self.assertRaises(AssertionError):m.container_name('finite',packet_root=Path(root))
        with self.assertRaises(AssertionError):m.container_name('bad',packet_root=Path('/private/valid'))

    def test_metadata_collision_fails_without_rename_or_delete(self):
        from tools.okx_overnight import f4full_measure as m
        wanted=['packet-finite','packet-ongoing'];existing=['old-finite']
        self.assertTrue(m.available_names(wanted,existing)['absent'])
        for blocked in (wanted[:1],wanted):
            with self.assertRaises(AssertionError):m.available_names(wanted,blocked)
        self.assertEqual(existing,['old-finite']);self.assertEqual(wanted,['packet-finite','packet-ongoing'])
        self.assertTrue(m.available_names(['packet-ongoing'],['packet-finite'])['absent'])


if __name__=='__main__':unittest.main()
