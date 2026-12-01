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

    def test_reentry_matching_requires_immutable_original_prep_hold(self):
        import sqlite3
        from tools.okx_overnight import f4guard_measure, f4reentry
        with sqlite3.connect(':memory:') as db:
            db.execute('CREATE TABLE reservations(token,stage,kind,state,reserved,gets,response)')
            db.execute('INSERT INTO reservations VALUES (?,?,?,?,?,?,?)',
                (f4reentry.TOKEN,'F4','PREP','PENDING',json.dumps(f4reentry.ORIGINAL_PREP),0,0))
            check=lambda: f4guard_measure.require_prep_hold(db,policy=f4reentry,context_name=c.REENTRY_NAME)
            check()
            for column,value in (('stage','F3'),('kind','MARKET'),('state','FAILED'),
                    ('reserved',json.dumps(f4reentry.PREP)),('gets',1),('response',1)):
                with self.subTest(column=column):
                    db.execute('SAVEPOINT drift')
                    db.execute(f'UPDATE reservations SET {column}=?',(value,))
                    with self.assertRaises(AssertionError):check()
                    db.execute('ROLLBACK TO drift')
                    db.execute('RELEASE drift')
            f4guard_measure.require_prep_hold(db,policy=f4reentry.parent,context_name=c.CLOSEOUT_28_NAME)
            db.execute('DELETE FROM reservations')
            with self.assertRaises(AssertionError):check()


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


class AckValidationClockTests(unittest.TestCase):
    def test_corrected_diagnostic_needs_no_runtime_or_missing_fixture_attribute(self):
        from tools.okx_overnight.f4sqlite_diagnostic import probe
        value=probe()
        self.assertEqual(value['status'],'ACTIONABLE_SOURCE_DEFECTS_REPRODUCED')
        self.assertEqual(value['sqlite_callback']['sqlite_errorcode'],9)
        self.assertTrue(value['ack_pre_read_clock_false_future'])
        self.assertEqual(value['old_actual_root_cause'],'UNKNOWN_NOT_INFERRED_FROM_FIXTURE')

    def test_atomic_refresh_is_checked_against_untruncated_post_read_time(self):
        from tests.test_okx_finish_f4_worker import registration,acknowledgement,kernel,PIN,CID
        clock=[NOW];reader=g.ack_snapshot
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'guard.json';next_path=path.with_name('new.json')
            path.write_bytes(w.finite.encoded(acknowledgement()))
            updated=acknowledgement(epoch=NOW+.0005)
            def refresh(value):
                next_path.write_bytes(w.finite.encoded(updated));os.replace(next_path,path)
                raw=reader(value);clock[0]=NOW+.001;return raw
            with self.assertRaises(QualificationError):w.ack(updated,registration(),PIN,kernel(),now=NOW)
            with patch.object(g,'ack_snapshot',side_effect=refresh),patch.object(g.time,'time',side_effect=lambda:clock[0]):
                document,cid=g.checked_ack(path,w.ack,registration(),PIN,kernel())
            self.assertEqual(document,updated);self.assertEqual(cid,CID)

    def test_real_finite_session_survives_refresh_between_ledger_clock_and_read(self):
        with session_model() as m,w.Session(RELATIVE,m.pin) as session:
            reader=g.ack_snapshot;clock=[NOW]
            def refresh(path):
                document=dict(m.ack,epoch=NOW+.0005)
                next_path=path.with_name('next.json');next_path.write_bytes(w.finite.encoded(document))
                os.replace(next_path,path);raw=reader(path);clock[0]=NOW+.001;return raw
            with patch.object(g,'ack_snapshot',side_effect=refresh),patch.object(g.time,'time',side_effect=lambda:clock[0]):
                session.charge_decode(1)
            self.assertEqual(session.logical,1)

    def test_true_future_stale_cid_pins_and_profile_still_fail(self):
        from tests.test_okx_finish_f4_worker import registration,acknowledgement,kernel,PIN
        for change in ({'epoch':NOW+1},{'epoch':NOW-90},{'container_id':'0'*64},
                {'manifest_sha256':'0'*64},{'registration_sha256':'0'*64},{'profile_qualified':False}):
            with self.subTest(change=change),patch.object(g,'ack_snapshot',return_value=w.finite.encoded(acknowledgement(**change))),patch.object(g.time,'time',return_value=NOW):
                with self.assertRaises(QualificationError):g.checked_ack(Path('/modeled/guard.json'),w.ack,registration(),PIN,kernel())

    def test_no_cached_green_ack_between_calls(self):
        from tests.test_okx_finish_f4_worker import registration,acknowledgement,kernel,PIN
        documents=[w.finite.encoded(acknowledgement()),w.finite.encoded(acknowledgement(epoch=NOW-90))]
        with patch.object(g,'ack_snapshot',side_effect=documents) as read,patch.object(g.time,'time',return_value=NOW):
            g.checked_ack(Path('/modeled/guard.json'),w.ack,registration(),PIN,kernel())
            with self.assertRaises(QualificationError):g.checked_ack(Path('/modeled/guard.json'),w.ack,registration(),PIN,kernel())
        self.assertEqual(read.call_count,2)

    def test_ongoing_certificate_work_plan_and_mode_still_bound(self):
        from tests import test_okx_finish_f4_ongoing_worker as model
        from tests.test_okx_finish_f4_worker import kernel
        reg=model.registration();document=model.acknowledgement(reg);path=Path('/modeled/guard.json')
        for field in ('commissioning_certificate_sha256','accepted_control_sha256','daily_work_token',
                'cycle_sha256','source_zip_sha256','request_plan_sha256','mode'):
            with self.subTest(field=field),patch.object(g,'ack_snapshot',return_value=w.finite.encoded(dict(document,**{field:'invalid'}))),patch.object(g.time,'time',return_value=model.NOW/1000):
                with self.assertRaises(QualificationError):g.checked_ack(path,model.w.acknowledgement,reg,'7'*64,kernel())
        with patch.object(g,'ack_snapshot',return_value=w.finite.encoded(document)),patch.object(g.time,'time',return_value=model.NOW/1000):
            self.assertEqual(g.checked_ack(path,model.w.acknowledgement,reg,'7'*64,kernel())[1],model.CID)

    def test_one_helper_used_by_finite_ongoing_and_matching(self):
        import inspect
        from tools.okx_overnight.f_finish_f4_ongoing_worker import OngoingSession
        from tools.okx_overnight.f4guard_measure import Guard
        for method in (w.Session._quick_guard,OngoingSession._quick_guard,OngoingSession._authenticate,Guard.quick):
            self.assertIn('checked_ack(',inspect.getsource(method))
        self.assertNotIn('now=now/1000',inspect.getsource(Guard.quick))


class SQLiteGuardCauseTests(unittest.TestCase):
    def test_first_exception_identity_and_sqlite_interrupt_cause_survive(self):
        import sqlite3
        from tools.okx_overnight.f_finish_f4_liquidity_union import SQLiteProgressGuard
        original=QualificationError('GENERATED_AUTHORITY_STOP');calls=[]
        def stop():calls.append(1);raise original
        progress=SQLiteProgressGuard(stop)
        with sqlite3.connect(':memory:') as db:
            db.set_progress_handler(progress,1)
            try:db.execute('SELECT 1').fetchone()
            except sqlite3.OperationalError as interrupted:
                with self.assertRaises(QualificationError) as caught:progress.rethrow(interrupted)
                self.assertIs(caught.exception,original);self.assertIs(caught.exception.__cause__,interrupted)
            else:self.fail('SQL must interrupt')
            self.assertEqual(progress(),1);self.assertEqual(calls,[1])

    def test_cpu_read_revocation_and_baseexception_remain_stops(self):
        from tools.okx_overnight.f_finish_f4_liquidity_union import SQLiteProgressGuard
        for original in (QualificationError('GENERATED_CPU_STOP'),ValueError('GENERATED_READ_STOP'),
                RuntimeError('GENERATED_REVOCATION_STOP'),KeyboardInterrupt()):
            with self.subTest(type=type(original).__name__):
                def stop():raise original
                progress=SQLiteProgressGuard(stop);self.assertEqual(progress(),1)
                with self.assertRaises(type(original)) as caught:progress.rethrow()
                self.assertIs(caught.exception,original)

    def test_success_does_not_interrupt_or_manufacture_exception(self):
        import sqlite3
        from tools.okx_overnight.f_finish_f4_liquidity_union import SQLiteProgressGuard
        calls=[];progress=SQLiteProgressGuard(lambda:calls.append(1))
        with sqlite3.connect(':memory:') as db:
            db.set_progress_handler(progress,1)
            self.assertEqual(db.execute('SELECT 42').fetchone(),(42,))
        progress.rethrow();self.assertIsNone(progress.failure);self.assertTrue(calls)

    def test_unrelated_sqlite_error_not_reclassified(self):
        import sqlite3
        from tools.okx_overnight.f_finish_f4_liquidity_union import SQLiteProgressGuard
        progress=SQLiteProgressGuard(lambda:None)
        with sqlite3.connect(':memory:') as db:
            db.set_progress_handler(progress,1)
            with self.assertRaises(sqlite3.OperationalError):db.execute('SELECT * FROM missing_generated_table')
        self.assertIsNone(progress.failure);progress.rethrow()

    def test_swallowed_interrupt_still_cannot_return_success(self):
        from tools.okx_overnight.f_finish_f4_liquidity_union import SQLiteProgressGuard
        original=RuntimeError('GENERATED_STOP')
        def stop():raise original
        progress=SQLiteProgressGuard(stop);self.assertEqual(progress(),1)
        with self.assertRaises(RuntimeError) as caught:progress.rethrow()
        self.assertIs(caught.exception,original)

    def test_safe_failure_preserves_whitelisted_sqlite_code_not_secret_text(self):
        import sqlite3
        from tools.okx_overnight.f4complete_measurement_budget import safe_failure
        from tools.okx_overnight.f_finish_f4_liquidity_union import SQLiteProgressGuard
        original=ValueError('GENERATED_SECRET_MUST_NOT_BE_LOGGED')
        def stop():raise original
        progress=SQLiteProgressGuard(stop)
        with sqlite3.connect(':memory:') as db:
            db.set_progress_handler(progress,1)
            try:db.execute('SELECT 1')
            except sqlite3.OperationalError as interrupted:
                try:progress.rethrow(interrupted)
                except ValueError as error:result=safe_failure(error,'generated')
        self.assertEqual(result['type'],'ValueError')
        self.assertEqual(result['sqlite_error'],{'code':9,'name':'SQLITE_INTERRUPT'})
        self.assertNotIn('GENERATED_SECRET',json.dumps(result))


if __name__=='__main__':unittest.main()
