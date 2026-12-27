"""Generated session/protocol fixtures, NOT actual container commissioning."""
from contextlib import contextmanager,ExitStack
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_budget as f,f_finish_f4_worker as w

NOW=f.ACTIVATED+100
RELATIVE='f4-stage-1/fixtures'
CID='a'*64
PIN='b'*64
ACT='c'*64
SOURCE='d'*64
SCOPE='e'*64
CYCLE='f'*64


def sha(raw):return hashlib.sha256(raw).hexdigest()


def registration():
    return dict(schema=w.SCHEMA,relative_folder=RELATIVE,mode='fixtures',
        source_zip_sha256=SOURCE,manifest_sha256=f.BASELINE,finite_token=PIN,
        activation_binding=ACT,scope_sha256=SCOPE,daily_work_token='1'*64,
        cycle_sha256=CYCLE,growth_baseline_sha256='2'*64,request_plan_sha256='3'*64,
        phase_started_epoch=NOW-10,deadline_epoch=NOW+1000,
        work_limits=w.costs(cpu_millis=100000,wall_millis=600000,
            read_bytes=2*w.GIB,output_bytes=16*w.MIB),work_deadline_ms=(NOW+600)*1000,
        boot_id='00000000-0000-0000-0000-000000000000',storage_identity=[1,2],
        allocation_baseline_bytes=0,growth_baseline_bytes=0,
        host_namespaces=dict(net='net:[1]',pid='pid:[2]',ipc='ipc:[3]'))


def kernel():
    return dict(uid=1000,euid=1000,source_zip_sha256=SOURCE,root_readonly=True,
        no_new_privileges='1',container_hostname=CID[:12],interfaces=['lo'],
        capabilities_effective='0'*16,capabilities_permitted='0'*16,
        capabilities_bounding='0'*16,cgroup={'cpu.max':'100000 100000',
            'memory.max':str(2*w.GIB),'memory.swap.max':'0','pids.max':'128','oom_kill':0},
        namespaces=dict(net='net:[4]',pid='pid:[5]',ipc='ipc:[6]'))


def acknowledgement(regpin=PIN,**changes):
    result=dict(registration_sha256=regpin,manifest_sha256=f.BASELINE,
        container_id=CID,epoch=NOW,profile_qualified=True)
    result.update(changes);return result


@contextmanager
def session_model():
    """Real temporary original ledgers; kernel/Docker/mount facts are MODELED."""
    with tempfile.TemporaryDirectory() as directory,ExitStack() as stack:
        base=Path(directory).resolve();root=base/'output';root.mkdir()
        folder=root/RELATIVE;folder.mkdir(parents=True);(folder/'wire').mkdir()
        canonical=base/'canonical';(canonical/'_primus_metadata').mkdir(parents=True)
        manifest=canonical/'_primus_metadata/release_manifest.json';manifest.write_bytes(b'{}')
        shared_root=root/'f4-shared';shared_root.mkdir();daily=shared_root/'ledger.sqlite'
        reg=registration();reg['manifest_sha256']=sha(manifest.read_bytes())
        reg['boot_id']=Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        st=canonical.stat();reg['storage_identity']=[st.st_dev,st.st_ino]
        baseline=f.encoded(dict(schema='HMD_F4_IMMUTABLE_GROWTH_BASELINE_V1',
            activation_binding=ACT,scope_sha256=SCOPE,allocation_bytes=0))
        (shared_root/'baseline.json').write_bytes(baseline);reg['growth_baseline_sha256']=sha(baseline)
        plan=f.encoded(dict(schema='HMD_F4_FROZEN_REQUEST_PLAN_V1',venue_windows=[],catalogue=[],spreads=[]))
        (folder/'request-plan.json').write_bytes(plan);reg['request_plan_sha256']=sha(plan)
        with sqlite3.connect(root/'budget.sqlite',isolation_level=None) as db:
            f.create(db,binding=ACT,now_ms=NOW*1000)
            f.reserve(db,binding=ACT,token=PIN,stage='F4',kind='WORKER',source_sha=SOURCE,
                budget=f.costs(cpu_millis=1000000,read_bytes=4*w.GIB,output_bytes=32*w.MIB,
                    requests=4,response_bytes=w.MIB),now_ms=NOW*1000)
        with w.DailyLedger(daily,binding=w.dual.binding(ACT,SCOPE),
                policy_digest=w.dual.policy(SCOPE),now_ms=NOW*1000) as shared:
            lease=shared.reserve(kind='work',cycle=CYCLE,item=SOURCE,limits=reg['work_limits'],now_ms=NOW*1000)
        reg['daily_work_token']=lease['token'];reg['work_deadline_ms']=lease['deadline_ms']
        raw=f.encoded(reg);regpin=sha(raw);(folder/'registration.json').write_bytes(raw)
        ack=acknowledgement(regpin,manifest_sha256=reg['manifest_sha256'])
        (folder/'guard.json').write_bytes(f.encoded(ack))
        cgroup=base/'cgroup';cgroup.mkdir();(cgroup/'cpu.stat').write_text('usage_usec 1000000\n')
        (cgroup/'memory.events').write_text('oom_kill 0\n')
        fs=SimpleNamespace(f_flag=os.ST_RDONLY,f_bavail=400*w.GIB,f_frsize=1,f_favail=200000)
        for patcher in (patch.object(w,'ROOT',root),patch.object(w,'DAILY',daily),
                patch.object(w,'BASELINE',shared_root/'baseline.json'),patch.object(w,'CANONICAL',canonical),
                patch.object(w,'kernel_facts',return_value=kernel()),
                patch.object(w.meter,'own_cgroup',return_value=cgroup),
                patch.object(w.meter,'process_io',return_value=dict(rchar=100)),
                patch.object(w.os,'statvfs',return_value=fs),patch.object(w.time,'time',return_value=NOW),
                patch.object(w.sys,'addaudithook')):
            stack.enter_context(patcher)
        yield SimpleNamespace(root=root,folder=folder,canonical=canonical,reg=reg,pin=regpin,
            daily=daily,cgroup=cgroup,ack=ack,fs=fs)


class ContentTests(unittest.TestCase):
    def test_exact_registration_has_original_clock_and_full_normalized_limits(self):
        reg=registration();self.assertEqual(w.registration(reg,relative=RELATIVE,now=NOW),reg['work_limits'])
        for change in (dict(relative_folder='f4-stage-4/fixtures'),dict(mode='canary'),
                dict(deadline_epoch=f.DEADLINE+1),dict(phase_started_epoch=NOW+1),
                dict(deadline_epoch=NOW+60),dict(work_deadline_ms=NOW*1000),
                dict(boot_id='-'*36),dict(allocation_baseline_bytes=0,growth_baseline_bytes=1),
                dict(host_namespaces=dict(net='net:[1]')),dict(source_zip_sha256='latest')):
            bad=deepcopy(reg);bad.update(change)
            with self.subTest(change=change),self.assertRaises((QualificationError,f.Refused)):
                w.registration(bad,relative=RELATIVE,now=NOW)

    def test_missing_or_new_daily_grant_and_bool_costs_are_refused(self):
        for changes in (dict(requests=1),dict(response_bytes=1),dict(cpu_millis=60000),
                dict(wall_millis=120000),dict(read_bytes=w.CODEC_READ_RESERVE),
                dict(output_bytes=w.MIB),dict(cpu_millis=True),dict(read_bytes=65*w.GIB)):
            reg=registration();reg['work_limits'].update(changes)
            with self.subTest(changes=changes),self.assertRaises(QualificationError):
                w.registration(reg,relative=RELATIVE,now=NOW)
        reg=registration();reg['work_limits'].pop('requests')
        with self.assertRaises(QualificationError):w.registration(reg,relative=RELATIVE,now=NOW)

    def test_actual_kernel_content_must_match_isolation_and_mode(self):
        reg=registration();self.assertEqual(w.security(kernel(),reg),kernel())
        for change in (dict(root_readonly=False),dict(uid=0),dict(source_zip_sha256='0'*64),
                dict(capabilities_bounding='1'*16),dict(interfaces=['eth0','lo']),
                dict(interfaces=['lo','lo']),dict(namespaces=reg['host_namespaces']),
                dict(cgroup=dict(kernel()['cgroup'],oom_kill=1)),
                dict(cgroup=dict(kernel()['cgroup'],**{'memory.swap.max':'max'}))):
            bad=kernel();bad.update(change)
            with self.subTest(change=change),self.assertRaises(QualificationError):w.security(bad,reg)
        reg['mode']='canary'
        with self.assertRaises(QualificationError):w.security(kernel(),reg)
        self.assertEqual(w.security(dict(kernel(),interfaces=['eth0','lo']),reg)['interfaces'],['eth0','lo'])

    def test_ack_cannot_use_stale_future_wrong_cid_or_default_exit_zero(self):
        reg=registration();self.assertEqual(w.ack(acknowledgement(),reg,PIN,kernel(),now=NOW),CID)
        for change in (dict(epoch=NOW-90),dict(epoch=NOW+1),dict(epoch=float('nan')),
                dict(registration_sha256='0'*64),dict(manifest_sha256='0'*64),
                dict(container_id='0'*64),dict(profile_qualified=False),dict(profile_qualified=0)):
            with self.subTest(change=change),self.assertRaises(QualificationError):
                w.ack(acknowledgement(**change),reg,PIN,kernel(),now=NOW)
        self.assertEqual(w.ack(acknowledgement(profile_qualified=False),reg,PIN,kernel(),now=NOW,bootstrap=True),CID)

    def test_physical_bounded_control_and_pin_drift(self):
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory).resolve();path=root/'control.json';path.write_bytes(b'{}')
            self.assertEqual(w.pinned(path,sha(b'{}')),b'{}')
            with self.assertRaises(QualificationError):w.bounded(path,1)
            with self.assertRaises(QualificationError):w.pinned(path,'0'*64)
            alias=root/'alias';alias.symlink_to(path)
            with self.assertRaises(QualificationError):w.bounded(alias)
            with self.assertRaises(QualificationError):w.bounded(root)
            with self.assertRaises(QualificationError):w.bounded(path,True)

    def test_child_creation_and_exec_are_denied_but_in_process_codec_events_allowed(self):
        for event in ('subprocess.Popen','os.fork','os.forkpty','os.posix_spawn','os.exec','os.system','pty.spawn'):
            with self.subTest(event=event),self.assertRaises(QualificationError):w.deny_child_processes(event,())
        for event in ('open','sqlite3.connect','import','socket.connect'):w.deny_child_processes(event,())


class ArithmeticTests(unittest.TestCase):
    def values(self,**changes):
        result=dict(now=NOW,cpu=1,rchar=100,logical=1000,
            allocation=dict(output_bytes=2000,temp_bytes=1000),output_highwater=3000,
            growth_highwater=4000,reserved=100);result.update(changes);return result

    def test_read_decode_reserve_and_highwater_do_not_refund_deleted_output(self):
        result=w.measured(registration(),**self.values())
        self.assertEqual(result['read_decode_bytes'],w.CODEC_READ_RESERVE+1100)
        self.assertEqual(result['retained_output_highwater_bytes'],3000)
        self.assertEqual(result['growth_highwater_bytes'],4000)

    def test_every_inclusive_stop_fence_and_invalid_counter(self):
        for change in (dict(cpu=70),dict(now=NOW+600),dict(rchar=2*w.GIB),
                dict(logical=2*w.GIB),dict(reserved=16*w.MIB),dict(growth_highwater=32*w.GIB),
                dict(allocation=dict(output_bytes=0,temp_bytes=4*w.GIB)),dict(cpu=float('nan')),
                dict(reserved=True),dict(rchar=-1)):
            with self.subTest(change=change),self.assertRaises(QualificationError):
                w.measured(registration(),**self.values(**change))
        reg=registration();reg['deadline_epoch']=NOW+60
        with self.assertRaises(QualificationError):w.measured(reg,**self.values())


class SessionModelTests(unittest.TestCase):
    def test_slow_metadata_walk_throttles_from_end_not_from_start(self):
        with session_model() as model:
            clock=[100.0];original=w.allocation
            def slow_walk():
                value=original();clock[0]+=1.0;return value
            with patch.object(w.time,'monotonic',side_effect=lambda:clock[0]),\
                    patch.object(w,'allocation',side_effect=slow_walk) as walk:
                with w.Session(RELATIVE,model.pin) as session:
                    first=walk.call_count;session.guard();self.assertEqual(walk.call_count,first)
                    clock[0]+=.6;session.guard();self.assertEqual(walk.call_count,first+1)
                    session.guard();self.assertEqual(walk.call_count,first+1)

    def test_metadata_walk_cpu_is_in_same_fence_not_next_callback(self):
        with session_model() as model:
            with w.Session(RELATIVE,model.pin) as session:
                original=w.allocation
                def expensive_walk():
                    value=original();(model.cgroup/'cpu.stat').write_text('usage_usec 70000000\n');return value
                with patch.object(w,'allocation',side_effect=expensive_walk):
                    with self.assertRaisesRegex(QualificationError,'CPU_READ_TEMP_OUTPUT_GROWTH_OR_TIME_STOP'):
                        session.guard(force=True)

    def test_modeled_session_opens_existing_dual_ledgers_and_exit_leaves_both_pending(self):
        with session_model() as model:
            with w.Session(RELATIVE,model.pin) as session:
                self.assertEqual(session.container_id,CID);self.assertIsNotNone(session.latest)
                session.charge_decode(1234);self.assertEqual(session.logical,1234)
                self.assertFalse(json.loads((model.folder/'worker-progress.json').read_bytes())['commissioned'])
                with self.assertRaisesRegex(QualificationError,'OFFLINE_FIXTURES'):session.wire()
            self.assertIsNone(session.shared);self.assertIsNone(session.fdb)
            with sqlite3.connect(model.daily) as db:
                self.assertEqual(db.execute('SELECT state,actual FROM reservations').fetchall(),[('PENDING',None)])
            with sqlite3.connect(model.root/'budget.sqlite') as db:
                self.assertEqual(db.execute('SELECT state,actual,gets,response FROM reservations').fetchall(),[('PENDING',None,0,0)])

    def test_missing_original_ledger_cannot_create_a_replacement(self):
        with session_model() as model:
            model.daily.unlink()
            with self.assertRaises(FileNotFoundError):w.Session(RELATIVE,model.pin)
            self.assertFalse(model.daily.exists())

    def test_invalid_bootstrap_ack_refuses_before_opening_or_mutating_original_ledgers(self):
        with session_model() as model:
            before={name:sha((model.root/name).read_bytes()) for name in
                ('budget.sqlite','f4-shared/ledger.sqlite')}
            model.ack['epoch']=NOW-90;(model.folder/'guard.json').write_bytes(f.encoded(model.ack))
            with patch.object(w,'DailyLedger') as ledger:
                with self.assertRaisesRegex(QualificationError,'FRESH_EXACT_CID'):
                    w.Session(RELATIVE,model.pin)
                ledger.assert_not_called()
            self.assertEqual(before,{name:sha((model.root/name).read_bytes()) for name in before})

    def test_unknown_day_rollover_or_work_drift_preserves_pending_and_refuses(self):
        for fault in ('day','settled','source','deadline','stop'):
            with self.subTest(fault=fault),session_model() as model:
                with w.DailyLedger(model.daily,binding=w.dual.binding(ACT,SCOPE),
                        policy_digest=w.dual.policy(SCOPE),now_ms=NOW*1000) as shared:
                    if fault=='settled':shared.db.execute("UPDATE reservations SET state='PASS'")
                    if fault=='source':shared.db.execute("UPDATE reservations SET item=?",('0'*64,))
                    if fault=='deadline':shared.db.execute('UPDATE reservations SET deadline_ms=deadline_ms+1')
                    if fault=='stop':shared.db.execute("UPDATE meta SET stop_reason='RETAINED'")
                    clock=(NOW*1000//w.DAY+1)*w.DAY if fault=='day' else NOW*1000
                    with self.assertRaises(QualificationError):w.work_lease(shared,model.reg,now_ms=clock)
                with sqlite3.connect(model.daily) as db:
                    self.assertEqual(db.execute('SELECT count(*) FROM reservations').fetchone()[0],1)

    def test_stale_ack_or_manifest_or_oom_stops_forward_work_without_settlement(self):
        for fault in ('ack','manifest','oom','decode','request-plan'):
            with self.subTest(fault=fault),session_model() as model:
                with w.Session(RELATIVE,model.pin) as session:
                    if fault=='ack':
                        model.ack['epoch']=NOW-90;(model.folder/'guard.json').write_bytes(f.encoded(model.ack))
                    if fault=='manifest':(model.canonical/'_primus_metadata/release_manifest.json').write_bytes(b'{"changed":1}')
                    if fault=='oom':(model.cgroup/'memory.events').write_text('oom_kill 1\n')
                    if fault=='request-plan':(model.folder/'request-plan.json').write_bytes(b'{}')
                    with self.assertRaises(QualificationError):
                        session.charge_decode(2*w.GIB) if fault=='decode' else session.guard(force=True)
                    self.assertEqual(session.fdb.execute('SELECT state FROM reservations').fetchone()[0],'PENDING')

    def test_scope_request_plan_checked_before_constructing_any_live_wire(self):
        with session_model() as model,w.Session(RELATIVE,model.pin) as session:
            session.reg['mode']='canary'
            with patch.object(w,'VenueWire') as transport:
                with self.assertRaisesRegex(QualificationError,'ONLY_EXACT_ADMITTED'):
                    session.wire(catalogue=('new-unapproved-series',))
                transport.assert_not_called()
                session.wire();self.assertEqual(transport.call_count,1)
                self.assertIs(transport.call_args.kwargs['ledger'],session.ledger)

    def test_actual_session_wire_keeps_frozen_window_while_native_trade_id_advances(self):
        from dataclasses import asdict,replace
        from tools.okx_overnight.f_finish_f4_native_page import NativePage
        with session_model() as model:
            page=NativePage('trades','ETH-USDT',(NOW-600)*1000,(NOW-180)*1000)
            plan=dict(schema='HMD_F4_FROZEN_REQUEST_PLAN_V1',venue_windows=[],catalogue=[],spreads=[],
                native_windows=[asdict(page)])
            raw=f.encoded(plan);(model.folder/'request-plan.json').write_bytes(raw)
            model.reg['request_plan_sha256']=sha(raw)
            regraw=f.encoded(model.reg);model.pin=sha(regraw)
            (model.folder/'registration.json').write_bytes(regraw)
            model.ack['registration_sha256']=model.pin
            (model.folder/'guard.json').write_bytes(f.encoded(model.ack))
            with w.Session(RELATIVE,model.pin) as session:
                session.reg['mode']='canary'  # MODELED profile only, never actual attestation.
                checked=[]
                for current in (page,replace(page,cursor=9999999999999999)):
                    wire=session.wire(native_pages=(current,),native_authenticate=lambda value:checked.append(value))
                    self.assertEqual(wire._validate(*current.request()),current.series())
                    self.assertIs(wire.ledger,session.ledger)
                self.assertEqual(checked,[page,replace(page,cursor=9999999999999999)])
                self.assertEqual((model.folder/'request-plan.json').read_bytes(),raw)
                self.assertEqual(session.shared.db.execute("SELECT count(*) FROM reservations WHERE kind='get'").fetchone()[0],0)
                with self.assertRaisesRegex(QualificationError,'JOURNAL_CURSOR_AUTHENTICATOR'):
                    session.wire(native_pages=(page,))
                with self.assertRaisesRegex(QualificationError,'ONLY_EXACT_ADMITTED'):
                    session.wire(native_pages=(replace(page,end_ms=page.end_ms-1),),native_authenticate=lambda p:None)


class FrozenNativePlanTests(unittest.TestCase):
    def test_missing_optional_native_windows_preserves_old_plan_and_no_plan_mutation(self):
        plan=dict(schema='HMD_F4_FROZEN_REQUEST_PLAN_V1',venue_windows=[],catalogue=[],spreads=[])
        before=deepcopy(plan)
        w.wire_plan(plan,venue_windows=(),catalogue=(),spreads=(),native_pages=(),native_authenticate=None)
        self.assertEqual(plan,before)

    def test_window_plan_rejects_unknown_fields_duplicate_windows_captured_id_or_wrong_shape(self):
        from dataclasses import asdict,replace
        from tools.okx_overnight.f_finish_f4_native_page import NativePage
        page=NativePage('trades','ETH-USDT',(NOW-600)*1000,(NOW-180)*1000)
        original=dict(schema='HMD_F4_FROZEN_REQUEST_PLAN_V1',venue_windows=[],catalogue=[],spreads=[],
            native_windows=[asdict(page)])
        for mutate in (lambda p:p.update(arbitrary=True),
                lambda p:p['native_windows'].append(asdict(page)),
                lambda p:p.update(native_windows=[asdict(replace(page,cursor=123))]),
                lambda p:p.update(native_windows=[dict(asdict(page),extra=1)]),
                lambda p:p.update(native_windows={}),lambda p:p.update(schema='other')):
            plan=deepcopy(original);mutate(plan)
            with self.subTest(plan=plan),self.assertRaises(QualificationError):
                w.wire_plan(plan,venue_windows=(),catalogue=(),spreads=(),native_pages=(page,),native_authenticate=lambda p:None)

    def test_native_callback_cannot_be_green_boolean_and_unfrozen_page_is_refused(self):
        from dataclasses import asdict,replace
        from tools.okx_overnight.f_finish_f4_native_page import NativePage
        page=NativePage('trades','ETH-USDT',(NOW-600)*1000,(NOW-180)*1000)
        plan=dict(schema='HMD_F4_FROZEN_REQUEST_PLAN_V1',venue_windows=[],catalogue=[],spreads=[],
            native_windows=[asdict(page)])
        for callback in (None,True):
            with self.assertRaisesRegex(QualificationError,'JOURNAL_CURSOR_AUTHENTICATOR'):
                w.wire_plan(plan,venue_windows=(),catalogue=(),spreads=(),native_pages=(page,),native_authenticate=callback)
        with self.assertRaisesRegex(QualificationError,'ONLY_EXACT_ADMITTED'):
            w.wire_plan(plan,venue_windows=(),catalogue=(),spreads=(),native_pages=(replace(page,identity='BETH-ETH'),),native_authenticate=lambda p:None)

class SessionGuardModelTests(unittest.TestCase):
    def test_ack_is_checked_between_expensive_host_checks_and_disk_floor_is_not_waived(self):
        with session_model() as model,w.Session(RELATIVE,model.pin) as session:
            session.last-=1
            model.ack['epoch']=NOW-90;(model.folder/'guard.json').write_bytes(f.encoded(model.ack))
            with self.assertRaisesRegex(QualificationError,'FRESH_EXACT_CID'):session.guard()
            model.ack['epoch']=NOW;(model.folder/'guard.json').write_bytes(f.encoded(model.ack))
            model.fs.f_bavail=305*w.GIB-1
            with self.assertRaisesRegex(QualificationError,'DISK_INODE_FLOOR'):session.guard(force=True)
            self.assertEqual(session.shared.db.execute('SELECT state FROM reservations').fetchone()[0],'PENDING')


if __name__=='__main__':unittest.main()
