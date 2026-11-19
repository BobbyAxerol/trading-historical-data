"""Generated stdlib protocol fixtures, NEVER actual root/commissioning proof.

Temporary files/SQLite only. Kernel, root ownership, RO mounts and host ACK
are explicitly MODELED; no original runtime, GET, native import or activation.
"""
from contextlib import contextmanager, ExitStack
from copy import deepcopy
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
import stat
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_journal import encoded
from collectors.okx.commissioning_readiness import execution_evidence
from tests import test_okx_commissioning_readiness as evidence
from tests import test_okx_finish_f4_operations as proofs
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight import f_finish_f4_cycle as cycle
from tools.okx_overnight import f_finish_f4_meter as dual
from tools.okx_overnight import f_finish_f4_ongoing as ongoing
from tools.okx_overnight import f_finish_f4_ongoing_worker as w
from tools.okx_overnight.f_finish_f4_pauses import Registry

ACT, SCOPE, SOURCE = proofs.ACT, proofs.SCOPE, proofs.SOURCE
CYCLE, CID = 'e'*64, 'a'*64
NOW = 2_000_000_000_000  # Deliberately after the finite F deadline.
RELATIVE = 'f4-ongoing/'+CYCLE


def pin(raw): return hashlib.sha256(raw).hexdigest()


def registration():
    limits = w.costs(cpu_millis=100000, wall_millis=600000,
        read_bytes=2*w.GIB, output_bytes=16*w.MIB)
    work = ongoing.Work('1'*64, SOURCE, '2'*64, CYCLE, NOW//w.DAY, NOW,
        min((NOW//w.DAY+1)*w.DAY, NOW+limits['wall_millis'])-60000, encoded(limits))
    return dict(schema=w.SCHEMA, relative_folder=RELATIVE, mode='eth-rest',
        source_zip_sha256=SOURCE, manifest_sha256='3'*64,
        activation_binding=ACT, scope_sha256=SCOPE,
        commissioning_certificate_sha256=work.certificate_sha256, accepted_control_sha256='4'*64,
        daily_work_token=work.token, cycle_sha256=CYCLE,
        growth_baseline_sha256='5'*64, request_plan_sha256='6'*64,
        work_limits=limits, work_deadline_ms=work.deadline_ms, work=w.work_document(work),
        registered_at_ms=NOW, plan_clock_ms=NOW,
        boot_id='00000000-0000-0000-0000-000000000000', storage_identity=[1,2],
        allocation_baseline_bytes=0, growth_baseline_bytes=0,
        host_namespaces=dict(net='net:[1]', pid='pid:[2]', ipc='ipc:[3]'))


def acknowledgement(reg, regpin='7'*64, **changes):
    value = dict(registration_sha256=regpin, manifest_sha256=reg['manifest_sha256'],
        container_id=CID, epoch=NOW/1000, profile_qualified=True,
        **{key:reg[key] for key in ('commissioning_certificate_sha256', 'accepted_control_sha256',
            'daily_work_token', 'cycle_sha256', 'source_zip_sha256', 'request_plan_sha256', 'mode')})
    value.update(changes); return value


def protected_model(path, *, directory=False):
    """ONLY generated tests model root ownership/immutable ancestry."""
    node = Path(path).lstat()
    return (node.st_dev, node.st_ino, node.st_size, node.st_mtime_ns, node.st_ctime_ns,
        0, node.st_gid, node.st_mode & ~0o022, node.st_nlink)


def write_root(root, body, documents):
    frozen = proofs.frozen(body)
    (root/'proofs').mkdir(parents=True)
    for digest, raw in documents.items(): (root/'proofs'/(digest+'.json')).write_bytes(raw)
    (root/'certificate.json').write_bytes(frozen.raw)
    accepted = dict(schema=w.ACCEPTED_SCHEMA, certificate_sha256=frozen.sha256,
        source_zip_sha256=SOURCE, activation_binding=ACT, scope_sha256=SCOPE,
        growth_baseline_sha256=body['growth_baseline_sha256'],
        proof_files={digest:digest+'.json' for digest in documents})
    raw = encoded(accepted); (root/'accepted.json').write_bytes(raw)
    reg = registration(); reg.update(commissioning_certificate_sha256=frozen.sha256,
        accepted_control_sha256=pin(raw), growth_baseline_sha256=body['growth_baseline_sha256'])
    return reg, frozen


@contextmanager
def session_model():
    """Real temporary original day ledger, generated root/kernel/host facts."""
    with tempfile.TemporaryDirectory() as name, ExitStack() as stack:
        base = Path(name).resolve(); root = base/'state'; root.mkdir()
        folder = root/RELATIVE; folder.mkdir(parents=True); (folder/'wire').mkdir()
        canonical = base/'canonical'; (canonical/'_primus_metadata').mkdir(parents=True)
        manifest = canonical/'_primus_metadata/release_manifest.json'; manifest.write_bytes(b'{}')
        sharedroot = root/'f4-shared'; sharedroot.mkdir(); dbpath = sharedroot/'ledger.sqlite'
        control = base/'root-controls'; control.mkdir()
        baseline = encoded(dict(schema='HMD_F4_IMMUTABLE_GROWTH_BASELINE_V1',
            activation_binding=ACT, scope_sha256=SCOPE, allocation_bytes=0))
        (sharedroot/'baseline.json').write_bytes(baseline)
        body, documents = proofs.fixture()
        old = body['growth_baseline_sha256']; documents.pop(old)
        body['growth_baseline_sha256'] = pin(baseline); documents[pin(baseline)] = baseline
        body['qualified_at_ms'] = NOW-2000
        with w.DailyLedger(dbpath, binding=dual.binding(ACT,SCOPE),
                policy_digest=dual.policy(SCOPE), now_ms=NOW-5000) as shared:
            shared.db.execute(dual.DDL)
            oldget = shared.reserve(kind='get', cycle='8'*64, item='9'*64,
                limits=dict(requests=1,response_bytes=1024), now_ms=NOW-5000)
            shared.settle(oldget['token'], actual=dict(requests=1,response_bytes=100),
                growth_bytes=0, now_ms=NOW-4000)
            shared.db.execute('INSERT INTO f4_finite_links VALUES(?,?,?,?,?,?)',
                (oldget['token'],'d'*64,0,'RESPONSE_DEBITED',0,100))
            body['ledger_identity'] = ongoing.ledger_identity(shared)
            reg, frozen = write_root(control, body, documents)
            pauses = Registry(shared, activation=ACT, scope=SCOPE)
            admission = ongoing.Admission(shared, pauses, frozen=frozen,
                authenticate=Mock(return_value=None), now_ms=NOW)
            work = admission.reserve_work(cycle=CYCLE, limits=reg['work_limits'], now_ms=NOW)
        reg.update(work=w.work_document(work), daily_work_token=work.token,
            work_deadline_ms=work.deadline_ms, manifest_sha256=pin(b'{}'))
        plan = encoded(dict(schema='HMD_F4_FROZEN_REQUEST_PLAN_V1',venue_windows=[],
            core_windows=[],native_windows=[],catalogue=[],spreads=[]))
        (folder/'request-plan.json').write_bytes(plan); reg['request_plan_sha256'] = pin(plan)
        reg['boot_id'] = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        node = canonical.stat(); reg['storage_identity'] = [node.st_dev,node.st_ino]
        raw = encoded(reg); regpin = pin(raw); (folder/'registration.json').write_bytes(raw)
        (folder/'commissioning.json').write_bytes(frozen.raw)
        ack = acknowledgement(reg,regpin); (folder/'guard.json').write_bytes(encoded(ack))
        cgroup = base/'cgroup'; cgroup.mkdir()
        (cgroup/'cpu.stat').write_text('usage_usec 1000000\n')
        (cgroup/'memory.events').write_text('oom_kill 0\n')
        _, kernel, _ = evidence.ExecutionEvidenceTests().fixture('bridge')
        kernel.update(source_zip_sha256=SOURCE)
        kernel['cgroup']['memory.max'] = str(w.GIB)
        filesystem = SimpleNamespace(f_flag=os.ST_RDONLY,f_bavail=400*w.GIB,f_frsize=1,f_favail=200000)
        for patcher in (patch.object(w,'ROOT',root),patch.object(w,'CANONICAL',canonical),
                patch.object(w,'CONTROL',control),patch.object(w.operations,'LEDGER',str(dbpath)),
                patch.object(w,'protected_node',side_effect=protected_model),
                patch.object(w,'kernel_facts',return_value=kernel),
                patch.object(w.OngoingSession,'_current_controls'),
                patch.object(w.meter,'own_cgroup',return_value=cgroup),
                patch.object(w.meter,'process_io',return_value=dict(rchar=100)),
                patch.object(w.os,'statvfs',return_value=filesystem),
                patch.object(w.time,'time',return_value=NOW/1000),
                patch.object(w.sys,'addaudithook')):
            stack.enter_context(patcher)
        yield SimpleNamespace(root=root,folder=folder,canonical=canonical,daily=dbpath,
            reg=reg,pin=regpin,ack=ack,cgroup=cgroup,control=control,frozen=frozen)


class RegistrationTests(unittest.TestCase):
    def test_distinct_original_work_after_f_deadline_no_finite_lease(self):
        reg = registration(); work = w.registration(reg,relative=RELATIVE,now_ms=NOW)
        self.assertGreater(NOW,finite.DEADLINE*1000)
        self.assertEqual(w.work_document(work),reg['work'])
        for changed in (dict(mode='canary'),dict(finite_token='a'*64),dict(deadline_epoch=NOW/1000),
                dict(phase_started_epoch=NOW/1000),dict(accepted_control_sha256='latest'),
                dict(relative_folder='f4-stage-3/scheduled')):
            bad = deepcopy(reg); bad.update(changed)
            with self.subTest(changed=changed),self.assertRaises(QualificationError):
                w.registration(bad,relative=RELATIVE,now_ms=NOW)

    def test_mutated_day_source_work_cost_clock_or_unqualified_mode_refuses(self):
        reg = registration()
        for key,value in (('day',reg['work']['day']+1),('source_sha256','a'*64),
                ('token','a'*64),('cycle','a'*64),('started_ms',NOW+1),
                ('deadline_ms',reg['work_deadline_ms']+1),('started_ms',True)):
            bad = deepcopy(reg); bad['work'][key] = value
            with self.subTest(key=key),self.assertRaises(QualificationError):
                w.registration(bad,relative=RELATIVE,now_ms=NOW)
        for key,value in (('requests',1),('wall_millis',5400001),('cpu_millis',True),
                ('read_bytes',w.worker.CODEC_READ_RESERVE),('output_bytes',w.MIB)):
            bad = deepcopy(reg); bad['work_limits'][key] = value
            with self.subTest(cost=key),self.assertRaises(QualificationError):
                w.registration(bad,relative=RELATIVE,now_ms=NOW)
        for now in (reg['work_deadline_ms'],NOW+w.DAY):
            with self.assertRaises(QualificationError):w.registration(reg,relative=RELATIVE,now_ms=now)

    def test_fresh_host_ack_binds_root_certificate_work_source_plan_and_mode(self):
        reg = registration(); kernel = dict(container_hostname=CID[:12])
        ack = acknowledgement(reg)
        self.assertEqual(w.acknowledgement(ack,reg,'7'*64,kernel,now=NOW/1000),CID)
        for key in ('commissioning_certificate_sha256','accepted_control_sha256','daily_work_token',
                'cycle_sha256','source_zip_sha256','request_plan_sha256','mode'):
            bad = dict(ack); bad[key] = '0'*64
            with self.subTest(key=key),self.assertRaises(QualificationError):
                w.acknowledgement(bad,reg,'7'*64,kernel,now=NOW/1000)
        with self.assertRaises(QualificationError):
            w.acknowledgement(dict(ack,epoch=NOW/1000-90),reg,'7'*64,kernel,now=NOW/1000)

    def test_exact_ongoing_sizes_not_canary_profile(self):
        for mode,cpu,ram in (('eth-rest',1,w.GIB),('venue',1,w.GIB),('eth-archive',2,2*w.GIB)):
            result = w.execution_profile(mode)
            self.assertEqual((result.cpu_count,result.memory_bytes,result.network),(cpu,ram,'bridge'))
        for mode in ('canary','scheduled','fixtures','new'):
            with self.assertRaises((ValueError,QualificationError)):w.execution_profile(mode)


class RootAuthorityTests(unittest.TestCase):
    def test_generated_complete_graph_uses_fixed_root_paths_not_callback_or_green(self):
        with session_model() as f:
            authority = w.RootCommission(f.reg,f.frozen)
            self.assertIsNone(authority.verify(f.frozen))
            self.assertEqual(authority.bindings['proof_count'],len(json.loads((f.control/'accepted.json').read_bytes())['proof_files']))
            self.assertIs(authority.bindings['commissioned'],False)
            with self.assertRaises(TypeError):w.OngoingSession(RELATIVE,f.pin,authenticate_commissioning=Mock())

    def test_control_ro_and_hash_graph_are_mandatory_and_never_follow_replacements(self):
        with session_model() as f:
            with patch.object(w.os,'statvfs',return_value=SimpleNamespace(f_flag=0)):
                with self.assertRaisesRegex(QualificationError,'READONLY'):
                    w.RootCommission(f.reg,f.frozen)
            authority = w.RootCommission(f.reg,f.frozen)
            proof = next((f.control/'proofs').iterdir()); proof.write_bytes(proof.read_bytes()+b' ')
            with self.assertRaisesRegex(QualificationError,'DRIFT'):authority.verify(f.frozen)
        with session_model() as f:
            raw = json.loads((f.control/'accepted.json').read_bytes()); raw['commissioned'] = True
            data = encoded(raw); (f.control/'accepted.json').write_bytes(data)
            reg = dict(f.reg,accepted_control_sha256=pin(data))
            with self.assertRaisesRegex(QualificationError,'EXACT_ACCEPTED'):w.RootCommission(reg,f.frozen)

    def test_missing_proof_and_unpinned_mutated_certificate_fail(self):
        with session_model() as f:
            next((f.control/'proofs').iterdir()).unlink()
            with self.assertRaises(FileNotFoundError):w.RootCommission(f.reg,f.frozen)
        with session_model() as f:
            (f.control/'certificate.json').write_bytes(f.frozen.raw+b' ')
            with self.assertRaises(QualificationError):w.RootCommission(f.reg,f.frozen)

    def test_real_node_checker_rejects_untrusted_owner_write_mode_or_links(self):
        with tempfile.TemporaryDirectory() as name:
            path = Path(name).resolve()/'authority';path.write_bytes(b'{}')
            node = path.lstat()
            good = dict(st_dev=node.st_dev,st_ino=node.st_ino,st_size=node.st_size,
                st_mtime_ns=node.st_mtime_ns,st_ctime_ns=node.st_ctime_ns,
                st_uid=0,st_gid=0,st_mode=stat.S_IFREG|0o644,st_nlink=1)
            for changes in ({},{'st_uid':1000},{'st_mode':stat.S_IFREG|0o664},{'st_nlink':2},
                    {'st_mode':stat.S_IFDIR|0o755}):
                with patch.object(Path,'lstat',return_value=SimpleNamespace(**dict(good,**changes))):
                    if not changes:self.assertEqual(w.protected_node(path)[5],0)
                    else:
                        with self.assertRaises(QualificationError):w.protected_node(path)


class AccountingAndSessionTests(unittest.TestCase):
    def values(self,**extra):
        values = dict(now=NOW/1000,cpu=1,rchar=100,logical=1000,
            allocation=dict(output_bytes=2000,temp_bytes=1000),output_highwater=3000,
            growth_highwater=4000,reserved=100)
        values.update(extra);return values

    def test_actual_highwater_decode_reserve_and_every_stop_preserve_original_caps(self):
        value = w.measured(registration(),**self.values())
        self.assertEqual(value['read_decode_bytes'],w.worker.CODEC_READ_RESERVE+1100)
        self.assertEqual(value['retained_output_highwater_bytes'],3000)
        self.assertEqual(value['growth_highwater_bytes'],4000)
        for change in (dict(cpu=70),dict(now=registration()['work_deadline_ms']/1000),
                dict(rchar=2*w.GIB),dict(reserved=16*w.MIB),dict(growth_highwater=32*w.GIB),
                dict(allocation=dict(output_bytes=0,temp_bytes=4*w.GIB)),dict(cpu=float('nan')),
                dict(reserved=True),dict(logical=-1)):
            with self.subTest(change=change),self.assertRaises(QualificationError):
                w.measured(registration(),**self.values(**change))

    def test_worker_attaches_exact_pending_original_work_and_does_not_self_settle(self):
        with session_model() as f:
            self.assertFalse((f.root/'budget.sqlite').exists())
            with w.OngoingSession(RELATIVE,f.pin) as session:
                self.assertIs(type(session.ledger),ongoing.CycleLedger)
                self.assertEqual(session.work.token,f.reg['daily_work_token'])
                self.assertEqual(ongoing.ledger_identity(session.shared),f.frozen.document()['ledger_identity'])
                self.assertEqual(session.shared.db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0],1)
            with w.DailyLedger(f.daily,binding=dual.binding(ACT,SCOPE),
                    policy_digest=dual.policy(SCOPE),now_ms=NOW) as shared:
                self.assertEqual(shared.db.execute("SELECT count(*) FROM reservations WHERE state='PENDING'").fetchone()[0],1)
                self.assertEqual(shared.db.execute('SELECT count(*) FROM reservations').fetchone()[0],2)
            self.assertFalse((f.root/'budget.sqlite').exists())

    def test_missing_shared_ledger_is_not_recreated(self):
        with session_model() as f:
            f.daily.unlink()
            with self.assertRaises(FileNotFoundError):w.OngoingSession(RELATIVE,f.pin)
            self.assertFalse(f.daily.exists())

    def test_unknown_or_pending_finite_cost_refuses_without_reserving_more_work(self):
        for sql in ("UPDATE f4_finite_links SET state='UNKNOWN'", "UPDATE reservations SET state='UNKNOWN' WHERE kind='get'"):
            with self.subTest(sql=sql),session_model() as f:
                import sqlite3
                with sqlite3.connect(f.daily) as db:db.execute(sql)
                with self.assertRaises(QualificationError):w.OngoingSession(RELATIVE,f.pin)
                with sqlite3.connect(f.daily) as db:
                    self.assertEqual(db.execute('SELECT count(*) FROM reservations').fetchone()[0],2)


class ProfileAndCycleTests(unittest.TestCase):
    def profile_fixture(self,mode):
        document,kernel,args = evidence.ExecutionEvidenceTests().fixture('bridge')
        p = w.execution_profile(mode)
        document['HostConfig'].update(NanoCpus=p.cpu_count*10**9,Memory=p.memory_bytes,MemorySwap=p.memory_bytes)
        kernel['cgroup'].update({'cpu.max':str(p.cpu_count*100000)+' 100000','memory.max':str(p.memory_bytes)})
        source = w.profile.CONTROL+'/f4-ongoing/'+CYCLE+'/source.zip'
        mounts = w.mount_map(source)
        document['Mounts'] = [dict(Type='bind',Destination=k,Source=v[0],RW=v[1]) for k,v in mounts.items()]
        args.pop('profile');args.pop('expected_mounts')
        return document,kernel,dict(args,mode=mode,source=source)

    def test_create_and_actual_inspect_keep_one_rw_physical_ledger_and_ro_root_authority(self):
        for mode in ('eth-rest','venue','eth-archive'):
            document,kernel,args = self.profile_fixture(mode)
            checked = w.check_execution(document,kernel,**args)
            self.assertFalse(checked['commissioned']);self.assertFalse(checked['finite_reservation_required'])
            argv = w.create_argv(mode=mode,name='primus-hmd-okx-f4-ongoing-test',source=args['source'],command=args['command'])
            self.assertEqual(argv[:4],['sudo','-n','docker','create']);self.assertNotIn('--rm',argv)
            mounts = [argv[i+1] for i,v in enumerate(argv) if v=='--mount']
            self.assertEqual(sum(not v.endswith(',readonly') for v in mounts),1)
            self.assertTrue(any('dst='+str(w.ROOT) in v and not v.endswith(',readonly') for v in mounts))
            self.assertTrue(any('dst='+str(w.CONTROL)+',readonly' in v for v in mounts))
            bad = deepcopy(document);bad['Mounts'][-1]['RW'] = True
            with self.assertRaises(QualificationError):w.check_execution(bad,kernel,**args)

    def test_default_finite_mount_contract_unchanged_explicit_paths_strict(self):
        document,kernel,args = evidence.ExecutionEvidenceTests().fixture()
        self.assertFalse(execution_evidence(document,kernel,**args)['commissioned'])
        for target in ('/','/source.zip','/canonical','relative','/a/../b','/a//b','/a\nb','/a\x00b'):
            with self.subTest(target=target),self.assertRaises(QualificationError):
                execution_evidence(document,kernel,writable_destination=target,**args)

    def test_running_default_zero_is_not_actual_terminal(self):
        document,kernel,args = self.profile_fixture('venue')
        with self.assertRaises(QualificationError):w.check_execution(document,kernel,terminal=True,**args)
        document['State'] = dict(Status='exited',Running=False,ExitCode=0,Pid=0,OOMKilled=False,
            Dead=False,Restarting=False,Paused=False,Error='',FinishedAt='2026-11-18T00:00:00Z')
        self.assertTrue(w.check_execution(document,kernel,terminal=True,**args)['terminal_content_checked'])

    def test_shared_first_get_without_last_timestamp_paces_zero_not_typeerror(self):
        import sqlite3
        from tools.okx_overnight.f4_production18_wire_wall import TABLE
        value = object.__new__(cycle.Cycle)
        value.guard = Mock();value.deadline = NOW+10000;value.cycle=CYCLE
        # Model the actual same-cycle original SQLite DB, not an unconfigured
        # Mock which lacks the cumulative meter's transaction/row contract.
        with sqlite3.connect(':memory:',isolation_level=None) as db:
            db.execute('CREATE TABLE meta(id INTEGER PRIMARY KEY,last_get_ms INTEGER)')
            db.execute('INSERT INTO meta VALUES(1,NULL)')
            value.s = SimpleNamespace(shared=SimpleNamespace(db=db))
            with patch.object(cycle.time,'time',return_value=NOW/1000),patch.object(cycle.time,'sleep') as sleep:
                value.pace();sleep.assert_not_called()
                db.execute('UPDATE meta SET last_get_ms=?',(NOW-500,))
                value.pace();sleep.assert_called_once_with(.510)
            self.assertEqual(db.execute('SELECT active,failed FROM '+TABLE+' WHERE cycle=?',
                (CYCLE,)).fetchone(),(0,0))

    def test_exact_ongoing_cycle_and_archive_idle_never_fake_market_or_publish(self):
        with session_model() as f:
            session = object.__new__(w.OngoingSession)
            session.reg = dict(f.reg,mode='eth-archive');session.folder = f.folder
            session.work = w.registered_work(f.reg['work']);session.regpin = f.pin
            session.container_id = CID;session.guard = Mock()
            with patch.object(cycle.time,'time',return_value=NOW/1000):
                job = cycle.Cycle(session)
                with patch.object(cycle,'freeze',side_effect=AssertionError('NO_ARCHIVE_WORK_APPROVED')):
                    result = job.run()
            self.assertEqual(result['status'],'F4_ONGOING_ARCHIVE_GUARDED_IDLE_NO_APPROVED_DAY_WORK')
            self.assertEqual(result['provider_requests'],0)
            self.assertFalse(result['archive_work_performed']);self.assertFalse(result['consumer_released'])
            self.assertFalse(job.candidate.exists());self.assertFalse(job.root.exists())
            session.guard.assert_called_with(0,force=True)


if __name__=='__main__':unittest.main()
