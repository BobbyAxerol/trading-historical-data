"""Offline R4 authority, complete-prefix reuse, wait and frozen-source fixtures."""
from contextlib import redirect_stdout
import copy
import datetime as dt
import hashlib
import io
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_deadline import amendment_sha,effective_deadline
from collectors.okx.nonbook_r3 import r3_cmd
from collectors.okx.nonbook_transport import CEILINGS
from collectors.okx.numeric_archive import sha
from collectors.okx import nonbook_r4 as r4
from collectors.okx.nonbook_precision_resume import review_r4_completed_prefix,continue_r4_verified_prefix
from tools import resume_okx_nonbook_t1_r4_20261112 as launcher
from tools import okx_nonbook_t1_status as status
from tests import test_okx_nonbook_precision_resume as prefix_fixture


def review_fixture():
    return dict(status='R4_TERMINAL_METADATA_VERIFIED_NOT_PAYLOAD_ACCEPTANCE',source_pins=r4.R3_PINS.copy(),
        final_pins={n:'a'*64 for n in r4.FINAL_NAMES},ledger_sha256='b'*64,completed_files=120,
        terminal_cpu_seconds=4990.2,prior_cpu_seconds_charged=4992,
        finalization_cpu_reserve_seconds=1,failure_reason='T1_TOTAL_CPU_FINALIZATION_RESERVE',
        network=dict(attempts=129,charged_bytes=34090347,crosscheck_attempts=8,captured_files=121),
        read_charged_bytes=1000,terminal_finished_epoch=1794488430)


def docker_fixture(*,running=False):
    return dict(Id=r4.R3_ID,RestartCount=0,
        Image='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45',
        State=dict(Status='running' if running else 'exited',Running=running,ExitCode=1,OOMKilled=False,
            FinishedAt='2026-11-12T12:59:59Z',Error='',Dead=False,Paused=False,Restarting=False),
        Config=dict(User='1000:1000',Entrypoint=['python'],Env=['SECRET=NEVER_EMIT'],
            Cmd=r3_cmd(r4.R3_PINS['recovery-r3-source.zip'])),
        HostConfig=dict(RestartPolicy=dict(Name='no'),NanoCpus=2000000000,Memory=2147483648,
            MemorySwap=2147483648,PidsLimit=128,ReadonlyRootfs=True,CapDrop=['ALL'],
            SecurityOpt=['no-new-privileges']))


class R4AuthorityTests(unittest.TestCase):
    def setUp(self):
        self.review=review_fixture();self.now=1794488500
        self.document=r4.amendment(self.now,self.review)
        self.old=dict(deadline_epoch=1794468479.2531164)
        self.reg=dict(status='OWNER_APPROVED_ONE_RETRY_T1_R4',review=self.review,
            deadline_epoch=self.document['deadline_epoch'],original_deadline_epoch=self.old['deadline_epoch'],
            deadline_amendment=self.document,deadline_amendment_sha256=amendment_sha(self.document),
            prior_cpu_seconds_charged=4992,old_budgets_reset=False,raw_deleted=0)
    def check(self,document=None,now=None):
        return effective_deadline(self.old['deadline_epoch'],document or self.document,
            packet_sha256=r4.R3_PINS['registration.json'],inventory_sha256=r4.INVENTORY,
            now=self.now if now is None else now)
    def test_exact_five_hours_and_total20k_not_new20k(self):
        self.assertEqual(self.check(),self.now+18000)
        self.assertEqual(self.document['total_cpu_seconds']-self.document['prior_cpu_seconds_charged'],15008)
        self.assertEqual(self.document['http_attempts_charged'],129)
        self.assertEqual(self.document['rest_crosschecks_charged'],8)
        self.assertEqual(self.document['complete_prefix_read_cap_bytes'],16*1024**3)
        r4.require_authority(self.reg,self.old,now=self.now)
    def test_caps_clock_cost_reset_and_extra_fields_refused(self):
        for key,value in (('deadline_epoch',self.now+18001),('total_cpu_seconds',20001),
            ('prior_cpu_seconds_charged',0),('http_attempts_charged',0),('response_bytes_charged',0),
            ('rest_crosschecks_charged',0),('cpu_count',3),('memory_bytes',4*1024**3),
            ('complete_prefix_read_cap_bytes',17*1024**3),('total_get',601),('swap_bytes',1),
            ('publication_allowed',True),('old_budgets_reset',True),('extra_retries',1),('unknown',1)):
            with self.subTest(key=key),self.assertRaises(QualificationError):self.check(dict(self.document,**{key:value}))
        for now in (True,float('nan'),self.now-1,self.now+17990):
            with self.assertRaises(QualificationError):self.check(now=now)
    def test_terminal_review_must_keep_known_pins_and_ceil_cost_plus_exit_reserve(self):
        for key,value in (('source_pins',{}),('prior_cpu_seconds_charged',4990),('terminal_cpu_seconds',True),
            ('terminal_cpu_seconds',float('nan')),('completed_files',248),('completed_files',86),
            ('failure_reason','NUMERIC_CRC_FAILURE'),('final_pins',{})):
            with self.subTest(key=key),self.assertRaises(QualificationError):
                r4.amendment(self.now,dict(self.review,**{key:value}))
    def test_registration_cannot_inherit_r3_or_change_approved_review(self):
        for key,value in (('status','OWNER_APPROVED_ONE_RETRY_T1_R3'),('prior_cpu_seconds_charged',0),
            ('deadline_epoch',self.now+18001),('deadline_amendment_sha256','0'*64),('raw_deleted',1)):
            with self.assertRaises(QualificationError):r4.require_authority(dict(self.reg,**{key:value}),self.old,now=self.now)
        changed=copy.deepcopy(self.reg);changed['review']=dict(changed['review'],ledger_sha256='c'*64)
        with self.assertRaises(QualificationError):r4.require_authority(changed,self.old,now=self.now)
    def test_exact_stopped_worker_no_oom_forcekill_or_environment_disclosure(self):
        doc=docker_fixture();actual=r4.observe_terminal(doc)
        self.assertNotIn('SECRET',json.dumps(actual))
        for field,value in (('Running',True),('ExitCode',137),('OOMKilled',True),('Dead',True),
            ('Paused',True),('Restarting',True),('Error','runtime failure')):
            changed=copy.deepcopy(doc);changed['State'][field]=value
            with self.subTest(field=field),self.assertRaises(QualificationError):r4.observe_terminal(changed)
    def test_any_partial_registration_or_dangling_link_consumes_generation(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);r4.unused(root)
            for name in ('numeric-recovery-v4','recovery-r4-source.zip','recovery-r4-registration.json',
                'recovery-r4-deadline-amendment.json','recovery-r4-failure.json'):
                p=root/name;p.write_bytes(b'KEEP')
                with self.assertRaises(QualificationError):r4.unused(root)
                self.assertEqual(p.read_bytes(),b'KEEP');p.unlink()
            (root/'recovery-r4-registration.json').symlink_to(root/'missing')
            with self.assertRaises(QualificationError):r4.unused(root)


class R4MetadataTests(unittest.TestCase):
    def setUp(self):
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup);self.root=Path(temporary.name)
        keys=[f'{n:064x}' for n in range(248)];self.keys=keys
        self.old=dict(deadline_epoch=1794468479.2531164,clock_domain='fixture',pilot_file_keys=keys[:8],
            tasks=[dict(logical_file_key=k) for k in keys])
        refs=[dict(logical_file_key=k,rows=1,parts=1,duplicates=0,conflicting_revisions=0,reused=False) for k in keys[:120]]
        deadline=1794488437.1961322
        docs={'registration.json':self.old,'recovery-r3-registration.json':dict(deadline_epoch=deadline),
            'recovery-r3-deadline-amendment.json':{},'recovery-r2-checkpoint.json':dict(files=refs[:87]),
            'recovery-r2-qualification.json':{},
            'recovery-r3-checkpoint.json':dict(status='PRIVATE_FILES_COMMITTED',files=[dict(r,reused=True) for r in refs]),
            'recovery-r3-progress.json':dict(total_cpu_seconds_charged=4990.0,deadline_epoch=deadline),
            'recovery-r3-failure.json':dict(status='STOPPED_RETAINED_NO_AUTOMATIC_RETRY',
                completed_files=120,error_type='QualificationError',reason='T1_TOTAL_CPU_FINALIZATION_RESERVE',
                total_cpu_seconds_charged=4990.2,raw_deleted=0,consumer_released=False)}
        for name,value in docs.items():self.write(name,value)
        (self.root/'recovery-r3-source.zip').write_bytes(b'FIXTURE_CODE_ONLY')
        pins={n:sha(self.root/n) for n in r4.R3_PINS}
        mock=patch.object(r4,'R3_PINS',pins);mock.start();self.addCleanup(mock.stop)
        self.observed=dict(container_id=r4.R3_ID,running=False,exit_code=1,oom_killed=False,restart_count=0,
            finished_at=dt.datetime.fromtimestamp(deadline-30,dt.timezone.utc).isoformat())
        folder=self.root/'download';folder.mkdir();self.ledger=folder/'downloads.sqlite'
        binding=hashlib.sha256(encoded(dict(schema='t1-download-journal-v1',packet=pins['registration.json'],
            inventory=r4.INVENTORY,tasks={t['logical_file_key']:t for t in self.old['tasks']},
            limits=dict(CEILINGS,interval_seconds=1.01),deadline=self.old['deadline_epoch'],clock_domain='fixture'))).hexdigest()
        with sqlite3.connect(self.ledger) as db:
            db.executescript('CREATE TABLE meta(binding TEXT); CREATE TABLE tasks(k TEXT,spec TEXT,state TEXT);'
                'CREATE TABLE attempts(purpose TEXT,reserved INTEGER);')
            db.execute('INSERT INTO meta VALUES (?)',(binding,))
            db.executemany('INSERT INTO tasks VALUES (?,?,?)',[(k,encoded(t).decode(),
                'CAPTURED' if n<121 else 'PENDING') for n,(k,t) in enumerate(zip(keys,self.old['tasks']))])
            db.executemany('INSERT INTO attempts VALUES (?,?)',[
                ('rest_crosscheck' if n<8 else 'archive',34090219 if n==0 else 1) for n in range(129)])
        self.before={p:p.read_bytes() for p in self.root.rglob('*') if p.is_file()}
    def write(self,name,value):(self.root/name).write_bytes(encoded(value))
    def review(self,**kw):return r4.review_terminal(self.root,self.old,self.observed,guard=lambda:None,**kw)
    def test_read_only_final_hashes_original_binding_all_costs_and_exit_cpu_reserved(self):
        result=self.review()
        self.assertEqual(result['prior_cpu_seconds_charged'],4992)
        self.assertEqual(result['completed_files'],120)
        self.assertEqual(result['network']['attempts'],129)
        self.assertEqual(result['final_pins'],{n:sha(self.root/n) for n in r4.FINAL_NAMES})
        self.assertGreaterEqual(result['read_charged_bytes'],3*self.ledger.stat().st_size)
        self.assertEqual(self.before,{p:p.read_bytes() for p in self.root.rglob('*') if p.is_file()})
    def test_unrelated_error_or_undercharged_cpu_refuses(self):
        p=self.root/'recovery-r3-failure.json';doc=json.loads(p.read_bytes())
        for change in (dict(reason='CRC_FAILURE'),dict(total_cpu_seconds_charged=1000),
            dict(total_cpu_seconds_charged=True),dict(completed_files=121)):
            self.write(p.name,dict(doc,**change))
            with self.assertRaises(QualificationError):self.review()
    def test_only_time_stop_close_to_original_r3_deadline_allowed(self):
        p=self.root/'recovery-r3-failure.json';doc=json.loads(p.read_bytes())
        self.write(p.name,dict(doc,reason='T1_WALL_FINALIZATION_RESERVE'))
        with self.assertRaisesRegex(QualificationError,'TERMINAL_CLOCK'):self.review()
        self.observed['finished_at']=dt.datetime.fromtimestamp(1794488437.1961322-9,dt.timezone.utc).isoformat()
        self.assertEqual(self.review()['failure_reason'],'T1_WALL_FINALIZATION_RESERVE')
    def test_inflight_wrong_binding_or_completed_missing_never_adopted(self):
        for sql in ("UPDATE tasks SET state='IN_FLIGHT' WHERE k='"+self.keys[120]+"'",
            "UPDATE tasks SET state='PENDING' WHERE k='"+self.keys[0]+"'","UPDATE meta SET binding='OTHER'"):
            self.ledger.write_bytes(self.before[self.ledger])
            with sqlite3.connect(self.ledger) as db:db.execute(sql)
            with self.subTest(sql=sql),self.assertRaises(QualificationError):self.review()
    def test_next_retained_partial_or_sealed_raw_only_preserves_charge(self):
        for state in ('FAILED_RETAINED','RAW_FSYNCED'):
            with sqlite3.connect(self.ledger) as db:db.execute('UPDATE tasks SET state=? WHERE k=?',(state,self.keys[120]))
            self.assertEqual(self.review()['network']['attempts'],129)
        with sqlite3.connect(self.ledger) as db:db.execute("UPDATE tasks SET state='FAILED_RETAINED' WHERE k=?",(self.keys[200],))
        with self.assertRaisesRegex(QualificationError,'LEDGER_TASK_STATE'):self.review()
    def test_caps_old_pins_success_receipt_and_live_journal_refused(self):
        with self.assertRaises(QualificationError):self.review(read_cap=1)
        journal=Path(str(self.ledger)+'-journal');journal.write_bytes(b'KEEP')
        with self.assertRaisesRegex(QualificationError,'QUIESCENT_LEDGER'):self.review()
        journal.unlink();(self.root/'recovery-r3-result.json').write_bytes(b'{}')
        with self.assertRaisesRegex(QualificationError,'NO_SUCCESS_RETRY'):self.review()


class R4PrefixTests(unittest.TestCase):
    def setUp(self):
        prefix_fixture.PrecisionResumeTests.setUp(self)
        refs=[dict(r,reused=True) for r in self.refs]
        (self.root/'recovery-r3-checkpoint.json').write_bytes(encoded(dict(status='PRIVATE_FILES_COMMITTED',files=refs)))
        self.pin=sha(self.root/'recovery-r3-checkpoint.json')
    def review(self,**kw):
        return review_r4_completed_prefix(self.root,self.plan,checkpoint_sha256=self.pin,
            qualification_sha256=self.pins['qualification_sha256'],guard=lambda:None,expected_files=87,**kw)
    def resume(self,review):
        return continue_r4_verified_prefix(self.root,self.plan,review,self.ledger,{k:k for k in self.keys},
            opener=object(),guard=lambda *args:None,encoder=lambda *a,**kw:prefix_fixture.PrecisionResumeTests.encode(self,*a,**kw),
            emit=lambda v:None,now=lambda:1)
    def test_mixed_reused_flags_skip_all_old_destinations_and_keep_them_identical(self):
        result=self.resume(self.review())
        self.assertEqual(len(result),248);self.assertEqual(self.captures,self.keys[87:])
        self.assertEqual({p:p.read_bytes() for p in self.original},self.original)
        self.assertFalse((self.root/'numeric-recovery-v3').exists())
        self.assertTrue((self.root/'numeric-recovery-v4').is_dir())
        with self.assertRaises(FileExistsError):self.resume(self.review())
    def test_hash_read_cap_and_corruption_stop_before_capture_or_namespace(self):
        with self.assertRaises(QualificationError):self.review(read_cap=1)
        part=self.root/self.refs[10]['candidate_relative']/'part-0.parquet';part.write_bytes(b'CORRUPT')
        with self.assertRaises(QualificationError):self.review()
        self.assertEqual(self.captures,[]);self.assertFalse((self.root/'numeric-recovery-v4').exists())
    def test_failed_new_conversion_retains_partial_and_complete_prefix(self):
        reviewed=self.review();self.fail=True
        with self.assertRaises(QualificationError):self.resume(reviewed)
        checkpoint=json.loads((self.root/'recovery-r4-checkpoint.json').read_bytes())
        self.assertEqual(len(checkpoint['files']),87);self.assertEqual(self.captures,self.keys[87:88])
        self.assertEqual((self.root/'numeric-recovery-v4'/self.keys[87]/'part.partial').read_bytes(),b'KEEP')


class R4LauncherTests(unittest.TestCase):
    def test_normal_suite_busy_is_not_pass_and_includes_r4_and_completion(self):
        with patch.object(launcher,'hash_files',return_value={'source':'pin'}),\
            patch.object(launcher.subprocess,'run',return_value=subprocess.CompletedProcess([],75,'','BUSY')) as run,\
            redirect_stdout(io.StringIO()):
            with self.assertRaises(subprocess.CalledProcessError):launcher.regression()
        command=run.call_args.args[0]
        self.assertEqual(command[:3],['/usr/local/bin/primus-build','--wait','--'])
        self.assertIn('tests.test_okx_nonbook_r4',command);self.assertIn('tests.test_okx_nonbook_completion',command)
    def test_frozen_bundle_import_without_checkout_has_no_activation_side_effect(self):
        raw=launcher.bundle(launcher.hash_files(launcher.SOURCES))
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            with zipfile.ZipFile(io.BytesIO(raw)) as archive:archive.extractall(root)
            subprocess.run([sys.executable,'-I','-B','-c',"import sys,runpy;sys.path.insert(0,sys.argv[1]);"
                "runpy.run_path(sys.argv[1]+'/tools/nonbook_t1_r4_worker.py',run_name='fixture')",str(root)],
                check=True,capture_output=True,timeout=20,cwd=folder)
            self.assertFalse((root/'recovery-r4-registration.json').exists())
    def test_running_r3_read_only_check_does_not_sleep_or_register_r4(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=root/'recovery-r3-registration.json'
            path.write_bytes(encoded(dict(deadline_epoch=1794488437.1961322)))
            with patch.object(launcher,'OUTPUT',root),\
                patch.dict(launcher.PINS,{'recovery-r3-registration.json':sha(path)}):
                result=launcher.settled_observation(wait=False,inspect=lambda:docker_fixture(running=True),
                    sleep=lambda n:self.fail('must not sleep'))
            self.assertIsNone(result);self.assertEqual(list(root.iterdir()),[path])
    def test_finite_wait_keeps_r3_untouched_then_returns_exact_terminal(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=root/'recovery-r3-registration.json'
            path.write_bytes(encoded(dict(deadline_epoch=1794488437.1961322)));ticks=[1794488400.0]
            replies=iter([docker_fixture(running=True),docker_fixture()])
            with patch.object(launcher,'OUTPUT',root),\
                patch.dict(launcher.PINS,{'recovery-r3-registration.json':sha(path)}),redirect_stdout(io.StringIO()):
                actual=launcher.settled_observation(wait=True,inspect=lambda:next(replies),
                    clock=lambda:ticks[0],sleep=lambda n:ticks.__setitem__(0,ticks[0]+n))
            self.assertEqual(actual['container_id'],r4.R3_ID);self.assertEqual(list(root.iterdir()),[path])
    def test_expired_wait_never_extends_clock_or_starts_a_resume(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=root/'recovery-r3-registration.json'
            path.write_bytes(encoded(dict(deadline_epoch=1794488437.1961322)))
            with patch.object(launcher,'OUTPUT',root),patch.dict(launcher.PINS,{'recovery-r3-registration.json':sha(path)}):
                with self.assertRaisesRegex(QualificationError,'WAIT_EXPIRED'):
                    launcher.settled_observation(wait=True,inspect=lambda:docker_fixture(running=True),clock=lambda:1794488500)
    def test_r4_status_does_not_inherit_old_r3_failure(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            for name,value in {'registration.json':dict(deadline_epoch=1000,tasks=[]),
                'recovery-r3-registration.json':dict(deadline_epoch=2000),'recovery-r3-failure.json':dict(status='OLD'),
                'recovery-r4-registration.json':dict(deadline_epoch=3000),
                'recovery-r2-qualification.json':dict(status='ALL_EIGHT_SCHEMA_UNITS_EOF_NATIVE_OVERLAP_PASS'),
                'recovery-r4-progress.json':dict(status='RUNNING_FINITE_T1_R4')}.items():
                (root/name).write_bytes(encoded(value))
            stream=io.StringIO()
            with patch.object(status,'ROOT',root),redirect_stdout(stream):status.main()
            result=json.loads(stream.getvalue())
            self.assertEqual(result['attempt'],'recovery-r4');self.assertIsNone(result['failure'])
            self.assertEqual(result['status'],'RUNNING_FINITE_T1_R4');self.assertTrue(result['pilot_schema_units_overlap_pass'])


if __name__=='__main__':unittest.main()
