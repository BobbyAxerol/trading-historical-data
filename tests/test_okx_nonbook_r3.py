"""Offline one-use R3 fixtures. No host runtime, Docker, GET or publication."""
from contextlib import redirect_stdout
import copy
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
from collectors.okx.numeric_archive import sha
from collectors.okx.nonbook_deadline import amendment_sha,effective_deadline
from collectors.okx.nonbook_transport import CEILINGS
from collectors.okx import nonbook_r3 as r3
from collectors.okx.nonbook_r2 import recovery_cmd
from tools import resume_okx_nonbook_t1_r3_20261112 as launcher
from tools import okx_nonbook_t1_status as status


class R3AuthorityTests(unittest.TestCase):
    def setUp(self):
        self.now=1794483000
        self.document=r3.amendment(self.now)
        self.old=dict(deadline_epoch=self.document['original_deadline_epoch'])
        self.reg=dict(status='OWNER_APPROVED_ONE_RETRY_T1_R3',
            deadline_epoch=self.document['deadline_epoch'],original_deadline_epoch=self.old['deadline_epoch'],
            deadline_amendment=self.document,deadline_amendment_sha256=amendment_sha(self.document),
            prior_cpu_seconds_charged=1021,old_budgets_reset=False,raw_deleted=0,
            review=dict(r2_receipt_pins=r3.R2_PINS.copy(),network=r3.NETWORK.copy()))

    def check(self,document=None,now=None):
        return effective_deadline(self.old['deadline_epoch'],document or self.document,
            packet_sha256=r3.PINS['registration.json'],inventory_sha256=r3.INVENTORY,
            now=self.now if now is None else now)

    def test_exact_90_minutes_keep_all_cumulative_costs_and_original_binding(self):
        self.assertEqual(self.check(),self.now+5400)
        self.assertEqual(self.document['prior_cpu_seconds_charged'],1021)
        self.assertEqual(self.document['http_attempts_charged'],96)
        self.assertEqual(self.document['response_bytes_charged'],34090219)
        self.assertEqual(self.document['total_cpu_seconds']-1021,3979)
        self.assertFalse(self.document['publication_allowed'])
        r3.require_authority(self.reg,self.old,now=self.now)

    def test_cannot_extend_or_reset_caps_costs_pins_or_activation(self):
        for key,value in (('deadline_epoch',self.now+5401),('prior_cpu_seconds_charged',0),
                ('http_attempts_charged',0),('response_bytes_charged',0),('rest_crosschecks_charged',0),
                ('total_get',601),('total_cpu_seconds',5001),('old_budgets_reset',True),
                ('publication_allowed',True),('cpu_count',3),('memory_bytes',4*1024**3),
                ('swap_bytes',1),('extra_retries',1),('r2_receipt_pins',{}),
                ('activation_epoch',self.now+1),('scope_unchanged',False),('arbitrary_field',1)):
            with self.subTest(key=key),self.assertRaises(QualificationError):
                self.check(dict(self.document,**{key:value}))
        for now in (self.now-1,self.now+5390,self.now+5400,float('nan'),True):
            with self.subTest(now=now),self.assertRaises(QualificationError):self.check(now=now)
        for issued in (0,True,float('inf'),float('nan')):
            with self.assertRaises(QualificationError):r3.amendment(issued)

    def test_registration_cannot_inherit_r2_or_change_prior_costs(self):
        for key,value in (('status','OWNER_APPROVED_ONE_RETRY_T1_R2'),('prior_cpu_seconds_charged',0),
                ('deadline_epoch',self.now+5500),('original_deadline_epoch',1),
                ('deadline_amendment_sha256','0'*64),('old_budgets_reset',True),('raw_deleted',1)):
            with self.subTest(key=key),self.assertRaises(QualificationError):
                r3.require_authority(dict(self.reg,**{key:value}),self.old,now=self.now)
        changed=copy.deepcopy(self.reg);changed['review']['network']['attempts']=0
        with self.assertRaises(QualificationError):r3.require_authority(changed,self.old,now=self.now)

    def test_only_exact_stopped_r2_sanitized_observation(self):
        doc=dict(Id=r3.R2_CID,RestartCount=0,
            Image='sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45',
            State=dict(Running=False,ExitCode=1,OOMKilled=False),
            Config=dict(User='1000:1000',Entrypoint=['python'],Env=['SECRET=NOT_EMITTED'],
                Cmd=recovery_cmd('r2',r3.R2_PINS['recovery-r2-source.zip'])),
            HostConfig=dict(RestartPolicy=dict(Name='no'),NanoCpus=2000000000,Memory=2147483648,
                MemorySwap=2147483648,PidsLimit=128,ReadonlyRootfs=True,CapDrop=['ALL'],
                SecurityOpt=['no-new-privileges']))
        actual=r3.observe_terminal(doc)
        self.assertNotIn('SECRET',json.dumps(actual))
        for field in ('Running','OOMKilled'):
            changed=copy.deepcopy(doc);changed['State'][field]=True
            with self.assertRaises(QualificationError):r3.observe_terminal(changed)
        for field,value in (('RestartCount',1),('Id','other'),('Image','new-image')):
            with self.assertRaises(QualificationError):r3.observe_terminal(dict(doc,**{field:value}))

    def test_any_partial_marker_refuses_a_second_activation(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);r3.unused(root)
            for name in ('recovery-r3-deadline-amendment.json','recovery-r3-source.zip',
                    'recovery-r3-registration.json','recovery-r3-failure.json','numeric-recovery-v3'):
                path=root/name;path.write_bytes(b'KEEP')
                with self.assertRaises(QualificationError):r3.unused(root)
                self.assertEqual(path.read_bytes(),b'KEEP');path.unlink()
            (root/'recovery-r3-registration.json').symlink_to(root/'absent')
            with self.assertRaises(QualificationError):r3.unused(root)


class R3MetadataTests(unittest.TestCase):
    def setUp(self):
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup)
        self.root=Path(temporary.name);self.keys=[f'{n:064x}' for n in range(248)]
        self.original=dict(deadline_epoch=1794468479.2531164,clock_domain='fixture',
            tasks=[dict(logical_file_key=k) for k in self.keys],pilot_file_keys=self.keys[:8])
        self.write('registration.json',self.original)
        original_pin=sha(self.root/'registration.json')
        docs={'recovery-r2-registration.json':{},'recovery-r2-qualification.json':{},
            'recovery-r2-deadline-amendment.json':{},
            'recovery-r2-checkpoint.json':dict(status='PRIVATE_FILES_COMMITTED',
                files=[dict(logical_file_key=k) for k in self.keys[:87]]),
            'recovery-r2-failure.json':dict(status='STOPPED_RETAINED_NO_AUTOMATIC_RETRY',
                reason='numeric value needs a new exact precision profile',completed_files=87,
                total_cpu_seconds_charged=1020.558999,raw_deleted=0,consumer_released=False)}
        for name,value in docs.items():self.write(name,value)
        (self.root/'recovery-r2-source.zip').write_bytes(b'FIXTURE_CODE')
        pins={name:sha(self.root/name) for name in [*docs,'recovery-r2-source.zip']}
        for target,value in (('PINS',{'registration.json':original_pin}),('R2_PINS',pins),
                ('FAILED_KEY',self.keys[87])):
            mock=patch.object(r3,target,value);mock.start();self.addCleanup(mock.stop)
        folder=self.root/'download';folder.mkdir();self.ledger=folder/'downloads.sqlite'
        binding=hashlib.sha256(encoded(dict(schema='t1-download-journal-v1',packet=original_pin,
            inventory=r3.INVENTORY,tasks={k:t for k,t in zip(self.keys,self.original['tasks'])},
            limits=dict(CEILINGS,interval_seconds=1.01),deadline=self.original['deadline_epoch'],
            clock_domain='fixture'))).hexdigest()
        with sqlite3.connect(self.ledger) as db:
            db.executescript('CREATE TABLE meta(binding TEXT); CREATE TABLE tasks(k TEXT,spec TEXT,state TEXT,raw_sha TEXT);'
                'CREATE TABLE attempts(purpose TEXT,reserved INTEGER);')
            db.execute('INSERT INTO meta VALUES (?)',(binding,))
            db.executemany('INSERT INTO tasks VALUES (?,?,?,?)',[(k,encoded(t).decode(),
                'CAPTURED' if n<88 else 'PENDING',r3.FAILED_RAW) for n,(k,t) in
                enumerate(zip(self.keys,self.original['tasks']))])
            db.executemany('INSERT INTO attempts VALUES (?,?)',[
                ('rest_crosscheck' if n<8 else 'archive',34090219-95 if n==95 else 1) for n in range(96)])
        self.before={p:p.read_bytes() for p in self.root.rglob('*') if p.is_file()}

    def write(self,name,value):(self.root/name).write_bytes(encoded(value))
    def review(self,**kwargs):return r3.review_terminal(self.root,self.original,guard=lambda:None,**kwargs)

    def test_metadata_review_is_read_only_charges_queries_and_keeps_network(self):
        actual=self.review()
        self.assertEqual(actual['network'],r3.NETWORK)
        self.assertEqual(actual['ledger_sha256'],sha(self.ledger))
        self.assertEqual(actual['prior_cpu_seconds_charged'],1021)
        self.assertGreaterEqual(actual['read_charged_bytes'],3*self.ledger.stat().st_size)
        self.assertEqual(self.before,{p:p.read_bytes() for p in self.root.rglob('*') if p.is_file()})

    def test_stale_pin_or_read_cap_refused(self):
        with self.assertRaises(QualificationError):self.review(read_cap=1)
        self.write('recovery-r2-failure.json',{})
        with self.assertRaisesRegex(QualificationError,'EVIDENCE_PIN'):self.review()

    def test_inflight_task_or_changed_counter_or_old_binding_refused(self):
        for sql in ("UPDATE tasks SET state='IN_FLIGHT' WHERE k='"+self.keys[88]+"'",
                'UPDATE attempts SET reserved=reserved+1',"UPDATE meta SET binding='other'"):
            self.ledger.write_bytes(self.before[self.ledger])
            with sqlite3.connect(self.ledger) as db:db.execute(sql)
            with self.subTest(sql=sql),self.assertRaises(QualificationError):self.review()

    def test_journal_or_symlink_refuses_before_adoption(self):
        journal=Path(str(self.ledger)+'-journal');journal.write_bytes(b'KEEP')
        with self.assertRaisesRegex(QualificationError,'QUIESCENT_LEDGER'):self.review()
        self.assertEqual(journal.read_bytes(),b'KEEP')


class R3LauncherTests(unittest.TestCase):
    def test_normal_full_suite_required_failure_never_becomes_authority(self):
        result=subprocess.CompletedProcess([],75,'','SLOT_BUSY')
        with patch.object(launcher,'hash_files',return_value={'source':'pin'}),\
                patch.object(launcher.subprocess,'run',return_value=result) as run,\
                redirect_stdout(io.StringIO()):
            with self.assertRaises(subprocess.CalledProcessError):launcher.regression()
        command=run.call_args.args[0]
        self.assertEqual(command[:3],['/usr/local/bin/primus-build','--wait','--'])
        self.assertIn('tests.test_okx_nonbook_precision',command)
        self.assertIn('tests.test_okx_nonbook_r3',command)

    def test_success_receipt_requires_unchanged_source_and_test_hashes(self):
        result=subprocess.CompletedProcess([],0,'','OK')
        with patch.object(launcher,'hash_files',return_value={'source':'pin'}),\
                patch.object(launcher.subprocess,'run',return_value=result),redirect_stdout(io.StringIO()):
            pins,receipt=launcher.regression()
        self.assertEqual(receipt['returncode'],0);self.assertEqual(pins,{'source':'pin'})
        with patch.object(launcher,'hash_files',side_effect=[{'source':'a'},{'test':'b'},{'source':'CHANGED'}]),\
                patch.object(launcher.subprocess,'run',return_value=result),redirect_stdout(io.StringIO()):
            with self.assertRaisesRegex(QualificationError,'SOURCE_DRIFT'):launcher.regression()

    def test_frozen_bundle_imports_worker_without_checkout_or_side_effects(self):
        # Stdlib import smoke, not another Arrow scan or runtime activation.
        raw=launcher.bundle(launcher.hash_files(launcher.SOURCES))
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            with zipfile.ZipFile(io.BytesIO(raw)) as archive:archive.extractall(root)
            command=[sys.executable,'-I','-B','-c',
                "import sys,runpy;sys.path.insert(0,sys.argv[1]);"
                "runpy.run_path(sys.argv[1]+'/tools/nonbook_t1_r3_worker.py',run_name='fixture');"
                "from collectors.okx.history_storage import NONBOOK_NUMERIC_PROFILE;"
                "assert NONBOOK_NUMERIC_PROFILE.endswith('amounts24_v2')",str(root)]
            subprocess.run(command,check=True,capture_output=True,timeout=20,cwd=folder)
            self.assertFalse((root/'recovery-r3-registration.json').exists())

    def test_bundle_refuses_source_drift(self):
        pins=launcher.hash_files(launcher.SOURCES);pins[launcher.SOURCES[0]]='0'*64
        with self.assertRaisesRegex(QualificationError,'SOURCE_DRIFT'):launcher.bundle(pins)

    def test_r3_status_does_not_inherit_r2_failure_or_claim_live_proof(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            for name,value in {'registration.json':dict(deadline_epoch=1000,tasks=[]),
                    'recovery-r2-registration.json':dict(deadline_epoch=2000),
                    'recovery-r2-failure.json':dict(status='OLD_FAILURE'),
                    'recovery-r2-qualification.json':dict(status='ALL_EIGHT_SCHEMA_UNITS_EOF_NATIVE_OVERLAP_PASS'),
                    'recovery-r3-registration.json':dict(deadline_epoch=3000),
                    'recovery-r3-progress.json':dict(status='RUNNING_FINITE_T1_R3')}.items():
                (root/name).write_bytes(encoded(value))
            stream=io.StringIO()
            with patch.object(status,'ROOT',root),redirect_stdout(stream):status.main()
            result=json.loads(stream.getvalue())
            self.assertEqual(result['attempt'],'recovery-r3');self.assertEqual(result['status'],'RUNNING_FINITE_T1_R3')
            self.assertIsNone(result['failure']);self.assertTrue(result['pilot_schema_units_overlap_pass'])
            self.assertTrue(result['progress_is_not_live_container_proof'])


if __name__=='__main__':unittest.main()
