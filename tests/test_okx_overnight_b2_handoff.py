"""Tiny B2→A1 binding fixtures; no live payload or A1 activation."""
import copy
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from collectors.okx.nonbook_t1 import INVENTORY
from collectors.okx.nonbook_transport import CEILINGS
from collectors.okx.numeric_archive import sha
from tools.okx_overnight import n02_b2_handoff as h,b2_authority as b
from tools.okx_overnight.b2_control import docker_argv
from tools.run_okx_nonbook_t1_20261112 import IMAGE


class B2HandoffTests(unittest.TestCase):
    def fixture(self,running=False):
        amended=b.amendment(1794572607.3941407);reg=dict(amendment=amended)
        actual=dict(Id=h.CID,Image=IMAGE,RestartCount=0,
            State=dict(Running=running,Status='running' if running else 'exited',ExitCode=0,
                OOMKilled=False,Dead=False,Paused=False,Restarting=False,Error='',
                StartedAt='2026-11-13T12:23:27.5729324Z',FinishedAt='2026-11-13T13:00:00Z'),
            HostConfig=dict(RestartPolicy=dict(Name='no'),NanoCpus=2*10**9,Memory=2*b.GIB,
                MemorySwap=2*b.GIB,PidsLimit=128,ReadonlyRootfs=True,CapDrop=['ALL'],SecurityOpt=['no-new-privileges']),
            Config=dict(User='1000:1000',Entrypoint=['python'],Cmd=docker_argv(h.SOURCE_SHA)[-4:]))
        launch=dict(container_id=h.CID);keys=[str(i).zfill(64) for i in range(248)]
        original=dict(pilot_file_keys=keys[:8],tasks=[dict(logical_file_key=k) for k in keys])
        refs=[dict(logical_file_key=k,rows=1,parts=1,conflicting_revisions=0,reused=i<183,
            candidate_relative=('numeric-n01-b2/' if i>=183 else 'legacy/')+k) for i,k in enumerate(keys)]
        result=dict(status='N01-B2_ALL248_PRIVATE_REQUIRES_ACTUAL_CLEAN_EXIT',files=refs,
            total_cpu_seconds_charged=35000,read_bytes_charged=90*b.GIB,all_output_bytes=20*b.GIB,
            http_attempts=256,response_charged_bytes=900000000,captured_files=248,raw_deleted=0,
            consumer_released=False,prior_budgets_reset=False,manifest_unchanged=True,
            a1_executed=False,later_n_deadline_extended=False)
        checkpoint=dict(status='PRIVATE_FILES_COMMITTED',generation='n01-b2',files=copy.deepcopy(refs))
        return actual,reg,launch,original,result,checkpoint

    def test_running_is_wait_not_ready_or_acceptance(self):
        actual,reg,launch,*_=self.fixture(True)
        seen=h.terminal(actual,reg,launch,image=IMAGE)
        self.assertEqual(seen['status'],'WAIT_248_AND_ACTUAL_CLEAN_EXIT')
        self.assertEqual(seen['capture_generation'],'n01-b2');self.assertFalse(seen['execution_approved'])

    def test_clean248_is_explicit_new_generation_not_old_failure_relabel(self):
        actual,reg,launch,original,result,checkpoint=self.fixture()
        ready=h.completed(result,checkpoint,original,h.terminal(actual,reg,launch,image=IMAGE),reg)
        self.assertEqual(ready['capture_generation'],'n01-b2');self.assertEqual(ready['files'],248)
        self.assertFalse(ready['acceptance_activated']);self.assertFalse(ready['consumer_released'])

    def test_oom_restart_mismatched_source_or_nonzero_exit_refused(self):
        for kind in ('oom','exit','restart','cmd','cid','time'):
            actual,reg,launch,*_=self.fixture()
            if kind=='oom':actual['State']['OOMKilled']=True
            if kind=='exit':actual['State']['ExitCode']=1
            if kind=='restart':actual['RestartCount']=1
            if kind=='cmd':actual['Config']['Cmd']=['-c','wrong']
            if kind=='cid':actual['Id']='f'*64
            if kind=='time':actual['State']['FinishedAt']='2026-11-14T05:00:00Z'
            with self.subTest(kind=kind),self.assertRaises(QualificationError):h.terminal(actual,reg,launch,image=IMAGE)

    def test_partial_wrong_generation_mixed_namespace_or_reset_refused(self):
        for kind in ('partial','generation','namespace','reused','cost','read','publication','nan'):
            actual,reg,launch,original,result,checkpoint=self.fixture();seen=h.terminal(actual,reg,launch,image=IMAGE)
            if kind=='partial':result['files'].pop();checkpoint['files'].pop()
            if kind=='generation':checkpoint['generation']='n01-b1'
            if kind=='namespace':result['files'][183]['candidate_relative']='old/partial'
            if kind=='reused':result['files'][183]['reused']=True
            if kind=='cost':result['total_cpu_seconds_charged']=1
            if kind=='read':result['read_bytes_charged']=129*b.GIB
            if kind=='publication':result['consumer_released']=True
            if kind=='nan':result['total_cpu_seconds_charged']=float('nan')
            with self.subTest(kind=kind),self.assertRaises(QualificationError):h.completed(result,checkpoint,original,seen,reg)

    def test_wait_cannot_be_completed_and_pins_are_exact_hex(self):
        actual,reg,launch,original,result,checkpoint=self.fixture(True)
        with self.assertRaises(QualificationError):
            h.completed(result,checkpoint,original,h.terminal(actual,reg,launch,image=IMAGE),reg)
        for pin in (h.CID,h.REG_SHA,h.SOURCE_SHA,h.AMEND_SHA):self.assertRegex(pin,r'^[0-9a-f]{64}$')

    def test_zero_selected_edge_file_does_not_invent_market_rows(self):
        actual,reg,launch,original,result,checkpoint=self.fixture()
        for d in (result,checkpoint):d['files'][0].update(rows=0,parts=0)
        ready=h.completed(result,checkpoint,original,h.terminal(actual,reg,launch,image=IMAGE),reg)
        self.assertEqual(ready['rows'],247)

    def verify_fixture(self,root,run):
        """All synthetic metadata and journal; no original source payload."""
        root.mkdir();run.mkdir();(root/'download').mkdir()
        actual,reg,launch,original,result,checkpoint=self.fixture()
        original.update(deadline_epoch=1794468479.2531164,clock_domain='SYNTHETIC')
        def write(base,name,value):
            p=base/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(encoded(value));return sha(p)
        original_pin=write(root,'registration.json',original)
        (run/'n01-b2-source.zip').write_bytes(b'SYNTHETIC_NOT_EXECUTABLE_SOURCE')
        source_pin=sha(run/'n01-b2-source.zip')
        old_pins={name:write(run,name,dict(status='FAILED_RETAINED'))
            for name in ('n01-a1-failure.json','n01-b1-failure.json')}
        with patch.object(b,'ORIGINAL',original_pin),patch.object(b,'B1_PINS',old_pins):
            reg['amendment']=b.amendment(1794572607.3941407)
        amend_pin=write(run,'n01-b2-amendment.json',reg['amendment'])
        reg.update(source_zip_sha256=source_pin,amendment_sha256=amend_pin)
        reg_pin=write(run,'n01-b2-registration.json',reg)
        actual['Config']['Cmd']=docker_argv(source_pin)[-4:]
        write(run,'n01-b2-container.json',launch)
        checkpoint_pin=write(root,'n01-b2-checkpoint.json',checkpoint)
        candidate=dict(ledger_commit_mode='archive_eof',ledger_eof_commits=1,
            raw_sha256='a'*64,expanded_bytes=528771268)
        key=result['files'][183]['logical_file_key']
        candidate_pin=write(root,'numeric-n01-b2/'+key+'/candidate.json',candidate)
        for d in (result,checkpoint):d['files'][183]['report_sha256']=candidate_pin
        checkpoint_pin=write(root,'n01-b2-checkpoint.json',checkpoint)
        pilot=dict(status='B2_FULL184_PILOT_AND_FIT_PASS_BEFORE_CHECKPOINT',candidate_sha256=candidate_pin,
            raw_sha256='a'*64,fit=dict(status='ESTIMATED_REMAINING64_FIT_NOT_COVERAGE_PROOF'),
            before=dict(cpu=34000,reads=80*b.GIB,output=20*b.GIB,wall=0),
            after=dict(cpu=34100,reads=81*b.GIB,output=21*b.GIB,wall=100),process_rchar_delta=b.GIB)
        write(run,'n01-b2-pilot.json',pilot)
        prefix_pin=write(run,'n01-b2-prefix-review.json',dict(status='SYNTHETIC_VERIFIED183'))
        result.update(registration_sha256=reg_pin,checkpoint_sha256=checkpoint_pin,prefix_review_sha256=prefix_pin)
        write(run,'n01-b2-result.json',result)
        tasks={t['logical_file_key']:t for t in original['tasks']}
        binding=hashlib.sha256(encoded(dict(schema='t1-download-journal-v1',packet=original_pin,inventory=INVENTORY,
            tasks=tasks,limits=dict(CEILINGS,interval_seconds=1.01),deadline=original['deadline_epoch'],
            clock_domain=original['clock_domain']))).hexdigest()
        db=sqlite3.connect(root/'download/downloads.sqlite')
        with db:
            db.executescript('CREATE TABLE meta(binding TEXT);CREATE TABLE tasks(k TEXT,spec TEXT,state TEXT);'
                'CREATE TABLE attempts(reserved INTEGER,purpose TEXT);')
            db.execute('INSERT INTO meta VALUES(?)',(binding,))
            db.executemany('INSERT INTO tasks VALUES(?,?,?)',[(k,encoded(t).decode(),'CAPTURED') for k,t in tasks.items()])
            each=result['response_charged_bytes']//256;remainder=result['response_charged_bytes']%256
            db.executemany('INSERT INTO attempts VALUES(?,?)',[(each+(remainder if i==0 else 0),
                'rest_crosscheck' if i<8 else 'archive') for i in range(256)])
        db.close()
        return actual,dict(REG_SHA=reg_pin,SOURCE_SHA=source_pin,AMEND_SHA=amend_pin),original_pin,old_pins

    def verify_synthetic(self,root,run,actual,pins,original_pin,old_pins):
        with patch.multiple(h,**pins),patch.object(b,'ORIGINAL',original_pin),patch.object(b,'B1_PINS',old_pins):
            return h.verify(root,run,actual,image=IMAGE)

    def test_full_metadata_binding_retains_old_failures_and_reconciles_journal(self):
        with tempfile.TemporaryDirectory() as tmp:
            root,run=Path(tmp)/'t1',Path(tmp)/'run';args=self.verify_fixture(root,run)
            ready=self.verify_synthetic(root,run,*args)
            self.assertEqual(ready['files'],248);self.assertEqual(ready['payload_read_bytes'],0)
            self.assertFalse(ready['acceptance_activated']);self.assertTrue((run/'n01-a1-failure.json').is_file())
            self.assertTrue((run/'n01-b1-failure.json').is_file())

    def test_mutated_journal_or_new_failure_refuses_even_with_complete_result(self):
        for kind in ('binding','network','new_failure'):
            with self.subTest(kind=kind),tempfile.TemporaryDirectory() as tmp:
                root,run=Path(tmp)/'t1',Path(tmp)/'run';args=self.verify_fixture(root,run)
                if kind=='new_failure':(run/'n01-b2-failure.json').write_text('{}')
                else:
                    db=sqlite3.connect(root/'download/downloads.sqlite')
                    with db:db.execute('UPDATE meta SET binding=?',('reset',)) if kind=='binding' else db.execute('DELETE FROM attempts WHERE rowid=1')
                    db.close()
                with self.assertRaises(QualificationError):self.verify_synthetic(root,run,*args)


if __name__=='__main__':unittest.main()
