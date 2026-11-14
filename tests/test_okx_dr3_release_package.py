"""Small DR3 descriptor/context fixtures; no actual package or publication."""
import copy
import json
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.history_ingest import encoded
from tests import test_okx_dr3_release_handoff as fixture
from tools.okx_overnight import dr3_release_package as p


class DR3PackageTests(unittest.TestCase):
    def fixture(self):
        values,actual=fixture.DR3HandoffTests().fixture()
        raw={k:encoded(v) for k,v in values.items()}
        pins={k:p.handoff.common.digest(raw[k]) for k in p.handoff.STARTUP_PINS}
        return raw,actual,pins,p.handoff.common.digest(raw['original-proof.json'])

    def test_own_dr3_projection_preserves_schema_payload_identity_and_quality(self):
        raw,actual,pins,original_pin=self.fixture();before=copy.deepcopy(raw)
        result=p.project(raw,actual,startup_pins=pins,original_proof_pin=original_pin)
        self.assertEqual(raw,before)
        self.assertEqual(result['status'],'PRIVATE_DR3_PROJECTIONS_REQUIRE_WHEEL_ACL_CAS_AND_USERS')
        descriptor=json.loads(result['descriptor_bytes']); proof=json.loads(result['qualification_bytes'])
        candidate=json.loads(raw['out/shadow/'+p.PREFIX+'/candidate.json'])
        self.assertEqual(descriptor,dict(candidate,status='ACCEPTED_PUBLIC_NONBOOK_SNAPSHOT',
            source_proof_verified=True,consumer_released=True,
            qualification_reference=descriptor['qualification_reference']))
        self.assertEqual(descriptor['qualification_reference'],dict(path=p.PREFIX+'/qualification.json',
            sha256=p.handoff.common.digest(result['qualification_bytes'])))
        self.assertEqual(proof['predecessor_packet'],'A1-DR3-20261114')
        self.assertEqual(proof['predecessor_receipt_sha256'],result['predecessor_receipt_sha256'])
        self.assertEqual(proof['normalization_receipt_sha256'],p.handoff.d.NORM_RECEIPTS)
        self.assertTrue(proof['every_source_row_revalidated'])
        self.assertFalse(proof['new_db_full_row_comparison'])
        self.assertEqual(len(proof['benchmark_windows']),6)
        for k in ('consumer_released','manifest_changed'):self.assertFalse(result[k])
        for forbidden in ('/srv/','/mnt/','N02_ACCEPTANCE_BENCHMARK_AND_ACTUAL_EXIT_PASS'):
            self.assertNotIn(forbidden,result['qualification_bytes'].decode())

    def test_production_defaults_cannot_use_synthetic_pins(self):
        raw,a,_,_=self.fixture()
        with self.assertRaisesRegex(Exception,'AUTHENTIC_STARTUP'):p.project(raw,a)

    def test_changed_live_or_partial_predecessor_cannot_project(self):
        for change in ('live','legacy-status','partial','false-proof','quality'):
            raw,a,pins,original_pin=self.fixture()
            terminal=json.loads(raw['out/terminal.json'])
            if change=='live':a['State']['Running']=True
            elif change=='legacy-status':terminal['status']='DR2_FULL_ACCEPTANCE_AND_BENCHMARK_PASS'
            elif change=='partial':terminal['result']['acceptance']['source_rows']=27876073
            elif change=='false-proof':terminal['result']['all248_raw_ledger_part_hashes_verified']=False
            else:
                candidate=terminal['result']['acceptance'];candidate['quality']=[True]
                candidate_name='out/shadow/'+p.PREFIX+'/candidate.json'
                raw[candidate_name]=encoded(candidate)
                terminal['result']['candidate_sha256']=p.handoff.common.digest(raw[candidate_name])
            raw['out/terminal.json']=encoded(terminal)
            completed=json.loads(raw['completion.json']);completed['worker_terminal']=terminal
            raw['completion.json']=encoded(completed)
            with self.subTest(change=change),self.assertRaises(Exception):
                p.project(raw,a,startup_pins=pins,original_proof_pin=original_pin)

    def test_four_live_manifest_pins_stop_before_opening_receipts_or_output(self):
        reg=dict(phase=p.PHASE,network_requests=0,raw_deleted=0,consumer_released=False)
        actuals=[dict(Id=cid,State=dict(Running=False,Status='exited',Pid=0))
            for cid in p.handoff.PIN_HOLDERS]
        for index in (0,3):
            active=copy.deepcopy(actuals);active[index]['State'].update(Running=True,Status='running',Pid=123)
            with tempfile.TemporaryDirectory() as directory:
                work=Path(directory)/'not-created'
                with self.assertRaisesRegex(Exception,'WAIT_BOTH_FROZEN_PIN_HOLDERS'):
                    p.prepare(reg,documents={},actuals=active,storage='/not/read',source_root='/not/read',
                        source='/not/read',work=work,guard=lambda:None,charge=lambda _:None)
                self.assertFalse(work.exists())

    def test_default_legacy_context_is_not_selected_by_dr3_wrapper(self):
        with patch.object(p.shared,'prepare',return_value={'private':True}) as prepare:
            result=p.prepare({'phase':p.PHASE},documents={'synthetic':b'fixture'})
        self.assertEqual(result,{'private':True})
        self.assertEqual(prepare.call_args.kwargs['release_context'],'DR3')

    def test_arbitrary_context_or_legacy_phase_refused_without_io(self):
        for context,phase in (('DR2','DR2_RELEASE'),('unknown','DR3_RELEASE'),('DR3','DR1_RELEASE')):
            with self.subTest(context=context),self.assertRaises(Exception):
                p.shared.prepare(dict(phase=phase,network_requests=0,raw_deleted=0,consumer_released=False),
                    documents={},actuals=[],storage='/not/read',source_root='/not/read',
                    source='/not/read',work='/not/write',guard=lambda:None,charge=lambda _:None,
                    release_context=context)

    def test_successor_wheel_program_runs_exact_matching_dr3_regressions(self):
        import ast
        code=p.shared.reader_program('/synthetic/wheel.whl','/synthetic/source',
            codec_versions=p.CONSUMER_CODECS,test_names=p.TESTS)
        ast.parse(code)
        for name in p.TESTS:self.assertIn(repr(name),code)
        self.assertIn('test_modules=',code)
        for tests in ((),('tests.test_okx_dr3_release_control',),p.TESTS+('tests.unreviewed',)):
            with self.assertRaises(Exception):
                p.shared.reader_program('/synthetic/wheel.whl','/synthetic/source',
                    codec_versions=p.CONSUMER_CODECS,test_names=tests)

    def test_missing_successor_fixture_in_frozen_source_refused_before_file_reads(self):
        names={'data_loader.py','storage_manifest.py','loaders/__init__.py',
            'primus/historical_market_data/__init__.py',
            *[name.replace('.', '/')+'.py' for name in p.shared.TESTS]}
        pins={name:'a'*64 for name in names}
        reg=dict(source_sha256=pins,reader_sha256={name:pin for name,pin in pins.items()
            if p.shared.artifact.reader_module(name)})
        charges=[]
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(Exception,'FULL_FROZEN_READER_AND_TEST_CLOSURE'):
                p.shared.frozen_source(reg,Path(directory),guard=lambda:None,
                    charge=charges.append,test_names=p.TESTS)
        self.assertEqual(charges,[])

    def committed_fixture(self,files=None):
        files=files or {'loaders/example.py':b'x=1\n','tools/example.py':b'y=2\n'}
        raw,pins=p.shared.code_bundle.pack(files)
        tree=b''.join(b'100644 blob '+hashlib.sha1(b'blob '+str(len(body)).encode()+b'\0'+body
            ).hexdigest().encode()+b'\t'+name.encode()+b'\0' for name,body in sorted(files.items()))
        return raw,pins,tree

    def test_frozen_source_matches_committed_objects_without_requiring_whole_checkout_clean(self):
        raw,pins,tree=self.committed_fixture();head=b'a'*40+b'\n'
        with patch.object(p.shared.subprocess,'check_output',side_effect=[head,tree,head]) as git:
            result=p.committed_source(Path(__file__).resolve().parents[1],raw,pins)
        self.assertEqual(result['commit'],'a'*40)
        self.assertEqual(result['members'],2)
        self.assertFalse(result['unrelated_worktree_changes_included'])
        self.assertEqual(git.call_args_list[1].args[0][-3:],
            ['--','loaders/example.py','tools/example.py'])

    def test_dirty_untracked_symlink_or_changed_head_cannot_enter_committed_release(self):
        raw,pins,tree=self.committed_fixture();head=b'a'*40+b'\n'
        _,_,changed=self.committed_fixture({'loaders/example.py':b'x=99\n','tools/example.py':b'y=2\n'})
        cases=(('dirty',changed,head),('untracked',tree.split(b'\0',1)[0]+b'\0',head),
            ('symlink',tree.replace(b'100644',b'120000',1),head),
            ('head-race',tree,b'b'*40+b'\n'),('duplicate',tree+tree,head))
        for name,observed,after in cases:
            with self.subTest(name=name),patch.object(p.shared.subprocess,'check_output',
                    side_effect=[head,observed,after]),self.assertRaises(Exception):
                p.committed_source(Path(__file__).resolve().parents[1],raw,pins)

    def test_source_sha_or_extra_zip_member_fails_before_git_read(self):
        raw,pins,_=self.committed_fixture()
        for selected in ({},dict(pins,**{'tools/example.py':'f'*64}),
                {'loaders/example.py':pins['loaders/example.py']}):
            with patch.object(p.shared.subprocess,'check_output') as git,self.assertRaises(Exception):
                p.committed_source(Path(__file__).resolve().parents[1],raw,selected)
            self.assertFalse(git.called)


if __name__ == '__main__':unittest.main()
