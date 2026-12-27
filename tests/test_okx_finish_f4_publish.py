"""Tiny publication parameter/ordering fences; NOT actual publication proof."""
from copy import deepcopy
import hashlib
import io
import unittest
from unittest.mock import patch
import zipfile

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f4_publish as p
from tools.okx_overnight.f_finish_f4_consumer import IDS,FINISH


class PublishCompositionTests(unittest.TestCase):
    def inputs(self):
        document=dict(datasets=[])
        for dataset,version in zip(IDS,('rc12','rc12','rc12','rc13','rc9','rc9')):
            document['datasets'].append(dict(dataset_id=dataset,
                release_index_reference=dict(path='crypto/okx/'+dataset+'/release.json',sha256='a'*64),
                reader_artifact_reference=dict(path='crypto/okx/reader/'+version+'.whl',
                    sha256='b'*64,version='0.1.0'+version)))
        accounts=[dict(username=user,uid=1000 if user=='bobby' else 1001,
            gid=1000 if user=='bobby' else 1001,groups=[27,1000] if user=='bobby' else [996,1001],venv=venv)
            for user,venv in p.ENVIRONMENTS]
        return document,accounts

    def parameters(self,document,accounts,**changes):
        args=dict(mode='shadow',cycle='c'*64,manifest_pin='d'*64,canonical_pin='e'*64,
            deadline=FINISH,probe=b'# frozen consumer',original=b'# frozen original',accounts=accounts)
        args.update(changes)
        # A retained finite fixture must not expire with the host wall clock.
        # This is test-only; production parameters() still reads the real time.
        with patch.object(p.time,'time',return_value=FINISH-600):
            return p.parameters(document,**args)

    def test_real_parameter_builder_still_refuses_expired_query_clock(self):
        document,accounts=self.inputs()
        with patch.object(p.time,'time',return_value=FINISH),self.assertRaisesRegex(
                ValueError,'BOUNDED_EXACT_QUERY_CLOCK'):
            p.parameters(document,mode='shadow',cycle='c'*64,manifest_pin='d'*64,
                canonical_pin='e'*64,deadline=FINISH,probe=b'# frozen consumer',
                original=b'# frozen original',accounts=accounts)

    def test_future_deadline_does_not_silently_extend_original_consumer_clock(self):
        document,accounts=self.inputs()
        with self.assertRaisesRegex(ValueError,'ORIGINAL_FINITE_CLOCK'):
            self.parameters(document,accounts,deadline=FINISH+1)

    def test_three_exact_environments_and_every_historical_reader_preserved(self):
        document,accounts=self.inputs();before=deepcopy(document);rows=self.parameters(document,accounts)
        self.assertEqual(document,before);self.assertEqual(len(rows),3)
        self.assertEqual([(r['username'],r['venv']) for r in rows],list(p.ENVIRONMENTS))
        for row in rows:
            self.assertEqual(row['artifact_reference'],p.ARTIFACT)
            for entry in document['datasets']:
                name=entry['dataset_id']
                self.assertEqual(row['reader_artifact_references'][name],entry['reader_artifact_reference'])
                self.assertEqual(row['references'][name],entry['release_index_reference'])
        rows[0]['references'][IDS[0]]['path']='changed'
        self.assertEqual(document,before);self.assertNotEqual(rows[0]['references'],rows[1]['references'])

    def test_missing_family_wrong_order_identity_or_new_unqualified_reader_refused(self):
        document,accounts=self.inputs()
        with self.assertRaises(QualificationError):self.parameters(dict(datasets=document['datasets'][:-1]),accounts)
        with self.assertRaises(QualificationError):self.parameters(document,list(reversed(accounts)))
        accounts[0]['uid']=0
        with self.assertRaises(ValueError):self.parameters(document,accounts)
        document,accounts=self.inputs();document['datasets'][0]['reader_artifact_reference']['version']='0.1.0rc14'
        with self.assertRaises(ValueError):self.parameters(document,accounts)

    def test_post_uses_own_new_canonical_pin_not_external_latest_or_environment_change(self):
        document,accounts=self.inputs();values=self.parameters(document,accounts,mode='post',canonical_pin='d'*64)
        self.assertTrue(all(v['mode']=='post' and v['canonical_manifest_sha256']==v['manifest_sha256'] for v in values))
        self.assertEqual([v['venv'] for v in values],['.venv','.venv-hmd-reader','.venv'])

    def zip(self,values):
        raw=io.BytesIO()
        with zipfile.ZipFile(raw,'w') as archive:
            for name,value in values:archive.writestr(name,value)
        return raw.getvalue()

    def test_only_exact_frozen_source_members_read_without_executing_them(self):
        raw=self.zip(list(zip(p.MEMBERS,(b'# original consumer',b'# original F3Y'))))
        self.assertEqual(p.sources(raw,hashlib.sha256(raw).hexdigest()),(b'# original consumer',b'# original F3Y'))
        with self.assertRaises(QualificationError):p.sources(raw,'a'*64)

    def test_missing_or_oversized_unit_member_is_not_adopted_from_worktree(self):
        for members in ([(p.MEMBERS[0],b'# only one')],list(zip(p.MEMBERS,(b'x'*65537,b'# source')))):
            raw=self.zip(members)
            with self.assertRaises(QualificationError):p.sources(raw,hashlib.sha256(raw).hexdigest())

    def views(self):
        rows=[]
        for user,venv in p.ENVIRONMENTS:
            rows.append(dict(username=user,venv=venv,installed_code_sha256={'code.py':'a'*64},
                codec_versions={'arrow':'native'},manifest_sha256='c'*64,
                results=[dict(dataset_id=d,request={'start_ms':1,'end_ms':2},sha256='d'*64) for d in IDS]))
        return rows,deepcopy(rows)

    def test_same_actual_queries_code_and_manifest_required_across_views(self):
        before,after=self.views();self.assertIsNone(p.cross_view(before,after))
        for field,value in (('username','other'),('venv','other'),('manifest_sha256','e'*64),
                ('installed_code_sha256',{}),('codec_versions',{})):
            bad=deepcopy(after);bad[0][field]=value
            with self.subTest(field=field),self.assertRaises(QualificationError):p.cross_view(before,bad)
        after[1]['results'][0]['sha256']='e'*64
        with self.assertRaises(QualificationError):p.cross_view(before,after)

    def test_failed_actual_terminal_gate_precedes_all_assembly_acl_user_and_cas_work(self):
        with patch.object(p,'authenticate',side_effect=RuntimeError('ACTUAL_GATE_STOP')) as gate, \
                patch.object(p,'Assembly') as assembly,patch.object(p,'Placement') as placement, \
                patch.object(p,'ActualUsers') as users:
            with self.assertRaisesRegex(RuntimeError,'ACTUAL_GATE_STOP'):
                p.publish('/not-an-actual-run',source='no-source',command=[],registration_pin='a'*64,
                    db=None,shared=None,guard=lambda:None,charge=lambda *args:None)
            gate.assert_called_once();assembly.assert_not_called();placement.assert_not_called();users.assert_not_called()


if __name__=='__main__':unittest.main()
