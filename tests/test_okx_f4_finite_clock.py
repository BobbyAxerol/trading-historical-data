"""Generated clock/lease composition only; never live stage9 qualification."""
from copy import deepcopy
import os
import sqlite3
import unittest
from unittest.mock import Mock,patch
from pathlib import Path
import tempfile

from tools.okx_overnight import f4r_context as context,f4pinjoin_authority as authority
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight import f_finish_f4_consumer as consumer
from tools.okx_overnight import f_finish_f4_user_host as host
from tools.okx_overnight import f_finish_f4_publish as publish
from tools.okx_overnight import f_finish_f4_worker as worker
from tools.okx_overnight import f_finish_f4_supervisor as supervisor
from tools.okx_overnight import f_finish_f4_host_cycle as host_cycle
from tests.test_okx_finish_f4_consumer import parameters
from tests.test_okx_finish_f4_worker import registration
from tests import test_okx_finish_f4_publish as publish_fixture

NOW=consumer.FINISH+600
DEADLINE=NOW+3600


def runner():
    value=object.__new__(host.ActualUsers)
    value.db=object();value.activation=authority.BINDING;value.token=authority.WORKER_TOKEN
    value.source_pin='d'*64;value.ongoing_host=None;value.admitted=Mock()
    return value


def projection():
    return dict(schema=consumer.FINITE_QUERY,stage='f4-stage-9',authority_sha256='a'*64,
        card_sha256=authority.PROPOSAL,activation_binding=authority.BINDING,
        finite_token=authority.WORKER_TOKEN,source_zip_sha256='d'*64,cycle='a'*64,
        first_epoch=authority.FIRST,hard_end_epoch=authority.DEADLINE,query_deadline_epoch=DEADLINE)


def projected():
    value=parameters();value.update(mode='shadow',deadline_epoch=DEADLINE,finite_work=projection())
    return value


class FiniteClockTests(unittest.TestCase):
    def test_default_clock_and_policy_remain_immutable_without_authority(self):
        original=finite.policy_sha()
        with sqlite3.connect(':memory:') as db:
            for name in ('',context.GAP_NAME,context.PINJOIN_NAME):
                with patch.dict(os.environ,{context.KEY:name}):
                    self.assertEqual(finite.effective_deadline(db),finite.DEADLINE)
                    self.assertEqual(finite.policy_sha(),original)
                    if name!=context.PINJOIN_NAME:
                        self.assertEqual(context.finite_clock_limit(),finite.DEADLINE)
        value=parameters();value.update(mode='shadow',deadline_epoch=DEADLINE)
        with self.assertRaisesRegex(ValueError,'ORIGINAL_FINITE_CLOCK'):
            consumer.config(value,now=NOW)

    def test_stage9_pure_content_bounds_do_not_create_authority(self):
        with patch.dict(os.environ,{context.KEY:context.PINJOIN_NAME}):
            self.assertEqual(context.finite_clock_limit(),authority.DEADLINE)
            self.assertEqual(context.live_stage_names()[-1],'f4-stage-9')
            self.assertNotIn('f4-stage-10',context.live_stage_names())
        with patch.dict(os.environ,{context.KEY:''}):
            self.assertEqual(context.live_stage_names(),('f4-stage-1','f4-stage-2','f4-stage-3'))

    def test_projected_clock_all_three_users_and_both_views_after_legacy_end(self):
        for username,venv in host.ENVIRONMENTS:
            for mode in ('shadow','post'):
                value=projected();uid=1000 if username=='bobby' else 1001
                value.update(username=username,uid=uid,gid=uid,groups=[996,uid],venv=venv,mode=mode)
                root,_=consumer.config(value,now=NOW)
                self.assertEqual(root==consumer.STORAGE,mode=='post')

    def test_projection_never_extends_fixed_card_clock_or_changes_lease_identity(self):
        for key,value in (('schema','other'),('stage','f4-stage-8'),('cycle','f'*64),
                ('first_epoch',authority.FIRST+1),('first_epoch',True),
                ('hard_end_epoch',authority.DEADLINE+1),('finite_token','e'*64),
                ('query_deadline_epoch',DEADLINE+1),('authority_sha256','latest')):
            params=projected();params['finite_work'][key]=value
            with self.subTest(key=key),self.assertRaises(ValueError):consumer.config(params,now=NOW)
        params=projected();params['deadline_epoch']=authority.DEADLINE+1
        params['finite_work']['query_deadline_epoch']=params['deadline_epoch']
        with self.assertRaises(ValueError):consumer.config(params,now=NOW)
        params=projected();params['ongoing_work']={}
        with self.assertRaisesRegex(ValueError,'EXACT_CONFIG'):consumer.config(params,now=NOW)
        params=projected();params['mode']='baseline'
        with self.assertRaises(ValueError):consumer.config(params,now=NOW)
        with self.assertRaisesRegex(ValueError,'QUERY_CLOCK'):consumer.config(projected(),now=DEADLINE)

    def test_host_projects_fresh_same_worker_authority_without_cached_lease(self):
        obj=runner();body=authority.expected()
        with patch.dict(os.environ,{context.KEY:context.PINJOIN_NAME}),\
                patch.object(authority,'authority',return_value=(body,'a'*64)) as grant,\
                patch.object(authority,'authenticated_deadline',return_value=authority.DEADLINE) as clock,\
                patch.object(host.time,'time',return_value=NOW):
            for _ in range(2):
                self.assertEqual(obj.finite_query_authority(cycle='a'*64,deadline=DEADLINE),projection())
            self.assertEqual(grant.call_count,2);self.assertEqual(clock.call_count,2)
            self.assertEqual(obj.admitted.call_count,2)

    def test_original_pending_lease_failure_precedes_projection_or_any_subprocess(self):
        obj=runner();obj.admitted=host.ActualUsers.admitted.__get__(obj)
        obj.guard=Mock()
        with patch.object(host,'normal_slot'),patch.object(host,'lease',side_effect=RuntimeError('NO_PENDING_WORKER')),\
                patch.object(context,'authority_module') as authority_module,patch.object(host.subprocess,'Popen') as start:
            with self.assertRaisesRegex(RuntimeError,'NO_PENDING_WORKER'):
                obj.finite_query_authority(cycle='a'*64,deadline=DEADLINE)
            authority_module.assert_not_called();start.assert_not_called()

    def test_missing_authority_wrong_binding_token_clock_or_context_fail_closed(self):
        for key,value in (('binding','f'*64),('worker_token','f'*64),('stage_name','f4-stage-8'),
                ('first_epoch',authority.FIRST+1),('deadline_epoch',authority.DEADLINE+1)):
            body=dict(authority.expected(),**{key:value})
            with patch.dict(os.environ,{context.KEY:context.PINJOIN_NAME}),\
                    patch.object(authority,'authority',return_value=(body,'a'*64)),\
                    patch.object(host.time,'time',return_value=NOW):
                with self.subTest(key=key),self.assertRaisesRegex(ValueError,'SAME_AUTHENTICATED_WORKER'):
                    runner().finite_query_authority(cycle='a'*64,deadline=DEADLINE)
        with patch.dict(os.environ,{context.KEY:context.PINJOIN_NAME}),\
                patch.object(authority,'authority',side_effect=RuntimeError('NO_IMMUTABLE_AUTHORITY')):
            with self.assertRaisesRegex(RuntimeError,'NO_IMMUTABLE_AUTHORITY'):
                runner().finite_query_authority(cycle='a'*64,deadline=DEADLINE)
        with patch.dict(os.environ,{context.KEY:''}):
            with self.assertRaisesRegex(ValueError,'EXPLICIT_STAGE9'):
                runner().finite_query_authority(cycle='a'*64,deadline=DEADLINE)

    def test_typed_builder_and_host_launch_recheck_exact_projection(self):
        document,accounts=publish_fixture.PublishCompositionTests().inputs();obj=runner()
        obj.finite_query_authority=Mock(return_value=projection())
        with patch.object(publish.time,'time',return_value=NOW):
            rows=publish.parameters(document,mode='shadow',cycle='a'*64,manifest_pin='b'*64,
                canonical_pin='c'*64,deadline=DEADLINE,probe=b'probe',original=b'original',
                accounts=accounts,finite_host=obj)
            self.assertEqual(len(rows),3)
            self.assertTrue(all(value['finite_work']==projection() for value in rows))
            self.assertEqual(obj.finite_query_authority.call_count,3)
            obj.finite_query_authority.return_value=dict(projection(),authority_sha256='f'*64)
            with patch.object(host.pwd,'getpwnam') as user,patch.object(host.subprocess,'Popen') as start:
                with self.assertRaisesRegex(ValueError,'EXACT_ORIGINAL_FINITE_QUERY_AUTHORITY'):
                    obj.one(rows[0],b'probe',b'original')
                user.assert_not_called();start.assert_not_called()

    def test_finite_projection_never_uses_ongoing_host_or_plain_dict_as_authority(self):
        obj=runner();obj.ongoing_host=object()
        with self.assertRaisesRegex(ValueError,'NEVER_FROM_ONGOING'):
            obj.finite_query_authority(cycle='a'*64,deadline=DEADLINE)
        document,accounts=publish_fixture.PublishCompositionTests().inputs()
        with self.assertRaisesRegex(Exception,'TYPED_FINITE_HOST'):
            publish.parameters(document,mode='shadow',cycle='a'*64,manifest_pin='b'*64,
                canonical_pin='c'*64,deadline=DEADLINE,probe=b'p',original=b'o',
                accounts=accounts,finite_host={})

    def test_worker_registration_composes_stage9_clock_without_relaxing_legacy(self):
        value=registration();value.update(mode='canary',relative_folder='f4-stage-9/canary',
            phase_started_epoch=authority.FIRST,deadline_epoch=DEADLINE,
            work_deadline_ms=(NOW+600)*1000)
        with patch.dict(os.environ,{context.KEY:context.PINJOIN_NAME}):
            self.assertEqual(worker.registration(value,relative=value['relative_folder'],now=NOW),
                value['work_limits'])
            bad=deepcopy(value);bad['deadline_epoch']=authority.DEADLINE+1
            with self.assertRaisesRegex(Exception,'NO_PHASE_OR_F_CLOCK_RESET'):
                worker.registration(bad,relative=bad['relative_folder'],now=NOW)
        with patch.dict(os.environ,{context.KEY:''}):
            with self.assertRaises(Exception):worker.registration(value,relative=value['relative_folder'],now=NOW)

    def test_watchdog_uses_same_fixed_context_end_but_no_start_or_new_deadline(self):
        args=dict(cid='a'*64,command=['-I','-c','generated'],source_pin='b'*64,
            name='primus-hmd-okx-f4-clock-fixture',deadline=DEADLINE,now=NOW)
        with patch.dict(os.environ,{context.KEY:context.PINJOIN_NAME}),\
                patch.object(supervisor.subprocess,'Popen') as start:
            argv=supervisor.watchdog_argv(**args)
            self.assertIn('--on-active=3540s',argv);start.assert_not_called()
            with self.assertRaises(Exception):supervisor.watchdog_argv(**dict(args,deadline=authority.DEADLINE+1))
        with patch.dict(os.environ,{context.KEY:''}):
            with self.assertRaises(Exception):supervisor.watchdog_argv(**args)

    def test_actual_host_path_gate_accepts_stage9_only_in_explicit_context(self):
        with tempfile.TemporaryDirectory() as temporary:
            root=Path(temporary).resolve();folder=root/'f4-stage-9/canary'
            folder.mkdir(parents=True)
            args=dict(source=root/'not-a-source',command=[],registration_pin='a'*64,
                db=None,shared=None,guard=lambda:None,charge=lambda *args:None)
            with patch.object(host_cycle.profile,'CONTROL',str(root)),\
                    patch.object(host_cycle,'normal_slot'),\
                    patch.object(host_cycle.worker,'bounded',side_effect=RuntimeError('STOP_BEFORE_REAL_DB')) as read:
                with patch.dict(os.environ,{context.KEY:context.PINJOIN_NAME}):
                    with self.assertRaisesRegex(RuntimeError,'STOP_BEFORE_REAL_DB'):
                        host_cycle.authenticate(folder,**args)
                    read.assert_called_once()
                read.reset_mock()
                with patch.dict(os.environ,{context.KEY:''}):
                    with self.assertRaisesRegex(Exception,'ONLY_ORIGINAL_LIVE_SUBSTAGE'):
                        host_cycle.authenticate(folder,**args)
                    read.assert_not_called()


if __name__=='__main__':unittest.main()
