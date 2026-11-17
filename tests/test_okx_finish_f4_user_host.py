"""Host result/profile fixtures ONLY; no live unit/installed-user attestation."""
from copy import deepcopy
import unittest
from unittest.mock import patch

from tests.test_okx_finish_f4_consumer import parameters
from tools.okx_overnight import f_finish_f4_consumer as c
from tools.okx_overnight import f_finish_f4_user_host as h


def params(user='bobby',venv='.venv'):
    value=parameters();uid=1000 if user=='bobby' else 1001
    value.update(mode='shadow',username=user,venv=venv,uid=uid,gid=uid,groups=[996,uid])
    return value


def modeled_result(p):
    _,name=c.config(p,now=c.FINISH-600)
    return dict(status='F4_ACTUAL_INSTALLED_SIX_FAMILY_QUERY_REQUIRES_HOST_TERMINAL',
        **{k:p[k] for k in ('mode','username','venv','manifest_sha256')},
        actual_cgroup='/primus.slice/primus-build.slice/'+name+'.service',actual_oom_kills=0,
        provider_requests=0,environment_changed=False,consumer_released=False,commissioned=False,
        actual_reader_acl_denials=p['username']=='thanhvuong',cgroup_cpu_seconds=2.0,cpu_seconds=1.5,
        wall_seconds=2.5,read_decode_charged_bytes=600*1024**2,peak_rss_kib=135000,
        codec_versions={'pandas':'2.3.3','pyarrow':'24.0.0','duckdb':'1.5.5'},
        installed_code_sha256={f'code-{n}.py':'d'*64 for n in range(25)},
        results=[dict(dataset_id=d,request=dict(start_ms=100,end_ms=101),sha256='e'*64,rows=1) for d in c.IDS])


class HostUserTests(unittest.TestCase):
    def test_profile_requires_actual_running_pid_and_exact_finite_shared_limits(self):
        p=params();_,name=c.config(p,now=c.FINISH-600)
        value=dict(Id=name+'.service',LoadState='loaded',ActiveState='active',SubState='running',MainPID='1234',
            Slice='primus-build.slice',ControlGroup='/primus.slice/primus-build.slice/'+name+'.service',
            CPUQuotaPerSecUSec='1s',MemoryMax=str(2*h.GIB),MemorySwapMax='0',TasksMax='128',
            PrivateNetwork='yes',NoNewPrivileges='yes',Restart='no',NRestarts='0',User='1000',Group='1000')
        self.assertEqual(h.profile(value,p,name=name),1234)
        for key,new in (('MainPID','0'),('MainPID',1234),('CPUQuotaPerSecUSec','2s'),('MemoryMax',str(4*h.GIB)),
                ('Restart','always'),('NRestarts','1'),('User','0'),('PrivateNetwork','no'),('ControlGroup','/foreign')):
            bad=dict(value,**{key:new})
            with self.subTest(key=key),self.assertRaisesRegex(ValueError,'LIVE_PROFILE'):h.profile(bad,p,name=name)

    def test_result_binds_all_six_unchanged_reader_and_native_acl_identity(self):
        for user,venv in h.ENVIRONMENTS:
            p=params(user,venv);_,name=c.config(p,now=c.FINISH-600);value=modeled_result(p)
            self.assertEqual(h.result(value,p,name=name),value)
            for key,new in (('mode','baseline'),('venv','other'),('actual_oom_kills',False),
                    ('provider_requests',1),('actual_reader_acl_denials',not (user=='thanhvuong')),
                    ('consumer_released',True),('commissioned',True)):
                with self.subTest(key=key),self.assertRaisesRegex(ValueError,'RESULT_BINDING'):
                    h.result(dict(value,**{key:new}),p,name=name)

    def test_costs_cannot_be_missing_negative_nonfinite_bool_or_above_native_caps(self):
        p=params();_,name=c.config(p,now=c.FINISH-600);value=modeled_result(p)
        for key,bad in (('cgroup_cpu_seconds',float('nan')),('cpu_seconds',True),('wall_seconds',181),
                ('read_decode_charged_bytes',c.READ+1),('peak_rss_kib',0)):
            with self.subTest(key=key),self.assertRaisesRegex(ValueError,'FINITE_COSTS'):
                h.result(dict(value,**{key:bad}),p,name=name)
        with self.assertRaisesRegex(ValueError,'CGROUP_AND_EXISTING'):
            h.result(dict(value,cgroup_cpu_seconds=1),p,name=name)

    def test_missing_native_family_code_member_or_payload_is_not_qualification(self):
        p=params();_,name=c.config(p,now=c.FINISH-600);value=modeled_result(p)
        for key,new in (('results',value['results'][:-1]),('installed_code_sha256',{}),
                ('codec_versions',dict(value['codec_versions'],pyarrow='20.0.0'))):
            with self.subTest(key=key),self.assertRaises(ValueError):h.result(dict(value,**{key:new}),p,name=name)
        value['results'][0]['rows']=0
        with self.assertRaisesRegex(ValueError,'POSITIVE_QUERY'):h.result(value,p,name=name)

    def test_three_environment_equality_checks_request_hash_code_and_manifest(self):
        reports=[modeled_result(params(*v)) for v in h.ENVIRONMENTS]
        self.assertEqual(set(h.equality(reports)),set(c.IDS))
        for mutation in ('request','hash','code','manifest'):
            bad=deepcopy(reports)
            if mutation=='request':bad[1]['results'][0]['request']['end_ms']=102
            elif mutation=='hash':bad[1]['results'][0]['sha256']='f'*64
            elif mutation=='code':bad[1]['installed_code_sha256']['code-0.py']='f'*64
            else:bad[1]['manifest_sha256']='f'*64
            with self.subTest(mutation=mutation),self.assertRaisesRegex(ValueError,'MISMATCH'):h.equality(bad)
        with self.assertRaisesRegex(ValueError,'THREE_ACTUAL'):h.equality(reports[:2])

    def test_slot_or_original_worker_lease_refusal_precedes_any_subprocess(self):
        obj=object.__new__(h.ActualUsers);obj.db=object();obj.activation='a'*64
        obj.token='b'*64;obj.source_pin='c'*64;obj.guard=lambda:None
        with patch.object(h,'normal_slot',side_effect=RuntimeError('slot busy')),patch.object(h,'lease') as grant:
            with self.assertRaisesRegex(RuntimeError,'slot busy'):obj.admitted()
            grant.assert_not_called()
        with patch.object(h,'normal_slot'),patch.object(h,'lease',side_effect=RuntimeError('no WORKER')):
            with self.assertRaisesRegex(RuntimeError,'no WORKER'):obj.admitted()

    def test_three_environment_configs_do_not_allow_scope_or_manifest_substitution(self):
        obj=object.__new__(h.ActualUsers);obj.one=lambda *a,**k:self.fail('must refuse before unit')
        values=[params(*v) for v in h.ENVIRONMENTS];values[1]['manifest_sha256']='f'*64
        with self.assertRaisesRegex(ValueError,'SAME_QUERY'):obj.three(values,b'source',b'original')
        with self.assertRaisesRegex(ValueError,'THREE_ENVIRONMENT'):obj.three(values[:2],b'source',b'original')


if __name__=='__main__':unittest.main()
