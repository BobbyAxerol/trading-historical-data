"""Generated host-content/real-user protocol checks, not actual execution."""
from copy import deepcopy
from datetime import datetime,timezone
import hashlib
import json
import unittest

from collectors.okx.catalog import QualificationError
from tests import test_okx_finish_f3_runtime as runtime_fixture,test_okx_finish_f3_native as native_fixture
from tests.test_okx_finish_f3_probe import parameters
from tools.okx_overnight import f_finish_f3_release as p


def terminal_fixture():
    actual,kernel,reg,kw=runtime_fixture.RuntimeTests().fixture()
    start=reg['phase_started_epoch'];end=start+1000
    actual['State']=dict(Status='exited',Running=False,Pid=0,ExitCode=0,Error='',OOMKilled=False,
        Dead=False,Restarting=False,Paused=False,FinishedAt=datetime.fromtimestamp(end,timezone.utc).isoformat())
    body=native_fixture.NativePipelineTests().call();params=parameters()
    body['reference']['intervals']=[dict(reader_checks=params['reference_checks'][:3]),dict(reader_checks=params['reference_checks'][3:])]
    body['reference']['negative_coverage_probes']=[dict(as_of_ms=n) for n in params['negative_checks']]
    body['held'][0].update({key:params['noon'][key] for key in ('start_ms','end_ms','instruments')})
    for report in body['period']['day_reports']:
        for check in report['reader_comparisons']:check['selected']=1
    body['payload'][0].update(params['replay'])
    audit=dict(sha256='e'*64,version=reg['artifact_version'])
    measured=dict(cpu_seconds=100,read_decode_charged_bytes=p.p.DECODE_RESERVE+p.p.BUILD_READ_RESERVE,
        allocation=dict(temp_bytes=100,output_bytes=200))
    native=dict(status='F3_ACTUAL_NATIVE_RESULT_REQUIRES_HOST_SETTLEMENT',
        registration_sha256=kw['registration_pin'],source_zip_sha256=reg['source_zip_sha256'],
        reader=dict(wheel_sha256=audit['sha256'],reader_version=reg['artifact_version'],native_versions=p.probe.CODECS),
        tests_passed=p.p.EXPECTED_TESTS,native=body,measured=measured,finished_epoch=end-2,
        consumer_released=False,actual_two_user_gate=False,network_requests=0,raw_deleted=0)
    raw=json.dumps(native,sort_keys=True).encode()
    result=dict(status='F3_PRIVATE_NATIVE_PIPELINE_PASS_REQUIRES_ACTUAL_HOST_TERMINAL',
        registration_sha256=kw['registration_pin'],source_zip_sha256=reg['source_zip_sha256'],
        native_result_sha256=hashlib.sha256(raw).hexdigest(),reader=audit,measured=measured,
        finished_epoch=end-1,consumer_released=False,actual_two_user_gate=False,network_requests=0,raw_deleted=0)
    return reg,dict(kw,result=result,native=native,native_raw=raw,kernel=kernel,actual=actual,now=start+22000)


def user_receipt(user='bobby',mode='shadow'):
    params=parameters(user,mode)
    value=dict(status='ACTUAL_F3_USER_QUERY_PASS_REQUIRES_HOST_TERMINAL',
        **{key:params[key] for key in ('username','uid','gid','groups','mode','artifact_reference')},
        codec_versions=p.probe.CODECS,own_pool='/home/'+user+'/pool_alpha',own_venv='/home/'+user+'/pool_alpha/.venv',
        environment_changed=False,manifest_changed=False,consumer_released=False,network_requests=0,raw_deleted=0,
        actual_native_acl_denials=user=='thanhvuong',cpu_seconds=1,wall_seconds=2,
        read_decode_charged_bytes=p.GIB+100,decode_reserve_bytes=p.GIB,selection_sha256=['d'*64,'e'*64],
        references=[dict(snapshot_id=p.probe.CORE,event_ms=row['event_ms'],known_ms=row['known_ms'],price=row['price'])
            for row in params['reference_checks']],
        replay=dict(cursor_resumed=True,cursor_query_mismatch_rejected=True,whole_window_claimed=False,rows=2,sha256='f'*64),
        security=dict(cgroup=p.probe.CGROUP+'/'+p.probe.NAME+mode+'-'+user+'.service',private_network=True,
            capabilities_dropped=True,no_new_privileges=True,aggregate_cpu=1,aggregate_memory_bytes=2*p.GIB,swap_bytes=0))
    return value,params


class ReleaseTests(unittest.TestCase):
    def test_timely_native_terminal_is_not_itself_two_user_release(self):
        reg,args=terminal_fixture();result=p.settled_native(reg,**args)
        self.assertTrue(result['actual_terminal_content_checked']);self.assertFalse(result['actual_two_user_gate'])
        self.assertFalse(result['consumer_released'])

    def test_running_nonzero_oom_or_restarted_container_cannot_be_settled_as_success(self):
        for key,value in (('Running',True),('ExitCode',137),('OOMKilled',True)):
            reg,args=terminal_fixture();args['actual']['State'][key]=value
            with self.subTest(key=key),self.assertRaises((ValueError,RuntimeError)):p.settled_native(reg,**args)
        reg,args=terminal_fixture();args['actual']['RestartCount']=1
        with self.assertRaises(QualificationError):p.settled_native(reg,**args)

    def test_native_hash_test_count_source_reader_or_clock_drift_never_succeeds(self):
        for mode in ('hash','tests','source','reader','expired','late'):
            reg,args=terminal_fixture()
            if mode=='hash':args['result']['native_result_sha256']='0'*64
            elif mode=='tests':args['native']['tests_passed']=0
            elif mode=='source':args['result']['source_zip_sha256']='0'*64
            elif mode=='reader':args['result']['reader']['sha256']='0'*64
            elif mode=='expired':args['now']=reg['deadline_epoch']
            else:args['actual']['State']['FinishedAt']=datetime.fromtimestamp(reg['worker_deadline_epoch']+1,timezone.utc).isoformat()
            with self.subTest(mode=mode),self.assertRaises((ValueError,RuntimeError)):p.settled_native(reg,**args)

    def test_real_user_receipt_contents_do_not_assert_host_terminal(self):
        for user in ('bobby','thanhvuong'):
            for mode in ('shadow','post'):
                value,params=user_receipt(user,mode);self.assertIs(p.probe_receipt(value,params),value)

    def test_user_cap_codec_native_denial_and_causal_price_drift_refuse(self):
        for mode in ('cpu','read','codec','deny','price','future'):
            value,params=user_receipt('thanhvuong')
            if mode=='cpu':value['cpu_seconds']=p.probe.CPU_CAP
            elif mode=='read':value['read_decode_charged_bytes']=p.probe.READ_CAP
            elif mode=='codec':value['codec_versions']={}
            elif mode=='deny':value['actual_native_acl_denials']=False
            elif mode=='price':value['references'][0]['price']='1'
            else:value['references'][0]['known_ms']+=1
            with self.subTest(mode=mode),self.assertRaises(QualificationError):p.probe_receipt(value,params)

    def test_both_users_and_manifest_views_must_have_exactly_equal_results(self):
        receipts={mode+'-'+user:user_receipt(user,mode)[0] for mode in ('shadow','post') for user in ('bobby','thanhvuong')}
        self.assertFalse(p.compare_users(receipts)['consumer_released'])
        bad=deepcopy(receipts);bad['post-thanhvuong']['selection_sha256'][0]='0'*64
        with self.assertRaisesRegex(QualificationError,'DIFFERENT_USER'):p.compare_users(bad)
        receipts.pop('post-thanhvuong')
        with self.assertRaises(QualificationError):p.compare_users(receipts)

    def test_mismatching_user_shadows_block_before_any_cas_not_only_after_publication(self):
        shadows={'shadow-'+user:user_receipt(user,'shadow')[0] for user in ('bobby','thanhvuong')}
        self.assertFalse(p.compare_shadows(shadows)['consumer_released'])
        shadows['shadow-thanhvuong']['replay']['sha256']='0'*64
        with self.assertRaisesRegex(QualificationError,'FORBID_CAS'):p.compare_shadows(shadows)
        with self.assertRaises(QualificationError):p.compare_shadows({'shadow-bobby':shadows['shadow-bobby']})


if __name__=='__main__':unittest.main()
