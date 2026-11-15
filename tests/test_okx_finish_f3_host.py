"""Generated host cost fences, never an actual F3 worker/profile receipt."""
import unittest

from collectors.okx.catalog import QualificationError
from tests import test_okx_finish_f3_runtime as runtime_fixture
from tools.okx_overnight import f_finish_f3_host as p


class HostTests(unittest.TestCase):
    def test_whole_reservation_includes_worker_finalization_and_controller_not_extra_quota(self):
        self.assertEqual(p.RESERVATION['cpu_millis'],26500000)
        self.assertEqual(p.RESERVATION['cpu_millis']+3500000,30000000)
        self.assertLess(p.RESERVATION['read_bytes']+1280*p.MIB,384*p.GIB)
        self.assertEqual(p.RESERVATION['requests'],0)

    def test_controller_caps_do_not_borrow_native_or_publication_allowance(self):
        args=dict(cpu=1,read_bytes=100,output_bytes=100,now=p.f.ACTIVATED+100,deadline=p.f.ACTIVATED+200)
        self.assertEqual(p.controller_costs(**args)['cpu_seconds'],1)
        for key,value in (('cpu',500),('read_bytes',512*p.MIB),('output_bytes',8*p.MIB),
                ('now',p.f.DEADLINE),('cpu',float('nan'))):
            with self.subTest(key=key),self.assertRaises(QualificationError):p.controller_costs(**dict(args,**{key:value}))

    def test_dead_cgroup_cpu_is_bounded_at_actual_one_cpu_not_reported_as_zero(self):
        start=p.f.ACTIVATED+100;sample=dict(cpu_seconds=50,observed_epoch=start+60)
        self.assertEqual(p.cpu_upper_bound(sample,now=start+70,started=start),61)
        self.assertEqual(p.cpu_upper_bound(None,now=start+70,started=start),71)
        self.assertEqual(p.cpu_upper_bound(None,now=start+100000,started=start),100001)

    def test_nonfinite_future_or_backdated_cpu_samples_do_not_create_a_refund(self):
        start=p.f.ACTIVATED+100
        for sample in (dict(cpu_seconds=float('nan'),observed_epoch=start),
                dict(cpu_seconds=1,observed_epoch=start-1),dict(cpu_seconds=1,observed_epoch=start+20),
                dict(cpu_seconds=17000,observed_epoch=start)):
            with self.subTest(sample=sample),self.assertRaises(QualificationError):
                p.cpu_upper_bound(sample,now=start+10,started=start)

    def failure_fixture(self):
        actual,kernel,reg,kw=runtime_fixture.RuntimeTests().fixture()
        actual['State']=dict(Status='exited',Running=False,Pid=0,ExitCode=1,OOMKilled=False)
        original=dict(status='F3_PRIVATE_ORIGINAL_FAILURE_NOT_RETRY_AUTHORITY',entry='native',
            registration_sha256=kw['registration_pin'],error_type='ModuleNotFoundError',reason='generated missing module',
            observed_epoch=reg['phase_started_epoch']+1)
        return actual,reg,original,dict(registration_pin=kw['registration_pin'],now=reg['phase_started_epoch']+2)

    def test_original_technical_fault_is_preserved_but_never_self_grants_a_retry(self):
        actual,reg,original,kw=self.failure_fixture()
        self.assertEqual(p.failure_fault(dict(error_type='FileNotFoundError',reason='missing result'),actual,original,reg,**kw),'IMPORT')
        original.update(error_type='QualificationError',reason='F3_ALL_MATCHING_NATIVE_FIXTURES_PASS_NO_SKIP')
        self.assertEqual(p.failure_fault(dict(error_type='ValueError',reason='generic supervisor stop'),actual,original,reg,**kw),'HARNESS')

    def test_replayed_or_wrong_registration_fault_cannot_reclassify_a_failure(self):
        for mode in ('registration','time','running','command'):
            actual,reg,original,kw=self.failure_fixture()
            if mode=='registration':original['registration_sha256']='0'*64
            elif mode=='time':original['observed_epoch']=kw['now']+1
            elif mode=='running':actual['State']['Running']=True
            else:actual['Config']['Cmd']=[]
            with self.subTest(mode=mode),self.assertRaises(QualificationError):p.failure_fault(
                dict(error_type='ValueError',reason='generic stop'),actual,original,reg,**kw)

    def test_oom_hash_and_precision_faults_never_turn_into_technical_retry(self):
        actual,reg,original,kw=self.failure_fixture()
        actual['State']['OOMKilled']=True
        self.assertEqual(p.failure_fault(dict(error_type='ValueError',reason='generic stop'),actual,original,reg,**kw),'OOM')
        actual['State']['OOMKilled']=False;original.update(error_type='QualificationError',reason='ORIGINAL_PARQUET_HASH_DRIFT')
        self.assertEqual(p.failure_fault(dict(error_type='ValueError',reason='generic stop'),actual,original,reg,**kw),'HASH')
        original.update(reason='NATIVE_PRECISION_FAILURE')
        self.assertEqual(p.failure_fault(dict(error_type='ValueError',reason='generic stop'),actual,original,reg,**kw),'UNCLASSIFIED_STOP')


if __name__=='__main__':unittest.main()
