"""Pure generated queue fixtures; no actual unit/worker/handoff execution."""
import hashlib
import unittest
from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f2_waiter as p


class QueueTests(unittest.TestCase):
    def test_restore_is_new_generation_not_rerun_or_reset_of_stopped_r2(self):
        self.assertEqual(p.RUN.name,'f2-waiter-r6')
        self.assertEqual(p.CONFIG.name,'okx_finish_f2_waiter_20261115_r6.json')
        self.assertEqual(p.NAME,'primus-hmd-okx-f2-queue-20261115-r6')
        self.assertNotEqual(p.TOKEN,hashlib.sha256(b'F0-F2-QUEUE-WHOLE-WAIT-R2-20261115').hexdigest())
        self.assertNotEqual(p.TOKEN,hashlib.sha256(b'F0-F2-QUEUE-RESTORE-AFTER-SOURCE-PREP-R3-20261115').hexdigest())
        self.assertNotEqual(p.TOKEN,hashlib.sha256(b'F0-F2-QUEUE-EXPLICIT-LAUNCHER-R4-20261115').hexdigest())
        self.assertNotEqual(p.TOKEN,hashlib.sha256(b'F0-F2-QUEUE-RESTORE-AFTER-NATIVE-PREP-R5-20261115').hexdigest())
        self.assertEqual(p.CAPS,dict(cpu_seconds=900,read_bytes=8*p.GIB,output_bytes=4*p.MIB))

    def test_frozen_metadata_launcher_carries_exact_gate_into_queue_and_handoff(self):
        argv=p.launch_argv(p.f.ACTIVATED+4*3600)
        self.assertEqual(argv[:3],['sudo','-n','systemd-run'])
        self.assertIn('--unit='+p.NAME,argv)
        self.assertEqual(argv.count('--setenv=PRIMUS_HMD_FINISH_F_APPROVED=approved'),1)
        for value in ('--property=User=bobby','--property=CPUQuota=25%',
                '--property=MemoryMax=256M','--property=PrivateNetwork=yes',
                '--property=NoNewPrivileges=no','--property=Restart=no'):
            self.assertIn(value,argv)
        self.assertNotIn('docker',argv);self.assertNotIn('reset-failed',argv)
        self.assertIn('f_finish_f2_waiter import run',argv[-1])

    def test_launcher_never_renews_late_unfitted_or_invalid_clock(self):
        for now in (p.END,p.f.ACTIVATED,True,float('nan')):
            with self.subTest(now=now),self.assertRaises(QualificationError):p.launch_argv(now)

    def test_only_two_actual_wait_states_or_authenticated_handoff(self):
        for status in ('WAIT_A1_ACTUAL_RUNNING','WAIT_A1_CONTROLLER_PUBLICATION'):
            self.assertEqual(p.decision(dict(status=status)),'WAIT')
        self.assertEqual(p.decision(dict(status='F2_AUTHENTICATED_APPROVED_A1_SUCCESSOR_NOT_WORKER_ADMISSION')),'HANDOFF')
        for status in ('BLOCKED_A1_FAILED_NO_NEW_START','PASS','A1_REPORTED_RELEASE_REQUIRES_PREDECESSOR_AUTHENTICATION',None):
            with self.subTest(status=status),self.assertRaises(QualificationError):p.decision(dict(status=status))

    def test_normal_launcher_and_wait_never_direct_unbounded_worker(self):
        argv=p.handoff();self.assertEqual(argv[:3],['/usr/local/bin/primus-build','--wait','--'])
        self.assertIn('f_finish_f2_control import run',argv[-1]);self.assertNotIn('sudo',argv)

    def test_actual_queue_profile_requires_shared_parent(self):
        own={'cpu.max':'25000 100000','memory.max':str(256*p.MIB),'memory.swap.max':'0','pids.max':'64'}
        parent={'cpu.max':'300000 100000','memory.max':str(8*p.GIB)}
        p.security(p.CGROUP,own,parent,{'NoNewPrivs':'0'})
        for args in ((p.CGROUP,dict(own,**{'cpu.max':'100000 100000'}),parent,{'NoNewPrivs':'0'}),
                     (p.CGROUP,own,dict(parent,**{'memory.max':'max'}),{'NoNewPrivs':'0'}),
                     ('/other',own,parent,{'NoNewPrivs':'0'}),(p.CGROUP,own,parent,{'NoNewPrivs':'1'})):
            with self.assertRaises(QualificationError):p.security(*args)

    def test_fixed_handoff_clock_leaves_the_whole_twentyseven_hours(self):
        self.assertLessEqual(p.END,p.f.DEADLINE-27*3600)
        self.assertEqual(p.END,p.admission.predecessor.DEADLINE+300)
        args=dict(now=p.f.ACTIVATED+100,cpu=1,rchar=10,logical=20,output=100)
        self.assertEqual(p.costs(**args)['read_bytes'],30)
        for changed in (dict(now=p.END),dict(cpu=p.CAPS['cpu_seconds']-30),dict(rchar=p.CAPS['read_bytes']),
                        dict(cpu=float('nan')),dict(output=p.CAPS['output_bytes'])):
            with self.subTest(changed=changed),self.assertRaises(QualificationError):p.costs(**dict(args,**changed))

    def test_whole_wait_includes_every_poll_mount_child_load_and_twofold_margin(self):
        value=p.remaining_fit(p.f.ACTIVATED+4*3600)
        self.assertGreater(value['polls'],2500);self.assertGreater(value['host_checks'],500)
        self.assertEqual(value['uncertainty_factor'],2)
        self.assertGreater(value['read_bytes_with_margin'],4*p.GIB)
        self.assertLess(value['read_bytes_with_margin'],p.CAPS['read_bytes'])
        self.assertLess(value['cpu_millis_with_margin'],(p.CAPS['cpu_seconds']-30)*1000)
        self.assertEqual(p.MODEL['poll_seconds'],60);self.assertEqual(p.MODEL['host_seconds'],300)

    def test_longer_unfitted_wait_or_nonfinite_or_late_clock_is_not_admitted(self):
        for now in (p.f.ACTIVATED,p.f.ACTIVATED-1,p.END,float('inf'),float('nan'),True):
            with self.subTest(now=now),self.assertRaises(QualificationError):p.remaining_fit(now)

    def test_queue_cost_is_inside_shared_f0_not_more_whole_f_authority(self):
        cpu,reads,output=p.f.STAGES['F0']
        self.assertLess(p.CAPS['cpu_seconds']*1000,cpu)
        self.assertLess(p.CAPS['read_bytes'],reads)
        self.assertLess(p.CAPS['output_bytes'],output)
        self.assertEqual(p.f.CAPS['cpu_millis'],180000000)
        self.assertEqual(p.f.CAPS['read_bytes'],2048*p.GIB)


if __name__=='__main__':unittest.main()
