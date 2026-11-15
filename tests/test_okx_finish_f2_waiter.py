"""Pure generated queue fixtures; no actual unit/worker/handoff execution."""
import unittest
from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f2_waiter as p


class QueueTests(unittest.TestCase):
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
        self.assertEqual(p.END,p.f.DEADLINE-27*3600)
        args=dict(now=p.f.ACTIVATED+100,cpu=1,rchar=10,logical=20,output=100)
        self.assertEqual(p.costs(**args)['read_bytes'],30)
        for changed in (dict(now=p.END),dict(cpu=270),dict(rchar=p.CAPS['read_bytes']),
                        dict(cpu=float('nan')),dict(output=p.CAPS['output_bytes'])):
            with self.subTest(changed=changed),self.assertRaises(QualificationError):p.costs(**dict(args,**changed))


if __name__=='__main__':unittest.main()
