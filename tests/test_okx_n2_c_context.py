"""Synthetic successor namespace/security/clock fixtures, no activation."""
import copy
import unittest

from tools.okx_overnight import night_n2 as n, night_n2_c as c, night_n2_c_contract as contract
from tools.okx_overnight import packet_c as original
from tests.test_okx_packet_c import PacketCTests


class SuccessorContextTests(unittest.TestCase):
    def registration(self):
        _, _, ready = PacketCTests().readiness()
        activation = n.activation({'retained': True}, {'frozen.py': 'a'*64},
                                  registered_epoch=n.GOAL_STARTED+1)
        start = n.GOAL_STARTED+100
        ready['observed']['finished_epoch'] = start+30
        phase = dict(packet='N2_C_SUCCESSOR', phase_started_epoch=start+60,
            budget_started_epoch=start, deadline_epoch=start+10800,
            predecessor_readiness_sha256=c.digest(ready))
        reg = dict(packet='N2_C_SUCCESSOR', phase='N02', attempt='a1', prior_attempts=[],
            caps=c.old.CAPS['N02'], activation_sha256=c.digest(activation),
            phase_activation_sha256=c.digest(phase), phase_started_epoch=start+60,
            budget_started_epoch=start, deadline_epoch=start+10800,
            readiness=ready, manifest_sha256=n.MANIFEST, cpu_seconds_debit=970,
            read_bytes_debit=2*n.GIB, metadata_output_bytes_debit=128*n.MIB)
        return reg, phase, activation, ready

    def test_new_context_does_not_modify_old_window_or_reset_clock(self):
        args = self.registration()
        c.validate_registration(*args, now=n.GOAL_STARTED+200)
        self.assertEqual(c.a1_deadline(args[0]), n.GOAL_STARTED+10900)
        self.assertEqual(original.DEADLINE, 1794618000)
        self.assertNotEqual(c.RUN, original.RUN)

    def test_refund_new_clock_old_packet_or_old_caps_rejected(self):
        args = self.registration()
        for key, value in [('cpu_seconds_debit', 429), ('read_bytes_debit', 0),
                           ('deadline_epoch', n.DEADLINE), ('packet', 'C')]:
            changed = copy.deepcopy(args); changed[0][key] = value
            with self.assertRaises(n.N2Error):
                c.validate_registration(*changed, now=n.GOAL_STARTED+200)

    def test_bootstrap_exact_checkout_from_frozen_zip_not_host_bind(self):
        for stage in ('tests', 'f0', 'a1', 'v04'):
            args = contract.argv('a'*64, stage)
            self.assertEqual(args[args.index('--pull')+1], 'never')
            self.assertEqual(args[args.index('--network')+1], 'none')
            self.assertNotIn('--rm', args)
            binds = [a for a in args if a.startswith('type=bind')]
            self.assertFalse(any(str(n.REPO) in b for b in binds))
            self.assertIn('os.symlink(root,\'/tmp/source\')', contract.bootstrap('a'*64, stage)[-1])
            compile(contract.bootstrap('a'*64, stage)[-1], 'n2-bootstrap', 'exec')

    def test_terminal_requires_new_namespace_as_well_as_old_isolation(self):
        for stage in ('tests', 'f0', 'a1', 'v04'):
            actual, reg, launch = PacketCTests().terminal(stage)
            actual['Config']['Cmd'] = contract.bootstrap('a'*64, stage)
            actual['HostConfig']['Tmpfs'] = {'/tmp': 'rw,nosuid,size=64m', contract.FIXTURE_REPO:
                'rw,nosuid,noexec,size=8m,uid=1000,gid=1000,mode=0750'}
            actual['Mounts'] = [dict(Type='bind', Source=str(p), Destination=q, RW=not ro)
                                for p, q, ro in contract.mounts(stage)]
            self.assertFalse(contract.terminal(actual, reg, launch)['acceptance_pass'])
            actual['HostConfig']['NetworkMode'] = 'bridge'
            with self.assertRaises(n.N2Error): contract.terminal(actual, reg, launch)

    def test_every_legacy_bundle_source_is_in_explicit_closure(self):
        from tools.okx_overnight.night_n2_c_control import source
        from tools import resume_okx_nonbook_t1_r3_20261112 as r3
        from tools import resume_okx_nonbook_t1_r4_20261112 as r4
        _, pins = source()
        self.assertTrue(set(r3.SOURCES) <= set(pins))
        self.assertTrue(set(r4.SOURCES) <= set(pins))

    def test_inherited_cpu_hard_limit_is_never_raised_by_child(self):
        import subprocess
        import sys
        child = subprocess.run([sys.executable, '-I', '-B', '-c',
            # Also works inside this tiny suite's own hard15 CPU envelope.
            'import resource;resource.setrlimit(resource.RLIMIT_CPU,(10,12));'
            'resource.setrlimit(resource.RLIMIT_CPU,(5,8));'
            'assert resource.getrlimit(resource.RLIMIT_CPU)==(5,8)'], timeout=5)
        self.assertEqual(child.returncode, 0)

    def test_kernel_without_peak_reports_absence_not_failure_or_fabrication(self):
        from tempfile import TemporaryDirectory
        from pathlib import Path
        from tools.okx_overnight.night_n2_c_worker import memory_observation
        with TemporaryDirectory() as directory:
            group = Path(directory)
            (group/'memory.current').write_text('1234')
            actual = memory_observation(group)
            self.assertIsNone(actual['cgroup_memory_peak_bytes'])
            self.assertEqual(actual['cgroup_memory_current_bytes'], 1234)
            self.assertEqual(actual['cgroup_memory_peak_status'], 'UNAVAILABLE_NOT_INVENTED')
            (group/'memory.peak').write_text('2345')
            self.assertEqual(memory_observation(group)['cgroup_memory_peak_bytes'], 2345)


if __name__ == '__main__':
    unittest.main()
