"""Tiny stdlib-only controller tests; no Docker or market-data IO."""
import copy
import importlib.util
from pathlib import Path
import subprocess
import unittest

SPEC = importlib.util.spec_from_file_location('controller_recovery', Path(__file__).resolve().parents[1]/'tools/hmd_controller_recovery_20261111.py')
m = importlib.util.module_from_spec(SPEC); SPEC.loader.exec_module(m)


class ControllerTests(unittest.TestCase):
    def retry(self, read, **kwargs):
        options = dict(guard=lambda: None, deadline=100, now=lambda: 0,
                       sleep=lambda _: None, emit=lambda *a, **kw: None, read=read)
        options.update(kwargs)
        return m.docker_read('inspect', 'primus-hmd-okx-derivatives30-volume-20261110-a10', **options)

    def test_timeout_read_retries_and_keeps_30second_cap(self):
        calls = []
        def read(cmd, **kwargs):
            calls.append((cmd, kwargs))
            if len(calls) < 3: raise subprocess.TimeoutExpired(cmd, 30)
            return '[]'
        self.assertEqual(self.retry(read), '[]'); self.assertEqual(len(calls), 3)
        self.assertTrue(all(c[1]['timeout'] == 30 for c in calls))

    def test_three_timeouts_stop_without_fourth_attempt(self):
        calls = []
        def read(cmd, **kw): calls.append(cmd); raise subprocess.TimeoutExpired(cmd, 30)
        with self.assertRaisesRegex(RuntimeError, 'three read-only'): self.retry(read)
        self.assertEqual(len(calls), 3)

    def test_non_timeout_is_not_retried(self):
        calls = []
        def read(cmd, **kw): calls.append(cmd); raise subprocess.CalledProcessError(1, cmd)
        with self.assertRaises(subprocess.CalledProcessError): self.retry(read)
        self.assertEqual(len(calls), 1)

    def test_no_mutating_or_other_container_command_accepted(self):
        for args in [('run', 'primus-hmd-okx-derivatives30-volume-20261110-a10'),
                     ('inspect', 'portal-api'), ('stop', 'primus-hmd-okx-derivatives30-volume-20261110-a10')]:
            with self.assertRaises(RuntimeError): m.docker_read(*args, guard=lambda: None)

    def test_deadline_and_monitor_failure_never_issue_read(self):
        def no_read(*a, **kw): self.fail('no Docker request allowed')
        with self.assertRaisesRegex(RuntimeError, 'deadline'): self.retry(no_read, now=lambda: 100)
        def bad_health(): raise RuntimeError('health blocked')
        with self.assertRaisesRegex(RuntimeError, 'health blocked'): self.retry(no_read, guard=bad_health)

    def test_remaining_deadline_bounds_timeout(self):
        calls = []
        self.retry(lambda cmd, **kw: calls.append(kw) or '[]', now=lambda: 99)
        self.assertEqual(calls[0]['timeout'], 1)

    def fixture(self):
        name = 'primus-hmd-okx-derivatives30-volume-20261110-a10'
        command = ['-I', '-B', '/output/checkpoint-orchestration-20261110/bootstrap.py', 'run']
        argv = ['docker', 'run', '--mount', 'type=bind,src=/approved,dst=/output']
        ledger = dict(status='STOPPED', attempts=10, completed={'day': {}}, cpu_seconds=27,
                      wall_seconds=26, expanded_bytes=85)
        receipt = dict(attempt=10, success=False, error=m.LEASE_ERROR, expanded_bytes=85)
        launch = dict(container=name, source_sha256=m.SOURCE_SHA, argv=argv)
        info = dict(Name='/'+name, Image=m.IMAGE, Args=command,
                    Config=dict(User='1000:1000', Entrypoint=['python'], Cmd=command),
                    State=dict(Status='exited', Running=False, OOMKilled=False, ExitCode=1),
                    HostConfig=dict(NanoCpus=2_000_000_000, Memory=4*1024**3, MemorySwap=4*1024**3,
                        PidsLimit=128, NetworkMode='none', ReadonlyRootfs=True, CapDrop=['ALL'],
                        SecurityOpt=['no-new-privileges'], RestartPolicy=dict(Name='no', MaximumRetryCount=0),
                        Tmpfs={'/tmp': 'rw,exec,nosuid,size=768m'}),
                    Mounts=[dict(Type='bind', Source='/approved', Destination='/output', RW=True)])
        return [ledger, receipt, launch, info, argv]

    def test_clean_scheduled_lease_proof(self):
        proof = m.clean_lease_proof(*self.fixture())
        self.assertEqual(proof['completed'], 1); self.assertEqual(proof['status'], 'CLEAN_LEASE_RECOVERY_PROOF_PASS')

    def test_running_oom_crash_or_wrong_attempt_never_resume(self):
        mutations = [(0, 'status', 'RUNNING'), (1, 'attempt', 9), (1, 'error', 'crash'),
                     (1, 'expanded_bytes', 0), (2, 'source_sha256', 'changed')]
        for obj, key, value in mutations:
            fixture = self.fixture(); fixture[obj][key] = value
            with self.assertRaises(RuntimeError): m.clean_lease_proof(*fixture)
        for key, value in [('OOMKilled', True), ('Running', True), ('ExitCode', 137), ('Dead', True)]:
            fixture = self.fixture(); fixture[3]['State'][key] = value
            with self.assertRaises(RuntimeError): m.clean_lease_proof(*fixture)

    def test_resource_mount_or_launch_drift_rejected(self):
        for key, value in [('Memory', 8*1024**3), ('NanoCpus', 4_000_000_000), ('NetworkMode', 'host')]:
            fixture = self.fixture(); fixture[3]['HostConfig'][key] = value
            with self.assertRaises(RuntimeError): m.clean_lease_proof(*fixture)
        fixture = self.fixture(); fixture[3]['Mounts'][0]['Source'] = '/other'
        with self.assertRaises(RuntimeError): m.clean_lease_proof(*fixture)
        fixture = self.fixture(); fixture[2]['argv'] = ['changed']
        with self.assertRaises(RuntimeError): m.clean_lease_proof(*fixture)


if __name__ == '__main__': unittest.main()
