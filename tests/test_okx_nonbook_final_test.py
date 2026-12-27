"""Tiny stdlib-only guard fixtures; these never run the 135-test market suite."""
import json
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools import nonbook_t1_final_test as gate


class FinalTestGuards(unittest.TestCase):
    def test_network_proof_requires_separate_namespace_and_only_loopback(self):
        gate.verify_network('net:[1]','net:[2]',{'lo'})
        for parent, actual, interfaces in (
                ('net:[1]','net:[1]',{'lo'}),('net:[1]','net:[2]',{'lo','eth0'}),
                ('net:[1]','net:[2]',set()),('invalid','net:[2]',{'lo'})):
            with self.subTest(parent=parent,actual=actual,interfaces=interfaces), \
                    self.assertRaises(RuntimeError):
                gate.verify_network(parent,actual,interfaces)

    def test_approval_and_absolute_deadline(self):
        for env, now in (({}, gate.DEADLINE-500),
                         ({gate.APPROVAL:'approved'}, gate.DEADLINE-180)):
            with self.assertRaises(RuntimeError):gate.require_authority(env, now)
        gate.require_authority({gate.APPROVAL:'approved'}, gate.DEADLINE-181)

    def test_unit_fixed_scope_limits_and_no_network(self):
        argv=gate.unit_command('net:[123]')
        for value in ('Slice=primus-build.slice','CPUQuota=100%','MemoryMax=1G',
                      'MemorySwapMax=0','TasksMax=128','RuntimeMaxSec=119',
                      'PrivateNetwork=yes','PrivateTmp=yes','ProtectSystem=strict',
                      'ProtectHome=read-only','Restart=no'):
            self.assertIn('--property='+value,argv)
        self.assertIn('--unit='+gate.UNIT,argv)
        self.assertIn('--uid=1000',argv)
        self.assertEqual(argv[-1],'net:[123]')
        self.assertEqual(len(gate.TESTS),12)
        self.assertTrue(gate.UNIT.endswith('-v2'))

    def test_old_approval_does_not_authorize_replacement(self):
        with self.assertRaises(RuntimeError):
            gate.require_authority({'PRIMUS_HMD_T1_R2_FINAL_TEST_20261112_APPROVED':'approved'},
                                   gate.DEADLINE-500)

    def test_prior_pins_retained_and_charged(self):
        with tempfile.TemporaryDirectory() as name:
            root=Path(name);path=root/'old.json';raw=b'old retained evidence'
            path.write_bytes(raw)
            with patch.object(gate,'PRIOR_PINS',{'old.json':hashlib.sha256(raw).hexdigest()}):
                prior=gate.prior_evidence(root)
                self.assertEqual(prior['prior_output_bytes'],len(raw))
                self.assertEqual(prior['prior_wall_seconds'],0.173)
                self.assertEqual(prior['prior_cpu_seconds'],0.168)
                path.write_bytes(b'changed')
                with self.assertRaisesRegex(RuntimeError,'PRIOR_TEST_RECEIPT_PIN'):
                    gate.prior_evidence(root)

    def test_exclusive_marker_is_not_overwritten(self):
        with tempfile.TemporaryDirectory() as name:
            path=Path(name)/'marker'
            gate.exclusive_json(path,{'status':'ONE'})
            with self.assertRaises(FileExistsError):gate.exclusive_json(path,{'status':'TWO'})
            self.assertEqual(json.loads(path.read_text()),{'status':'ONE'})

    def test_worker_limits_fail_closed(self):
        values={'cpu.max':'100000 100000','memory.max':str(1024**3),
                'memory.swap.max':'0','pids.max':'128'}
        with tempfile.TemporaryDirectory() as name:
            root=Path(name)
            for key,value in values.items(): (root/key).write_text(value)
            gate.verify_limits(root,worker=True)
            for key in values:
                (root/key).write_text('max')
                with self.assertRaises(RuntimeError):gate.verify_limits(root,worker=True)
                (root/key).write_text(values[key])

    def test_parent_is_aggregate_not_multiplied(self):
        with tempfile.TemporaryDirectory() as name:
            root=Path(name)
            (root/'cpu.max').write_text('300000 100000')
            (root/'memory.max').write_text(str(8*1024**3))
            gate.verify_limits(root,worker=False)
            (root/'cpu.max').write_text('max 100000')
            with self.assertRaises(RuntimeError):gate.verify_limits(root,worker=False)

    def test_pins_change_on_source_edit(self):
        with tempfile.TemporaryDirectory() as name:
            path=Path(name)/'source'
            path.write_text('a');before=gate.digest(path)
            path.write_text('b');self.assertNotEqual(before,gate.digest(path))

    def test_consumed_r2_refuses_before_test_unit(self):
        with tempfile.TemporaryDirectory() as name:
            root=Path(name)
            (root/'recovery-r2-registration.json').write_text('{}')
            with patch.object(gate,'OUTPUT',root),patch.object(gate,'require_authority'), \
                 patch.object(gate,'verify_limits'),patch.object(gate.os,'getuid',return_value=1000), \
                 patch.object(gate.Path,'cwd',return_value=gate.REPO), \
                 patch.object(gate,'bounded_capture') as capture:
                with self.assertRaisesRegex(RuntimeError,'R2_ALREADY_CONSUMED'):
                    gate.run_exception({}, {})
                capture.assert_not_called()

    def test_source_drift_refuses_before_test_unit(self):
        with tempfile.TemporaryDirectory() as name:
            with patch.object(gate,'OUTPUT',Path(name)),patch.object(gate,'require_authority'), \
                 patch.object(gate,'verify_limits'),patch.object(gate.os,'getuid',return_value=1000), \
                 patch.object(gate.Path,'cwd',return_value=gate.REPO), \
                 patch.object(gate,'digest',return_value='wrong'), \
                 patch.object(gate,'bounded_capture') as capture:
                with self.assertRaisesRegex(RuntimeError,'ONE_TEST_SOURCE_DRIFT'):
                    gate.run_exception({'source.py':'expected'}, {})
                capture.assert_not_called()


if __name__=='__main__':unittest.main()
