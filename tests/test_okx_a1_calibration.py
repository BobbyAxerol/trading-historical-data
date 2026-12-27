"""Small synthetic contracts; not actual codec/profile/store acceptance."""
from copy import deepcopy
import unittest

from tools.okx_overnight import a1_calibration as c


def bound():
    return dict(groups={str(i): {} for i in range(8)}, measurement={str(i): dict(
        artifact=dict(group=str(i), report_sha256='a'*64), parts=[dict(
            path='part-000000.parquet', rows=33076, bytes=2086706, sha256='b'*64,
            row_group=0, sample_rows=1743, row_group_rows=[1743, 1742])]) for i in range(8)})


def sample():
    return dict(status='MEASUREMENT_ONLY_NOT_ACCEPTANCE', source_rows=33076, source_parts=1,
        source_part_read_bytes=3*2086706, ingest_read_bytes=3*2086706+2000+7000,
        ingest_cpu_seconds=3.5, finalize_cpu_seconds=1.5, finalize_read_bytes=8000000)


def predecessor():
    actual = dict(Id=c.DR1_CID, RestartCount=0, State=dict(Status='exited', ExitCode=1,
        Running=False, OOMKilled=False, Restarting=False, Paused=False, Dead=False, Error=''))
    terminal = dict(status='DR1_STOP_RETAINED_NO_RETRY', cpu_seconds_charged=30428.63768,
        failure=dict(reason='DR1_MEASURED_REMAINING_FIT_STOP'))
    completion = dict(container_id=c.DR1_CID, extra_start_consumed=True,
        new_terminal_accounting='AVAILABLE', worker_terminal=deepcopy(terminal),
        controller=dict(process_tree_cpu_seconds=31.873467))
    proof = dict(status='EXACT_SOURCE_PREFIX_MATCH_NOT_FULL_ACCEPTANCE', rows=27876073,
        input_inventory_sha256=c.prior.OLD_INVENTORY, original_opened_for_write=False)
    fit = dict(status='STOP_DR1_REMAINING_FIT', blocking_resources=['read_bytes'])
    return [actual, completion, terminal, proof, fit]


class WholePart(unittest.TestCase):
    def test_exact_eight_whole_parts_not_first_row_groups(self):
        source = bound(); saved = deepcopy(source)
        selected = c.select_whole_parts(source)
        self.assertEqual(source, saved)
        self.assertEqual(len(selected), 8)
        self.assertEqual(sum(s['part']['rows'] for s in selected), 264608)
        for s in selected:
            self.assertEqual(s['selector'], ['a'*64, 'part-000000.parquet'])
            self.assertNotIn('row_group', s['part'])
            self.assertNotIn('sample_rows', s['part'])

    def test_largest_complete_part_deterministic(self):
        source = bound(); source['measurement']['0']['parts'].append(dict(
            path='part-000001.parquet', rows=34000, bytes=2100000, sha256='c'*64))
        self.assertEqual(c.select_whole_parts(source)[0]['part']['rows'], 34000)

    def test_wrong_group(self):
        source = bound(); source['measurement']['0']['artifact']['group'] = 'wrong'
        with self.assertRaises(Exception): c.select_whole_parts(source)

    def test_missing_group(self):
        source = bound(); del source['measurement']['0']
        with self.assertRaises(Exception): c.select_whole_parts(source)

    def test_no_oversized_rows(self):
        source = bound(); source['measurement']['0']['parts'][0]['rows'] = 65537
        with self.assertRaises(Exception): c.select_whole_parts(source)

    def test_no_oversized_bytes(self):
        source = bound(); source['measurement']['0']['parts'][0]['bytes'] = 16*c.MIB+1
        with self.assertRaises(Exception): c.select_whole_parts(source)

    def test_no_empty_part(self):
        source = bound(); source['measurement']['0']['parts'][0]['rows'] = 0
        with self.assertRaises(Exception): c.select_whole_parts(source)

    def test_no_ambiguous_hash(self):
        source = bound(); source['measurement']['0']['parts'][0]['sha256'] = 'x'*64
        with self.assertRaises(Exception): c.select_whole_parts(source)


class Components(unittest.TestCase):
    def components(self, s=None):
        return c.cost_components(sample() if s is None else s,
            physical_bytes=2086706, receipt_bytes=1000, expected_rows=33076)

    def test_separate_physical_and_row_denominators(self):
        cost = self.components()
        self.assertEqual(cost['physical_part_charge_bytes'], 6260118)
        self.assertEqual(cost['receipt_charge_bytes'], 2000)
        self.assertEqual(cost['ingest_other_read_bytes'], 7000)
        self.assertEqual(cost['complete_physical_rows'], 33076)
        self.assertFalse(cost['extrapolation_performed'])
        self.assertFalse(cost['full_store_fit'])

    def test_first_group_not_whole_file(self):
        s = sample(); s['source_rows'] = 1743
        with self.assertRaises(Exception): self.components(s)

    def test_no_two_part_aggregation(self):
        s = sample(); s['source_parts'] = 2
        with self.assertRaises(Exception): self.components(s)

    def test_no_source_accepted_sample(self):
        s = sample(); s['status'] = 'PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE'
        with self.assertRaises(Exception): self.components(s)

    def test_fixed_charge_preserved(self):
        s = sample(); s['source_part_read_bytes'] -= 1
        with self.assertRaises(Exception): self.components(s)

    def test_no_negative_residual(self):
        s = sample(); s['ingest_read_bytes'] = 1
        with self.assertRaises(Exception): self.components(s)

    def test_nonfinite_measurements_rejected(self):
        for key in ('ingest_cpu_seconds', 'finalize_cpu_seconds', 'finalize_read_bytes'):
            with self.subTest(key=key):
                s = sample(); s[key] = float('nan')
                with self.assertRaises(Exception): self.components(s)


class RetainedStop(unittest.TestCase):
    def test_authentic_stop_preserves_all_cpu(self):
        self.assertAlmostEqual(c.stopped_predecessor(*predecessor()), 30460.511147)

    def test_running_is_not_stop(self):
        values = predecessor(); values[0]['State']['Running'] = True
        with self.assertRaises(Exception): c.stopped_predecessor(*values)

    def test_wrong_id(self):
        values = predecessor(); values[0]['Id'] = '0'*64
        with self.assertRaises(Exception): c.stopped_predecessor(*values)

    def test_oom_not_the_same_failure(self):
        values = predecessor(); values[0]['State']['OOMKilled'] = True
        with self.assertRaises(Exception): c.stopped_predecessor(*values)

    def test_unsettled_costs_not_zero(self):
        values = predecessor(); values[1]['new_terminal_accounting'] = 'UNKNOWN'
        with self.assertRaises(Exception): c.stopped_predecessor(*values)

    def test_prefix_is_not_full_pass(self):
        values = predecessor(); values[3]['status'] = 'FULL_PASS'
        with self.assertRaises(Exception): c.stopped_predecessor(*values)

    def test_different_stop_not_silently_admitted(self):
        values = predecessor(); values[4]['blocking_resources'] += ['cpu_seconds']
        with self.assertRaises(Exception): c.stopped_predecessor(*values)


class Isolation(unittest.TestCase):
    def test_source_packet_is_exact_not_new_clock(self):
        packet = dict(packet=c.PACKET, source_zip_sha256='a'*64, members=103,
            manifest_sha256=c.old.MANIFEST, started_epoch=c.STARTED, deadline_epoch=c.DEADLINE,
            caps=c.CAPS, max_starts=1, retries=0, retained_receipts=c.RECEIPTS,
            prior_budgets_reset=False)
        self.assertTrue(c.registered_source(packet, 'a'*64, 103))
        for key, value in (('source_zip_sha256', 'b'*64), ('deadline_epoch', c.DEADLINE+1),
                ('max_starts', 2), ('prior_budgets_reset', True)):
            with self.subTest(key=key):
                changed = dict(packet, **{key: value})
                with self.assertRaises(Exception): c.registered_source(changed, 'a'*64, 103)

    def test_only_own_output_writable(self):
        self.assertEqual([dst for _, dst, rw in c.mounts() if rw], ['/out', '/worker-tmp'])
        self.assertNotIn('/old', [dst for _, dst, _ in c.mounts()])

    def test_finite_no_network_single_start(self):
        command = c.command('a'*64)
        for option, value in (('--network', 'none'), ('--restart', 'no'), ('--pull', 'never'),
                ('--cpus', '2'), ('--memory', str(4*c.GIB)), ('--memory-swap', str(4*c.GIB))):
            self.assertEqual(command[command.index(option)+1], value)
        self.assertIn('--read-only', command)
        self.assertEqual(c.DEADLINE-c.STARTED, 2700)
        self.assertLessEqual(c.DEADLINE, c.old.DEADLINE)

    def test_bootstrap_is_fixed_and_valid_python(self):
        code = c.bootstrap('a'*64)[-1]
        compile(code, '<cal1-bootstrap>', 'exec')
        self.assertIn('a1_calibration import inside', code)
        self.assertNotIn('a1_dr1_worker import inside', code)
        with self.assertRaises(Exception): c.bootstrap('invalid')


if __name__ == '__main__': unittest.main()
