"""Small synthetic metadata fixtures: never actual acceptance or publication."""
import copy
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from tests import test_okx_n204_offline_profile as profile_fixture
from tools.okx_overnight import a1_dr1_control as control
from tools.okx_overnight import dr1_release_handoff as h


class Dr1HandoffTests(unittest.TestCase):
    def fixture(self):
        actual, kernel, _ = profile_fixture.OfflineProfileTests().fixture()
        actual.update(Id=h.CONTAINER_ID, State=dict(Running=False, Status='exited',
            ExitCode=0, OOMKilled=False, Dead=False, Paused=False, Restarting=False, Error=''))
        actual['HostConfig'].update(NanoCpus=2000000000, Memory=4*h.dr1.GIB, MemorySwap=4*h.dr1.GIB)
        actual['Config']['Cmd'] = control.bootstrap('a'*64)
        actual['Mounts'] = [dict(Type='bind', Source=str(src.resolve()), Destination=dst, RW=rw)
            for src, dst, rw in control.mounts()]
        activation = dict(packet=h.dr1.PACKET, caps=h.dr1.CAPS, max_starts=1,
            deadline_epoch=h.dr1.DEADLINE, source_zip_sha256='a'*64, source_sha256={'fixture.py': 'b'*64},
            old_read_terminal_tail='UNKNOWN_NOT_REFUNDED', prior_budgets_reset=False)
        reg = dict(activation, activation_sha256=h.digest(encoded(activation)), host_netns='net:[100]')
        candidate = dict(status='PRIVATE_NONBOOK_ACCEPTANCE_CANDIDATE', contract=h.CONTRACT,
            dataset_id=h.DATASET_ID, numeric_profile=h.NONBOOK_NUMERIC_PROFILE,
            source_rows=145113167, rows=145113160, same_value_duplicates=7, parts=35500,
            recovered_prefix_rows=1000000,
            canonical_payload_bytes=15000000000, gap_buckets=0, conflicting_revisions=0,
            expected_intervals=6, expected_intervals_complete=True, consumer_released=False,
            source_proof_verified=False,
            index=dict(path=h.PREFIX+'/index.sqlite', bytes=1000000, sha256='c'*64))
        proof = dict(status='EXACT_SOURCE_PREFIX_MATCH_NOT_FULL_ACCEPTANCE', rows=1000000,
            source_groups=250, input_inventory_sha256=h.dr1.OLD_INVENTORY, exact_stream_sha256='d'*64,
            original_opened_for_write=False, consumer_released=False,
            originals=[dict(name='reconciliation.duckdb', sha256='e'*64, bytes=4096,
                original_signature=[1, 2, 4096, 1000, 1000])])
        fit = dict(status='DR1_REMAINING_FIT_PASS_NOT_ACCEPTANCE', prefix_rows=proof['rows'],
            blocking_resources=[], source_accepted=False, full_output_sort_scaled=True,
            estimated_totals={k: 10 for k in ('cpu_seconds', 'read_bytes', 'temp_bytes', 'output_bytes')})
        query = dict(exact_rows_compared=1024, owned_rows_peak=512, owned_bytes_peak=65536,
            cursor_pages=2, matching_rows=1024, cursor_resume_tested=True, wall_seconds=.1, cpu_seconds=.05)
        benchmark = dict(status='PRIVATE_A1_REAL_QUERY_BENCHMARK_PASS_NOT_PUBLICATION',
            queries=[dict(query, series_density=d, span_ms=s) for d in ('dense', 'sparse')
                for s in (300000, 3600000, 86400000)], process_peak_rss_kib=100000,
            network_requests=0, raw_deleted=0, consumer_released=False, accepted_manifest_fabricated=False)
        result = dict(status='A1_FULL_ACCEPTANCE_AND_BENCHMARK_PASS', acceptance=candidate,
            candidate_relative='shadow/'+h.PREFIX+'/candidate.json', candidate_sha256=h.digest(encoded(candidate)),
            prefix_proof_sha256=h.digest(encoded(proof)), source_proof_verified=True,
            all248_raw_ledger_part_hashes_verified=True, network_requests=0, raw_deleted=0,
            native_overlaps=[dict(logical_file_key=f'{n:064x}') for n in range(8)],
            lifecycle=[dict(inst_type=k, native_readback=True) for k in ('OPTION', 'FUTURES')],
            existing_reference=dict(new_reference_capture=False,
                coverage=dict(intervals=[{}, {}], continuous_between_intervals=False)), benchmark=benchmark)
        terminal = dict(status=result['status'], failure=None, result=result,
            cpu_seconds_charged=30000, read_bytes_charged=1000000000,
            observed_resources=dict(temp_bytes=1000000, output_bytes=1000000),
            finished_epoch=h.dr1.DEADLINE-100, consumer_released=False)
        completed = dict(status='DR1_COMPLETE_PRIVATE_NOT_PUBLISHED', failure=None,
            container_id=h.CONTAINER_ID, extra_start_consumed=True, worker_terminal=terminal,
            new_terminal_accounting='AVAILABLE', old_read_terminal_tail='UNKNOWN_NOT_REFUNDED',
            new_read_grant_bytes=h.dr1.CAPS['read_bytes'], finished_epoch=h.dr1.DEADLINE-90,
            consumer_released=False, network_requests=0, raw_deleted=0,
            controller=dict(process_tree_cpu_seconds=50, process_io=dict(rchar=1000000)))
        values = {'activation.json': activation, 'registration.json': reg,
            'launch.json': dict(container_id=h.CONTAINER_ID),
            'out/profile-qualification.json': dict(passed=True, container_id=h.CONTAINER_ID,
                source_zip_sha256='a'*64),
            'out/fixtures.json': dict(passed=True, tests_run=121, skipped=0, source_zip_sha256='a'*64),
            'out/source-hash-proof.json': dict(status='VERIFIED_COMPLETE_FILE_PREFIX_NOT_EXECUTION_AUTHORITY',
                files=[{'synthetic': n} for n in range(248)], execution_approved=False,
                consumer_released=False, raw_deleted=0),
            'out/kernel.json': kernel, 'out/prefix-proof.json': proof, 'out/remaining-fit.json': fit,
            'out/terminal.json': terminal, 'completion.json': completed,
            'out/shadow/'+h.PREFIX+'/candidate.json': candidate}
        return values, actual

    def call(self, values, actual):
        raw = {name: encoded(value) for name, value in values.items()}
        pins = {name: h.digest(raw[name]) for name in h.STARTUP_PINS}
        return h.validate(raw, actual, startup_pins=pins)

    def test_handoff_does_not_forge_n02_release_or_payload_hash_evidence(self):
        values, actual = self.fixture()
        before = copy.deepcopy(values)
        result = self.call(values, actual)
        self.assertEqual(values, before)
        self.assertEqual(result['source_rows'], 145113167)
        self.assertFalse(result['consumer_released'])
        self.assertFalse(result['publication_authorized'])
        self.assertFalse(result['source_payload_rehashed'])
        self.assertEqual(len(result['remaining_gates']), 5)
        self.assertNotIn('N02_ACCEPTANCE_BENCHMARK_AND_ACTUAL_EXIT_PASS', encoded(result).decode())

    def test_live_worker_wait_does_not_even_read_missing_files(self):
        actual = dict(Id=h.CONTAINER_ID, State=dict(Running=True))
        result = h.observe('/not/a/directory', actual)
        self.assertEqual(result['status'], 'WAIT_EXACT_DR1_WORKER_LIVE')
        self.assertEqual(result['metadata_read_bytes'], 0)
        self.assertFalse(result['restart_authorized'])

    def test_terminal_missing_receipts_never_restarts_or_promotes(self):
        with tempfile.TemporaryDirectory() as folder:
            result = h.observe(folder, dict(Id=h.CONTAINER_ID, State=dict(Running=False)))
        self.assertEqual(result['status'], 'STOP_TERMINAL_RECEIPT_MISSING_RETAIN_NO_RETRY')
        self.assertFalse(result['publication_authorized'])

    def test_unrelated_additive_cas_must_wait_for_both_frozen_pin_holders(self):
        actuals = [dict(Id=cid, State=dict(Running=True, Status='running', Pid=100))
            for cid in (h.CONTAINER_ID, h.V06_CONTAINER_ID)]
        self.assertEqual(len(h.manifest_pin_holders(actuals)['running_container_ids']), 2)
        actuals[0]['State'].update(Running=False, Status='exited', Pid=0)
        result = h.manifest_pin_holders(actuals)
        self.assertEqual(result['running_container_ids'], [h.V06_CONTAINER_ID])
        actuals[1]['State'].update(Running=False, Status='exited', Pid=0, ExitCode=1)
        result = h.manifest_pin_holders(actuals)
        self.assertEqual(result['status'], 'PIN_HOLDERS_TERMINAL_NOT_PUBLICATION_AUTHORITY')
        self.assertFalse(result['manifest_write_allowed'])
        self.assertFalse(result['v06_data_accepted'])
        self.assertFalse(result['restart_authorized'])

    def test_missing_duplicate_unknown_or_not_terminal_pin_holder_blocks(self):
        good = [dict(Id=cid, State=dict(Running=False, Status='exited', Pid=0))
            for cid in (h.CONTAINER_ID, h.V06_CONTAINER_ID)]
        for bad in (good[:1], [good[0], good[0]], [good[0], dict(Id='f'*64)]):
            with self.assertRaises(QualificationError): h.manifest_pin_holders(bad)
        good[1]['State']['Status'] = 'created'
        with self.assertRaises(QualificationError): h.manifest_pin_holders(good)

    def test_actual_gate_uses_real_startup_pins_not_fixture_values(self):
        values, actual = self.fixture()
        with self.assertRaisesRegex(QualificationError, 'STARTUP_PINS'):
            h.validate({k: encoded(v) for k, v in values.items()}, actual)

    def test_running_wrong_container_unclean_exit_oom_and_restart_refused(self):
        for key, value in (('Running', True), ('ExitCode', 137), ('OOMKilled', True), ('Error', 'failed')):
            values, actual = self.fixture(); actual['State'][key] = value
            with self.subTest(key=key), self.assertRaises(QualificationError): self.call(values, actual)
        for key, value in (('Id', 'f'*64), ('RestartCount', 1)):
            values, actual = self.fixture(); actual[key] = value
            with self.subTest(key=key), self.assertRaises(QualificationError): self.call(values, actual)

    def test_kernel_network_security_profile_and_original_readonly_required(self):
        values, actual = self.fixture(); values['out/kernel.json']['root_readonly'] = False
        with self.assertRaises(Exception): self.call(values, actual)
        values, actual = self.fixture()
        next(m for m in actual['Mounts'] if m['Destination'] == '/old')['RW'] = True
        with self.assertRaisesRegex(QualificationError, 'EXACT_MOUNTS'): self.call(values, actual)

    def test_full_terminal_not_successful_capture_or_stale_progress(self):
        for field, value in (('status', 'DR1_RUNNING_PRIVATE'), ('failure', {'reason': 'STOP'}),
            ('new_terminal_accounting', 'UNKNOWN_NO_STALE_SUBSTITUTION'), ('extra_start_consumed', False)):
            values, actual = self.fixture(); values['completion.json'][field] = value
            with self.subTest(field=field), self.assertRaises(QualificationError): self.call(values, actual)

    def test_final_read_cpu_temp_output_overage_refuses_even_green_status(self):
        for field, value in (('cpu_seconds_charged', h.dr1.CAPS['cpu_seconds']+1),
            ('read_bytes_charged', h.dr1.CAPS['read_bytes']+1), ('finished_epoch', h.dr1.DEADLINE+1)):
            values, actual = self.fixture(); values['out/terminal.json'][field] = value
            with self.subTest(field=field), self.assertRaises(QualificationError): self.call(values, actual)
        for field in ('temp_bytes', 'output_bytes'):
            values, actual = self.fixture()
            values['out/terminal.json']['observed_resources'][field] = h.dr1.CAPS[field]+1
            with self.subTest(field=field), self.assertRaises(QualificationError): self.call(values, actual)

    def test_missing_or_changed_prefix_and_failed_fit_refused(self):
        for name, field, value in (('out/prefix-proof.json', 'rows', 0),
            ('out/prefix-proof.json', 'original_opened_for_write', True),
            ('out/remaining-fit.json', 'blocking_resources', ['read_bytes']),
            ('out/remaining-fit.json', 'prefix_rows', 999999)):
            values, actual = self.fixture(); values[name][field] = value
            with self.subTest(field=field), self.assertRaises(QualificationError): self.call(values, actual)

    def test_all_six_query_windows_and_cursor_resume_required(self):
        for change in ('missing', 'duplicate', 'resume', 'unbounded'):
            values, actual = self.fixture()
            queries = values['out/terminal.json']['result']['benchmark']['queries']
            if change == 'missing': queries.pop()
            if change == 'duplicate': queries[0] = queries[1]
            if change == 'resume': queries[0]['cursor_resume_tested'] = False
            if change == 'unbounded': queries[0]['owned_rows_peak'] = 513
            with self.subTest(change=change), self.assertRaises(QualificationError): self.call(values, actual)

    def test_disjoint_reference_cannot_become_continuous_by_status_flag(self):
        values, actual = self.fixture()
        values['out/terminal.json']['result']['existing_reference']['coverage']['continuous_between_intervals'] = True
        with self.assertRaises(QualificationError): self.call(values, actual)

    def test_db_wal_hash_names_sizes_and_recovered_rows_must_match(self):
        for field, value in (('name', '../other.duckdb'), ('sha256', 'not-a-digest'),
            ('bytes', 4097), ('original_signature', [1, 2])):
            values, actual = self.fixture()
            proof = values['out/prefix-proof.json']; proof['originals'][0][field] = value
            values['out/terminal.json']['result']['prefix_proof_sha256'] = h.digest(encoded(proof))
            with self.subTest(field=field), self.assertRaises(QualificationError): self.call(values, actual)
        values, actual = self.fixture()
        candidate = values['out/shadow/'+h.PREFIX+'/candidate.json']; candidate['recovered_prefix_rows'] = 999
        values['out/terminal.json']['result']['candidate_sha256'] = h.digest(encoded(candidate))
        with self.assertRaises(QualificationError): self.call(values, actual)

    def test_candidate_hash_schema_coverage_and_duplicate_count_required(self):
        for key, value in (('source_rows', 1), ('gap_buckets', 1), ('conflicting_revisions', 1),
            ('numeric_profile', 'rounded-float'), ('expected_intervals_complete', False),
            ('same_value_duplicates', True), ('source_proof_verified', True)):
            values, actual = self.fixture()
            candidate = values['out/shadow/'+h.PREFIX+'/candidate.json']; candidate[key] = value
            values['out/terminal.json']['result']['candidate_sha256'] = h.digest(encoded(candidate))
            with self.subTest(key=key), self.assertRaises(QualificationError): self.call(values, actual)

    def test_metadata_set_and_byte_caps_refuse_without_payload_access(self):
        values, actual = self.fixture(); raw = {k: encoded(v) for k, v in values.items()}
        del raw['out/terminal.json']
        with self.assertRaisesRegex(QualificationError, 'BOUNDED_COMPLETE'): h.validate(raw, actual)
        values, actual = self.fixture(); raw = {k: encoded(v) for k, v in values.items()}
        raw['out/terminal.json'] = b' '*(h.MIB+1)
        with self.assertRaisesRegex(QualificationError, 'BOUNDED_COMPLETE'): h.validate(raw, actual)


if __name__ == '__main__': unittest.main()
