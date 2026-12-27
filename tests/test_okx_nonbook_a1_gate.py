"""Tiny stdlib A1 gate fixtures; no runtime reads, Arrow scans or network."""
import copy
import datetime as dt
import hashlib
import json
from pathlib import Path
import re
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from collectors.okx import nonbook_a1_gate as gate
from collectors.okx import nonbook_r4 as r4


def review():
    return dict(status='R4_TERMINAL_METADATA_VERIFIED_NOT_PAYLOAD_ACCEPTANCE',
        source_pins=r4.R3_PINS.copy(), final_pins=r4.SQLITE_FINAL_PINS.copy(),
        ledger_sha256='b'*64, completed_files=158, terminal_cpu_seconds=r4.SQLITE_CPU,
        prior_cpu_seconds_charged=4298, finalization_cpu_reserve_seconds=1,
        failure_reason=r4.SQLITE_REASON, read_charged_bytes=1000,
        network=r4.SQLITE_NETWORK.copy(), terminal_finished_epoch=r4.SQLITE_FINISHED)


class A1GateTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)/'t1';self.root.mkdir()
        self.s1 = Path(temporary.name)/'s1';self.s1.mkdir()
        self.activation = 1794492717.6968381
        self.amended = r4.amendment(self.activation, review())
        self.tasks = [dict(logical_file_key=f'{n:064x}', module='1' if n//31 < 6 else '2',
            inst_type=('FUTURES','OPTION','SPOT','SPOT','SWAP','SWAP','FUTURES','OPTION')[n//31],
            scope=('ETH-USD','ETH-USD','BETH-ETH','ETH-USDT','ETH-USD','ETH-USDT','ETH-USD','ETH-USD')[n//31])
            for n in range(248)]
        self.pilot = [self.tasks[n]['logical_file_key'] for n in range(0, 248, 31)]
        order = self.pilot+[t['logical_file_key'] for t in self.tasks if t['logical_file_key'] not in self.pilot]
        self.refs = [dict(logical_file_key=k, rows=10, parts=1, duplicates=0,
            conflicting_revisions=0, reused=n < 158) for n,k in enumerate(order)]
        self.write('registration.json', dict(tasks=self.tasks, pilot_file_keys=self.pilot,
            manifest_sha256=gate.MANIFEST, policy_sha256=gate.POLICY))
        self.write('recovery-r4-registration.json', dict(source_zip_sha256=gate.SOURCE_ZIP,
            sqlite_repair=True, old_budgets_reset=False, raw_deleted=0,
            deadline_amendment=self.amended, deadline_epoch=self.amended['deadline_epoch'],
            prior_cpu_seconds_charged=4298))
        self.write('recovery-r4-launch.json', dict(container_id=gate.R4_ID, restart=False))
        self.write('recovery-r4-deadline-amendment.json', self.amended)
        self.write('recovery-r3-checkpoint.json', dict(status='PRIVATE_FILES_COMMITTED', files=self.refs[:158]))
        proofs = []
        for key in order[:8]:
            raw = self.write('overlap-'+key+'.json', dict(status='SYNTHETIC_PROOF'))
            proofs.append(dict(logical_file_key=key, overlap_sha256=hashlib.sha256(raw).hexdigest()))
        self.write('recovery-r2-qualification.json', dict(
            status='ALL_EIGHT_SCHEMA_UNITS_EOF_NATIVE_OVERLAP_PASS', numeric=self.refs[:8],
            proofs=proofs, consumer_released=False, raw_deleted=0))
        self.write('s1/result.json', dict(status='FINITE_S1_CAPTURE_FINISHED_WITH_EXPLICIT_COVERAGE',
            errors=[], manifest_unchanged=True, consumer_released=False, raw_deleted=0))
        self.checkpoint(163)
        self.pins = {name:hashlib.sha256(self.path(name).read_bytes()).hexdigest() for name in gate.PINS}
        self.observed = dict(container_id=gate.R4_ID, running=True, status='running', exit_code=0,
            oom_killed=False, restart_count=0, dead=False, paused=False, restarting=False, error=False,
            started_at=self.stamp(self.activation+0.2), finished_at=self.stamp(self.activation+100))

    @staticmethod
    def stamp(epoch):
        return dt.datetime.fromtimestamp(epoch, dt.timezone.utc).isoformat()

    def path(self, name):
        return self.s1/name[3:] if name.startswith('s1/') else self.root/name

    def write(self, name, value):
        raw = encoded(value);self.path(name).write_bytes(raw);return raw

    def checkpoint(self, count):
        self.write('recovery-r4-checkpoint.json', dict(status='PRIVATE_FILES_COMMITTED', files=self.refs[:count]))

    def check(self, **kw):
        return gate.inspect_a1_readiness(self.root, self.s1, self.observed,
            manifest_sha256=gate.MANIFEST, policy_sha256=gate.POLICY, guard=lambda: None,
            trusted_pins=self.pins, **kw)

    def success(self):
        self.checkpoint(248);self.observed.update(running=False, status='exited')
        self.write('recovery-r4-result.json', dict(status='T1_ALL248_PRIVATE_NUMERIC_CANDIDATES',
            files=self.refs, captured_files=248, consumer_released=False, raw_deleted=0,
            prior_budgets_reset=False, manifest_unchanged=True, total_cpu_seconds_charged=15000,
            wall_seconds_this_attempt=15000, http_attempts=256, response_charged_bytes=340902190))

    def test_running_does_not_read_candidate_payload_ledger_or_mutable_result(self):
        # Deliberately invalid candidate payloads would fail if this check opened them.
        self.write('recovery-r4-result.json', {'not':'terminal yet'})
        (self.root/'candidate.json').write_bytes(b'NOT_JSON')
        (self.root/'events.sqlite').write_bytes(b'NOT_SQLITE')
        before = {p:p.read_bytes() for p in self.root.iterdir()}
        result = self.check()
        self.assertEqual(result['status'], 'WAITING_FOR_248_AND_CLEAN_R4_EXIT')
        self.assertEqual(result['completed_files'], 163)
        self.assertIsNone(result['final_inputs'])
        self.assertEqual((result['payload_read_bytes'], result['runtime_writes'], result['network_requests']), (0,0,0))
        self.assertEqual(before, {p:p.read_bytes() for p in self.root.iterdir()})

    def test_248_while_running_is_not_ready(self):
        self.success();self.observed.update(running=True, status='running')
        self.assertTrue(self.check()['status'].startswith('WAITING_'))

    def test_clean248_binds_receipt_signatures_but_never_claims_acceptance(self):
        self.success();result = self.check()
        self.assertEqual(result['status'], 'READY_TO_BIND_A1_INPUTS_NOT_ACCEPTANCE_PASS')
        self.assertIn('recovery-r4-result.json', result['final_inputs'])
        self.assertEqual(len(result['groups']), 8)
        self.assertEqual(sum(x['files'] for x in result['groups'].values()), 248)
        for field in ('acceptance_activated', 'source_accepted', 'consumer_released', 'budgets_reset'):
            self.assertFalse(result[field])

    def test_nonzero_oom_restart_dead_pause_or_error_never_ready(self):
        self.success()
        for key,value in (('exit_code',137), ('oom_killed',True), ('restart_count',1),
            ('dead',True), ('paused',True), ('restarting',True), ('error',True), ('status','dead')):
            old = self.observed.copy();self.observed[key] = value
            with self.subTest(key=key):self.assertTrue(self.check()['status'].startswith('BLOCKED_'))
            self.observed = old

    def test_failure_receipt_is_preserved_and_blocks_even_with_clean_exit(self):
        self.success();self.write('recovery-r4-failure.json', dict(status='RETAIN_ME'))
        self.assertTrue(self.check()['status'].startswith('BLOCKED_'))
        self.assertTrue((self.root/'recovery-r4-failure.json').exists())

    def test_preserved158_prefix_cannot_change_even_if_final_result_agrees(self):
        self.success()
        self.refs[8] = dict(self.refs[8], rows=11)
        self.success()
        with self.assertRaisesRegex(QualificationError, 'PRESERVED158'):self.check()

    def test_pilot_proofs_and_old_evidence_are_not_repinned(self):
        self.success()
        self.write('recovery-r2-qualification.json', {})
        with self.assertRaisesRegex(QualificationError, 'METADATA_PIN'):self.check()

    def test_incomplete_reversed_duplicate_or_conflicting_checkpoint_refused(self):
        self.success();self.checkpoint(247)
        with self.assertRaisesRegex(QualificationError, 'FULL_RESULT'):self.check()
        for refs in (self.refs[::-1], self.refs[:-1]+[self.refs[-2]],
            self.refs[:-1]+[dict(self.refs[-1], conflicting_revisions=1)]):
            self.write('recovery-r4-checkpoint.json', dict(status='PRIVATE_FILES_COMMITTED', files=refs))
            with self.assertRaises(QualificationError):self.check()

    def test_boolean_negative_or_excess_budget_cannot_be_terminal_success(self):
        for field,value in (('total_cpu_seconds_charged',True), ('total_cpu_seconds_charged',20001),
            ('total_cpu_seconds_charged',-1), ('wall_seconds_this_attempt',18001),
            ('http_attempts',True), ('http_attempts',601), ('response_charged_bytes',2*1024**3+1),
            ('manifest_unchanged',False), ('consumer_released',True), ('prior_budgets_reset',True)):
            self.success();result = json.loads(self.path('recovery-r4-result.json').read_bytes())
            self.write('recovery-r4-result.json', dict(result, **{field:value}))
            with self.subTest(field=field), self.assertRaises(QualificationError):self.check()

    def test_deadline_startup_and_timezone_are_not_refreshed(self):
        self.success()
        for key,value in (('finished_at', self.stamp(self.amended['deadline_epoch']+6)),
            ('started_at', self.stamp(self.activation-1)),
            ('started_at', self.stamp(self.activation+61)), ('finished_at','2026-11-12T14:20:00')):
            old = self.observed.copy();self.observed[key] = value
            with self.subTest(key=key), self.assertRaises(QualificationError):self.check()
            self.observed = old

    def test_stale_metadata_pin_symlink_and_read_cap_refuse_without_writes(self):
        with self.assertRaisesRegex(QualificationError, 'READ_CAP'):self.check(read_cap=1)
        self.write('recovery-r4-registration.json', {})
        with self.assertRaisesRegex(QualificationError, 'METADATA_PIN'):self.check()
        p=self.path('recovery-r4-registration.json');p.unlink();p.symlink_to(self.root/'registration.json')
        with self.assertRaisesRegex(QualificationError, 'METADATA_PATH'):self.check()

    def test_wrong_overlap_digest_or_changed_global_authority_refuses(self):
        self.success();key=self.pilot[0];self.write('overlap-'+key+'.json', {'changed':True})
        with self.assertRaisesRegex(QualificationError, 'OVERLAP_PIN'):self.check()
        with self.assertRaisesRegex(QualificationError, 'AUTHORITY_PINS'):
            gate.inspect_a1_readiness(self.root, self.s1, self.observed, guard=lambda: None,
                manifest_sha256='0'*64, policy_sha256=gate.POLICY, trusted_pins=self.pins)

    def test_production_pins_are_explicit_sha256_not_prefixes(self):
        for pin in [gate.SOURCE_ZIP, gate.MANIFEST, gate.POLICY, *gate.PINS.values()]:
            self.assertIsNotNone(re.fullmatch('[a-f0-9]{64}', pin))

    def test_exact_container_source_resources_and_no_environment_disclosure(self):
        doc = dict(Id=gate.R4_ID, Image=gate.IMAGE, RestartCount=0,
            State=dict(Running=True,Status='running',ExitCode=0,OOMKilled=False,Dead=False,Paused=False,
                Restarting=False,Error='',StartedAt=self.observed['started_at'],FinishedAt='0001-01-01T00:00:00Z'),
            HostConfig=dict(RestartPolicy=dict(Name='no'),NanoCpus=2000000000,Memory=2147483648,
                MemorySwap=2147483648,PidsLimit=128,ReadonlyRootfs=True,CapDrop=['ALL'],SecurityOpt=['no-new-privileges']),
            Config=dict(User='1000:1000',Entrypoint=['python'],Cmd=r4.r4_cmd(gate.SOURCE_ZIP),Env=['SECRET=NEVER_PRINT']))
        self.assertNotIn('SECRET', json.dumps(gate.observe_r4(doc)))
        for section,key,value in ((None,'Id','wrong'), (None,'RestartCount',1),
            ('HostConfig','MemorySwap',4*1024**3), ('Config','Cmd',r4.r4_cmd('a'*64))):
            changed=copy.deepcopy(doc)
            (changed if section is None else changed[section])[key]=value
            with self.assertRaisesRegex(QualificationError, 'EXACT_R4'):gate.observe_r4(changed)


if __name__ == '__main__':
    unittest.main()
