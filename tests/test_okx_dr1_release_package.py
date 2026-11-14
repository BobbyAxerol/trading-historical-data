"""Tiny synthetic publication-preparation tests, not live data acceptance."""
import ast
import copy
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
import zipfile

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from tests import test_okx_dr1_release_handoff as handoff_fixture
from tests import test_okx_overnight_n03_artifact as artifact_fixture
from tests.test_storage_manifest import manifest
from tools.okx_overnight import dr1_release_package as p


class Dr1ReleasePackageTests(unittest.TestCase):
    def fixture(self):
        values, actual = handoff_fixture.Dr1HandoffTests().fixture()
        candidate = values['out/shadow/'+p.PREFIX+'/candidate.json']
        candidate['quality'] = ['MODELED_KNOWN_TIME_NOT_OBSERVED_PUBLICATION',
            'NO_IMPLIED_TRADE_MINUTE_CONTINUITY']
        values['out/terminal.json']['result']['candidate_sha256'] = p.handoff.digest(encoded(candidate))
        raw = {name: encoded(value) for name, value in values.items()}
        pins = {name: p.handoff.digest(raw[name]) for name in p.handoff.STARTUP_PINS}
        return raw, actual, pins

    def test_authentic_dr1_projection_preserves_payload_identity_quality_and_provenance(self):
        raw, actual, pins = self.fixture();before = copy.deepcopy(raw)
        projected = p.project(raw, actual, startup_pins=pins)
        self.assertEqual(raw, before)
        self.assertFalse(projected['consumer_released']);self.assertFalse(projected['manifest_changed'])
        descriptor = json.loads(projected['descriptor_bytes'])
        original = json.loads(raw['out/shadow/'+p.PREFIX+'/candidate.json'])
        expected = dict(original, status='ACCEPTED_PUBLIC_NONBOOK_SNAPSHOT',
            source_proof_verified=True, consumer_released=True,
            qualification_reference=descriptor['qualification_reference'])
        self.assertEqual(descriptor, expected)
        proof = json.loads(projected['qualification_bytes'])
        self.assertEqual(proof['predecessor_packet'], 'A1-DR1-20261114')
        self.assertEqual(proof['old_read_terminal_tail'], 'UNKNOWN_NOT_REFUNDED')
        self.assertFalse(proof['prior_budgets_reset']);self.assertTrue(proof['reference_intervals_disjoint'])
        self.assertEqual(len(proof['benchmark_windows']), 6)
        self.assertEqual(proof['predecessor_receipt_sha256'],
            {name: p.handoff.digest(value) for name, value in raw.items()})
        self.assertEqual(descriptor['qualification_reference'],
            dict(path=p.PREFIX+'/qualification.json', sha256=p.handoff.digest(projected['qualification_bytes'])))
        self.assertNotIn('N02_ACCEPTANCE_BENCHMARK_AND_ACTUAL_EXIT_PASS', str(proof))
        self.assertNotIn('/srv/', projected['qualification_bytes'].decode())
        self.assertNotIn('/mnt/', projected['descriptor_bytes'].decode())

    def test_live_bad_or_changed_predecessor_is_not_private_publication_candidate(self):
        raw, actual, pins = self.fixture();actual['State']['Running'] = True
        with self.assertRaises(QualificationError):p.project(raw, actual, startup_pins=pins)
        raw, actual, pins = self.fixture();raw['completion.json'] += b'\n '
        # Completion is not in the immutable startup set, but the strict
        # terminal/source relationships must not become a forged N02 result.
        value = json.loads(raw['completion.json']);value['status'] = 'N02_ACCEPTANCE_BENCHMARK_AND_ACTUAL_EXIT_PASS'
        raw['completion.json'] = encoded(value)
        with self.assertRaises(QualificationError):p.project(raw, actual, startup_pins=pins)
        raw, actual, _ = self.fixture()
        with self.assertRaisesRegex(QualificationError, 'STARTUP_PINS'):p.project(raw, actual)

    def test_unhashlinked_candidate_or_missing_quality_refused(self):
        for change in ('hash', 'missing', 'empty', 'not-flags'):
            raw, actual, pins = self.fixture()
            name = 'out/shadow/'+p.PREFIX+'/candidate.json'
            values = json.loads(raw[name])
            if change == 'hash':raw[name] += b'\n'
            else:
                if change == 'missing':values.pop('quality')
                if change == 'empty':values['quality'] = []
                if change == 'not-flags':values['quality'] = [True]
                raw[name] = encoded(values)
                terminal = json.loads(raw['out/terminal.json'])
                terminal['result']['acceptance'] = values
                terminal['result']['candidate_sha256'] = p.handoff.digest(raw[name])
                raw['out/terminal.json'] = encoded(terminal)
                completed = json.loads(raw['completion.json']);completed['worker_terminal'] = terminal
                raw['completion.json'] = encoded(completed)
            with self.subTest(change=change), self.assertRaises(QualificationError):
                p.project(raw, actual, startup_pins=pins)

    def published(self):
        prior = manifest()
        selected = dict(path='crypto/okx/existing/primus_historical_market_data-0.1.0rc12-py3-none-any.whl',
            sha256='a'*64, version='0.1.0rc12')
        prior['datasets'][0]['reader_artifact_reference'] = copy.deepcopy(selected)
        return prior, selected

    def test_code_identical_wheel_can_reuse_exact_published_version_without_rebuild(self):
        prior, selected = self.published();before = copy.deepcopy(prior)
        self.assertEqual(p.published_reader(prior, selected), selected)
        self.assertEqual(prior, before)
        result = p.published_reader(prior, selected);result['sha256'] = 'b'*64
        self.assertEqual(prior, before)

    def test_same_version_but_wrong_hash_path_or_unpublished_artifact_is_not_reuse(self):
        prior, selected = self.published()
        for changes in (dict(sha256='b'*64), dict(version='0.1.0rc11'),
            dict(path='elsewhere/'+Path(selected['path']).name), dict(path='../reader.whl'),
            dict(sha256='not-a-sha256')):
            with self.subTest(changes=changes), self.assertRaises(Exception):
                p.published_reader(prior, dict(selected, **changes))
        with self.assertRaises(QualificationError):p.published_reader(manifest(), selected)
        with self.assertRaises(Exception):p.published_reader(manifest(status='draft'), selected)

    def test_even_reused_reader_never_overwrites_existing_dataset(self):
        prior, selected = self.published()
        prior['datasets'][0]['dataset_id'] = p.handoff.DATASET_ID
        with self.assertRaisesRegex(QualificationError, 'NO_REPUBLICATION'):
            p.published_reader(prior, selected)

    def test_reuse_still_requires_all_code_hashes_and_exact_metadata_dependencies(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture = artifact_fixture.N03ArtifactTests()
            wheel = fixture.wheel(root);charges = []
            result = p.artifact.audit_wheel(wheel, reader_pins=artifact_fixture.PINS,
                version=artifact_fixture.VERSION, guard=lambda: None, charge=charges.append)
            self.assertEqual(result['code_modules'], 4)
            self.assertEqual(result['sha256'], hashlib.sha256(wheel.read_bytes()).hexdigest())
            wheel = fixture.wheel(root, changes={'data_loader.py': b'# changed after publication\n'})
            with self.assertRaisesRegex(QualificationError, 'CODE_EQUALS_REVIEWED_SOURCE'):
                p.artifact.audit_wheel(wheel, reader_pins=artifact_fixture.PINS,
                    version=artifact_fixture.VERSION, guard=lambda: None, charge=charges.append)

    def test_regression_program_uses_wheel_not_checkout_and_never_changes_dependencies(self):
        for codecs in (p.IMAGE_CODECS, p.CONSUMER_CODECS):
            code = p.reader_program('/private/reader.whl', '/private/source', codec_versions=codecs)
            ast.parse(code)
            self.assertIn("'/private/reader.whl/'", code)
            self.assertIn('r.testsRun>=100', code);self.assertIn('not r.skipped', code)
            self.assertIn('consumer_dependency_contract_matched', code)
            self.assertIn('NOT_CONSUMER_DEPENDENCY_CERTIFICATE', code)
            self.assertNotIn('pip', code);self.assertNotIn('setuptools', code)
        for codecs in ({}, dict(p.CONSUMER_CODECS, pyarrow='0.0.0'),
            dict(p.CONSUMER_CODECS, pandas='2.2.3')):
            with self.assertRaises(QualificationError):
                p.reader_program('/private/reader.whl', '/private/source', codec_versions=codecs)

    def test_prepare_live_pin_holder_blocks_before_any_receipt_read_or_output(self):
        reg = dict(phase='DR1_RELEASE', network_requests=0, raw_deleted=0, consumer_released=False)
        actuals = [dict(Id=cid, State=dict(Running=True))
            for cid in (p.handoff.CONTAINER_ID, p.handoff.V06_CONTAINER_ID)]
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)/'not-created'
            with self.assertRaisesRegex(QualificationError, 'WAIT_BOTH_FROZEN_PIN_HOLDERS'):
                p.prepare(reg, documents={}, actuals=actuals, storage='/not/read', source_root='/not/read',
                    source='/not/read', work=work, guard=lambda: None, charge=lambda _: None)
            self.assertFalse(work.exists())
            actuals[0]['State'].update(Running=False, Status='exited', Pid=0)
            with self.assertRaisesRegex(QualificationError, 'WAIT_BOTH_FROZEN_PIN_HOLDERS'):
                p.prepare(reg, documents={}, actuals=actuals, storage='/not/read', source_root='/not/read',
                    source='/not/read', work=work, guard=lambda: None, charge=lambda _: None)
            self.assertFalse(work.exists())

    def test_prepare_cannot_use_fixture_startup_pins_or_any_fake_n02_chain(self):
        raw, actual, _ = self.fixture()
        actual['State']['Pid'] = 0
        actuals = [actual, dict(Id=p.handoff.V06_CONTAINER_ID,
            State=dict(Running=False, Status='exited', Pid=0))]
        reg = dict(phase='DR1_RELEASE', network_requests=0, raw_deleted=0, consumer_released=False)
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)/'not-created'
            with self.assertRaisesRegex(QualificationError, 'STARTUP_PINS'):
                p.prepare(reg, documents=raw, actuals=actuals, storage='/not/read', source_root='/not/read',
                    source='/not/read', work=work, guard=lambda: None, charge=lambda _: None)
            self.assertFalse(work.exists())

    def test_frozen_source_rejects_incomplete_reader_or_fixture_closure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory);reg = dict(source_sha256={}, reader_sha256={})
            with self.assertRaisesRegex(QualificationError, 'FULL_FROZEN_READER_AND_TEST_CLOSURE'):
                p.frozen_source(reg, root, guard=lambda: None, charge=lambda _: None)

    def test_frozen_source_checks_every_declared_byte_without_import_or_output(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            names = {'data_loader.py', 'storage_manifest.py', 'loaders/__init__.py',
                'primus/historical_market_data/__init__.py',
                *[name.replace('.', '/')+'.py' for name in p.TESTS]}
            pins = {}
            for name in names:
                path = root/name;path.parent.mkdir(parents=True, exist_ok=True)
                raw = ('# synthetic source, never imported: '+name+'\n').encode()
                path.write_bytes(raw);pins[name] = p.handoff.digest(raw)
            reg = dict(source_sha256=pins,
                reader_sha256={name: pin for name, pin in pins.items() if p.artifact.reader_module(name)})
            charges = []
            total = p.frozen_source(reg, root, guard=lambda: None, charge=charges.append)
            self.assertEqual(total, sum(charges));self.assertEqual(len(charges), len(pins))
            self.assertEqual({x.relative_to(root).as_posix() for x in root.rglob('*') if x.is_file()}, names)
            (root/'data_loader.py').write_bytes(b'# source changed\n')
            with self.assertRaisesRegex(QualificationError, 'INPUT_HASH_OR_IDENTITY_CHANGED'):
                p.frozen_source(reg, root, guard=lambda: None, charge=lambda _: None)

    def test_source_bundle_reuses_ast_closure_and_excludes_runtime_and_secrets(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            names = {'data_loader.py', 'storage_manifest.py', 'loaders/__init__.py',
                'primus/historical_market_data/__init__.py', 'tools/okx_overnight/dr1_release_package.py',
                *[name.replace('.', '/')+'.py' for name in p.TESTS]}
            for name in names:
                path = root/name;path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(('# synthetic never imported: '+name+'\n').encode())
            (root/'.env').write_bytes(b'SYNTHETIC_SECRET_DO_NOT_INCLUDE=not-a-real-secret\n')
            (root/'runtime.sqlite').write_bytes(b'synthetic state')
            raw, reg = p.source_bundle(root)
            self.assertEqual(raw, p.source_bundle(root)[0])
            self.assertEqual(reg['source_zip_sha256'], p.handoff.digest(raw))
            with zipfile.ZipFile(io.BytesIO(raw)) as archive:
                self.assertEqual(set(archive.namelist()), names)
                for name, pin in reg['source_sha256'].items():
                    self.assertEqual(p.handoff.digest(archive.read(name)), pin)
            self.assertEqual(len(reg['reader_sha256']), 4)
            self.assertNotIn(b'SYNTHETIC_SECRET', raw)
            self.assertFalse((root/'shadow').exists())


if __name__ == '__main__':unittest.main()
