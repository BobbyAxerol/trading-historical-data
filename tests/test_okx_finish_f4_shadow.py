"""Generated metadata/files ONLY, explicitly NOT native/source acceptance."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.numeric_archive import sha
from collectors.okx.venue_journal import encoded
from storage_manifest import read_release_manifest, release_manifest_path, write_release_manifest
from tests.test_storage_manifest import manifest
from tools.okx_overnight import f_finish_f4_release as r, f_finish_f4_shadow as s

CYCLE = 'c'*64


class ShadowAssemblyTests(unittest.TestCase):
    def test_real_container_namespace_derived_only_from_original_stage_mount(self):
        for stage in (1,2,3,4):
            for mode in ('canary','scheduled'):
                relative=f'f4-stage-{stage}/{mode}'
                self.assertEqual(s.reported_folder(Path(s.CONTROL)/relative),Path('/output')/relative)
        self.assertEqual(s.reported_folder(Path('/tmp/generated/worker')),Path('/tmp/generated/worker'))
        for relative in ('','f4-stage-0/canary','f4-stage-5/scheduled','f4-stage-1/fixtures',
                'f4-stage-1/canary/cycle','f4-prep22/worker'):
            with self.subTest(relative=relative),self.assertRaisesRegex(QualificationError,'SESSION_MOUNT'):
                s.reported_folder(Path(s.CONTROL)/relative)
        with self.assertRaises(QualificationError):s.reported_folder(Path('relative-worker'))

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name); self.storage = self.base/'canonical'; self.folder = self.base/'worker'
        self.work = self.base/'work'
        for path in (self.storage, self.folder, self.work): path.mkdir()
        self.doc = manifest(contracts=['hmd-loader-v1', *sorted(set(r.CONTRACTS.values()))])
        self.refs = {}; self.bodies = {}; self.oldparts = {}; self.charges = []
        for dataset, contract in r.CONTRACTS.items():
            family = 'liquidity' if dataset in {r.RFQ_ID, r.NITRO_ID} else dataset
            prefix = 'crypto/okx/'+family+'/snapshot=old'
            part = self.file(self.storage, prefix+'/old.parquet', b'EXPLICIT_MODELED_NOT_PARQUET')
            self.oldparts[dataset] = part
            if dataset == s.CORE:
                body = dict(contract=contract, series=[dict(parts=[part])])
                name = prefix+'/bundle.json'
            else:
                index = self.index(self.storage, prefix+'/index.sqlite', [part])
                body = dict(contract=contract, index=index)
                if dataset in {r.RFQ_ID, r.NITRO_ID}:
                    body['coverage_catalogue_reference'] = self.file(self.storage, prefix+'/coverage.jsonl', b'{}\n')
                name = prefix+'/release.json'
            ref = self.file(self.storage, name, encoded(body)); self.refs[dataset] = ref; self.bodies[dataset] = body
            self.doc['datasets'].append(dict(dataset_id=dataset, canonical_schema_version='MODELED_FIXTURE_ONLY',
                partition_layout_version='MODELED_NOT_NATIVE', supported_loader_contract_versions=[contract],
                release_index_reference={k: ref[k] for k in ('path', 'sha256')}, source_report_reference=name))
        write_release_manifest(self.storage, self.doc); self.pin = sha(release_manifest_path(self.storage))
        self.result = dict(status='F4_SIX_FAMILY_PRIVATE_CYCLE_REQUIRES_HOST_ACCEPTANCE', cycle=CYCLE,
            mode='canary', registration_sha256='a'*64, source_zip_sha256='b'*64,
            consumer_released=False, accepted_frontier_advanced=False, commissioned=False,
            venue=[], core=dict(bundle=None, changes=[]), liquidity=dict(new_rows=0))

    def file(self, root, name, raw):
        path = root/name; path.parent.mkdir(parents=True, exist_ok=True); path.write_bytes(raw)
        return dict(path=name, sha256=sha(path), bytes=len(raw), rows=1)

    def index(self, root, name, parts):
        path = root/name; path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            with sqlite3.connect(path) as db:
                db.execute('CREATE TABLE parts(path TEXT,sha TEXT,bytes INTEGER,rows INTEGER)')
                db.executemany('INSERT INTO parts VALUES(?,?,?,?)',
                    [(p['path'], p['sha256'], p['bytes'], p['rows']) for p in parts])
        return dict(path=name, sha256=sha(path), bytes=path.stat().st_size)

    def ref(self, public, relative, body):
        physical = self.file(self.folder, relative, encoded(body))
        return dict(path=public, sha256=physical['sha256'])

    def add_changes(self):
        for dataset in (r.OHLCV_ID, r.METRICS_ID, r.DAILY_ID):
            family = 'metrics' if dataset == r.METRICS_ID else 'ohlcv'
            prefix = f'crypto/okx/{family}/dataset={dataset}/snapshot=f4-{CYCLE}'
            tail = self.file(self.folder, 'candidate/'+prefix+'/tail/part.parquet', b'NEW_MODELED_TAIL')
            tail['path'] = prefix+'/tail/part.parquet'
            index = self.index(self.folder, 'candidate/'+prefix+'/index.sqlite', [self.oldparts[dataset], tail])
            index['path'] = prefix+'/index.sqlite'
            proof = self.ref(prefix+'/incremental-source.json', 'candidate/'+prefix+'/incremental-source.json',
                dict(groups=[dict(feature_provenance_reference=None)], consumer_released=False))
            body = dict(contract=r.CONTRACTS[dataset], index=index, incremental_source_reference=proof)
            descriptor = self.ref(prefix+'/release.json', 'candidate/'+prefix+'/release.json', body)
            self.result['venue'].append(dict(dataset_id=dataset, descriptor=descriptor,
                index=dict(index=index, prior_snapshot_sha256=self.refs[dataset]['sha256'])))
        prefix = f'crypto/okx/core_history/version=v1/snapshot=f4-{CYCLE}'
        tail = self.file(self.folder, 'cycle/core-delta-3/new.parquet', b'NEW_CORE_MODELED')
        tail['path'] = prefix+'/tail-3/new.parquet'
        proof = self.ref(prefix+'/incremental-source.json', 'cycle/core-bundle/incremental-source.json',
            dict(changes=[dict(retained_capture_evidence_sha256='e'*64)]))
        body = dict(contract=r.CORE_CONTRACT, series=[dict(parts=[self.oldparts[s.CORE], tail])],
            incremental_source_reference=proof)
        descriptor = self.ref(prefix+'/bundle.json', 'cycle/core-bundle/bundle.json', body)
        self.result['core'] = dict(bundle=dict(descriptor=descriptor,
            predecessor_bundle_sha256=self.refs[s.CORE]['sha256']),
            private_metadata_path=str(self.folder/'cycle/core-bundle'),
            changes=[dict(new_rows=1, public_prefix=prefix+'/tail-3',
                private_projection_path=str(self.folder/'cycle/core-delta-3'))])
        prefix = f'crypto/okx/liquidity/version=v1/snapshot=f4-{CYCLE}'
        delta = self.file(self.folder, 'cycle/liquidity-candidate/delta-shadow/'+prefix+'/delta/new.parquet', b'NEW_LIQ_MODELED')
        delta['path'] = prefix+'/delta/new.parquet'
        index = self.index(self.folder, 'cycle/liquidity-candidate/union/locator.sqlite', [self.oldparts[r.RFQ_ID], delta])
        index['path'] = prefix+'/locator.sqlite'
        coverage = self.file(self.folder, 'cycle/liquidity-candidate/union/coverage.jsonl', b'{}\n')
        coverage['path'] = prefix+'/coverage.jsonl'
        proof = self.ref(prefix+'/source-audit.json', 'cycle/liquidity-candidate/union/source-audit.json',
            dict(consumer_released=False))
        body = dict(contract=r.LIQUIDITY_CONTRACT, index=index, coverage_catalogue_reference=coverage,
            predecessor_descriptor_sha256=self.refs[r.NITRO_ID]['sha256'], incremental_source_reference=proof)
        self.ref(prefix+'/release.json', 'cycle/liquidity-candidate/union/release.json', body)
        self.result['liquidity'] = dict(new_rows=1, descriptor=body,
            private_union_path=str(self.folder/'cycle/liquidity-candidate/union'),
            private_delta_shadow=str(self.folder/'cycle/liquidity-candidate/delta-shadow'))

    def assembly(self, *, pin=None):
        path = self.folder/'result.json'; path.write_bytes(encoded(self.result))
        assembly = s.Assembly(self.storage, self.folder, self.work, cycle=CYCLE,
            manifest_sha256=self.pin, result_sha256=pin or sha(path), registration_sha256='a'*64,
            source_zip_sha256='b'*64, guard=lambda: None, charge=lambda *args: self.charges.append(args))
        self.addCleanup(assembly.close); return assembly

    def test_original_qualification_proof_is_pinned_and_retained_in_shadow(self):
        proof=self.file(self.storage,'crypto/okx/core/qualification.json',
            encoded(dict(status='Q_EXACT_ALL_ROW_PUBLIC_REFERENCE_PASS',fresh_exact_all_row_readback=True)))
        body=dict(self.bodies[s.CORE],qualification_reference={k:proof[k] for k in ('path','sha256')})
        descriptor=self.file(self.storage,self.refs[s.CORE]['path'],encoded(body))
        for entry in self.doc['datasets']:
            if entry['dataset_id']==s.CORE:
                entry['release_index_reference']={k:descriptor[k] for k in ('path','sha256')}
        write_release_manifest(self.storage,self.doc);self.pin=sha(release_manifest_path(self.storage))
        assembly=self.assembly();assembly.register()
        row=assembly.inventory.db.execute('SELECT sha,bytes,role FROM files WHERE public=?',
            (proof['path'],)).fetchone()
        self.assertEqual(row,(proof['sha256'],proof['bytes'],'proof'))
        output=self.base/'qualification-shadow';assembly.inventory.stage(output)
        self.assertEqual(sha(output/proof['path']),proof['sha256'])
        self.assertEqual((output/proof['path']).stat().st_ino,(self.storage/proof['path']).stat().st_ino)

    def test_all_idle_stages_same_manifest_all_six_old_sources_no_frontier(self):
        assembly = self.assembly(); self.assertEqual(assembly.register(), [])
        report = assembly.stage(self.base/'shadow', stamp='2026-11-17T20:00:00Z')
        self.assertEqual(read_release_manifest(self.base/'shadow'), self.doc)
        self.assertEqual(sha(release_manifest_path(self.storage)), self.pin)
        self.assertFalse(report['native_reader_tested']); self.assertFalse(report['actual_users_tested'])

    def test_all_six_fixed_layouts_old_new_inodes_and_shared_locator(self):
        self.add_changes(); assembly = self.assembly(); changes = assembly.register()
        self.assertEqual({c['dataset_id'] for c in changes}, set(r.CONTRACTS))
        report = assembly.stage(self.base/'shadow', stamp='2026-11-17T20:00:00Z')
        self.assertEqual(len(report['catalogues']), 6); self.assertFalse(report['consumer_released'])
        doc = read_release_manifest(self.base/'shadow'); pointers = {d['dataset_id']: d.get('release_index_reference') for d in doc['datasets']}
        self.assertEqual(pointers[r.RFQ_ID], pointers[r.NITRO_ID])
        for dataset, part in self.oldparts.items():
            self.assertEqual((self.storage/part['path']).stat().st_ino,
                (self.base/'shadow'/part['path']).stat().st_ino)
        for c in changes: self.assertTrue((self.base/'shadow'/c['next_reference']['path']).is_file())
        self.assertEqual(sha(release_manifest_path(self.storage)), self.pin)

    def test_result_pin_registration_or_green_claim_refused(self):
        for key, value in (('registration_sha256', 'f'*64), ('source_zip_sha256', 'f'*64),
                ('cycle', 'f'*64), ('consumer_released', True), ('mode', 'fixtures')):
            original = self.result[key]; self.result[key] = value
            with self.subTest(key=key), self.assertRaises(QualificationError): self.assembly()
            self.result[key] = original

    def test_supplied_private_core_or_liquidity_paths_cannot_override_layout(self):
        self.add_changes()
        for family, key in (('core', 'private_metadata_path'), ('liquidity', 'private_union_path')):
            original = self.result[family][key]; self.result[family][key] = '/tmp/not-owned'
            with self.subTest(family=family), self.assertRaisesRegex(QualificationError, 'LOCATION'):
                self.assembly().register()
            self.result[family][key] = original
            # A failed inventory is retained; the next modeled case gets NEW work.
            self.work = self.base/('work-'+family); self.work.mkdir()

    def test_unknown_new_prefix_never_falls_back_to_canonical(self):
        assembly = self.assembly()
        with self.assertRaisesRegex(QualificationError, 'NO_UNKNOWN_NEW'):
            assembly.route('crypto/okx/core_history/snapshot=f4-'+CYCLE+'/unknown.parquet')

    def test_duplicate_venue_unbundled_delta_and_wrong_tail_number_refused(self):
        self.add_changes(); baseline = deepcopy(self.result)
        bad = []
        duplicate = deepcopy(baseline); duplicate['venue'].append(duplicate['venue'][0]); bad.append(duplicate)
        unbundled = deepcopy(baseline); unbundled['core']['bundle'] = None; bad.append(unbundled)
        wrong = deepcopy(baseline); wrong['core']['changes'][0]['public_prefix'] += '-escape'; bad.append(wrong)
        for i, value in enumerate(bad):
            self.result = value
            with self.subTest(i=i), self.assertRaises(QualificationError): self.assembly().register()
            self.work = self.base/f'work-bad-{i}'; self.work.mkdir()

    def test_manifest_drift_stops_before_any_shadow_and_repeat_registration_refused(self):
        assembly = self.assembly(); assembly.register()
        with self.assertRaisesRegex(QualificationError, 'REGISTER_ONCE'): assembly.register()
        doc = deepcopy(self.doc); doc['environment_id'] = 'drift'; write_release_manifest(self.storage, doc)
        with self.assertRaisesRegex(QualificationError, 'HASH_OR_IDENTITY|CHANGED'):
            assembly.stage(self.base/'shadow', stamp='2026-11-17T20:00:00Z')
        self.assertFalse((self.base/'shadow').exists())

    def test_tampered_new_tail_stops_hash_no_release_or_copy(self):
        self.add_changes(); assembly = self.assembly(); assembly.register()
        relative = 'cycle/core-delta-3/new.parquet'; (self.folder/relative).write_bytes(b'wrong same size')
        with self.assertRaises(QualificationError): assembly.stage(self.base/'shadow', stamp='2026-11-17T20:00:00Z')
        self.assertEqual(sha(release_manifest_path(self.storage)), self.pin)


if __name__ == '__main__': unittest.main()
