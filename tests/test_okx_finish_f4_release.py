"""Generated offline original-catalogue/inode fixtures, never public acceptance."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.numeric_archive import sha
from loaders.okx_snapshot_catalog import select_reference, SnapshotUnavailable
from storage_manifest import read_release_manifest, release_manifest_path, write_release_manifest
from tests.test_storage_manifest import manifest
from tools.okx_overnight import f_finish_f4_release as r

STAMP = '2026-11-17T20:00:00Z'


class CompositionTests(unittest.TestCase):
    def test_container_private_roots_are_not_public_provenance(self):
        for value in ('/output/f4-stage-1/canary','/canonical/crypto/a','/source.zip',
                'read /output/private/input'):
            with self.subTest(value=value),self.assertRaisesRegex(QualificationError,'PRIVATE_HOST_PATH'):
                r.public_json(json.dumps(dict(provenance=value)).encode())
        self.assertEqual(r.public_json(b'{"path":"/api/v5/market/history-candles"}'),
            dict(path='/api/v5/market/history-candles'))

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name); self.storage = self.base/'storage'; self.storage.mkdir()
        self.shadow = self.base/'shadow'; self.shadow.mkdir(); self.charges = []
        self.doc = manifest(contracts=['hmd-loader-v1', *sorted(set(r.CONTRACTS.values()))])
        self.doc['reader_artifact'] = dict(path='reader.whl', sha256='a'*64)
        self.changes = []; self.old = {}
        for dataset, contract in r.CONTRACTS.items():
            identity = 'liquidity' if dataset in {r.RFQ_ID, r.NITRO_ID} else dataset
            old = self.storage/(identity+'-old.json'); old.write_bytes(b'{"generation":1}')
            new = self.shadow/identity/'release.json'; new.parent.mkdir(exist_ok=True)
            new.write_bytes(b'{"generation":2}')
            ref = dict(path=old.name, sha256=sha(old)); self.old[dataset] = ref
            self.doc['datasets'].append(dict(dataset_id=dataset, canonical_schema_version='fixture-v1',
                partition_layout_version='immutable-v1', supported_loader_contract_versions=[contract],
                release_index_reference=ref, source_report_reference=old.name))
            self.changes.append(dict(dataset_id=dataset,
                next_reference=dict(path=str(new.relative_to(self.shadow)), sha256=sha(new))))
        write_release_manifest(self.storage, self.doc)
        self.pin = sha(release_manifest_path(self.storage))

    def stage(self, changes=None, **kwargs):
        return r.stage_catalogues(self.storage, self.shadow, self.base/'scratch',
            self.changes if changes is None else changes, manifest_sha256=self.pin,
            stamp=STAMP, guard=kwargs.get('guard', lambda: None), charge=lambda *args: self.charges.append(args))

    def test_all_six_merge_original_proofs_once_preserve_every_other_field(self):
        projected, changes = self.stage()
        self.assertEqual(sha(release_manifest_path(self.storage)), self.pin)
        self.assertEqual(read_release_manifest(self.storage), self.doc)
        self.assertEqual(projected['updated_at'], STAMP)
        self.assertEqual(projected['datasets'][0], self.doc['datasets'][0])
        for key in set(self.doc)-{'datasets', 'updated_at'}:
            self.assertEqual(projected[key], self.doc[key])
        self.assertEqual(len(changes), 6)
        self.assertEqual(len({c['catalog_reference']['path'] for c in changes}), 6)
        for change in changes:
            dataset = change['dataset_id']; entry = next(v for v in projected['datasets'] if v['dataset_id'] == dataset)
            self.assertEqual(select_reference(self.shadow, entry, contract=r.CONTRACTS[dataset]), change['next_reference'])
            self.assertEqual(select_reference(self.shadow, entry, contract=r.CONTRACTS[dataset],
                snapshot_id=self.old[dataset]['sha256']), self.old[dataset])
            self.assertEqual(change['catalog_evidence']['input_manifest_sha256'], self.pin)
            self.assertFalse(change['catalog_evidence']['consumer_released'])

    def test_partial_venue_advance_keeps_other_five_and_dataset_order(self):
        projected, _ = self.stage([self.changes[1]])
        self.assertEqual([x['dataset_id'] for x in projected['datasets']],
            [x['dataset_id'] for x in self.doc['datasets']])
        for old, new in zip(self.doc['datasets'], projected['datasets']):
            if old['dataset_id'] != r.OHLCV_ID: self.assertEqual(old, new)

    def test_idle_does_not_retimestamp_or_advance(self):
        self.assertEqual(r.compose(self.doc, [], stamp=STAMP), self.doc)

    def test_half_liquidity_or_different_shared_old_new_pointer_refused(self):
        for selected in ([self.changes[-1]], [self.changes[-2]],
                [self.changes[-2], dict(self.changes[-1], next_reference=self.changes[0]['next_reference'])]):
            with self.subTest(selected=selected), self.assertRaisesRegex(QualificationError, 'LIQUIDITY|LOCATOR'):
                self.stage(selected)
        doc = deepcopy(self.doc); doc['datasets'][-1]['release_index_reference'] = self.old[r.OHLCV_ID]
        with self.assertRaisesRegex(QualificationError, 'SHARED_LIQUIDITY'):
            r._changes(doc, self.changes)

    def test_duplicate_unknown_missing_family_and_extra_change_not_allowed(self):
        for changes in ([self.changes[0], self.changes[0]],
                [dict(self.changes[0], dataset_id='okx_nonbook_history_v1')],
                [dict(self.changes[0], contract='fake')]):
            with self.subTest(changes=changes), self.assertRaises(QualificationError): self.stage(changes)
        doc = deepcopy(self.doc); doc['datasets'].pop()
        with self.assertRaisesRegex(QualificationError, 'ALL_SIX'):
            r.compose(doc, [], stamp=STAMP)

    def test_original_manifest_proof_cannot_be_chained_or_rebound_to_drift(self):
        projected, changes = self.stage()
        for altered in (projected, dict(self.doc, reader_artifact=dict(path='other.whl', sha256='b'*64))):
            with self.subTest(altered=altered['reader_artifact']), self.assertRaises(QualificationError):
                r.compose(altered, changes, stamp=STAMP)
        bad = deepcopy(changes); bad[0]['catalog_evidence']['input_manifest_semantic_sha256'] = 'b'*64
        with self.assertRaisesRegex(QualificationError, 'PROOF_MISMATCH'):
            r.compose(self.doc, bad, stamp=STAMP)

    def test_tampered_catalogue_or_new_descriptor_cannot_be_used(self):
        (self.shadow/self.changes[0]['next_reference']['path']).write_bytes(b'{"generation":3}')
        with self.assertRaisesRegex(QualificationError, 'HASH_OR_IDENTITY'):
            self.stage([self.changes[0]])
        self.assertEqual(sha(release_manifest_path(self.storage)), self.pin)

    def test_private_descriptor_is_refused_before_catalogue_link(self):
        change = deepcopy(self.changes[0]); path = self.shadow/change['next_reference']['path']
        path.write_bytes(b'{"private_projection_path":"/mnt/private/capture"}')
        change['next_reference']['sha256'] = sha(path)
        with self.assertRaisesRegex(QualificationError, 'PRIVATE_CONTROL_KEY'): self.stage([change])
        self.assertEqual(sha(release_manifest_path(self.storage)), self.pin)
        self.assertFalse((path.parent/('snapshots-'+change['dataset_id']+'.jsonl')).exists())

    def test_existing_shadow_catalogue_never_overwritten(self):
        path = self.shadow/self.changes[0]['next_reference']['path']
        occupied = path.parent/('snapshots-'+self.changes[0]['dataset_id']+'.jsonl'); occupied.write_bytes(b'keep')
        with self.assertRaisesRegex(QualificationError, 'NEW_SAME_DEVICE'): self.stage([self.changes[0]])
        self.assertEqual(occupied.read_bytes(), b'keep')


class InventoryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name); self.old = self.base/'old'; self.old.mkdir()
        self.new = self.base/'new'; self.new.mkdir(); self.charges = []
        self.inventory = r.Inventory(self.base/'inventory.sqlite', {'old': self.old, 'new': self.new},
            guard=lambda: None, charge=lambda *args: self.charges.append(args))
        self.addCleanup(self.inventory.close)

    def add(self, public='crypto/old.parquet', *, root=None, relative='part.parquet', raw=b'exact', role='payload'):
        root = root or self.old; path = root/relative; path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)
        args = dict(origin='old' if root == self.old else 'new', relative=relative,
            sha256=sha(path), length=len(raw), role=role)
        self.inventory.add(public, **args); return path, args

    def test_old_new_exact_hardlinks_dedupe_no_payload_copy(self):
        old, args = self.add(); self.inventory.add('crypto/old.parquet', **args)
        new, _ = self.add('crypto/new.parquet', root=self.new, raw=b'new exact')
        report = self.inventory.stage(self.base/'shadow')
        self.assertEqual(report['files'], 2); self.assertEqual(report['referenced_bytes'], 14)
        for path, public in ((old, 'old'), (new, 'new')):
            linked = self.base/'shadow/crypto'/(public+'.parquet')
            self.assertEqual(path.stat().st_ino, linked.stat().st_ino)
        self.assertFalse(report['payload_copied']); self.assertFalse(report['consumer_released'])
        with self.assertRaisesRegex(QualificationError, 'INVENTORY_OPEN'):
            self.inventory.add('crypto/old.parquet', **args)

    def test_conflicting_public_path_origin_hash_and_size_stop(self):
        _, args = self.add()
        for change in (dict(origin='new'), dict(sha256='b'*64), dict(length=6), dict(role='index')):
            with self.subTest(change=change), self.assertRaisesRegex(QualificationError, 'CONFLICT'):
                self.inventory.add('crypto/old.parquet', **dict(args, **change))

    def test_escape_sidecar_type_bool_or_unknown_source_stop_before_stage(self):
        _, args = self.add()
        for public in ('../escape', '/escape', '.', 'crypto/part-wal', 'crypto/part.partial'):
            with self.subTest(public=public), self.assertRaises(QualificationError):
                self.inventory.add(public, **args)
        for change in (dict(length=True), dict(length=65*r.MIB), dict(origin='guess'), dict(role='journal')):
            with self.subTest(change=change), self.assertRaises(QualificationError):
                self.inventory.add('crypto/bad', **dict(args, **change))

    def test_symlink_and_source_mutation_hash_fail_without_touching_old_data(self):
        path, args = self.add(); path.write_bytes(b'wrong')
        with self.assertRaisesRegex(QualificationError, 'HASH_OR_IDENTITY'):
            self.inventory.stage(self.base/'shadow')
        self.assertEqual(path.read_bytes(), b'wrong')
        self.assertFalse((self.base/'shadow/crypto/old.parquet').exists())

    def test_inventory_limit_and_existing_shadow_refused(self):
        self.inventory.maximum = 1; _, args = self.add()
        with self.assertRaisesRegex(QualificationError, 'ENTRY_CAP'):
            self.inventory.add('other', **args)
        target = self.base/'shadow'; target.mkdir()
        with self.assertRaisesRegex(QualificationError, 'NEW_SEPARATE'):
            self.inventory.stage(target)

    def test_fixed_original_index_scan_resolves_both_explicit_roots(self):
        old, args = self.add(); new, _ = self.add('crypto/new.parquet', root=self.new, raw=b'new')
        index = self.new/'index.sqlite'
        with sqlite3.connect(index) as db:
            db.execute('CREATE TABLE parts(path TEXT,sha TEXT,bytes INTEGER,rows INTEGER)')
            db.executemany('INSERT INTO parts VALUES (?,?,?,?)', [
                ('crypto/old.parquet', args['sha256'], 5, 2), ('crypto/new.parquet', sha(new), 3, 1)])
        def resolve(name): return ('old' if 'old' in name else 'new', 'part.parquet')
        report = self.inventory.index_parts(dict(relative='index.sqlite', bytes=index.stat().st_size,
            sha256=sha(index)), origin='new', kind='liquidity', resolve=resolve)
        self.assertEqual(report, dict(parts=2, rows=3, payload_bytes=8))
        self.assertEqual(self.inventory.count, 2)

    def test_index_view_or_wal_not_adopted(self):
        index = self.new/'index.sqlite'
        with sqlite3.connect(index) as db:
            db.execute("CREATE VIEW parts AS SELECT 'p' AS path,'s' AS sha,1 AS bytes,1 AS rows")
        ref = dict(relative='index.sqlite', bytes=index.stat().st_size, sha256=sha(index))
        with self.assertRaisesRegex(QualificationError, 'NOT_VIEW'):
            self.inventory.index_parts(ref, origin='new', kind='venue', resolve=lambda p: ('new', p))
        Path(str(index)+'-wal').write_bytes(b'retained')
        with self.assertRaisesRegex(QualificationError, 'CLOSED_IMMUTABLE'):
            self.inventory.index_parts(ref, origin='new', kind='venue', resolve=lambda p: ('new', p))

    def test_public_proof_private_paths_fail_and_api_relative_paths_allowed(self):
        for body in ({'private_projection_path': 'ignored'}, {'nested': ['/home/bobby/secret']},
                {'error': 'source=/mnt/private/part'}, {'url': 'file:///tmp/secret'}):
            with self.subTest(body=body), self.assertRaisesRegex(QualificationError, 'PRIVATE_'):
                r.public_json(json.dumps(body).encode())
        body = dict(endpoint='/api/v5/market/history-trades', path='crypto/okx/part.parquet')
        self.assertEqual(r.public_json(json.dumps(body).encode()), body)

    def test_private_proof_file_never_linked(self):
        self.add('crypto/proof.json', relative='proof.json', raw=b'{"path":"/srv/private"}', role='proof')
        with self.assertRaisesRegex(QualificationError, 'PRIVATE_HOST_PATH'):
            self.inventory.stage(self.base/'shadow')
        self.assertFalse((self.base/'shadow/crypto/proof.json').exists())

    def test_private_candidate_boolean_marker_is_not_a_control_path(self):
        body=dict(private_candidate_not_released=True,consumer_released=False)
        self.assertEqual(r.public_json(json.dumps(body).encode()),body)

    def test_failed_partial_inventory_is_retained_on_close(self):
        _, args = self.add()
        with self.assertRaisesRegex(QualificationError, 'CONFLICT'):
            self.inventory.add('crypto/old.parquet', **dict(args, sha256='b'*64))
        self.inventory.close()
        with sqlite3.connect(self.inventory.path) as db:
            self.assertEqual(db.execute('SELECT public,sha FROM files').fetchall(),
                [('crypto/old.parquet', args['sha256'])])


if __name__ == '__main__': unittest.main()
