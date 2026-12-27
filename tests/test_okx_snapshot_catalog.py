"""Offline retained-snapshot fixtures; never real publication/qualification."""
import base64
import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.snapshot_catalog import stage_catalog, project_advance
from loaders.okx_snapshot_catalog import (FORMAT, MAX_BYTES, MAX_ENTRIES, MAX_LINE,
    SnapshotUnavailable, descriptor, header, reference, scan_catalog, select_reference)
from storage_manifest import read_release_manifest, release_manifest_path, write_release_manifest
from tests import test_storage_manifest as mf
from tests import test_okx_history_storage as hf
from tests import test_okx_public_replay as bf
from tests import test_okx_derivative_books as df
from tests.liquidity_pilot import test_public_snapshot as lf

DATASET, CONTRACT = 'okx_fixture', 'hmd-okx-fixture-v1'


def advance_fixture(root, dataset, contract, new_path):
    """PRIVATE fixture storage only; retain payloads, project exact one entry."""
    previous = read_release_manifest(root)
    old = next(d['release_index_reference'] for d in previous['datasets'] if d['dataset_id'] == dataset)
    new = dict(path=str(new_path.relative_to(root)), sha256=sha(new_path))
    with tempfile.TemporaryDirectory() as folder:
        output = Path(folder)/'private-stage'
        report = stage_catalog(root, output, manifest_sha256=sha(release_manifest_path(root)),
            dataset_id=dataset, contract=contract, expected_current_sha256=old['sha256'],
            next_reference=new, guard=lambda:None)
        relative = 'catalog-'+report['sha256']+'.jsonl'
        (root/relative).write_bytes((output/report['path']).read_bytes())
    ref = dict(path=relative, **{k:report[k] for k in ('sha256','bytes','entries','format')})
    candidate = project_advance(previous, dataset_id=dataset, contract=contract,
        expected_current_sha256=old['sha256'], next_reference=new,
        catalog_reference=ref, catalog_evidence=report, stamp='2026-11-12T05:00:00Z')
    write_release_manifest(root,candidate)
    return old,new,report,ref


class CatalogTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.base = Path(self.tmp.name);self.root = self.base/'storage';self.root.mkdir()
        atomic_json(self.root/'old.json',dict(generation=1))
        atomic_json(self.root/'new.json',dict(generation=2))
        self.old = dict(path='old.json',sha256=sha(self.root/'old.json'))
        self.new = dict(path='new.json',sha256=sha(self.root/'new.json'))
        self.doc = mf.manifest(contracts=['hmd-loader-v1',CONTRACT])
        self.doc['reader_artifact'] = dict(path='wheel.whl',sha256='a'*64)
        self.doc['datasets'].append(dict(dataset_id=DATASET,canonical_schema_version='fixture-v1',
            partition_layout_version='immutable-v1',supported_loader_contract_versions=[CONTRACT],
            source_report_reference='old.json',release_index_reference=self.old))
        write_release_manifest(self.root,self.doc)

    def stage(self, **changes):
        kw = dict(manifest_sha256=sha(release_manifest_path(self.root)),dataset_id=DATASET,
            contract=CONTRACT,expected_current_sha256=self.old['sha256'],next_reference=self.new,guard=lambda:None)
        kw.update(changes)
        return stage_catalog(self.root,self.base/'stage',**kw)

    def entry(self):
        return read_release_manifest(self.root)['datasets'][-1]

    def raw_catalog(self, raw, *, entries=2):
        path = self.root/'catalog.jsonl';path.write_bytes(raw)
        return dict(path=path.name,sha256=sha(path),bytes=len(raw),entries=entries,format=FORMAT)

    def body(self, rows=None, *, head=None):
        rows = sorted(rows or [self.old,self.new],key=lambda x:x['sha256'])
        return b''.join(json.dumps(x,separators=(',',':')).encode()+b'\n'
                        for x in [head or header(DATASET,CONTRACT),*rows])

    def test_bootstrap_preserves_old_and_current_and_all_unrelated_fields(self):
        before = copy.deepcopy(self.doc);manifest_sha = sha(release_manifest_path(self.root))
        old,new,report,ref = advance_fixture(self.root,DATASET,CONTRACT,self.root/'new.json')
        current = read_release_manifest(self.root);entry = self.entry()
        self.assertEqual(select_reference(self.root,entry,contract=CONTRACT),new)
        self.assertEqual(select_reference(self.root,entry,contract=CONTRACT,snapshot_id=old['sha256']),old)
        for k in ('git','build','storage','reader_artifact','created_at'):
            self.assertEqual(current[k],before[k])
        self.assertEqual(current['datasets'][:-1],before['datasets'][:-1])
        self.assertEqual(report['input_manifest_sha256'],manifest_sha)
        self.assertFalse(report['consumer_released']);self.assertFalse(report['canonical_manifest_changed'])
        self.assertEqual(ref['entries'],2)
        self.assertTrue((self.root/old['path']).exists())

    def test_second_advance_retains_every_identity_and_old_catalog_unchanged(self):
        old,_,_,ref = advance_fixture(self.root,DATASET,CONTRACT,self.root/'new.json')
        atomic_json(self.root/'third.json',dict(generation=3))
        middle,new,report,_ = advance_fixture(self.root,DATASET,CONTRACT,self.root/'third.json')
        self.assertEqual(report['entries'],3)
        self.assertEqual(sha(self.root/ref['path']),ref['sha256'])
        for item in (old,middle,new):
            self.assertEqual(select_reference(self.root,self.entry(),contract=CONTRACT,
                snapshot_id=item['sha256']),item)

    def test_current_legacy_read_unchanged_no_catalog_required(self):
        for pin in (None,self.old['sha256']):
            self.assertEqual(select_reference(self.root,self.entry(),contract=CONTRACT,snapshot_id=pin),self.old)
        for pin in ('0'*64,'../private',True):
            with self.subTest(pin=pin),self.assertRaises(SnapshotUnavailable):
                select_reference(self.root,self.entry(),contract=CONTRACT,snapshot_id=pin)

    def test_unknown_snapshot_never_guesses_existing_path(self):
        advance_fixture(self.root,DATASET,CONTRACT,self.root/'new.json')
        atomic_json(self.root/'unregistered.json',dict(generation='private'))
        with self.assertRaisesRegex(SnapshotUnavailable,'NOT_RETAINED'):
            select_reference(self.root,self.entry(),contract=CONTRACT,
                             snapshot_id=sha(self.root/'unregistered.json'))

    def test_staging_alone_does_not_modify_manifest_or_bundles(self):
        before = sha(release_manifest_path(self.root));report = self.stage()
        self.assertEqual(sha(release_manifest_path(self.root)),before)
        self.assertEqual(sha(self.root/'old.json'),self.old['sha256'])
        self.assertEqual(report['status'],'PRIVATE_CATALOG_ONLY_NOT_DATA_ACCEPTANCE')
        self.assertEqual(report['network_requests'],0);self.assertEqual(report['raw_deleted'],0)
        with self.assertRaisesRegex(QualificationError,'PRIVATE_NEW'):
            self.stage()

    def test_stale_manifest_expected_pointer_and_canonical_output_refused(self):
        for changes in (dict(manifest_sha256='0'*64),dict(expected_current_sha256='0'*64),
                        dict(next_reference=self.old),dict(contract='wrong')):
            with self.subTest(changes=changes),self.assertRaises(QualificationError):
                self.stage(**changes)
        with self.assertRaisesRegex(QualificationError,'PRIVATE_NEW'):
            stage_catalog(self.root,self.root/'forbidden',manifest_sha256=sha(release_manifest_path(self.root)),
                dataset_id=DATASET,contract=CONTRACT,expected_current_sha256=self.old['sha256'],
                next_reference=self.new,guard=lambda:None)
        self.assertFalse((self.root/'forbidden').exists())

    def test_projection_binds_entire_manifest_and_descriptor_not_just_pointer(self):
        report = self.stage()
        ref = dict(path='public/catalog.jsonl',**{k:report[k] for k in ('sha256','bytes','entries','format')})
        args = dict(dataset_id=DATASET,contract=CONTRACT,expected_current_sha256=self.old['sha256'],
            next_reference=self.new,catalog_reference=ref,catalog_evidence=report,stamp='2026-11-12T05:00:00Z')
        drift = copy.deepcopy(self.doc);drift['datasets'][0]['source_report_reference']='other'
        with self.assertRaisesRegex(QualificationError,'PROOF_MISMATCH'):project_advance(drift,**args)
        for changed in (dict(bytes=True),dict(entries=MAX_ENTRIES+1),dict(format='other'),dict(extra=1)):
            with self.subTest(changed=changed),self.assertRaises(SnapshotUnavailable):
                project_advance(self.doc,**dict(args,catalog_reference=dict(ref,**changed)))

    def test_identity_path_reuse_and_rollback_refused(self):
        advance_fixture(self.root,DATASET,CONTRACT,self.root/'new.json')
        args = dict(manifest_sha256=sha(release_manifest_path(self.root)),dataset_id=DATASET,contract=CONTRACT,
            expected_current_sha256=self.new['sha256'],guard=lambda:None)
        for i,new in enumerate((self.old,dict(path=self.old['path'],sha256='0'*64),
                                dict(path='alternate.json',sha256=self.old['sha256']))):
            with self.subTest(new=new),self.assertRaisesRegex(QualificationError,'REACTIVATION_OR_PATH_REUSE'):
                stage_catalog(self.root,self.base/f'reject{i}',next_reference=new,**args)

    def test_hash_wrong_header_duplicate_key_order_eof_and_limits_fail_closed(self):
        rows = sorted([self.old,self.new],key=lambda x:x['sha256'])
        bad = [self.body(head=header('other',CONTRACT)),self.body(head=header(DATASET,'other')),
            self.body(head=dict(header(DATASET,CONTRACT),schema_version=True)),
            self.body(rows=[rows[0],rows[0]]),
            self.body().split(b'\n',1)[0]+b'\n'+json.dumps(rows[1]).encode()+b'\n'+json.dumps(rows[0]).encode()+b'\n',
            self.body()[:-1],self.body()+b'{}\n',b' '*MAX_LINE+b'\n',
            self.body().replace(b'"schema_version":1',b'"schema_version":1,"schema_version":1')]
        for raw in bad:
            with self.subTest(raw=raw[:90]),self.assertRaises(SnapshotUnavailable):
                scan_catalog(self.root,self.raw_catalog(raw),dataset_id=DATASET,contract=CONTRACT)
        ref = self.raw_catalog(self.body())
        for changed in (dict(sha256='0'*64),dict(bytes=ref['bytes']+1),dict(entries=1),
                        dict(bytes=MAX_BYTES+1),dict(path='../private.jsonl')):
            with self.subTest(changed=changed),self.assertRaises(SnapshotUnavailable):
                scan_catalog(self.root,dict(ref,**changed),dataset_id=DATASET,contract=CONTRACT)

    def test_match_never_returns_before_tail_integrity_check(self):
        ref = self.raw_catalog(self.body()+b'BAD TAIL\n')
        entry = dict(self.entry(),release_index_reference=self.new,snapshot_catalog_reference=ref)
        with self.assertRaises(SnapshotUnavailable):
            select_reference(self.root,entry,contract=CONTRACT,snapshot_id=self.old['sha256'])

    def test_missing_current_and_symlink_missing_file_or_mutation_reject(self):
        ref = self.raw_catalog(self.body(rows=[self.old]),entries=1)
        entry = dict(self.entry(),release_index_reference=self.new,snapshot_catalog_reference=ref)
        with self.assertRaisesRegex(SnapshotUnavailable,'MISSING_CURRENT'):
            select_reference(self.root,entry,contract=CONTRACT,snapshot_id=self.old['sha256'])
        (self.root/'link.jsonl').symlink_to(self.root/ref['path'])
        for path in ('link.jsonl','missing.jsonl'):
            with self.subTest(path=path),self.assertRaises(SnapshotUnavailable):
                scan_catalog(self.root,dict(ref,path=path),dataset_id=DATASET,contract=CONTRACT)
        def mutate(_):
            (self.root/ref['path']).write_bytes((self.root/ref['path']).read_bytes()+b' ')
        with self.assertRaises(SnapshotUnavailable):
            scan_catalog(self.root,ref,dataset_id=DATASET,contract=CONTRACT,visit=mutate)

    def test_guard_interruption_retains_partial_and_no_success(self):
        calls=[]
        def guard():
            calls.append(True)
            if len(calls)==2:raise RuntimeError('FIXTURE_STOP')
        before = sha(release_manifest_path(self.root))
        with self.assertRaisesRegex(RuntimeError,'FIXTURE_STOP'):self.stage(guard=guard)
        self.assertTrue((self.base/'stage/catalogue.sqlite').exists())
        self.assertEqual(sha(release_manifest_path(self.root)),before)

    def test_streamed_catalog_uses_bounded_lines_and_no_history_dictionary(self):
        rows = [dict(path=f'snapshot/{i}.json',sha256=f'{i:064x}') for i in range(4096)]
        ref = self.raw_catalog(self.body(rows=rows),entries=len(rows));seen=[]
        with patch('loaders.okx_snapshot_catalog.json.load',side_effect=AssertionError('no eager JSON')):
            result = scan_catalog(self.root,ref,dataset_id=DATASET,contract=CONTRACT,
                                  visit=lambda _:seen.append(True))
        self.assertEqual(result['entries'],4096);self.assertEqual(len(seen),4096)

    def test_reference_escape_types_and_extra_descriptor_fields_reject(self):
        for value in (None,dict(self.old,path='/tmp/a'),dict(self.old,path='a/../b'),
                      dict(self.old,path='a//b'),dict(self.old,path='a\\b'),dict(self.old,extra=1),
                      dict(self.old,sha256=True),dict(self.old,path='a\nb')):
            with self.subTest(value=value),self.assertRaises(SnapshotUnavailable):reference(value)
        with self.assertRaises(SnapshotUnavailable):descriptor(dict(path='x',sha256='0'*64,bytes=1,entries=True,format=FORMAT))


class ReaderPinTests(unittest.TestCase):
    def fixture(self, kind):
        fixture = kind();fixture.setUp();self.addCleanup(fixture.doCleanups)
        return fixture

    def next_bundle(self, root, old_path):
        body = json.loads(old_path.read_bytes());body['fixture_generation']=2
        path = root/'next-bundle.json';atomic_json(path,body)
        return path

    def test_numeric_history_old_pin_reads_exact_values_after_current_advance(self):
        from loaders.okx_history import CONTRACT,DATASET_ID,OkxBorrowRates,resolve
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder);fixture = hf.HistoryStorageTests();fixture.setup_storage(root)
            reader = OkxBorrowRates(storage_root=root);before = reader.load(**fixture.request())
            old,new,_,_ = advance_fixture(root,DATASET_ID,CONTRACT,self.next_bundle(root,root/'bundle.json'))
            pinned = reader.load(**dict(fixture.request(),snapshot_id=old['sha256']))
            self.assertEqual(before.to_dict('records'),pinned.to_dict('records'))
            self.assertEqual(resolve(root)[1],new['sha256'])
            self.assertEqual(before.to_dict('records'),reader.load(**fixture.request()).to_dict('records'))

    def check_book_cursor(self, fixture, dataset):
        from loaders.okx_replay import CONTRACT,HistoricalOrderBook
        from loaders.okx_archive import OkxArchiveError
        root = fixture.root;request = fixture.request
        with HistoricalOrderBook(storage_root=root).open_replay(**request,target_bytes=1024) as session:
            whole = [r for batch in session.iter_batches() for r in batch.to_pylist()]
        with HistoricalOrderBook(storage_root=root).open_replay(**request,target_bytes=1024) as session:
            iterator = session.iter_batches();first = next(iterator).to_pylist();token = session.continuation;iterator.close()
        old,_,_,_ = advance_fixture(root,dataset,CONTRACT,self.next_bundle(root,root/'bundle.json'))
        with HistoricalOrderBook(storage_root=root).open_replay(**dict(request,snapshot_id=old['sha256']),
                                                               target_bytes=1024,after=token) as session:
            tail = [r for batch in session.iter_batches() for r in batch.to_pylist()]
        self.assertEqual(first+tail,whole)
        with self.assertRaises(OkxArchiveError):
            with HistoricalOrderBook(storage_root=root).open_replay(**request,after=token) as session:
                list(session.iter_batches())

    def test_core_book_old_cursor_reopens_after_manifest_advance(self):
        from loaders.okx_replay import DATASET_ID
        self.check_book_cursor(self.fixture(bf.PublicReplayTests),DATASET_ID)

    def test_native_option_old_cursor_reopens_after_manifest_advance(self):
        from loaders.okx_derivative_books import DATASET_ID
        self.check_book_cursor(self.fixture(df.DerivativeTests),DATASET_ID)

    def test_native_source_profile_gate_not_bypassed_by_authorized_catalog(self):
        from loaders.okx_derivative_books import DATASET_ID
        from loaders.okx_replay import CONTRACT,HistoricalOrderBook,BookReplayUnavailable
        fixture = self.fixture(df.DerivativeTests)
        path = self.next_bundle(fixture.root,fixture.root/'bundle.json')
        bad = json.loads(path.read_bytes());bad['profile']['native_quantity_unit']='ETH';atomic_json(path,bad)
        _,new,_,_ = advance_fixture(fixture.root,DATASET_ID,CONTRACT,path)
        with self.assertRaisesRegex(BookReplayUnavailable,'PROFILE_NOT_ACCEPTED'):
            HistoricalOrderBook(storage_root=fixture.root).open_replay(**dict(fixture.request,snapshot_id=new['sha256']))

    def test_liquidity_pin_keeps_label_and_binds_cursor_to_descriptor_sha(self):
        from loaders.okx_liquidity import CONTRACT,RFQ_ID,HistoricalRfqExecutions
        fixture = self.fixture(lf.PublicSnapshotTests)
        fixture.save([fixture.row('a',200),fixture.row('b',300)])
        _,old_reader = fixture.build();first = fixture.query(old_reader,max_rows=1)
        old,_,_,_ = advance_fixture(fixture.shadow,RFQ_ID,CONTRACT,
            self.next_bundle(fixture.shadow,fixture.shadow/fixture.prefix/'release.json'))
        pinned = HistoricalRfqExecutions(storage_root=fixture.shadow,release_snapshot_sha256=old['sha256'])
        tail = fixture.query(pinned,cursor=first['cursor'])
        self.assertEqual(tail['table'].column('record_id').to_pylist(),['b'])
        self.assertEqual(pinned.snapshot,old_reader.snapshot)
        self.assertEqual(pinned.release_snapshot_sha256,old['sha256'])
        with self.assertRaisesRegex(ValueError,'another query/snapshot'):
            fixture.query(HistoricalRfqExecutions(storage_root=fixture.shadow),cursor=first['cursor'])

    def test_legacy_liquidity_token_is_not_reinterpreted_as_new_cursor(self):
        fixture = self.fixture(lf.PublicSnapshotTests)
        fixture.save([fixture.row('a',200),fixture.row('b',300)])
        _,reader = fixture.build();page = fixture.query(reader,max_rows=1)
        state = json.loads(base64.urlsafe_b64decode(page['cursor']));self.assertEqual(state['v'],2)
        state['v'] = 1
        legacy = base64.urlsafe_b64encode(json.dumps(state).encode()).decode()
        with self.assertRaisesRegex(ValueError,'another query/snapshot'):
            fixture.query(reader,cursor=legacy)


if __name__ == '__main__':unittest.main()
