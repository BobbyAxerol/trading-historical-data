"""H10-A synthetic-only release preparation. Never proves real month coverage."""
import copy
from contextlib import redirect_stdout
import datetime as dt
import hashlib
import io
import json
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.derivative_batch import candidate_bundle, digest_json, normalize_day
from collectors.okx.derivative_qualification import public_smokes
from collectors.okx.derivative_release import (
    LIMITATIONS, MAX_DOCUMENT, ReleaseReadinessError, additive_manifest, plan_release, readiness,
    document_pins, public_document, _body,
)
from collectors.okx.numeric_archive import atomic_json, sha
from loaders.okx_derivative_books import DATASET_ID, DerivativeBookReader, resolve_bundle
from loaders.okx_archive import OkxArchiveError
from loaders.okx_replay import CONTRACT, HistoricalDataCoverage, HistoricalOrderBook
from storage_manifest import StorageCompatibilityError, write_release_manifest
from tests import test_okx_derivative_batch as batch_tests
from tests.test_storage_manifest import manifest


class ReleasePreparationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        root = Path(cls.tmp.name)
        cls.batch = root/'batch'
        (cls.batch/'days').mkdir(parents=True)
        cls.previous = manifest(contracts=['hmd-loader-v1', CONTRACT])
        cls.previous['datasets'].append(dict(dataset_id='okx_orderbook_v1',
            canonical_schema_version='native-v1', partition_layout_version='day-v1',
            supported_loader_contract_versions=[CONTRACT], source_report_reference='core/policy.json',
            release_index_reference=dict(path='core/bundle.json', sha256='c'*64)))
        inputs, completed = [], {}
        factory = batch_tests.NativeBatchTests()
        for index in range(30):
            day = (dt.date(2026, 10, 5)+dt.timedelta(days=index)).isoformat()
            for kind in ('OPTION', 'FUTURES'):
                folder = root/'inputs'/(day+kind)
                folder.mkdir(parents=True)
                raw, item = factory.source(folder, day=day, kind=kind)
                item.update(status='CAPTURED', consumer_released=False, replay_qualified=False)
                key = item['product']+'-'+day
                directory = cls.batch/'days'/key
                normalize_day(raw, item, directory, dict(expanded=0, expanded_cap=1024**2), lambda:None)
                inputs.append(item)
                completed[key] = dict(receipt_sha256=sha(directory/'result.json'),
                                      qualification_sha256=sha(directory/'qualified.json'))
        packet = dict(inputs=inputs, inventory_sha256='a'*64)
        atomic_json(cls.batch/'packet.json', packet)
        atomic_json(cls.batch/'ledger.json', dict(status='COMPLETE', completed=completed,
                    packet_sha256=digest_json(packet), cpu_seconds=42, wall_seconds=43, expanded_bytes=12345))
        atomic_json(cls.batch/'progress.json', dict(status='COMPLETE', completed=60, total=60))
        with patch('storage_manifest.read_release_manifest', return_value=cls.previous):
            summary = candidate_bundle(cls.batch, packet, completed)
        smokes = public_smokes(cls.batch, guard=lambda:None)
        atomic_json(cls.batch/'candidate-result.json', dict(status='PRIVATE_NATIVE_ETH_DERIVATIVES30_PASS',
            **summary, public_reader_smokes=smokes, consumer_released=False, shared_manifest_changed=False,
            raw_deleted=0, new_provider_requests=0, economic_conversion=False, venue_sequence_continuity=False))

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.source = self.root/'source'
        shutil.copytree(self.batch, self.source)

    def plan(self, previous=None, release_id='fixture-native30'):
        return plan_release(self.source, previous or self.previous, release_id=release_id,
                            planned_at='2026-11-10T12:00:00Z')

    def change(self, path, callback):
        p = self.source/path
        doc = json.loads(p.read_text())
        callback(doc)
        atomic_json(p, doc)

    def test_complete_fixture_plan_is_additive_portable_and_does_not_write_source(self):
        before = {str(p.relative_to(self.source)):sha(p) for p in self.source.rglob('*') if p.is_file()}
        previous = copy.deepcopy(self.previous)
        result = self.plan()
        self.assertEqual(result['status'], 'METADATA_PLAN_ONLY_NOT_RELEASE_APPROVAL')
        self.assertEqual((result['files'], result['instruments'], result['member_days']), (60,3,90))
        self.assertEqual(result['proposed_manifest']['datasets'][:-1], previous['datasets'])
        for name in ('build','git','source_inventory_reference','environment_id','storage'):
            self.assertEqual(result['proposed_manifest'][name], previous[name])
        self.assertEqual(self.previous, previous)
        self.assertEqual(result['limitations'], LIMITATIONS)
        self.assertFalse(result['payload_rehashed'])
        self.assertFalse(result['shared_release_approved'])
        self.assertEqual(result['runtime_writes'],0)
        self.assertEqual(before,{str(p.relative_to(self.source)):sha(p) for p in self.source.rglob('*') if p.is_file()})
        serialized = json.dumps(result['documents'])
        self.assertNotIn(str(self.source), serialized)
        self.assertNotIn('raw_path', serialized)
        self.assertEqual(result,self.plan())

    def test_running_stopped_and_partial_candidates_do_not_qualify_for_release(self):
        for status in ('RUNNING','STOPPED'):
            self.change('ledger.json',lambda d:d.update(status=status))
            self.assertEqual(readiness(self.source)['status'],'NOT_READY_BATCH_INCOMPLETE')
            with self.assertRaisesRegex(ReleaseReadinessError,'settled'):
                self.plan()
        self.change('ledger.json',lambda d:(d.update(status='RUNNING'),d['completed'].pop(next(iter(d['completed'])))))
        self.assertEqual(readiness(self.source)['committed'],59)
        with self.assertRaisesRegex(ReleaseReadinessError,'60/60'):
            self.plan()

    def test_complete_count_alone_does_not_replace_candidate_reader_acceptance(self):
        (self.source/'candidate-result.json').unlink()
        with self.assertRaises(FileNotFoundError): self.plan()

    def test_packet_binding_and_progress_must_agree_with_settled_ledger(self):
        self.change('packet.json',lambda d:d.update(unreviewed_scope=True))
        with self.assertRaisesRegex(ReleaseReadinessError,'binding'): self.plan()
        shutil.copyfile(self.batch/'packet.json',self.source/'packet.json')
        self.change('progress.json',lambda d:d.update(status='RUNNING'))
        with self.assertRaisesRegex(ReleaseReadinessError,'settled'): self.plan()

    def test_exact_sixty_family_days_and_no_duplicate_or_missing_checkpoint(self):
        self.change('ledger.json',lambda d:d['completed'].pop(next(iter(d['completed']))))
        with self.assertRaisesRegex(ReleaseReadinessError,'60 checkpoints'): self.plan()

    def test_reader_smokes_must_cover_call_put_delivery_and_observed_bbo(self):
        original=json.loads((self.source/'candidate-result.json').read_text())
        for mutate in (lambda d:d['public_reader_smokes'].pop(),
                       lambda d:d['public_reader_smokes'][0].update(asof_quote='NOT_RUN'),
                       lambda d:d['public_reader_smokes'][-1].update(instrument=d['public_reader_smokes'][0]['instrument']),
                       lambda d:d.update(economic_conversion=True),
                       lambda d:d.update(shared_manifest_changed=True)):
            doc=copy.deepcopy(original);mutate(doc);atomic_json(self.source/'candidate-result.json',doc)
            with self.assertRaises(ReleaseReadinessError): self.plan()

    def test_changed_receipt_or_qualified_index_hash_is_rejected(self):
        key=next(iter(json.loads((self.source/'ledger.json').read_text())['completed']))
        self.change('days/'+key+'/qualified.json',lambda d:d.update(rows=d['rows']+1))
        with self.assertRaisesRegex(ReleaseReadinessError,'hash changed'): self.plan()

    def test_changed_private_bundle_and_existing_canonical_dataset_are_rejected(self):
        self.change('indexes/bundle.json',lambda d:d['instruments'].pop(next(iter(d['instruments']))))
        with self.assertRaisesRegex(ReleaseReadinessError,'hash changed'): self.plan()
        shutil.copyfile(self.batch/'indexes/bundle.json',self.source/'indexes/bundle.json')
        previous=copy.deepcopy(self.previous)
        previous['datasets'].append(dict(previous['datasets'][-1],dataset_id=DATASET_ID))
        with self.assertRaisesRegex(ReleaseReadinessError,'already exists'): self.plan(previous)

    def test_symlink_parts_escape_and_noncanonical_release_ids_fail_closed(self):
        part=next(self.source.glob('days/*/*.parquet'))
        saved=self.root/'external.parquet';part.rename(saved);part.symlink_to(saved)
        with self.assertRaisesRegex(ReleaseReadinessError,'symlink'): self.plan()
        part.unlink();saved.rename(part)
        for release_id in ('../escape','a/b','', 'x'*65):
            with self.assertRaises(ReleaseReadinessError): self.plan(release_id=release_id)

    def test_json_and_part_size_bounds_without_reading_payload(self):
        day=next(self.source.glob('days/*/qualified.json'))
        with day.open('wb') as f:f.truncate(MAX_DOCUMENT+1)
        with self.assertRaisesRegex(ReleaseReadinessError,'cap'): self.plan()
        shutil.copyfile(self.batch/day.relative_to(self.source),day)
        part=day.parent/'i64-zstd6.parquet'
        with part.open('ab') as f:f.write(b'x')
        with self.assertRaisesRegex(ReleaseReadinessError,'size/type'): self.plan()

    def test_shadow_only_hardlinks_match_reader_schema_cursor_bbo_and_day_gap(self):
        result=self.plan();shadow=self.root/'shadow';shadow.mkdir()
        for link in result['part_links']:
            destination=shadow/link['target_relative'];destination.parent.mkdir(parents=True,exist_ok=True)
            destination.hardlink_to(self.source/link['source_relative'])
            self.assertEqual(destination.stat().st_ino,(self.source/link['source_relative']).stat().st_ino)
        for relative,document in result['documents'].items():
            destination=shadow/relative;destination.parent.mkdir(parents=True,exist_ok=True);atomic_json(destination,document)
        write_release_manifest(shadow,result['proposed_manifest'])
        self.assertEqual(sha(shadow/'_primus_metadata/release_manifest.json'),result['proposed_manifest_sha256'])
        bundle,snapshot=resolve_bundle(shadow)
        self.assertEqual(bundle['limitations'],LIMITATIONS)
        self.assertEqual(len(public_smokes(shadow,guard=lambda:None)),3)
        name='ETH-USD-261127'
        with DerivativeBookReader.from_released(shadow,name) as reader:
            self.assertEqual(len(reader.coverage_intervals),1)
            self.assertEqual(reader.release_report['price_ccy'],'USD')
            self.assertEqual(reader.release_report['native_quantity_unit'],'CONTRACTS')
            self.assertEqual(len(reader.segments),30)
        # A release snapshot change must invalidate old source continuations.
        request=dict(venue='OKX',instruments=[name],start_date='2026-10-05T00:00:00Z',
                     end_date='2026-10-05T00:00:00.006Z',end_exclusive=True,depth=100,check_val=True)
        with HistoricalOrderBook(storage_root=shadow).open_replay(**request,target_bytes=65536) as replay:
            it=replay.iter_batches(max_rows=1);next(it);cursor=replay.continuation;it.close()
        other=dict(request,end_date='2026-10-05T00:00:00.007Z')
        with self.assertRaises(OkxArchiveError):
            with HistoricalOrderBook(storage_root=shadow).open_replay(**other,after=cursor) as replay:
                list(replay.iter_batches())
        report=HistoricalDataCoverage(storage_root=shadow).check(request).as_dict()
        self.assertFalse(report['economic_conversion']);self.assertFalse(report['venue_sequence_continuity'])

    def test_no_payload_open_no_publish_or_external_runtime_action(self):
        original=Path.open
        def bounded_open(path,*args,**kwargs):
            self.assertNotEqual(path.suffix,'.parquet','planner must never read a payload')
            return original(path,*args,**kwargs)
        with patch.object(Path,'open',bounded_open): self.plan()
        from tools.plan_okx_derivatives30_release import main
        output=io.StringIO()
        self.change('ledger.json',lambda d:d.update(status='RUNNING'))
        with redirect_stdout(output):
            self.assertEqual(main(['--candidate-root',str(self.source)]),0)
        self.assertEqual(json.loads(output.getvalue())['status'],'NOT_READY_BATCH_INCOMPLETE')
        with self.assertRaises(SystemExit):main(['--publish'])

    def test_additive_manifest_requires_accepted_core_and_utc_timestamp(self):
        entry=self.plan()['entry']
        for previous in (manifest(),dict(self.previous,status='draft')):
            with self.assertRaises((ReleaseReadinessError,StorageCompatibilityError)):
                additive_manifest(previous,entry,planned_at='2026-11-10T00:00:00Z')
        with self.assertRaises(ReleaseReadinessError):
            additive_manifest(self.previous,entry,planned_at='2026-11-10T00:00:00+07:00')

    def test_read_only_cli_complete_plan_keeps_canonical_manifest_unchanged(self):
        from tools.plan_okx_derivatives30_release import main
        storage=self.root/'canonical';write_release_manifest(storage,self.previous)
        authority=storage/'_primus_metadata/release_manifest.json';before=sha(authority)
        output=io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(main(['--candidate-root',str(self.source),'--storage-root',str(storage)]),0)
        doc=json.loads(output.getvalue())
        self.assertEqual(doc['prior_manifest_sha256'],before)
        self.assertEqual(doc['status'],'METADATA_PLAN_ONLY_NOT_RELEASE_APPROVAL')
        self.assertFalse(doc['shared_release_approved']);self.assertEqual(sha(authority),before)

    def test_control_pin_change_during_plan_is_not_silently_accepted(self):
        from collectors.okx import derivative_release as release
        original=release.additive_manifest
        def change_ledger(*args,**kwargs):
            value=original(*args,**kwargs)
            self.change('ledger.json',lambda d:d.update(unreviewed=True))
            return value
        with patch.object(release,'additive_manifest',side_effect=change_ledger),\
                self.assertRaisesRegex(ReleaseReadinessError,'hash changed'):
            self.plan()

    def streamed(self):
        return plan_release(self.source, self.previous, release_id='fixture-native30',
                            planned_at='2026-11-10T12:00:00Z', stream_documents=True)

    def test_streamed_plan_is_byte_exact_but_retains_no_day_tree(self):
        inline, streamed = self.plan(), self.streamed()
        self.assertEqual(len(streamed['document_sources']), 60)
        self.assertEqual(len(streamed['documents']), 2)
        self.assertEqual(document_pins(inline), document_pins(streamed))
        self.assertEqual(inline['proposed_manifest'], streamed['proposed_manifest'])
        self.assertEqual(inline['metadata_bytes'], streamed['metadata_bytes'])
        for relative, value in inline['documents'].items():
            self.assertEqual(value, public_document(streamed, relative, candidate_root=self.source))
        self.assertNotIn(str(self.source), json.dumps(streamed))
        self.assertLess(len(_body(streamed)), len(_body(inline)))

    def test_streaming_crosses_legacy_aggregate_cap_not_per_document_cap(self):
        # Scale down envelopes: exercising the real old-cap failure requires
        # no 600 MiB synthetic fixture or increased test RAM.
        from collectors.okx import derivative_release as release
        with patch.object(release, 'MAX_METADATA', 1):
            with self.assertRaisesRegex(ReleaseReadinessError, 'metadata.*cap'):
                self.plan()
            self.assertEqual(self.streamed()['files'], 60)
        with patch.object(release, 'MAX_STREAM_READ', 1):
            with self.assertRaisesRegex(ReleaseReadinessError, 'aggregate metadata read cap'):
                self.streamed()
        with patch.object(release, 'MAX_STREAM_PUBLIC', 1):
            with self.assertRaisesRegex(ReleaseReadinessError, 'proposed metadata cap'):
                self.streamed()

    def test_lazy_day_rechecks_original_hash_and_exact_public_recipe(self):
        plan = self.streamed()
        relative, recipe = next(iter(plan['document_sources'].items()))
        recipe['part_path'] += '.changed'
        with self.assertRaisesRegex(ReleaseReadinessError, 'recipe/content'):
            public_document(plan, relative, candidate_root=self.source)
        plan = self.streamed()
        relative, recipe = next(iter(plan['document_sources'].items()))
        self.change(recipe['source_relative'], lambda d:d.update(rows=d['rows']+1))
        with self.assertRaisesRegex(ReleaseReadinessError, 'hash changed'):
            public_document(plan, relative, candidate_root=self.source)

    def test_streaming_guard_runs_during_each_evidence_read(self):
        calls = []
        plan_release(self.source, self.previous, release_id='guarded',
                     planned_at='2026-11-10T12:00:00Z', stream_documents=True,
                     guard=lambda:calls.append(True))
        self.assertGreaterEqual(len(calls), 186)


if __name__=='__main__': unittest.main()
