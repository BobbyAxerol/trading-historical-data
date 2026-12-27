"""Synthetic release fixtures only: NEVER production source qualification."""
import datetime as dt
import io
import json
from pathlib import Path
import tarfile
import unittest
from unittest.mock import patch

from collectors.okx.numeric_archive import atomic_json, sha
from storage_manifest import write_release_manifest
from loaders.okx_archive import OkxArchiveError
from loaders.okx_replay import (CONTRACT, DATASET_ID, BookReplayUnavailable,
    HistoricalDataCoverage, HistoricalOrderBook, ReaderResourceBusy)
from loaders.okx_profile import profile_body
from tests import test_okx_core30 as core_fixtures
from tests import test_storage_manifest as release_fixtures


@unittest.skipUnless(core_fixtures.ARROW, 'pinned image required')
class PublicReplayTests(unittest.TestCase):
    def setUp(self):
        core_fixtures.CoreTests.setUp(self)
        self.profile=profile_body('BETH-ETH')
        self.proof=self.root/'profile-proof.json'
        atomic_json(self.proof, dict(status='PROFILE_ACCEPTED', fixture_only=True, profile=self.profile))
        refs=[]
        for i, ref in enumerate(self.refs):
            value=json.loads(Path(ref['path']).read_text())
            value['part']['path']=str(Path(value['part']['path']).relative_to(self.root))
            path=self.root/f'release-day-{i}.json';atomic_json(path,value)
            refs.append(self.ref(path))
        self.release_book=self.root/'released-book.json'
        atomic_json(self.release_book, dict(self.doc, status='QUALIFIED_RELEASED_CORE30', public_consumer_release=True,
            segments=refs, profile=dict(self.profile, evidence_sha256=sha(self.proof))))
        self.bundle=self.root/'bundle.json'
        self.publish()
        self.request=dict(venue='OKX', instruments=['BETH-ETH'], start_date=self.stamp(self.start+3),
                          end_date=self.stamp(self.start+86400000+27), end_exclusive=True,
                          depth=100, check_val=True, missing_policy='raise')

    def stamp(self, ms):
        return dt.datetime.fromtimestamp(ms/1000, dt.timezone.utc).isoformat()

    def ref(self, path):
        return dict(path=str(path.relative_to(self.root)), sha256=sha(path))

    def publish(self):
        atomic_json(self.bundle, dict(status='PASS', fixture_only=True, contract_version=CONTRACT,
            consumer_released=True, replay_qualified=True,
            instruments={'BETH-ETH':dict(manifest_reference=self.ref(self.release_book),
                                       profile_evidence_reference=self.ref(self.proof))}))
        release=release_fixtures.manifest(contracts=['hmd-loader-v1',CONTRACT])
        release['datasets'].append(dict(dataset_id=DATASET_ID, canonical_schema_version='okx-native-i64-v1',
            partition_layout_version='okx-core-day-v1', supported_loader_contract_versions=[CONTRACT],
            source_report_reference='profile-proof.json', release_index_reference=self.ref(self.bundle)))
        write_release_manifest(self.root,release)

    def rows(self, *, target_bytes=1024, max_rows=65536, after=None):
        with HistoricalOrderBook(storage_root=self.root).open_replay(
                **self.request,target_bytes=target_bytes,after=after) as replay:
            batches=list(replay.iter_batches(max_rows=max_rows))
            return [r for b in batches for r in b.to_pylist()],replay.stats

    def test_exact_cross_day_batches_and_backing_byte_row_bounds(self):
        rows,stats=self.rows(max_rows=3)
        other,_=self.rows(target_bytes=8192)
        self.assertEqual(rows,other);self.assertEqual(len(rows),151)
        self.assertLessEqual(stats['max_output_bytes'],1024)
        self.assertLessEqual(stats['max_backing_bytes'],1024)
        with HistoricalOrderBook(storage_root=self.root).open_replay(**self.request) as replay:
            batches=list(replay.iter_batches(max_rows=3))
            self.assertTrue(all(b.num_rows<=3 for b in batches))
            self.assertEqual(batches[0].schema.metadata[b'source_time_semantics'],b'ARCHIVE_PUSH_TIME')
            self.assertEqual(batches[0].schema.metadata[b'exchange_event_time_available'],b'false')

    def test_cursor_is_delivered_position_not_initial_context_or_engine_ack(self):
        with HistoricalOrderBook(storage_root=self.root).open_replay(**self.request,target_bytes=1024) as replay:
            context=replay.initial_checkpoint
            self.assertIsNotNone(context);self.assertIsNone(replay.continuation)
            self.assertLess(context['cursor'][-1],9)
            iterator=replay.iter_batches();first=next(iterator);token=replay.continuation
            rows_read=replay.stats['rows_replayed']
            self.assertEqual(replay.stats['rows_replayed'],rows_read)  # pull stream has no worker/prefetch
            iterator.close()
        rest,_=self.rows(target_bytes=8192,after=token)
        whole,_=self.rows()
        self.assertEqual(first.to_pylist()+rest,whole)

    def test_first_snapshot_at_t0_not_falsely_exposed_as_prior_context(self):
        request=dict(self.request,start_date=self.stamp(self.start),end_date=self.stamp(self.start+1))
        with HistoricalOrderBook(storage_root=self.root).open_replay(**request) as replay:
            self.assertIsNone(replay.initial_checkpoint)
            rows=[r for b in replay.iter_batches() for r in b.to_pylist()]
            self.assertEqual([r['row_offset'] for r in rows],[0,1,2])

    def test_sparse_no_in_range_events_still_has_past_context_without_fake_event(self):
        request=dict(self.request,start_date=self.stamp(self.start+100),end_date=self.stamp(self.start+200))
        with HistoricalOrderBook(storage_root=self.root).open_replay(**request) as replay:
            context=replay.initial_checkpoint
            self.assertIsNotNone(context)
            self.assertLess(replay.reader.initial_checkpoint_time_ms,self.start+100)
            self.assertEqual(list(replay.iter_batches()),[])
            self.assertIsNone(replay.continuation)

    def test_profile_and_canonical_authority_are_mandatory(self):
        write_release_manifest(self.root,release_fixtures.manifest())
        report=HistoricalDataCoverage(storage_root=self.root).check(self.request)
        self.assertFalse(report.as_dict()['book_replay'])
        with self.assertRaisesRegex(BookReplayUnavailable,'OKX_NOT_RELEASED'):report.require('book_replay')
        with self.assertRaises(BookReplayUnavailable):
            HistoricalOrderBook(storage_root=self.root).open_replay(**self.request)
        self.publish()
        value=json.loads(self.release_book.read_text());value['profile']['native_quantity_unit']='UNKNOWN'
        atomic_json(self.release_book,value);self.publish()
        with self.assertRaisesRegex(BookReplayUnavailable,'unit'):
            HistoricalOrderBook(storage_root=self.root).open_replay(**self.request)

    def test_draft_does_not_bypass_gate_and_data_root_is_ignored(self):
        write_release_manifest(self.root,release_fixtures.manifest(status='draft',contracts=[CONTRACT]))
        with patch.dict('os.environ',{'DATA_ROOT':str(self.root),'HISTORICAL_MARKET_DATA_ROOT':str(self.root/'absent')}):
            report=HistoricalDataCoverage().check(self.request)
            self.assertFalse(report.as_dict()['book_replay'])
        with self.assertRaisesRegex(BookReplayUnavailable,'not accepted'):
            HistoricalOrderBook(storage_root=self.root).open_replay(**self.request)

    def test_profile_evidence_hash_and_body_are_bound(self):
        value=json.loads(self.proof.read_text());value['profile']['native_quantity_unit']='ETH'
        atomic_json(self.proof,value);self.publish()
        with self.assertRaisesRegex(BookReplayUnavailable,'evidence'):
            HistoricalOrderBook(storage_root=self.root).open_replay(**self.request)

    def test_capabilities_are_separate_and_profile_never_claims_venue_certification(self):
        coverage=HistoricalDataCoverage(storage_root=self.root).check(self.request)
        coverage.require('book_replay').require('native_quantity')
        report=coverage.as_dict()
        self.assertFalse(report['producer_certified'])
        self.assertEqual(report['continuity'],'UNVERIFIABLE_NO_SEQUENCE')
        for capability in ('economic_conversion','venue_sequence_continuity','queue_observability','multi_leg_merge'):
            with self.subTest(capability=capability),self.assertRaises(BookReplayUnavailable):
                coverage.require(capability)

    def test_profile_cannot_silently_change_unit_or_upgrade_guarantee(self):
        original=json.loads(self.release_book.read_text())
        for key,value in (('native_quantity_unit','ETH'),('producer_certified',True),
                          ('economic_conversion',True),('quantity_semantics','ADDITIVE')):
            book=json.loads(json.dumps(original));book['profile'][key]=value
            atomic_json(self.release_book,book);self.publish()
            with self.subTest(key=key),self.assertRaisesRegex(BookReplayUnavailable,'profile'):
                HistoricalOrderBook(storage_root=self.root).open_replay(**self.request)
        atomic_json(self.release_book,original);self.publish()

    def test_coverage_excludes_time_before_the_first_actual_snapshot(self):
        # First real captures commonly start a few milliseconds after UTC
        # midnight. This synthetic fixture normally starts exactly at midnight.
        receipt_path=self.root/json.loads(self.release_book.read_text())['segments'][0]['path']
        doc=json.loads(receipt_path.read_text());doc['snapshots'][0]['ts_ms']=self.start+1
        atomic_json(receipt_path,doc)
        book=json.loads(self.release_book.read_text());book['segments'][0]=self.ref(receipt_path)
        atomic_json(self.release_book,book);self.publish()
        request=dict(self.request,start_date=self.stamp(self.start))
        report=HistoricalDataCoverage(storage_root=self.root).check(request).as_dict()
        self.assertFalse(report['book_replay']);self.assertIn('OUTSIDE_ACCEPTED_COVERAGE',report['reason'])

    def test_modified_immutable_bundle_and_wrong_snapshot_rejected(self):
        request=dict(self.request,snapshot_id='0'*64)
        with self.assertRaisesRegex(BookReplayUnavailable,'snapshot'):
            HistoricalOrderBook(storage_root=self.root).open_replay(**request)
        self.bundle.write_bytes(self.bundle.read_bytes()+b' ')
        with self.assertRaisesRegex(BookReplayUnavailable,'hash'):
            HistoricalOrderBook(storage_root=self.root).open_replay(**self.request)

    def test_no_absolute_private_reference_or_symlink_escape(self):
        for path in (str(self.release_book),'../private.json','link.json'):
            if path=='link.json':(self.root/path).symlink_to(self.release_book)
            value=json.loads(self.bundle.read_text())
            value['instruments']['BETH-ETH']['manifest_reference']['path']=path
            atomic_json(self.bundle,value)
            release=release_fixtures.manifest(contracts=[CONTRACT])
            release['datasets']=[dict(dataset_id=DATASET_ID,canonical_schema_version='v1',partition_layout_version='v1',
                supported_loader_contract_versions=[CONTRACT],source_report_reference='proof',
                release_index_reference=self.ref(self.bundle))]
            write_release_manifest(self.root,release)
            with self.subTest(path=path),self.assertRaises(BookReplayUnavailable):
                HistoricalOrderBook(storage_root=self.root).open_replay(**self.request)

    def test_cancel_and_close_release_admission_without_reading(self):
        with HistoricalOrderBook(storage_root=self.root).open_replay(**self.request,cancelled=lambda:True) as replay:
            self.assertEqual(list(replay.iter_batches()),[])
            self.assertEqual(replay.stats['files_opened'],0)
        first=HistoricalOrderBook(storage_root=self.root).open_replay(**self.request)
        self.addCleanup(first.close);self.assertIsNotNone(first.initial_checkpoint)
        with HistoricalOrderBook(storage_root=self.root).open_replay(**self.request) as second:
            with self.assertRaises(ReaderResourceBusy):next(second.iter_batches())
        first.close()
        self.assertEqual(len(self.rows()[0]),151)

    def test_error_releases_admission_and_short_depth_is_not_padded(self):
        with HistoricalOrderBook(storage_root=self.root).open_replay(**dict(self.request,require_full_depth=True)) as replay:
            with self.assertRaisesRegex(OkxArchiveError,'INSUFFICIENT_ACTUAL_DEPTH'):next(replay.iter_batches())
        self.assertEqual(len(self.rows()[0]),151)

    def test_invalid_request_types_time_units_and_multileg_are_explicit(self):
        for changed in (dict(depth=True),dict(end_exclusive=False),dict(check_val=False),
            dict(instruments=[{}]),dict(instruments=['BETH-ETH','ETH-USDT']),
            dict(start_date='2026-11-01T00:00:00'),dict(start_date='2026-11-01T00:00:00.000001Z'),
            dict(missing_policy='skip'),dict(time_policy='exchange_event_time')):
            with self.subTest(changed=changed),self.assertRaises(OkxArchiveError):
                HistoricalDataCoverage(storage_root=self.root).check(dict(self.request,**changed))
        for changed in (dict(target_bytes=True),dict(target_bytes=1023)):
            with self.assertRaises(OkxArchiveError):
                HistoricalOrderBook(storage_root=self.root).open_replay(**self.request,**changed)

    def test_coverage_bounds_never_silently_truncated_and_alias_same_contract(self):
        coverage=HistoricalDataCoverage(storage_root=self.root).check(self.request).require('book_replay').as_dict()
        self.assertFalse(coverage['queue_observability']);self.assertFalse(coverage['multi_leg_merge'])
        outside=dict(self.request,start_date=self.stamp(self.start-1))
        with self.assertRaisesRegex(BookReplayUnavailable,'OUTSIDE_ACCEPTED_COVERAGE'):
            HistoricalOrderBook(storage_root=self.root).open_replay(**outside)
        with HistoricalOrderBook(storage_root=self.root).open_stateful_archive(**self.request) as replay:
            self.assertEqual(sum(b.num_rows for b in replay.iter_batches()),151)

    def test_dense_l100_promotes_source_level101_and_honors_backing_budget(self):
        messages=[]
        for i,(action,bids,asks) in enumerate((
            ('snapshot',[[str(1000-j),'1','1'] for j in range(400)],[[str(1100+j),'2','1'] for j in range(400)]),
            ('update',[['1000','0','0']],[]),('update',[['1005','3','1']],[]))):
            messages.append(json.dumps(dict(instId='BETH-ETH',action=action,ts=str(self.start+i),bids=bids,asks=asks)).encode()+b'\n')
        body=b''.join(messages);raw=self.root/'dense.tar.gz'
        with tarfile.open(raw,'w:gz') as archive:
            member=tarfile.TarInfo('BETH-ETH-L2orderbook-400lv-2026-11-01.data');member.size=len(body)
            archive.addfile(member,io.BytesIO(body))
        output=self.root/'dense'
        core_fixtures.normalize(raw,dict(product='BETH-ETH',inst_type='SPOT',day='2026-11-01',
            raw_sha256=sha(raw),raw_bytes=raw.stat().st_size),output,dict(expanded=0,expanded_cap=1024**2),lambda:None)
        receipt=json.loads((output/'result.json').read_text())
        receipt['part']['path']=str(Path(receipt['part']['path']).relative_to(self.root))
        published=self.root/'dense-receipt.json';atomic_json(published,receipt)
        book=json.loads(self.release_book.read_text());book['segments']=[self.ref(published)]
        atomic_json(self.release_book,book);self.publish()
        request=dict(self.request,start_date=self.stamp(self.start),end_date=self.stamp(self.start+3))
        with HistoricalOrderBook(storage_root=self.root).open_replay(**request,target_bytes=8192) as replay:
            batches=list(replay.iter_batches());rows=[r for b in batches for r in b.to_pylist()]
            self.assertEqual([r['bid_count'] for r in rows],[100,100,100])
            self.assertEqual([r['bids'][-1]['price'] for r in rows],[901*10**9,900*10**9,901*10**9])
            self.assertTrue(all(b.get_total_buffer_size()<=8192 for b in batches))
            self.assertEqual(replay.stats['max_current_levels'],800)
        with HistoricalOrderBook(storage_root=self.root).open_replay(**request,target_bytes=1024) as replay:
            with self.assertRaisesRegex(OkxArchiveError,'STATE_FRAME_TOO_LARGE'):next(replay.iter_batches())

    def test_empty_or_malformed_resume_token_and_changed_request_rejected(self):
        for token in ('','not-a-base64-token'):
            with HistoricalOrderBook(storage_root=self.root).open_replay(**self.request,after=token) as replay:
                with self.assertRaisesRegex(OkxArchiveError,'continuation'):next(replay.iter_batches())
        with HistoricalOrderBook(storage_root=self.root).open_replay(**self.request,target_bytes=1024) as replay:
            iterator=replay.iter_batches();next(iterator);token=replay.continuation;iterator.close()
        with HistoricalOrderBook(storage_root=self.root).open_replay(**dict(self.request,depth=99),after=token) as replay:
            with self.assertRaisesRegex(OkxArchiveError,'continuation'):next(replay.iter_batches())

    def test_resume_binds_bundle_revision_even_if_instrument_manifest_unchanged(self):
        with HistoricalOrderBook(storage_root=self.root).open_replay(**self.request,target_bytes=1024) as replay:
            iterator=replay.iter_batches();batch=next(iterator);token=replay.continuation
            original=sha(self.bundle)
            self.assertEqual(batch.schema.metadata[b'snapshot_id'],original.encode())
            self.assertEqual(batch.schema.metadata[b'instrument_manifest_sha256'],sha(self.release_book).encode())
            iterator.close()
        # A legitimate new bundle can keep this exact instrument part/index;
        # a cursor from the old release must still not silently cross versions.
        bundle=json.loads(self.bundle.read_text());bundle['revision_note']='new fixture release'
        atomic_json(self.bundle,bundle)
        release=release_fixtures.manifest(contracts=[CONTRACT])
        release['datasets']=[dict(dataset_id=DATASET_ID,canonical_schema_version='v1',partition_layout_version='v1',
            supported_loader_contract_versions=[CONTRACT],source_report_reference='proof',
            release_index_reference=self.ref(self.bundle))]
        write_release_manifest(self.root,release)
        self.assertNotEqual(sha(self.bundle),original)
        with HistoricalOrderBook(storage_root=self.root).open_replay(**self.request,after=token) as replay:
            with self.assertRaisesRegex(OkxArchiveError,'continuation'):next(replay.iter_batches())

    def test_malformed_accepted_documents_return_typed_unavailability(self):
        for body in ([],dict(status='PASS',contract_version=CONTRACT,consumer_released=True,
                            replay_qualified=True,instruments=[])):
            atomic_json(self.bundle,body)
            release=release_fixtures.manifest(contracts=[CONTRACT])
            release['datasets']=[dict(dataset_id=DATASET_ID,canonical_schema_version='v1',partition_layout_version='v1',
                supported_loader_contract_versions=[CONTRACT],source_report_reference='proof',
                release_index_reference=self.ref(self.bundle))]
            write_release_manifest(self.root,release)
            with self.subTest(body=body),self.assertRaisesRegex(BookReplayUnavailable,'object'):
                HistoricalOrderBook(storage_root=self.root).open_replay(**self.request)

    def test_malformed_profile_is_not_an_unhandled_attribute_error(self):
        book=json.loads(self.release_book.read_text());book['profile']=[]
        atomic_json(self.release_book,book);self.publish()
        with self.assertRaisesRegex(BookReplayUnavailable,'profile must be an object'):
            HistoricalOrderBook(storage_root=self.root).open_replay(**self.request)

    def test_representation_is_not_coerced_and_aware_timezone_preserves_instant(self):
        with self.assertRaises(OkxArchiveError):
            HistoricalDataCoverage(storage_root=self.root).check(dict(self.request,required_representation=[]))
        offset=dt.timezone(dt.timedelta(hours=7))
        request=dict(self.request,start_date=dt.datetime.fromisoformat(self.request['start_date']).astimezone(offset))
        with HistoricalOrderBook(storage_root=self.root).open_replay(**request) as replay:
            self.assertEqual(sum(b.num_rows for b in replay.iter_batches()),151)
