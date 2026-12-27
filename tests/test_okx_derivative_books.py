"""Synthetic contract fixtures, NOT evidence about production archive semantics."""
import base64
import datetime as dt
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.numeric_archive import atomic_json,sha,table_for
from loaders.okx_archive import OkxArchiveError
from loaders.okx_derivative_books import DATASET_ID,derivative_identity,native_profile,quote_schema
from loaders.okx_options import HistoricalOptionChain,HistoricalOptionEvents
from loaders.okx_replay import CONTRACT,HistoricalDataCoverage,HistoricalOrderBook,BookReplayUnavailable
from storage_manifest import write_release_manifest
from tests.test_storage_manifest import manifest

try:
    import pyarrow.parquet as pq
except ImportError:
    pq=None


class IdentityTests(unittest.TestCase):
    def test_machine_contract_is_independent_and_not_release_authority(self):
        contract=json.loads((Path(__file__).resolve().parents[1]/'configs/okx_consumer_contract_v1.json').read_text())
        self.assertFalse(contract['ownership']['external_engine_deployment_required'])
        self.assertFalse(contract['availability']['candidate_is_release'])
        self.assertFalse(contract['book']['economic_conversion'])
        self.assertEqual(contract['book']['cursor'],
            'OPAQUE_RELEASE_REQUEST_BOUND_PHYSICAL_SEGMENT_MEMBER_ROW_EXCLUSIVE_CONTINUATION')

    def test_exact_native_identity_and_units(self):
        call=derivative_identity('ETH-USD-261127-2000-C')
        self.assertEqual((call['price_ccy'],call['native_quantity_unit']),('ETH','CONTRACTS'))
        self.assertEqual(derivative_identity('ETH-USD-261127')['price_ccy'],'USD')
        for name in ('BTC-USD-261127-2000-C','ETH-USDT-261127','ETH-USD-261332',
                     'ETH-USD-261127-0-C','ETH-USD-261127-2000-X',None):
            self.assertIsNone(derivative_identity(name))


@unittest.skipUnless(pq,'matching pinned reader image required')
class DerivativeTests(unittest.TestCase):
    def setUp(self):
        temp=tempfile.TemporaryDirectory();self.addCleanup(temp.cleanup)
        self.root=Path(temp.name)
        self.start=int(dt.datetime(2026,11,1,tzinfo=dt.timezone.utc).timestamp()*1000)
        self.names=['ETH-USD-261101-2000-C','ETH-USD-261127-2000-P','ETH-USD-261127']
        self.rows=[];members={}
        for ordinal,name in enumerate(self.names):
            member=[]
            for offset,stamp in enumerate((0,0,0,1,2,3,4,5)):
                # Two snapshots at exactly T0; neither may be skipped.
                action=0 if offset in (0,2) else 1
                bid=[] if offset==4 else [(100000000,1000000000+offset,1)]
                ask=[] if offset==5 else [(110000000,2000000000,2)]
                if offset==4:bid=[(100000000,0,0)]
                if offset==5:ask=[(110000000,0,0)]
                member.append([ordinal,offset,name,action,self.start+stamp,bid,ask])
            self.rows+=member
            members[name]=dict(status='PASS',ordinal=ordinal,first_ms=self.start,last_ms=self.start+5,
                groups=[0],snapshots=[dict(group=0,local_row=ordinal*8+i,ts_ms=self.start) for i in (0,2)])
        path=self.root/'chain.parquet';pq.write_table(table_for(self.rows),path,compression='zstd')
        with pq.ParquetFile(path) as reader:
            group=reader.read_row_group(0)
            meta=dict(rows=24,arrow_bytes=group.get_total_buffer_size(),min_ts_ms=self.start,max_ts_ms=self.start+5)
        day=self.root/'day.json'
        atomic_json(day,dict(status='NATIVE_ETH_DERIVATIVE_DAY_PASS',fixture_only=True,
            start_ms=self.start,end_ms=self.start+86400000,members=members,groups=[meta],
            part=dict(path='chain.parquet',bytes=path.stat().st_size,sha256=sha(path))))
        proof=self.root/'proof.json'
        atomic_json(proof,dict(status='NATIVE_ETH_DERIVATIVE_SOURCE_PASS',fixture_only=True,profile=native_profile()))
        bundle=self.root/'bundle.json'
        atomic_json(bundle,dict(status='PASS_NATIVE_ETH_DERIVATIVES',fixture_only=True,
            contract_version=CONTRACT,consumer_released=True,profile=native_profile(),
            qualification_reference=self.ref(proof),instruments={n:dict(segments=[self.ref(day)]) for n in self.names}))
        release=manifest(contracts=['hmd-loader-v1',CONTRACT])
        release['datasets'].append(dict(dataset_id=DATASET_ID,canonical_schema_version='okx.native_messages.numeric.v1',
            partition_layout_version='immutable-chain-member-index-v1',supported_loader_contract_versions=[CONTRACT],
            source_report_reference='proof.json',release_index_reference=self.ref(bundle)))
        write_release_manifest(self.root,release)
        self.request=dict(venue='OKX',instruments=[self.names[0]],start_date=self.iso(self.start),
            end_date=self.iso(self.start+6),end_exclusive=True,depth=100,check_val=True)

    def ref(self,path):return dict(path=path.name,sha256=sha(path))
    def iso(self,ms):return dt.datetime.fromtimestamp(ms/1000,dt.timezone.utc).isoformat()
    def read(self,*,target=1024,after=None,max_rows=65536,request=None):
        with HistoricalOrderBook(storage_root=self.root).open_replay(**(request or self.request),
                target_bytes=target,after=after) as session:
            batches=list(session.iter_batches(max_rows=max_rows))
            return [r for b in batches for r in b.to_pylist()],batches

    def test_actual_depth_units_and_same_timestamp_snapshots(self):
        rows,batches=self.read()
        self.assertEqual([r['row_offset'] for r in rows],list(range(8)))
        self.assertEqual([r['event_ts_ms'] for r in rows[:3]],[self.start]*3)
        self.assertTrue(all(r['bid_count']<=1 and r['ask_count']<=1 for r in rows))
        self.assertEqual(batches[0].schema.metadata[b'price_ccy'],b'ETH')
        self.assertEqual(batches[0].schema.metadata[b'quantity_unit'],b'CONTRACTS')
        self.assertEqual(rows,self.read(target=65536,max_rows=2)[0])
        self.assertTrue(all(b.get_total_buffer_size()<=1024 for b in batches))
        contract=json.loads((Path(__file__).resolve().parents[1]/'configs/okx_consumer_contract_v1.json').read_text())
        self.assertEqual(set(batches[0].schema.names),set(contract['book']['output_fields']))
        self.assertEqual(str(quote_schema().field('bid_price').type),contract['observed_option_quotes']['decimal_type'])

    def test_explicit_reader_does_not_retain_unrelated_chain_member_metadata(self):
        from loaders.okx_derivative_books import DerivativeBookReader
        with DerivativeBookReader.from_released(self.root,self.names[0]) as reader:
            for _,doc,member in reader.segments:
                self.assertNotIn('members',doc)
                self.assertEqual(set(doc['groups']),set(member['groups']))
                self.assertEqual(set(doc),{'start_ms','end_ms','part','groups'})

    def test_same_ms_resume_is_physical_and_exact(self):
        with HistoricalOrderBook(storage_root=self.root).open_replay(**self.request) as session:
            iterator=session.iter_batches(max_rows=1);first=next(iterator).to_pylist();token=session.continuation
            iterator.close()
        self.assertEqual(first+self.read(after=token)[0],self.read()[0])
        for cursor,version in (([0,0,8],1),([0,0,0],True)):
            value=json.loads(base64.urlsafe_b64decode(token));value.update(cursor=cursor,version=version)
            bad=base64.urlsafe_b64encode(json.dumps(value).encode()).decode()
            with self.assertRaises(OkxArchiveError):self.read(after=bad)
        changed=dict(self.request,end_date=self.iso(self.start+7))
        with self.assertRaises(OkxArchiveError):self.read(after=token,request=changed)

    def test_sparse_asof_context_is_past_and_empty_side_is_null(self):
        chain=HistoricalOptionChain(storage_root=self.root)
        def asof(at,age=20):
            return chain.load_asof(venue='OKX',underlying='ETH',settlement_scope='coin',
                as_of=self.iso(at),quote_source='observed',max_quote_age_ms=age,
                instruments=[self.names[0]],selection_policy='explicit_instruments')
        quote=asof(self.start+2).iloc[0]
        self.assertIsNone(quote['bid_price']);self.assertFalse(quote['executable_bbo'])
        quote=asof(self.start+10).iloc[0]
        self.assertEqual(quote['event_ts_ms'],self.start+5)
        self.assertEqual(quote['bid_price'],Decimal('0.1'))
        with self.assertRaisesRegex(OkxArchiveError,'STALE'):asof(self.start+100,age=1)

    def test_quote_events_have_fixed_exact_schema_and_no_padding(self):
        request={k:v for k,v in self.request.items() if k!='depth'}
        batches=list(HistoricalOptionEvents(storage_root=self.root).iter_batches(**request,
            event_kind='quote',target_bytes=65536))
        self.assertEqual(sum(b.num_rows for b in batches),8)
        self.assertTrue(all(b.schema==quote_schema() for b in batches))
        rows=[r for b in batches for r in b.to_pylist()]
        self.assertIsNone(rows[4]['bid_price']);self.assertIsNone(rows[5]['ask_price'])
        self.assertTrue(all(r['quote_source']=='observed' and not r['economic_conversion'] for r in rows))
        self.assertEqual(len({r['source_cursor'] for r in rows}),8)

    def test_expiry_and_missing_identity_fail_closed(self):
        outside=dict(self.request,start_date=self.iso(self.start+8*3600000),
            end_date=self.iso(self.start+8*3600000+1))
        with self.assertRaises(BookReplayUnavailable):self.read(request=outside)
        unknown=dict(self.request,instruments=['ETH-USD-261127-9999-C'])
        self.assertFalse(HistoricalDataCoverage(storage_root=self.root).check(unknown).as_dict()['book_replay'])
        with self.assertRaises(OkxArchiveError):self.read(request=dict(self.request,require_full_depth=True))

    def test_manifest_profile_and_source_hash_are_mandatory(self):
        (self.root/'chain.parquet').write_bytes(b'changed')
        with self.assertRaises(OkxArchiveError):self.read()
        write_release_manifest(self.root,manifest())
        self.assertFalse(HistoricalDataCoverage(storage_root=self.root).check(self.request).as_dict()['book_replay'])

    def test_independent_member_stream_not_cross_member_time_sort(self):
        for name in self.names:
            rows,batches=self.read(request=dict(self.request,instruments=[name]))
            self.assertEqual([r['row_offset'] for r in rows],list(range(8)))
            self.assertTrue(all(r['instrument']==name for r in rows))
        rows,batches=self.read(request=dict(self.request,instruments=[self.names[-1]]))
        self.assertEqual(batches[0].schema.metadata[b'price_ccy'],b'USD')

    def test_snapshot_difference_quality_is_not_hidden_or_claimed_sequence(self):
        day=self.root/'day.json';doc=json.loads(day.read_text())
        for member in doc['members'].values():
            member['metrics']=dict(new_snapshot_barriers_after_updates=7,prior_candidate_equals_new_snapshot=5)
        atomic_json(day,doc)
        bundle=self.root/'bundle.json';doc=json.loads(bundle.read_text())
        for entry in doc['instruments'].values():entry['segments']=[self.ref(day)]
        atomic_json(bundle,doc)
        from storage_manifest import read_release_manifest
        release=read_release_manifest(self.root)
        release['datasets'][-1]['release_index_reference']=self.ref(bundle)
        write_release_manifest(self.root,release)
        report=HistoricalDataCoverage(storage_root=self.root).check(self.request).as_dict()
        self.assertEqual(report['snapshot_barrier_differences'],2)
        self.assertEqual(report['snapshot_difference_policy'],'AUTHORITATIVE_RESET_NOT_A_SEQUENCE_CHECKSUM')
        self.assertFalse(report['venue_sequence_continuity'])

    def add_day(self, offset, *, first_ms=2):
        from storage_manifest import read_release_manifest
        delta=offset*86400000+first_ms
        rows=[[*r[:4],r[4]+delta,*r[5:]] for r in self.rows]
        part=self.root/f'chain-{offset}.parquet';pq.write_table(table_for(rows),part,compression='zstd')
        day=json.loads((self.root/'day.json').read_text())
        day.update(start_ms=self.start+offset*86400000,end_ms=self.start+(offset+1)*86400000,
            part=dict(path=part.name,bytes=part.stat().st_size,sha256=sha(part)))
        with pq.ParquetFile(part) as reader:
            table=reader.read_row_group(0)
            day['groups']=[dict(rows=len(rows),arrow_bytes=table.get_total_buffer_size(),
                               min_ts_ms=self.start+delta,max_ts_ms=self.start+delta+5)]
        for member in day['members'].values():
            member['first_ms']+=delta;member['last_ms']+=delta
            for snapshot in member['snapshots']:snapshot['ts_ms']+=delta
        path=self.root/f'day-{offset}.json';atomic_json(path,day)
        bundle_path=self.root/'bundle.json';bundle=json.loads(bundle_path.read_text())
        for entry in bundle['instruments'].values():entry['segments'].append(self.ref(path))
        atomic_json(bundle_path,bundle)
        release=read_release_manifest(self.root);release['datasets'][-1]['release_index_reference']=self.ref(bundle_path)
        write_release_manifest(self.root,release)

    def test_missing_member_day_does_not_block_independent_accepted_intervals(self):
        self.add_day(2)
        request=dict(self.request,instruments=[self.names[-1]],start_date=self.iso(self.start+2*86400000+2),
                     end_date=self.iso(self.start+2*86400000+8))
        report=HistoricalDataCoverage(storage_root=self.root).check(request).as_dict()
        self.assertTrue(report['book_replay']);self.assertEqual(len(report['coverage_intervals']),2)
        rows,_=self.read(request=request)
        self.assertEqual([r['row_offset'] for r in rows],list(range(8)))
        self.assertTrue(all(r['segment_ordinal']==1 for r in rows))
        spanning=dict(request,start_date=self.iso(self.start))
        self.assertFalse(HistoricalDataCoverage(storage_root=self.root).check(spanning).as_dict()['book_replay'])
        with self.assertRaisesRegex(BookReplayUnavailable,'GAP'):self.read(request=spanning)
        before_bootstrap=dict(request,start_date=self.iso(self.start+2*86400000))
        self.assertFalse(HistoricalDataCoverage(storage_root=self.root).check(before_bootstrap).as_dict()['book_replay'])

    def test_contiguous_days_keep_same_ms_rows_and_segment_cursor(self):
        self.add_day(1)
        request=dict(self.request,instruments=[self.names[-1]],end_date=self.iso(self.start+86400000+8))
        all_rows,_=self.read(request=request)
        self.assertEqual([r['segment_ordinal'] for r in all_rows],[0]*8+[1]*8)
        with HistoricalOrderBook(storage_root=self.root).open_replay(**request) as session:
            iterator=session.iter_batches(max_rows=9);first=next(iterator).to_pylist();token=session.continuation
            iterator.close()
        self.assertEqual(first+self.read(after=token,request=request)[0],all_rows)
