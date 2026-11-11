"""Offline public-index fixtures; never publish actual operator state."""
import copy
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT/'collectors/okx/liquidity_pilot'))
from liquidity import Store, base_row
from liquidity_parquet import compact_once
from collectors.okx.liquidity_pilot.public_snapshot import build_snapshot
from loaders.okx_liquidity import (CONTRACT, RFQ_ID, NITRO_ID, DATASETS, HistoricalRfqExecutions,
                                  HistoricalNitroHistory, expected_schema)
from storage_manifest import write_release_manifest, StorageCompatibilityError
from tests.test_storage_manifest import manifest
from tests.liquidity_pilot.test_reader_candidate import expected_schema as writer_schema


class PublicSnapshotTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name);self.pilot = self.root/'pilot'
        self.store = Store(self.pilot, {'test':'offline-public-snapshot'})
        self.addCleanup(self.store.db.close)
        self.shadow = self.root/'shadow';self.prefix='crypto/okx/liquidity/version=v1/snapshot=test'

    def row(self, key, event, *, dataset='rfq_leg', instrument='ETH-USDT', **extra):
        row = base_row(dataset, instrument, event, 1700000000000, key, '0'*64, 0)
        row.update(price='-0.000000000000000001', quantity='1.000000000000000001', raw_json='{}', **extra)
        return row

    def save(self, rows):
        self.store.commit(rows)
        while compact_once(self.store, lambda:None, force=True):pass

    def build(self):
        report=build_snapshot(self.pilot,self.shadow,prefix=self.prefix,snapshot_id='fixture-v1',guard=lambda:None)
        doc = manifest(contracts=['hmd-loader-v1', CONTRACT])
        for dataset in (RFQ_ID,NITRO_ID):
            doc['datasets'].append(dict(dataset_id=dataset, canonical_schema_version='hmd.okx.liquidity.v1',
                partition_layout_version='immutable-series-index-v1', supported_loader_contract_versions=[CONTRACT],
                source_report_reference=self.prefix+'/release.json',release_index_reference=dict(path=self.prefix+'/release.json',
                sha256=hashlib.sha256((self.shadow/self.prefix/'release.json').read_bytes()).hexdigest())))
        write_release_manifest(self.shadow,doc)
        return report,HistoricalRfqExecutions(storage_root=self.shadow)

    def query(self, reader, **extra):
        args=dict(dataset='rfq_leg',instrument='ETH-USDT',start_ms=100,end_ms=1000)
        args.update(extra);return reader.page(**args)

    def test_schema_preserves_origin_and_exact_financial_types(self):
        for dataset in DATASETS:self.assertTrue(expected_schema(dataset).equals(writer_schema(dataset),check_metadata=True))
        self.save([self.row('a',200)])
        report,reader=self.build();page=self.query(reader)
        value=page['table'].to_pylist()[0]
        self.assertEqual(value['price'],Decimal('-0.000000000000000001'))
        self.assertEqual(value['quantity'],Decimal('1.000000000000000001'))
        self.assertTrue(report['exact_all_row_readback']);self.assertEqual(report['new_parquet_payload_bytes'],0)

    def test_index_is_public_only_typed_and_hardlinked(self):
        self.save([self.row('a',200)])
        report,reader=self.build()
        with sqlite3.connect(self.shadow/self.prefix/'locator.sqlite') as db:
            names={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertEqual(names,{'parts','series','events'})
            relative=db.execute('SELECT path FROM parts').fetchone()[0]
        original=self.pilot/self.store.db.execute('SELECT path FROM parts').fetchone()[0]
        self.assertTrue(original.samefile(self.shadow/relative))
        serialized=(self.shadow/self.prefix/'locator.sqlite').read_bytes()
        self.assertNotIn(b'raw_json',serialized);self.assertNotIn(str(self.pilot).encode(),serialized)

    def test_event_order_ties_and_half_open_pagination(self):
        self.save([self.row('z',400),self.row('a',100),self.row('b',100),self.row('end',1000)])
        _,reader=self.build();cursor=None;ids=[]
        while True:
            page=self.query(reader,cursor=cursor,max_rows=1)
            ids.extend(page['table'].column('record_id').to_pylist());cursor=page['cursor']
            if cursor is None:break
        self.assertEqual(ids,['a','b','z'])

    def test_query_and_snapshot_cursor_binding(self):
        self.save([self.row('a',200),self.row('b',300)])
        _,reader=self.build();page=self.query(reader,max_rows=1)
        with self.assertRaisesRegex(ValueError,'another query'):
            self.query(reader,cursor=page['cursor'],end_ms=1100)
        with self.assertRaises(ValueError):self.query(reader,cursor='W10=')

    def test_concurrent_capture_never_changes_frozen_snapshot(self):
        self.save([self.row('a',200),self.row('b',400)])
        _,reader=self.build();page=self.query(reader,max_rows=1)
        self.save([self.row('new',300)])
        tail=self.query(reader,cursor=page['cursor'])
        self.assertEqual(tail['table'].column('record_id').to_pylist(),['b'])
        self.assertEqual(self.query(reader)['rows'],2)

    def test_pending_rows_excluded_and_reported(self):
        self.save([self.row('a',200)]);self.store.commit([self.row('pending',300)])
        report,reader=self.build();self.assertEqual(report['pending_source_rows'],1)
        self.assertEqual(self.query(reader)['rows'],1)

    def test_coverage_uses_index_not_private_state(self):
        self.save([self.row('a',200),self.row('b',400)])
        _,reader=self.build();coverage=reader.coverage(dataset='rfq_leg',instrument='ETH-USDT')
        self.assertEqual((coverage['rows'],coverage['first_ms'],coverage['last_ms']),(2,200,400))
        self.assertFalse(coverage['continuity_certified'])

    def test_blocked_sample_excluded_and_not_readable(self):
        self.save([self.row('a',200),self.row('bad',300,dataset='nitro_sample_book_l5')])
        report,reader=self.build();self.assertEqual(report['rows'],1)
        with self.assertRaises(ValueError):self.query(reader,dataset='nitro_sample_book_l5')

    def test_candle_timeframe_and_cross_product_boundaries(self):
        self.save([self.row('a',200,dataset='nitro_candle',instrument='ETH-USDT_ETH-USDT-SWAP',bar='1m')])
        _,rfq=self.build();reader=HistoricalNitroHistory(storage_root=self.shadow)
        with self.assertRaises(ValueError):self.query(rfq,dataset='nitro_candle')
        args=dict(dataset='nitro_candle',instrument='ETH-USDT_ETH-USDT-SWAP',start_ms=100,end_ms=1000)
        with self.assertRaises(ValueError):reader.page(**args)
        self.assertEqual(reader.page(**args,bar='1m')['rows'],1)
        self.assertEqual(reader.page(**args,bar='1Dutc')['rows'],0)

    def test_part_corruption_fails_closed(self):
        self.save([self.row('a',200)]);_,reader=self.build()
        path=next((self.shadow/self.prefix).rglob('*.parquet'))
        with path.open('r+b') as f:f.seek(20);byte=f.read(1);f.seek(20);f.write(bytes([byte[0]^1]))
        with self.assertRaisesRegex(ValueError,'SHA256'):self.query(reader)

    def test_index_mutation_between_pages_fails_closed(self):
        self.save([self.row('a',200)]);_,reader=self.build()
        with reader.index.open('ab') as f:f.write(b'x')
        with self.assertRaisesRegex(ValueError,'index changed'):self.query(reader)

    def test_range_row_byte_and_path_bounds(self):
        self.save([self.row('a',200)]);_,reader=self.build()
        for args in ({'max_rows':True},{'max_rows':4097},{'max_bytes':0},{'end_ms':100}):
            with self.subTest(args=args),self.assertRaises(ValueError):self.query(reader,**args)
        with self.assertRaisesRegex(ValueError,'escaping'):
            from loaders.okx_liquidity import _path
            _path(self.shadow,'../private')

    def test_metadata_and_source_credentials_refused(self):
        self.save([self.row('a',200,password='not-a-real-secret')])
        with self.assertRaisesRegex(ValueError,'credential'):
            build_snapshot(self.pilot,self.shadow,prefix=self.prefix,snapshot_id='bad',guard=lambda:None)

    def test_nested_provider_json_credentials_refused(self):
        row=self.row('a',200);row['raw_json']='{"inner":{"api_key":"fixture"}}'
        self.save([row])
        with self.assertRaisesRegex(ValueError,'credential'):self.build()

    def test_nested_provider_json_private_paths_refused(self):
        row=self.row('a',200);row['raw_json']='{"path":"/home/another/private"}'
        self.save([row])
        with self.assertRaisesRegex(ValueError,'host path'):self.build()

    def test_source_status_is_frozen_allowlisted_and_not_invented(self):
        self.save([self.row('a',200)])
        self.store.set('rfq_history',dict(status='OLDER_CURSOR_IN_PROGRESS',pages=1,password='excluded'))
        self.store.set('candles_history:ETH:1m',dict(status='OLDER_CURSOR_IN_PROGRESS',observed_missing_buckets=3))
        report,reader=self.build()
        self.assertEqual(report['source_disposition']['rfq_history'],dict(status='OLDER_CURSOR_IN_PROGRESS',pages=1))
        self.assertNotIn('EOF',report['quality']['rfq_history'])
        self.assertEqual(reader.coverage(dataset='rfq_leg',instrument='ETH-USDT')['source_disposition'],report['source_disposition'])
        self.assertEqual(report['source_disposition']['candles_history:ETH:1m']['observed_missing_buckets'],3)

    def test_public_exports_and_default_storage_root(self):
        self.save([self.row('a',200)]);self.build()
        from data_loader import HistoricalRfqExecutions as legacy
        from primus.historical_market_data import HistoricalRfqExecutions as namespaced
        self.assertIs(legacy,namespaced)
        with patch.dict('os.environ',{'HISTORICAL_MARKET_DATA_ROOT':str(self.shadow)}):
            self.assertEqual(self.query(legacy())['rows'],1)

    def test_small_descriptor_and_streaming_catalogue(self):
        self.save([self.row('a',200),self.row('b',300,instrument='ETH-OTHER')])
        report,reader=self.build()
        self.assertNotIn('coverage',reader.release)
        ref=reader.release['coverage_catalogue_reference'];path=self.shadow/ref['path']
        self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(),ref['sha256'])
        with path.open() as stream:entries=[json.loads(line) for line in stream]
        self.assertEqual(entries,report['coverage'])
        self.assertEqual(reader.release['coverage_summary']['rfq_leg']['rows'],2)
        self.assertLess((self.shadow/self.prefix/'release.json').stat().st_size,1024**2)

    def test_immutable_destination_and_size_cap_stop(self):
        self.save([self.row('a',200)]);self.build()
        with self.assertRaisesRegex(ValueError,'new shadow'):
            build_snapshot(self.pilot,self.shadow,prefix=self.prefix,snapshot_id='repeat',guard=lambda:None)
        with self.assertRaisesRegex(ValueError,'index.*cap'):
            build_snapshot(self.pilot,self.root/'too-small',prefix=self.prefix,snapshot_id='small',guard=lambda:None,index_cap=1)

    def test_unreleased_manifest_never_bypassed(self):
        self.save([self.row('a',200)]);self.build()
        doc=json.loads((self.shadow/'_primus_metadata/release_manifest.json').read_bytes());doc['status']='draft'
        write_release_manifest(self.shadow,doc)
        with self.assertRaises(StorageCompatibilityError):HistoricalRfqExecutions(storage_root=self.shadow)


if __name__=='__main__':unittest.main()
