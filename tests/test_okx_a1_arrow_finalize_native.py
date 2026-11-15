"""Prepared matching Arrow/DuckDB fixtures; ordinary slot, NOT_RUN at preparation."""
from copy import deepcopy
from pathlib import Path
import sqlite3
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_storage import schema, NONBOOK_NUMERIC_PROFILE
from tools.okx_overnight.a1_arrow_finalize import finalize


class NativeFinalizationTests(unittest.TestCase):
    def write(self, db, output, *, expected=None, batch_rows=2):
        output.mkdir()
        destination=output/'r';destination.mkdir()
        return finalize(db, destination, prefix='r', expected=expected or {},
            guard=lambda: None, charge=lambda n: None, budget=lambda: None,
            index_cap=4*1024**2, payload_cap=64*1024**2, max_parts=100000, batch_rows=batch_rows)

    def read_parts(self, root):
        import pyarrow.parquet as pq
        rows=[]
        for path in sorted((root/'r').glob('part-*.parquet')):
            with pq.ParquetFile(path) as part: rows.extend(part.read(use_threads=False).to_pylist())
        return rows

    def test_full_values_and_index_stats_equal_original_pipeline(self):
        import duckdb
        from tests.test_okx_nonbook_archive import NonbookArchiveTests
        from tests.test_okx_overnight_a1_pipeline import A1PipelineTests
        from tools.okx_overnight.a1_pipeline import build
        fixture=NonbookArchiveTests(); helper=A1PipelineTests()
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            rows=[fixture.trade(trade=trade) for trade in ('9007199254740994','9','9007199254740993','9')]
            artifact,_=helper.artifact(root,'input',rows)
            original=build([artifact],root/'original',prefix='r',guard=lambda:None)
            columns=','.join('"'+name+'"' for name in schema(NONBOOK_NUMERIC_PROFILE).names)
            sql=('SELECT '+columns+' FROM events QUALIFY row_number() OVER '
                '(PARTITION BY series_kind,instrument,coalesce(bar,\'\'),event_key ORDER BY _ingest_ordinal)=1 '
                'ORDER BY series_kind,instrument,coalesce(bar,\'\'),event_ts_ms,_trade_len,_trade_digits,event_key')
            with duckdb.connect(str(root/'original/_scratch/reconciliation.duckdb'),read_only=True) as db:
                db.execute(sql); result=self.write(db,root/'new')
            self.assertEqual(self.read_parts(root/'new'),helper.values(root/'original',original))
            self.assertEqual(result['rows'],original['rows'])
            with sqlite3.connect(root/'new/r/index.sqlite') as got, sqlite3.connect(root/'original/r/index.sqlite') as want:
                self.assertEqual(got.execute('SELECT * FROM series').fetchall(),want.execute('SELECT * FROM series').fetchall())
                self.assertEqual(got.execute('SELECT * FROM coverage').fetchall(),want.execute('SELECT * FROM coverage').fetchall())
                # Exercise the actual public-root/relative-prefix relationship,
                # not merely a glob that can hide an invalid index reference.
                import pyarrow.parquet as pq
                from collectors.okx.numeric_archive import sha
                for relative,pin,length,count in got.execute('SELECT path,sha,bytes,rows FROM parts'):
                    part=root/'new'/relative
                    self.assertTrue(part.is_file());self.assertEqual(part.stat().st_size,length)
                    self.assertEqual(sha(part),pin)
                    with pq.ParquetFile(part) as reader:self.assertEqual(reader.metadata.num_rows,count)
            self.assertFalse((root/'new/r/candidate.json').exists())
            # A generated PRIVATE test descriptor only. No accepted manifest,
            # source-proof flag or real capture receipt is fabricated/changed.
            from collectors.okx.numeric_archive import atomic_json,sha
            from tools.okx_overnight.a1_benchmark import PrivateA1Harness
            descriptor=deepcopy(original);index=root/'new/r/index.sqlite'
            descriptor['index']=dict(path='r/index.sqlite',bytes=index.stat().st_size,sha256=sha(index))
            candidate=root/'new/r/candidate.json';atomic_json(candidate,descriptor)
            reader=PrivateA1Harness(root/'new','r/candidate.json',sha(candidate))
            values=self.read_parts(root/'new');cursor=None;actual=[]
            for _ in range(len(values)+1):
                page=reader.page(kind='trades',instrument=values[0]['instrument'],
                    start_ms=values[0]['event_ts_ms'],end_ms=values[-1]['event_ts_ms']+1,
                    max_rows=1,max_bytes=65536,cursor=cursor)
                actual.extend(page['table'].to_pylist());cursor=page['cursor']
                if cursor is None:break
            self.assertIsNone(cursor)
            self.assertEqual(actual,values)
            self.assertFalse(reader.release['consumer_released'])

    def test_all_product_fields_remain_exact_and_metadata_restored(self):
        import duckdb
        import pyarrow as pa
        import pyarrow.parquet as pq
        from tests.test_okx_a1_prepared_exact import PreparedExactTests
        values=[PreparedExactTests().fixture(kind,module)[1] for kind in ('SPOT','SWAP','FUTURES','OPTION')
            for module in ('1','2')]
        values.sort(key=lambda r:(r['series_kind'],r['instrument'],r['bar'] or '',r['event_ts_ms'],
            len(r['trade_id'] or '0'),r['trade_id'] or '0',r['event_key']))
        table=pa.Table.from_pylist(values,schema=schema(NONBOOK_NUMERIC_PROFILE))
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            with duckdb.connect(':memory:') as db:
                db.register('input_rows',table); db.execute('SELECT * FROM input_rows')
                result=self.write(db,root/'out')
            self.assertEqual(self.read_parts(root/'out'),values)
            self.assertFalse(result['source_proof_verified']);self.assertFalse(result['consumer_released'])
            for path in (root/'out/r').glob('part-*.parquet'):
                with pq.ParquetFile(path) as part:
                    self.assertTrue(part.schema_arrow.equals(table.schema,check_metadata=True))

    def test_wrong_native_numeric_schema_is_not_cast_from_float(self):
        import duckdb
        import pyarrow as pa
        from tests.test_okx_a1_prepared_exact import PreparedExactTests
        _,row=PreparedExactTests().fixture()
        table=pa.Table.from_pylist([row],schema=schema(NONBOOK_NUMERIC_PROFILE))
        field=table.schema.get_field_index('price')
        table=table.set_column(field,'price',pa.array([1.25],type=pa.float64()))
        with tempfile.TemporaryDirectory() as folder,duckdb.connect(':memory:') as db:
            db.register('input_rows',table);db.execute('SELECT * FROM input_rows')
            with self.assertRaisesRegex(QualificationError,'EXACT_NATIVE_SCHEMA'):
                self.write(db,Path(folder)/'out')

    def test_coverage_keeps_missing_minutes_and_input_counts_unchanged(self):
        import duckdb
        import pyarrow as pa
        from tests.test_okx_a1_prepared_exact import PreparedExactTests
        _,row=PreparedExactTests().fixture(module='2')
        start=row['event_ts_ms']; expected={('bars',row['instrument'],'1m'):
            [dict(start_ms=start,end_ms=start+120000,observed=0)]}
        before=deepcopy(expected)
        table=pa.Table.from_pylist([row],schema=schema(NONBOOK_NUMERIC_PROFILE))
        with tempfile.TemporaryDirectory() as folder,duckdb.connect(':memory:') as db:
            db.register('input_rows',table);db.execute('SELECT * FROM input_rows')
            result=self.write(db,Path(folder)/'out',expected=expected)
            self.assertEqual(result['gap_buckets'],1);self.assertFalse(result['expected_intervals_complete'])
            self.assertEqual(expected,before)

    def test_large_group_splits_at_4096_without_full_row_python_rebuild(self):
        import duckdb
        import hashlib
        import pyarrow as pa
        import pyarrow.parquet as pq
        from tests.test_okx_a1_prepared_exact import PreparedExactTests
        _,row=PreparedExactTests().fixture()
        # Generated writer-only rows; not source/normalization qualification.
        rows=[dict(row,trade_id=str(i+1),event_key=hashlib.sha256(str(i).encode()).hexdigest())
            for i in range(4097)]
        table=pa.Table.from_pylist(rows,schema=schema(NONBOOK_NUMERIC_PROFILE))
        with tempfile.TemporaryDirectory() as folder,duckdb.connect(':memory:') as db:
            root=Path(folder);db.register('input_rows',table);db.execute('SELECT * FROM input_rows')
            result=self.write(db,root/'out',batch_rows=256)
            self.assertEqual((result['rows'],result['parts']),(4097,2))
            self.assertEqual(self.read_parts(root/'out'),rows)
            for path in (root/'out/r').glob('part-*.parquet'):
                with pq.ParquetFile(path) as part:
                    self.assertLessEqual(part.metadata.num_rows,4096)
                    self.assertLessEqual(part.read(use_threads=False).get_total_buffer_size(),8*1024**2)

    def test_out_of_order_result_stops_without_any_candidate_descriptor(self):
        import duckdb
        import pyarrow as pa
        from tests.test_okx_a1_prepared_exact import PreparedExactTests
        _,row=PreparedExactTests().fixture()
        rows=[dict(row,trade_id='2'),dict(row,trade_id='1')]
        table=pa.Table.from_pylist(rows,schema=schema(NONBOOK_NUMERIC_PROFILE))
        with tempfile.TemporaryDirectory() as folder,duckdb.connect(':memory:') as db:
            root=Path(folder);db.register('input_rows',table);db.execute('SELECT * FROM input_rows')
            with self.assertRaisesRegex(QualificationError,'CANONICAL_ORDER'):
                self.write(db,root/'out',batch_rows=1)
            self.assertFalse((root/'out/r/candidate.json').exists())

    def test_overlapping_or_precounted_intervals_are_not_accepted(self):
        import duckdb
        import pyarrow as pa
        from tests.test_okx_a1_prepared_exact import PreparedExactTests
        _,row=PreparedExactTests().fixture(module='2')
        start=row['event_ts_ms']; interval=dict(start_ms=start,end_ms=start+120000,observed=0)
        for own in ([interval,dict(interval)], [dict(interval,observed=1)]):
            with self.subTest(own=own),tempfile.TemporaryDirectory() as folder,duckdb.connect(':memory:') as db:
                table=pa.Table.from_pylist([row],schema=schema(NONBOOK_NUMERIC_PROFILE))
                db.register('input_rows',table);db.execute('SELECT * FROM input_rows')
                with self.assertRaises(QualificationError):
                    self.write(db,Path(folder)/'out',expected={('bars',row['instrument'],'1m'):own})
