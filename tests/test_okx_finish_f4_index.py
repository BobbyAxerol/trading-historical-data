"""Real generated temp SQLite/metadata, MODELED codec/accepted publication.

Old shard references deliberately need not exist here: this metadata helper
never upgrades them to authenticated source/reader/release proof. Actual
matching native whole gates remain mandatory outside these stdlib fixtures.
"""
from contextlib import contextmanager,closing
from copy import deepcopy
from dataclasses import replace
import hashlib
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_journal import encoded
from loaders.okx_venue import OHLCV_ID,DAILY_ID,METRICS_ID
from tools.okx_overnight import f_finish_f4_index as x,f_finish_f4_public as public
from tools.okx_overnight import f_finish_f4_stage as stage
from tools.okx_overnight import night_n2_release_data as projection
from tools.okx_overnight.f_finish_f4_venue_group import group,METRIC_KINDS
from tests.test_okx_finish_f4_venue_group import run_model,BAR,METRIC


@contextmanager
def fixture(kind='minute',*,alter_db=None):
    with tempfile.TemporaryDirectory() as directory:
        root=Path(directory).resolve();storage=root/'storage';private=root/'private';storage.mkdir();private.mkdir()
        windows,value,_=run_model((kind,) if kind in {'minute','daily'} else METRIC_KINDS)
        first=windows[0];inst=first.frontier.instrument;rows=value['rows'];step=first.frontier.validate()
        old=[r for r in rows if r['time']<first.frontier.certified_end_ms];tail=[r for r in rows if r not in old]
        dataset=OHLCV_ID if kind=='minute' else DAILY_ID if kind=='daily' else METRICS_ID
        family='metrics' if dataset==METRICS_ID else 'ohlcv';base=f'crypto/okx/{family}/dataset={dataset}/'
        old_prefix=base+'snapshot=GENERATED_OLD';source=storage/old_prefix/'index.sqlite';source.parent.mkdir(parents=True)
        with closing(projection.create_index(source)) as db:
            for number,symbol in ((1,inst.inst_id),(2,'BTC-USDT-SWAP')):
                db.execute('INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
                    (number,inst.inst_type,symbol,'metrics' if kind not in {'minute','daily'} else 'bars',rows[0]['interval'],
                    len(old),old[0]['time'],old[-1]['time'],inst.base,inst.quote,inst.expiry_ms,0,'MODELED_NOT_SOURCE_PROOF'))
                db.execute('INSERT INTO parts VALUES(?,?,?,?,?,?,?)',
                    (number,old_prefix+f'/original-{number}.parquet','d'*64,100,len(old),old[0]['time'],old[-1]['time']))
                db.execute('INSERT INTO coverage VALUES(?,?,?,?,?,?)',
                    (number,old[0]['time'],old[-1]['time']+step,len(old),len(old),0))
            db.execute('INSERT INTO universe VALUES(?,?,?,?,?,?)',
                ('core5_usdt_swap',old[0]['time'],old[0]['time']+public.DAY,inst.inst_id,old[0]['time']-public.DAY,0))
            if alter_db:alter_db(db)
            db.commit();before={table:db.execute('SELECT * FROM '+table).fetchall() for table in x.TABLES}
        index=dict(path=old_prefix+'/index.sqlite',sha256=hashlib.sha256(source.read_bytes()).hexdigest(),bytes=source.stat().st_size)
        series=(1,len(old),old[0]['time'],old[-1]['time'],inst.base,inst.quote,inst.expiry_ms,0,'MODELED_NOT_SOURCE_PROOF')
        # Pure certificate binds MODELED physical provenance, not an actual SDK.
        _,certificate=public._certificate(kind,inst,series,old,snapshot=first.frontier.snapshot_sha256,
            index=index,witness=dict(explicit_model_not_physical_source=True))
        frontier=replace(first.frontier,certificate_sha256=hashlib.sha256(encoded(certificate)).hexdigest())
        changed=(replace(first,frontier=frontier),)+tuple(windows[1:])
        # Every feature keeps its own certificate; only the first is used by
        # this metadata append, while original full group proof is still owed.
        windows=changed;comparison=stage.reconcile_projected(windows[0],rows,old,
            validate=lambda r:projection.validate_row(r,'metrics' if kind not in {'minute','daily'} else 'bars'),guard=lambda:None)
        prefix=base+'snapshot=GENERATED_NEW';charges=[]
        candidate=x.TailIndex(storage,private,dataset_id=dataset,snapshot_sha256=frontier.snapshot_sha256,
            index=index,prefix=prefix,guard=lambda:None,charge=lambda *args:charges.append(args))
        try:
            folder=private/prefix/'tail';folder.mkdir()
            file=folder/'part-00000000.parquet';file.write_bytes(b'EXPLICIT_MODELED_CODEC_NOT_PARQUET')
            shard=dict(group_sha256=group(windows)['group_sha256'],
                relative_path='tail/part-00000000.parquet',bytes=file.stat().st_size,
                sha256=hashlib.sha256(file.read_bytes()).hexdigest(),rows=len(tail),first_ms=tail[0]['time'],last_ms=tail[-1]['time'],
                amount_scale=18 if kind=='daily' else 24,native_codec_validated=True,consumer_released=False,old_rows_rewritten=0)
            def append(**changes):
                args=dict(certificate=certificate,overlap=comparison,shard=shard);args.update(changes)
                with patch.object(projection,'fields',side_effect=lambda kind,scale:BAR if kind=='bars' else METRIC):
                    candidate.append(windows,tail,**args)
            yield candidate,append,windows,tail,certificate,comparison,shard,before,file,charges,source
        finally:candidate.close()


class TailIndexTests(unittest.TestCase):
    def test_once_copied_all_old_products_parts_and_universe_survive_typed_tail_metadata(self):
        for kind in ('minute','daily','open_interest'):
            with self.subTest(kind=kind),fixture(kind) as (candidate,append,windows,tail,cert,overlap,shard,before,file,charges,source):
                original=source.read_bytes();append();result=candidate.finish()
                with sqlite3.connect(candidate.path) as db:
                    self.assertEqual(db.execute('SELECT * FROM universe').fetchall(),before['universe'])
                    parts=db.execute('SELECT * FROM parts').fetchall()
                    self.assertEqual(parts[:len(before['parts'])],before['parts'])
                    self.assertEqual(db.execute('SELECT * FROM series WHERE id=2').fetchone(),before['series'][1])
                    row=db.execute('SELECT rows,first_ms,last_ms FROM series WHERE id=1').fetchone()
                    self.assertEqual(row,(len(tail)+cert['series_summary'][1],cert['series_summary'][2],tail[-1]['time']))
                self.assertEqual(source.read_bytes(),original)
                self.assertEqual(list(candidate.root.rglob('*.parquet')),[file])
                self.assertEqual(result['new_universe_rankings_created'],0);self.assertFalse(result['consumer_released'])
                self.assertEqual(result['old_market_shards_rewritten'],0)
                self.assertTrue(any(key=='read_bytes' and size>0 for key,size in charges))

    def test_no_implicit_latest_certificate_or_index_adoption(self):
        for fault in ('snapshot','certificate','index'):
            with self.subTest(fault=fault),fixture() as (candidate,append,w,rows,cert,*rest):
                changed=deepcopy(cert)
                changed['snapshot_sha256' if fault=='snapshot' else 'row_sha256' if fault=='certificate' else 'index']='e'*64
                with self.assertRaises(QualificationError):append(certificate=changed)
                self.assertEqual(candidate.db.execute('SELECT count(*) FROM parts').fetchone()[0],2)

    def test_no_duplicate_tail_or_new_snapshot_empty_success(self):
        with fixture() as (candidate,append,*_):
            with self.assertRaisesRegex(QualificationError,'NONEMPTY_OPEN'):candidate.finish()
            append()
            with self.assertRaisesRegex(QualificationError,'ONE_TAIL_PER_NATIVE_SERIES'):append()
            self.assertEqual(candidate.db.execute('SELECT count(*) FROM parts').fetchone()[0],3)

    def test_wrong_receipt_does_not_overwrite_old_part_metadata(self):
        for field,value in (('sha256','e'*64),('relative_path','../OLD.parquet'),('amount_scale',18),
                ('rows',999),('native_codec_validated',False),('old_rows_rewritten',1)):
            with self.subTest(field=field),fixture() as (candidate,append,w,rows,cert,overlap,shard,*_):
                with self.assertRaises(QualificationError):append(shard={**shard,field:value})
                self.assertEqual(candidate.db.execute('SELECT count(*) FROM parts').fetchone()[0],2)

    def test_original_index_drift_and_new_tail_drift_are_not_green_metadata_acceptance(self):
        for fault in ('old','new'):
            with self.subTest(fault=fault),fixture() as (candidate,append,w,rows,cert,overlap,shard,before,file,charges,source):
                if fault=='old':source.write_bytes(source.read_bytes()+b'CHANGED');operation=append
                else:append();file.write_bytes(b'CHANGED');operation=candidate.finish
                with self.assertRaisesRegex(QualificationError,'CHANGED'):operation()

    def test_missing_or_failed_overlap_never_advances_series_metadata(self):
        with fixture() as (candidate,append,w,rows,cert,overlap,*_):
            for changes in (dict(overlap_rows=0),dict(new_rows=0),dict(consumer_released=True),dict(snapshot_sha256='e'*64)):
                with self.subTest(changes=changes),self.assertRaises(QualificationError):append(overlap={**overlap,**changes})
            self.assertEqual(candidate.db.execute('SELECT * FROM series WHERE id=1').fetchone()[5],cert['series_summary'][1])

    def test_old_gap_is_not_bridged_or_erased_by_a_new_complete_interval(self):
        def gap(db):db.execute('UPDATE coverage SET end_ms=end_ms-60000,expected=expected-1,observed=observed-1 WHERE series_id=1')
        with fixture(alter_db=gap) as (candidate,append,w,rows,cert,*_):
            append();ranges=candidate.db.execute('SELECT start_ms,end_ms FROM coverage WHERE series_id=1 ORDER BY start_ms').fetchall()
            self.assertEqual(len(ranges),2);self.assertEqual(ranges[1][0]-ranges[0][1],60000)


if __name__=='__main__':unittest.main()
