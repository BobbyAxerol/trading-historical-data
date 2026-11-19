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
def fixture(kind='minute',*,alter_db=None,membership=False,rotating=False):
    with tempfile.TemporaryDirectory() as directory:
        root=Path(directory).resolve();storage=root/'storage';private=root/'private';storage.mkdir();private.mkdir()
        windows,value,_=run_model((kind,) if kind in {'minute','daily'} else METRIC_KINDS)
        if membership and kind=='daily':
            window=windows[0];end=window.frontier.certified_end_ms+public.DAY
            windows=(replace(window,end_ms=end),)
            value['rows']=[row for row in value['rows'] if row['time']<end]
        first=windows[0];inst=first.frontier.instrument;rows=value['rows'];step=first.frontier.validate()
        old=[r for r in rows if r['time']<first.frontier.certified_end_ms];tail=[r for r in rows if r not in old]
        dataset=OHLCV_ID if kind=='minute' else DAILY_ID if kind=='daily' else METRICS_ID
        family='metrics' if dataset==METRICS_ID else 'ohlcv';base=f'crypto/okx/{family}/dataset={dataset}/'
        old_prefix=base+'snapshot=GENERATED_OLD';source=storage/old_prefix/'index.sqlite';source.parent.mkdir(parents=True)
        with closing(projection.create_index(source)) as db:
            for number,symbol in ((1,inst.inst_id),(2,'BTC-USDT-SWAP')):
                db.execute('INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
                    (number,inst.inst_type,symbol,'metrics' if kind not in {'minute','daily'} else 'bars',rows[0]['interval'],
                    len(old),old[0]['time'],old[-1]['time'],symbol.split('-')[0],inst.quote,inst.expiry_ms,0,'MODELED_NOT_SOURCE_PROOF'))
                db.execute('INSERT INTO parts VALUES(?,?,?,?,?,?,?)',
                    (number,old_prefix+f'/original-{number}.parquet','d'*64,100,len(old),old[0]['time'],old[-1]['time']))
                db.execute('INSERT INTO coverage VALUES(?,?,?,?,?,?)',
                    (number,old[0]['time'],old[-1]['time']+step,len(old),len(old),0))
            db.execute('INSERT INTO universe VALUES(?,?,?,?,?,?)',
                ('core5_usdt_swap',old[0]['time'],old[0]['time']+public.DAY,inst.inst_id,old[0]['time']-public.DAY,0))
            if membership:
                from collectors.okx.venue_views import DAILY_PRESETS
                db.execute('DELETE FROM universe')
                db.executemany('INSERT INTO universe VALUES(?,?,?,?,?,?)',
                    [(preset,tail[0]['time'],tail[0]['time']+public.DAY,inst.inst_id,old[0]['time'],0)
                     for preset in DAILY_PRESETS if not preset.endswith('_spot')])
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
            index=index,prefix=prefix,guard=lambda:None,charge=lambda *args:charges.append(args),
            ranking_day_ms=tail[0]['time'] if membership and not rotating else None,
            rotating_daily=rotating)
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


def eth_only(db):
    for table in ('parts','coverage'):db.execute('DELETE FROM '+table+' WHERE series_id=2')
    db.execute('DELETE FROM series WHERE id=2')


class DailyMembershipIndexTests(unittest.TestCase):
    def test_exact_appended_daily_cell_extends_all_six_presets_without_rewriting_old_metadata(self):
        with fixture('daily',membership=True,alter_db=eth_only) as (candidate,append,w,tail,cert,overlap,shard,before,file,charges,source):
            old_source=source.read_bytes();append()
            tail[0]['quote_volume']+=1  # Caller mutation cannot change captured ranking.
            result=candidate.finish();day=w[0].frontier.certified_end_ms
            self.assertEqual(result['new_universe_rankings_created'],6)
            self.assertFalse(result['daily_membership_coverage_not_extended'])
            self.assertEqual(result['daily_membership']['expected_series'],1)
            with sqlite3.connect(candidate.path) as db:
                previous=db.execute('SELECT * FROM universe WHERE effective_from_ms<? ORDER BY preset',(day+public.DAY,)).fetchall()
                self.assertEqual(previous,sorted(before['universe']))
                new=db.execute('SELECT * FROM universe WHERE effective_from_ms=? ORDER BY preset',(day+public.DAY,)).fetchall()
            self.assertEqual(len(new),5);self.assertTrue(all(row[4]==day and row[5]==0 for row in new))
            self.assertEqual(len(result['daily_membership']['selections']),6)
            self.assertEqual(source.read_bytes(),old_source);self.assertFalse(result['consumer_released'])

    def test_missing_any_released_eligible_series_refuses_entire_membership_not_a_smaller_universe(self):
        with fixture('daily',membership=True) as (candidate,append,w,tail,cert,overlap,shard,before,*_):
            append()
            with self.assertRaises(QualificationError):candidate.finish()
            self.assertEqual(candidate.db.execute('SELECT * FROM universe').fetchall(),before['universe'])

    def test_membership_gap_or_overlap_stops_before_any_new_ranking_insert(self):
        for delta in (-public.DAY,public.DAY):
            def alter(db):
                eth_only(db)
                db.execute('UPDATE universe SET effective_from_ms=effective_from_ms+?,effective_to_ms=effective_to_ms+?',(delta,delta))
            with self.subTest(delta=delta),fixture('daily',membership=True,alter_db=alter) as (candidate,append,w,tail,cert,overlap,shard,before,*_):
                append()
                with self.assertRaisesRegex(QualificationError,'NEXT_DAY_ONLY'):candidate.finish()
                self.assertEqual(candidate.db.execute('SELECT * FROM universe').fetchall(),before['universe'])

    def test_commit_guard_failure_rolls_back_all_six_preset_inserts(self):
        with fixture('daily',membership=True,alter_db=eth_only) as (candidate,append,w,tail,cert,overlap,shard,before,*_):
            append();original=candidate._account
            def stop():
                if candidate.db.execute('SELECT count(*) FROM universe').fetchone()[0]>len(before['universe']):
                    raise QualificationError('GENERATED_MEMBERSHIP_GUARD_STOP')
                original()
            candidate._account=stop
            with self.assertRaisesRegex(QualificationError,'GUARD_STOP'):candidate.finish()
            self.assertEqual(candidate.db.execute('SELECT * FROM universe').fetchall(),before['universe'])

    def test_minute_metadata_cannot_be_relabeled_as_daily_membership(self):
        with self.assertRaisesRegex(QualificationError,'ONLY_DAILY_DATASET'):
            with fixture('minute',membership=True):pass

    def test_more_than_one_day_cannot_advance_bars_beyond_new_membership(self):
        with fixture('daily',membership=True,alter_db=eth_only) as (candidate,append,w,rows,cert,overlap,shard,before,*_):
            extra=deepcopy(rows[0]);extra['time']+=public.DAY
            extra['known_from_ms']+=public.DAY
            changed=(replace(w[0],end_ms=w[0].end_ms+public.DAY),)
            with patch.object(projection,'fields',return_value=BAR):
                with self.assertRaisesRegex(QualificationError,'ONE_DAY_TAIL_ONLY'):
                    candidate.append(changed,rows+[extra],certificate=cert,overlap=overlap,shard=shard)
            self.assertEqual(candidate.db.execute('SELECT * FROM parts').fetchall(),before['parts'])

    def test_malformed_prior_membership_end_or_ranking_never_becomes_a_contiguous_frontier(self):
        for field in ('effective_to_ms','ranking_day_ms'):
            def alter(db):
                eth_only(db)
                db.execute('UPDATE universe SET '+field+'='+field+'+1')
            with self.subTest(field=field),fixture('daily',membership=True,alter_db=alter) as (candidate,append,w,rows,cert,overlap,shard,before,*_):
                append()
                with self.assertRaisesRegex(QualificationError,'PRIOR_MEMBERSHIP_EXACT'):candidate.finish()
                self.assertEqual(candidate.db.execute('SELECT * FROM universe').fetchall(),before['universe'])


if __name__=='__main__':unittest.main()
