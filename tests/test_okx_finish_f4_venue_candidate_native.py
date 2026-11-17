"""Actual TEMP native/wire/SDK/index chain; matching admitted slot ONLY.

Generated public-looking metadata/transport, NOT host exchange acceptance,
kernel/profile/predecessor/users/publication or actual commissioning evidence.
"""
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import unittest

from collectors.okx.catalog import QualificationError
from loaders.okx_venue import OHLCV_ID,DAILY_ID,METRICS_ID
from storage_manifest import write_release_manifest
from tools.okx_overnight import f_finish_f4_venue_candidate as c
from tools.okx_overnight import f_finish_f4_public as public
from tools.okx_overnight.f_finish_f4_index import TailIndex
from tools.okx_overnight.f_finish_f4_venue import VenueWire
from tools.okx_overnight.f_finish_f4_pauses import TABLE
from tests.test_okx_finish_f4_venue_group_native import native_group,project,DEADLINE
from tests.test_okx_finish_f4_acceptance import CYCLE
from tests.test_okx_venue_reader import VenueReaderTests


@contextmanager
def prepared(kind='minute',*,changed_old=False,membership=False,count=None,closed_steps=20):
    kinds=(kind,) if kind in {'minute','daily'} else c.grouped.METRIC_KINDS
    count=(2 if membership else 8) if count is None else count
    with native_group(kinds,count=count,closed_steps=closed_steps) as (model,journals,original,wire):
        case=VenueReaderTests();case.setUp()
        try:
            value=project(journals,original,wire);old=deepcopy([r for r in value['rows']
                if r['time']<original[0].frontier.certified_end_ms])
            if changed_old:
                field='close' if kind in {'minute','daily'} else 'count_long_short_ratio'
                old[0][field]-=Decimal('.01')
            dataset=OHLCV_ID if kind=='minute' else DAILY_ID if kind=='daily' else METRICS_ID
            descriptor,report=case.publish([[old]],dataset=dataset,kind='metrics' if kind not in {'minute','daily'} else 'bars',
                scale=18 if kind=='daily' else 24)
            family='metrics' if dataset==METRICS_ID else 'ohlcv';base=f'crypto/okx/{family}/dataset={dataset}/'
            source=case.root/report['index']['path']
            # Rebase generated fixture metadata to the exact real publisher's
            # path convention; its generic helper normally uses metadata/.
            with sqlite3.connect(source) as db:
                db.execute('UPDATE coverage SET end_ms=?,expected=?,observed=?,missing=0',
                    (original[0].frontier.certified_end_ms,len(old),len(old)))
                if membership:
                    from collectors.okx.venue_views import DAILY_PRESETS,DAY
                    day=original[0].frontier.certified_end_ms
                    db.executemany('INSERT INTO universe VALUES(?,?,?,?,?,?)',
                        [(preset,day,day+DAY,old[0]['symbol'],day-DAY,0)
                         for preset in DAILY_PRESETS if not preset.endswith('_spot')])
            destination=case.root/(base+'snapshot=GENERATED_OLD/index.sqlite');destination.parent.mkdir(parents=True)
            source.rename(destination)
            report['index']=dict(path=str(destination.relative_to(case.root)),
                sha256=hashlib.sha256(destination.read_bytes()).hexdigest(),bytes=destination.stat().st_size)
            descriptor.write_text(json.dumps(report))
            manifest=json.loads((case.root/'_primus_metadata/release_manifest.json').read_bytes())
            manifest['datasets'][0]['release_index_reference']['sha256']=hashlib.sha256(descriptor.read_bytes()).hexdigest()
            write_release_manifest(case.root,manifest);pin=hashlib.sha256((case.root/'_primus_metadata/release_manifest.json').read_bytes()).hexdigest()
            proof=public.probe(case.root.resolve(),kind,original[0].frontier.instrument,
                manifest_sha256=pin,guard=lambda:None,charge=lambda *a:None)
            frontiers=[]
            for request in kinds:
                frontier,certificate=public._certificate(request,original[0].frontier.instrument,
                    proof['certificate']['series_summary'],proof['rows'],snapshot=proof['certificate']['snapshot_sha256'],
                    index=proof['certificate']['index'],witness=proof['physical'])
                frontiers.append(frontier)
            windows=tuple(replace(window,frontier=frontier) for window,frontier in zip(original,frontiers))
            actual=VenueWire(venue_windows=windows,pauses=wire.pauses,ledger=model.meter,root=wire.root,
                cycle=CYCLE,clock_ms=lambda:model.now,guard=lambda n:None,growth=lambda:4096,transport=model.wire.transport)
            private=wire.root.parent/'canonical';private.mkdir()
            index=TailIndex(case.root.resolve(),private,dataset_id=dataset,snapshot_sha256=proof['frontier'].snapshot_sha256,
                index=proof['certificate']['index'],prefix=base+'snapshot=GENERATED_NEW',guard=lambda:None,charge=lambda *a:None,
                ranking_day_ms=windows[0].frontier.certified_end_ms if membership else None)
            try:
                def run():return c.prepare(index,journals,windows,storage=case.root.resolve(),manifest_sha256=pin,
                    wire=actual,cycle=CYCLE,deadline_ms=DEADLINE,max_pages=3,guard=lambda:None,charge=lambda *a:None)
                yield case,model,index,windows,value,run
            finally:index.close()
        finally:case.doCleanups()


class NativeCandidateChainTests(unittest.TestCase):
    def test_actual_source_wire_public_overlap_native_tail_and_immutable_index_no_extra_get(self):
        import pyarrow.parquet as pq
        for kind in ('minute','daily','open_interest'):
            with self.subTest(kind=kind),prepared(kind) as (case,model,index,windows,projection,run):
                before=len(model.calls);oldmanifest=(case.root/'_primus_metadata/release_manifest.json').read_bytes()
                original_parts=list((case.root/'crypto').rglob('*.parquet'))
                hashes={p:hashlib.sha256(p.read_bytes()).hexdigest() for p in original_parts}
                value=run();receipt=index.finish();self.assertEqual(len(model.calls),before)
                path=index.root/index.prefix/value['shard']['relative_path']
                rows=pq.ParquetFile(path).read(use_threads=False).to_pylist()
                self.assertEqual(rows,[r for r in projection['rows'] if r['time']>=windows[0].frontier.certified_end_ms])
                self.assertEqual((case.root/'_primus_metadata/release_manifest.json').read_bytes(),oldmanifest)
                self.assertTrue(all(hashlib.sha256(p.read_bytes()).hexdigest()==sha for p,sha in hashes.items()))
                self.assertFalse(receipt['consumer_released']);self.assertFalse(value['updater_commissioned'])
                if kind=='open_interest':
                    reference=value['feature_provenance_reference'];proof=index.root/reference['path']
                    self.assertEqual(hashlib.sha256(proof.read_bytes()).hexdigest(),reference['sha256'])

    def test_actual_changed_old_value_records_atomic_shared_stops_without_writing_new_tail(self):
        for kind in ('minute','open_interest'):
            with self.subTest(kind=kind),prepared(kind,changed_old=True) as (case,model,index,windows,projection,run):
                before=len(model.calls)
                with self.assertRaisesRegex(QualificationError,c.REVISION):run()
                self.assertEqual(len(model.calls),before);self.assertEqual(list(index.folder.rglob('*.parquet')),[])
                self.assertEqual(model.shared.db.execute('SELECT count(*) FROM '+TABLE).fetchone()[0],len(windows))

    def test_actual_synthetic_unified_snapshot_sdk_reads_both_retained_and_new_parts(self):
        with prepared() as (case,model,index,windows,projection,run):
            value=run();receipt=index.finish()
            # Generated disposable test ONLY: construct an accepted-looking
            # unified shadow exactly as the existing SDK fixtures do. No real
            # runtime manifest/reader/user/CAS authority is exercised.
            for source in index.folder.rglob('*'):
                if source.is_file():
                    target=case.root/source.relative_to(index.root);target.parent.mkdir(parents=True,exist_ok=True)
                    os.link(source,target)
            old=json.loads((case.root/'_primus_metadata/release_manifest.json').read_bytes())
            descriptor=case.root/old['datasets'][0]['release_index_reference']['path']
            report=json.loads(descriptor.read_bytes());report['index']=receipt['index'];descriptor.write_text(json.dumps(report))
            old['datasets'][0]['release_index_reference']['sha256']=hashlib.sha256(descriptor.read_bytes()).hexdigest()
            write_release_manifest(case.root,old)
            reader=public._reader('minute',windows[0].frontier.instrument,case.root)
            result=reader.page(windows[0].frontier.instrument.inst_id,start_ms=windows[0].start_ms,
                end_ms=windows[0].end_ms,max_rows=300,max_bytes=8*1024**2)
            self.assertEqual(result['table'].to_pylist(),projection['rows'])
            self.assertIsNone(result['cursor']);self.assertFalse(receipt['consumer_released'])

    def test_native_daily_tail_and_new_previous_close_membership_are_read_by_original_sdk(self):
        import datetime as dt
        from collectors.okx.venue_views import DAY
        from loaders.okx_venue import OKXDailyMatrix
        with prepared('daily',membership=True) as (case,model,index,windows,projection,run):
            old_manifest=(case.root/'_primus_metadata/release_manifest.json').read_bytes()
            before=len(model.calls);run();receipt=index.finish()
            self.assertEqual(len(model.calls),before)
            self.assertEqual(receipt['new_universe_rankings_created'],6)
            self.assertFalse(receipt['consumer_released'])
            self.assertEqual((case.root/'_primus_metadata/release_manifest.json').read_bytes(),old_manifest)
            # Disposable generated shadow ONLY, never a host/runtime CAS.
            for source in index.folder.rglob('*'):
                if source.is_file():
                    target=case.root/source.relative_to(index.root);target.parent.mkdir(parents=True,exist_ok=True)
                    os.link(source,target)
            manifest=json.loads(old_manifest)
            descriptor=case.root/manifest['datasets'][0]['release_index_reference']['path']
            report=json.loads(descriptor.read_bytes());report['index']=receipt['index'];descriptor.write_text(json.dumps(report))
            manifest['datasets'][0]['release_index_reference']['sha256']=hashlib.sha256(descriptor.read_bytes()).hexdigest()
            write_release_manifest(case.root,manifest)
            reader=OKXDailyMatrix(storage_root=case.root)
            # The new membership is for the NEXT day. Inspect it through
            # the original SDK separately from today's one-day tail value.
            start=windows[0].frontier.certified_end_ms
            begin=dt.datetime.fromtimestamp(start//1000,dt.timezone.utc)
            end=dt.datetime.fromtimestamp((start+DAY)//1000,dt.timezone.utc)
            newday=start+DAY
            selected=reader._membership('top25_usdt_swap_previous_close',
                [(windows[0].frontier.instrument.inst_id,newday,newday+DAY)],False)
            self.assertEqual(selected,{(newday,windows[0].frontier.instrument.inst_id):True})
            result=reader.load('quote_volume',symbols=windows[0].frontier.instrument.inst_id,
                start_date=begin,end_date=end,universe='top25_usdt_swap_previous_close',strict_pit=False)
            self.assertEqual(result.shape,(1,1))
            expected=next(row['quote_volume'] for row in projection['rows'] if row['time']==start)
            # Existing pandas compatibility view is floating; the canonical
            # Arrow page must independently retain exact Decimal values.
            page=reader.page(windows[0].frontier.instrument.inst_id,start_ms=start,end_ms=start+DAY,
                max_rows=1,max_bytes=8*1024**2)
            self.assertEqual(page['table'].column('quote_volume').to_pylist(),[expected])
            self.assertEqual(result.iloc[0,0],float(expected))
            with self.assertRaisesRegex(ValueError,'PIT membership is not verified'):
                reader.load('quote_volume',symbols=windows[0].frontier.instrument.inst_id,
                    start_date=begin,end_date=end,universe='top25_usdt_swap_previous_close',strict_pit=True)


if __name__=='__main__':unittest.main()
