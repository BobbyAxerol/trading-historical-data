"""Generated source/index/codec regressions, not real exchange acceptance."""
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
import hashlib
import json
from pathlib import Path
import sqlite3
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_journal import encoded
from loaders.okx_venue import METRICS_ID
from storage_manifest import write_release_manifest
from tools.okx_overnight import f4gap_bootstrap as b
from tools.okx_overnight import f_finish_f4_public as public
from tools.okx_overnight import f_finish_f4_venue_candidate as candidate
from tools.okx_overnight.f_finish_f4_venue import Window, VenueWire
from tools.okx_overnight.f_finish_f4_venue_group import group, METRIC_KINDS
from tools.okx_overnight.f_finish_f4_index import TailIndex
from tests.test_okx_finish_f4_acceptance import START, CYCLE
from tests.test_okx_finish_f4_venue_group_native import native_group, project, DEADLINE
from tests.test_okx_venue_reader import VenueReaderTests


def model():
    from tools.okx_overnight.f_finish_f4_venue import Frontier
    from collectors.okx.venue_bars import Instrument
    start=START+100*b.STEP;end=start+72*b.STEP
    f=Frontier('open_interest',Instrument('ETH-USDT-SWAP','SWAP','ETH','USDT'),
        START,START+5*b.STEP,'a'*64,'b'*64)
    spec=b.Bootstrap(start,end,end,end+120000,'c'*64)
    return Window(f,start,end,spec)


class BootstrapPlanTests(unittest.TestCase):
    def test_original_contiguous_path_stays_closed_to_a_jump(self):
        w=model();w.request()
        with self.assertRaisesRegex(QualificationError,'NO_HISTORICAL'):
            replace(w,bootstrap=None).request()

    def test_explicit_document_roundtrip_and_no_fake_overlap(self):
        from tools.okx_overnight.f_finish_f4_cycle import window
        w=model();doc=w.document();self.assertEqual(window(doc),w)
        self.assertFalse(doc['exact_overlap_comparison_required'])
        self.assertTrue(doc['independent_source_audit_required'])
        self.assertEqual(w.new_start_ms,w.start_ms)
        self.assertEqual(b.gap(w)['start_ms'],w.frontier.certified_end_ms)
        self.assertFalse(b.gap(w)['eof'])

    def test_boolean_clock_short_long_open_ended_or_overlapping_island_refused(self):
        w=model()
        for change in (dict(start_ms=True),dict(end_ms=w.end_ms+b.STEP),
                dict(start_ms=w.start_ms+b.STEP),dict(watermark_end_ms=w.end_ms-b.STEP),
                dict(observed_ms=w.end_ms+119999),dict(probe_sha256='latest')):
            with self.subTest(change=change),self.assertRaises(QualificationError):
                replace(w,bootstrap=replace(w.bootstrap,**change)).request()
        f=replace(w.frontier,certified_end_ms=w.start_ms)
        with self.assertRaises(QualificationError):replace(w,frontier=f).request()

    def test_no_bar_daily_foreign_symbol_or_incomplete_metric_group(self):
        w=model()
        for kind in ('minute','daily'):
            with self.assertRaises(QualificationError):replace(w,frontier=replace(w.frontier,kind=kind)).request()
        with self.assertRaises(QualificationError):
            replace(w,frontier=replace(w.frontier,instrument=replace(w.frontier.instrument,
                inst_id='XRP-USDT-SWAP',base='XRP'))).request()
        with self.assertRaises(QualificationError):group((w,))

    def test_every_feature_must_bind_the_same_island_and_probe(self):
        w=model();windows=tuple(replace(w,frontier=replace(w.frontier,kind=k)) for k in METRIC_KINDS)
        group(windows)
        changed=windows[:-1]+(replace(windows[-1],bootstrap=replace(w.bootstrap,probe_sha256='d'*64)),)
        with self.assertRaises(QualificationError):group(changed)

    def test_freshness_is_source_watermark_not_time_of_local_processing(self):
        w=model();w.bootstrap.validate(w.frontier,now_ms=w.end_ms+120000)
        for clock in (w.bootstrap.observed_ms-1,w.end_ms+120000+31*60000):
            with self.assertRaises(QualificationError):w.bootstrap.validate(w.frontier,now_ms=clock)

    def test_annotations_are_type_sensitive_and_not_an_eof_waiver(self):
        body=model().bootstrap.document()
        for change in (dict(source_history_complete=0),dict(genuine_old_overlap=0),
                dict(max_bootstraps_per_instrument=True),dict(gap_disposition='EOF'),dict(extra=True)):
            with self.subTest(change=change),self.assertRaises(QualificationError):b.from_document({**body,**change})


@contextmanager
def native_island():
    """Exact original source+wire audits, generated transport, real Parquet."""
    with native_group(METRIC_KINDS,count=72,closed_steps=300) as (m,journals,original,wire):
        projected=project(journals,original,wire);old=deepcopy(projected['rows'][:2])
        for row in old:row['time']-=100*b.STEP
        case=VenueReaderTests();case.setUp()
        try:
            descriptor,report=case.publish([[old]],dataset=METRICS_ID,kind='metrics')
            base=f'crypto/okx/metrics/dataset={METRICS_ID}/'
            source=case.root/report['index']['path'];old_end=old[-1]['time']+b.STEP
            with sqlite3.connect(source) as db:
                db.execute('UPDATE coverage SET end_ms=?,expected=2,observed=2,missing=0',(old_end,))
            dest=case.root/(base+'snapshot=GENERATED_OLD/index.sqlite');dest.parent.mkdir(parents=True)
            source.rename(dest);report['index']=dict(path=dest.relative_to(case.root).as_posix(),
                sha256=hashlib.sha256(dest.read_bytes()).hexdigest(),bytes=dest.stat().st_size)
            descriptor.write_bytes(encoded(report))
            manifest=json.loads((case.root/'_primus_metadata/release_manifest.json').read_bytes())
            manifest['datasets'][0]['release_index_reference']['sha256']=hashlib.sha256(descriptor.read_bytes()).hexdigest()
            write_release_manifest(case.root,manifest)
            pin=hashlib.sha256((case.root/'_primus_metadata/release_manifest.json').read_bytes()).hexdigest()
            proof=public.probe(case.root.resolve(),'open_interest',original[0].frontier.instrument,
                manifest_sha256=pin,guard=lambda:None,charge=lambda *a:None)
            windows=[]
            for w in original:
                f,_=public._certificate(w.frontier.kind,w.frontier.instrument,proof['certificate']['series_summary'],
                    proof['rows'],snapshot=proof['certificate']['snapshot_sha256'],index=proof['certificate']['index'],
                    witness=proof['physical'])
                spec=b.Bootstrap(w.start_ms,w.end_ms,w.end_ms,m.now,'c'*64)
                windows.append(replace(w,frontier=f,bootstrap=spec))
            windows=tuple(windows)
            actual=VenueWire(venue_windows=windows,pauses=wire.pauses,ledger=m.meter,root=wire.root,
                cycle=CYCLE,clock_ms=lambda:m.now,guard=lambda n:None,growth=lambda:4096,transport=wire.transport)
            root=wire.root.parent/'candidate';root.mkdir()
            index=TailIndex(case.root.resolve(),root,dataset_id=METRICS_ID,
                snapshot_sha256=proof['frontier'].snapshot_sha256,index=report['index'],
                prefix=base+'snapshot=GENERATED_ISLAND',guard=lambda:None,charge=lambda *a:None)
            try:
                def run():return candidate.prepare(index,journals,windows,storage=case.root.resolve(),
                    manifest_sha256=pin,wire=actual,cycle=CYCLE,deadline_ms=DEADLINE,max_pages=3,
                    guard=lambda:None,charge=lambda *a:None)
                yield case,m,index,windows,projected,run,dest
            finally:index.close()
        finally:case.doCleanups()


class BootstrapNativeTests(unittest.TestCase):
    def test_new_island_preserves_old_index_and_real_payload_and_exposes_two_intervals(self):
        import pyarrow.parquet as pq
        with native_island() as (case,m,index,windows,projected,run,old_index):
            old_bytes=old_index.read_bytes();before=list(index.db.execute('SELECT * FROM coverage'))
            calls=len(m.calls);result=run();receipt=index.finish()
            self.assertEqual(len(m.calls),calls);self.assertEqual(old_index.read_bytes(),old_bytes)
            with sqlite3.connect(index.path) as db:
                ranges=db.execute('SELECT * FROM coverage ORDER BY start_ms').fetchall()
                self.assertEqual(ranges[:1],before);self.assertEqual(len(ranges),2)
                self.assertLess(ranges[0][2],ranges[1][1]);self.assertEqual(ranges[1][3:],(72,72,0))
                row=db.execute('SELECT rows,source_complete,source_disposition FROM series').fetchone()
                self.assertEqual(row,(74,0,'SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS'))
            path=index.root/index.prefix/result['shard']['relative_path']
            self.assertEqual(pq.ParquetFile(path).read(use_threads=False).to_pylist(),projected['rows'])
            self.assertEqual(result['overlap']['overlap_rows'],0)
            self.assertEqual(result['overlap']['gap']['source_disposition'],'SOURCE_UNRESOLVED')
            self.assertFalse(receipt['consumer_released'])

    def test_contiguous_index_api_cannot_take_bootstrap_or_silent_fake_overlap(self):
        with native_island() as (_,m,index,windows,projected,run,old_index):
            with self.assertRaisesRegex(QualificationError,'CANNOT_ACCEPT_A_BOOTSTRAP'):
                index.append(windows,projected['rows'],certificate={},overlap={},shard={})

    def test_missing_new_grid_row_stops_before_new_parquet_or_index_part(self):
        with native_island() as (_,m,index,windows,projected,run,old_index):
            old=index.db.execute('SELECT count(*) FROM parts').fetchone()[0]
            changed=deepcopy(projected['rows']);changed.pop()
            from tools.okx_overnight.f_finish_f4_canonical import validate_tail
            with self.assertRaises(QualificationError):validate_tail(windows,changed)
            self.assertEqual(index.db.execute('SELECT count(*) FROM parts').fetchone()[0],old)
