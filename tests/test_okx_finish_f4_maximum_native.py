"""Maximum admitted venue windows, original source/writer/SDK chain.

Generated transport ONLY, never provider/host/release authority. Full old
index density is measured separately; these costs cannot price it away.
"""
import hashlib
import json
import os
import resource
import time
import unittest

from storage_manifest import write_release_manifest
from tools.okx_overnight.a1_meter import process_io
from tools.okx_overnight.f_finish_f4_public import _reader
from tests.test_okx_finish_f4_venue_candidate_native import prepared


class MaximumWindowTests(unittest.TestCase):
    def measure(self, kind, count, membership=False):
        import pyarrow.parquet as pq
        cpu=time.process_time();wall=time.monotonic();reads=process_io()['rchar']
        with prepared(kind,count=count,closed_steps=400,membership=membership) as (
                case,model,index,windows,projection,run):
            expected=projection['rows'];self.assertEqual(len(expected),count)
            calls=len(model.calls);self.assertEqual(calls,8 if kind=='open_interest' else (1 if count<=4 else 2))
            result=run();receipt=index.finish();self.assertEqual(len(model.calls),calls)
            tail=index.root/index.prefix/result['shard']['relative_path']
            actual=pq.ParquetFile(tail).read(use_threads=False).to_pylist()
            self.assertEqual(actual,[r for r in expected if r['time']>=windows[0].frontier.certified_end_ms])
            self.assertEqual(len(actual),count-result['overlap']['overlap_rows'])
            # Disposable fixture shadow only, matching the original SDK tests.
            # Its old index is intentionally small, NOT whole real-density IO.
            for source in index.folder.rglob('*'):
                if source.is_file():
                    target=case.root/source.relative_to(index.root)
                    target.parent.mkdir(parents=True,exist_ok=True);os.link(source,target)
            manifest=json.loads((case.root/'_primus_metadata/release_manifest.json').read_bytes())
            entry=manifest['datasets'][0];descriptor=case.root/entry['release_index_reference']['path']
            body=json.loads(descriptor.read_bytes());body['index']=receipt['index']
            descriptor.write_text(json.dumps(body))
            entry['release_index_reference']['sha256']=hashlib.sha256(descriptor.read_bytes()).hexdigest()
            write_release_manifest(case.root,manifest)
            reader=_reader(kind,windows[0].frontier.instrument,case.root)
            query=dict(instrument=windows[0].frontier.instrument.inst_id,start_ms=windows[0].start_ms,
                end_ms=windows[0].end_ms,max_rows=7,max_bytes=128*1024)
            rows=[];cursor=None;pages=0
            while True:
                page=reader.page(**query,cursor=cursor);table=page['table']
                self.assertLessEqual(table.num_rows,7);self.assertLessEqual(table.get_total_buffer_size(),128*1024)
                rows.extend(table.to_pylist());pages+=1;self.assertLessEqual(pages,44)
                cursor=page['cursor']
                if cursor is None:break
            self.assertEqual(rows,expected)
            self.assertFalse(receipt['consumer_released']);self.assertFalse(result['updater_commissioned'])
            if membership:self.assertEqual(receipt['new_universe_rankings_created'],6)
            report=dict(kind=kind,rows=count,features=len(windows),wire_pages=calls,
                sdk_pages=pages,maximum_admitted_window=True,old_index_is_full_density=False,
                new_rows=len(actual),new_rankings=receipt['new_universe_rankings_created'],
                cpu_seconds=time.process_time()-cpu,wall_seconds=time.monotonic()-wall,
                rchar_bytes=process_io()['rchar']-reads,peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                actual_provider_requests=0,consumer_released=False)
            print('F4_MAXIMUM_WINDOW '+json.dumps(report,sort_keys=True),flush=True)

    def test_maximum_300_minute_rows_original_source_overlap_writer_and_cursor(self):
        self.measure('minute',300)

    def test_maximum_100_joined_metric_buckets_all_four_features_and_cursor(self):
        self.measure('open_interest',100)

    def test_exact_two_daily_rows_and_all_six_memberships(self):
        self.measure('daily',2,membership=True)


if __name__=='__main__':unittest.main()
