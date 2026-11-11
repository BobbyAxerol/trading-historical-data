import base64
import datetime as dt
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from collectors.okx.core30 import (BookEvidence, normalize, verify_result, resume_limits,
                                  extend_resume_authority, monitor_health, MonitorGate)
from collectors.okx.numeric_archive import ArchiveError, sha, atomic_json
from loaders.okx_archive import OkxArchiveError, SourceProfileUnqualified
from loaders.okx_books import CoreBookReader


class EvidenceTests(unittest.TestCase):
    def test_reviewed_extension_changes_only_total_cpu_and_deadline(self):
        original=dict(deadline_epoch=1000,inventory_sha256='inventory',manifest_sha256='manifest',
                      limits=dict(cpu_seconds=24000,expanded_bytes=1000,output_bytes=2000),inputs=['unchanged'])
        extension=dict(status='OWNER_APPROVED_CORE30_RESUME_20261108',original_packet_sha256='original',
                       failure_sha256='failure',inventory_sha256='inventory',manifest_sha256='manifest',
                       cpu_seconds_total=48000,deadline_epoch=1794186000)
        authority=extend_resume_authority(original,extension,'original','failure',1001)
        limits,expanded,charged=resume_limits(authority,dict(cpu_seconds=18489.4125,expanded_bytes=400),[],1001)
        self.assertEqual(limits,dict(cpu_seconds=29510,expanded_bytes=1000,output_bytes=2000))
        self.assertEqual(authority['deadline_epoch'],1794186000)
        self.assertEqual(original['limits']['cpu_seconds'],24000)
        self.assertEqual(authority['inputs'],original['inputs'])

    def test_extension_rejects_changed_evidence_caps_or_expiry(self):
        original=dict(deadline_epoch=1000,inventory_sha256='inventory',manifest_sha256='manifest',
                      limits=dict(cpu_seconds=24000,expanded_bytes=1000,output_bytes=2000))
        extension=dict(status='OWNER_APPROVED_CORE30_RESUME_20261108',original_packet_sha256='original',
                       failure_sha256='failure',inventory_sha256='inventory',manifest_sha256='manifest',
                       cpu_seconds_total=48000,deadline_epoch=1794186000)
        for change in (dict(original_packet_sha256='other'),dict(failure_sha256='other'),
                       dict(inventory_sha256='other'),dict(manifest_sha256='other'),
                       dict(cpu_seconds_total=48001),dict(deadline_epoch=1794186001),dict(status='proposed')):
            with self.subTest(change=change),self.assertRaises(ArchiveError):
                extend_resume_authority(original,dict(extension,**change),'original','failure',1001)
        with self.assertRaises(ArchiveError):
            extend_resume_authority(original,extension,'original','failure',1794186000)

    def test_resume_debits_all_attempts_without_resetting_any_cap(self):
        original=dict(deadline_epoch=1000,limits=dict(cpu_seconds=100,expanded_bytes=1000,output_bytes=2000))
        limits,expanded,charged=resume_limits(original,dict(cpu_seconds=20.2,expanded_bytes=400),
                                             [dict(cpu_seconds=9.1)],999)
        self.assertEqual(limits,dict(cpu_seconds=70,expanded_bytes=1000,output_bytes=2000))
        self.assertEqual(expanded,400);self.assertAlmostEqual(charged,29.3)

    def test_resume_rejects_exhausted_or_unknown_receipts(self):
        original=dict(deadline_epoch=1000,limits=dict(cpu_seconds=100,expanded_bytes=1000,output_bytes=2000))
        for receipt,now in ((dict(cpu_seconds=1,expanded_bytes=1),1000),
                            (dict(cpu_seconds=100,expanded_bytes=1),0),
                            (dict(cpu_seconds=1,expanded_bytes=1000),0),
                            (dict(cpu_seconds=-1,expanded_bytes=1),0),
                            (dict(cpu_seconds=float('nan'),expanded_bytes=1),0)):
            with self.assertRaises(ArchiveError):resume_limits(original,receipt,[],now)

    def test_state_depth_is_not_mutation_count_and_no_sequence_invented(self):
        a=BookEvidence()
        a.accept((0,0,'X',0,1,[(1000-i,1,1) for i in range(400)],[(1100,1,1)]),0,0)
        a.accept((0,1,'X',1,2,[(1000-i,0,0) for i in range(399)]+[(500-i,1,1) for i in range(400)],[]),0,1)
        self.assertEqual(a.metrics['delete_existing_entries'],399)
        self.assertFalse(a.report()['replay_qualified'])
        self.assertEqual(a.report()['continuity'],'UNVERIFIABLE_NO_SEQUENCE')

    def test_snapshot_padding_only_trailing_and_cursor_monotonic(self):
        for levels in ([(0,0,0),(1,1,1)],[(1,1,1),(2,1,1)]):
            with self.assertRaises(ArchiveError):BookEvidence().accept((0,0,'X',0,1,levels,[]),0,0)


class MonitorTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'monitor.json'
        self.epoch=dt.datetime(2026,11,8,tzinfo=dt.timezone.utc).timestamp()
        self.elapsed=0;self.events=[];self.checks=0

    def write(self,**changes):
        atomic_json(self.path,dict(dict(status='pass',updated_at=dt.datetime.fromtimestamp(
            self.epoch+self.elapsed,dt.timezone.utc).isoformat(),blocked_checks=[],
            operational_status='pass_with_accepted_waivers',webhook={'secret':'DO_NOT_LOG'}),**changes))

    def hard(self):self.checks+=1

    def gate(self,sleep,**kw):
        return MonitorGate(self.path,self.events.append,now=lambda:self.epoch+self.elapsed,
                           monotonic=lambda:self.elapsed,sleep=sleep,**kw)

    def test_healthy_gate_does_not_wait_and_diagnostics_exclude_webhook(self):
        self.write()
        self.gate(lambda _:self.fail('healthy must not sleep')).wait(self.hard)
        self.assertEqual(self.checks,1);self.assertFalse(self.events)
        self.assertNotIn('DO_NOT_LOG',json.dumps(monitor_health(self.path,self.epoch)))

    def test_transient_control_blocks_all_forward_work_then_recovers(self):
        self.write(blocked_checks=['expected_heartbeats'])
        def sleep(seconds):
            self.elapsed+=seconds
            if self.elapsed>=20:self.write()
        gate=self.gate(sleep);gate.wait(self.hard)
        self.assertEqual(self.elapsed,20);self.assertEqual(self.checks,3)
        self.assertEqual([x['event'] for x in self.events],['MONITOR_PAUSED','MONITOR_RECOVERED'])
        self.assertEqual(self.events[0]['monitor']['blocked_checks'],['expected_heartbeats'])

    def test_persistent_failure_stops_with_specific_diagnostics(self):
        self.write(status='blocked')
        def sleep(seconds):self.elapsed+=seconds
        with self.assertRaisesRegex(ArchiveError,'MONITOR_STATUS_NOT_PASS'):
            self.gate(sleep,patience=30).wait(self.hard)
        self.assertEqual(self.elapsed,30);self.assertEqual(self.checks,4)
        self.assertEqual(self.events[-1]['event'],'MONITOR_TIMEOUT')

    def test_stale_future_naive_missing_and_invalid_fail_closed(self):
        for updated in ('2026-11-07T23:56:59+00:00','2026-11-08T00:00:31+00:00','2026-11-08T00:00:00'):
            self.write(updated_at=updated)
            self.assertFalse(monitor_health(self.path,self.epoch)['healthy'])
        self.path.unlink();self.assertFalse(monitor_health(self.path,self.epoch)['healthy'])
        self.path.write_text('{broken');self.assertFalse(monitor_health(self.path,self.epoch)['healthy'])

    def test_hard_gate_cannot_be_hidden_by_wait_or_recovery(self):
        self.write(status='blocked')
        def sleep(seconds):self.elapsed+=seconds;self.write()
        def hard():
            if self.elapsed:raise ArchiveError('disk/deadline authority gate')
        with self.assertRaisesRegex(ArchiveError,'disk/deadline'):
            self.gate(sleep).wait(hard)
        self.assertFalse(any(x['event']=='MONITOR_RECOVERED' for x in self.events))

    def test_missing_monitor_can_recover_but_never_counts_as_healthy(self):
        def sleep(seconds):self.elapsed+=seconds;self.write()
        self.gate(sleep).wait(self.hard)
        self.assertEqual(self.events[0]['monitor']['reasons'],['MONITOR_MISSING_OR_INVALID'])
        self.assertEqual(self.elapsed,10)

try:
    import pyarrow
    ARROW=True
except ImportError:
    ARROW=False


@unittest.skipUnless(ARROW,'pinned image required')
class CoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.refs=[]
        self.start=int(dt.datetime(2026,11,1,tzinfo=dt.timezone.utc).timestamp()*1000)
        for day in range(2):
            stamp=self.start+day*86400000
            rows=[]
            for i in range(80):
                row=dict(instId='BETH-ETH',action='snapshot' if i in (0,40) else 'update',
                         ts=str(stamp+i//3),bids=[['0.99','1','1']],asks=[['1.01','2','1']])
                rows.append(json.dumps(row).encode()+b'\n')
            data=b''.join(rows);raw=self.root/f'{day}.tar.gz'
            date=dt.datetime.fromtimestamp(stamp/1000,dt.timezone.utc).date().isoformat()
            with tarfile.open(raw,'w:gz') as archive:
                info=tarfile.TarInfo(f'BETH-ETH-L2orderbook-400lv-{date}.data');info.size=len(data)
                archive.addfile(info,io.BytesIO(data))
            item=dict(product='BETH-ETH',inst_type='SPOT',day=date,raw_sha256=sha(raw),raw_bytes=raw.stat().st_size)
            out=self.root/str(day)
            self.last=normalize(raw,item,out,dict(expanded=0,expanded_cap=1024**2),lambda:None)
            self.refs.append(dict(path=str(out/'result.json'),sha256=sha(out/'result.json')))
        self.manifest=self.root/'manifest.json'
        self.doc=dict(status='QUALIFIED_PRIVATE_CORE30',public_consumer_release=False,instrument='BETH-ETH',segments=self.refs,
                      profile=dict(status='REPLAY_QUALIFIED',quantity_semantics='ABSOLUTE_DELETE_ZERO',snapshot_complete=True,
                                   native_quantity_unit='BETH',evidence_sha256='SYNTHETIC_FIXTURE_NOT_MARKET_QUALIFICATION'))
        atomic_json(self.manifest,self.doc)

    def kwargs(self):return dict(start_ms=self.start+3,end_ms=self.start+86400000+27,target_bytes=1024)

    def collect(self,**kw):
        with CoreBookReader(self.manifest) as reader:
            batches=list(reader.iter_batches(**kw))
            return [(row['segment_ordinal'],row['row_offset'],row['event_ts_ms'],row['bids'],row['asks'])
                    for b in batches for row in b.to_pylist()]

    def test_exact_cross_day_range_batch_size_independence(self):
        one=self.collect(**self.kwargs())
        other=self.collect(**dict(self.kwargs(),target_bytes=8192))
        self.assertEqual(one,other);self.assertEqual(len(one),151)
        self.assertTrue(all(r[2]>=self.start+3 for r in one))

    def test_resume_ties_and_rebuild_bootstrap_across_page(self):
        with CoreBookReader(self.manifest) as reader:
            it=reader.iter_batches(**self.kwargs());first=next(it);token=reader.continuation;it.close()
        with CoreBookReader(self.manifest) as reader:
            remaining=[r for b in reader.iter_batches(**self.kwargs(),after=token) for r in b.to_pylist()]
        self.assertEqual(first.num_rows+len(remaining),151)
        with CoreBookReader(self.manifest) as reader:
            with self.assertRaises(OkxArchiveError):list(reader.iter_batches(**dict(self.kwargs(),depth=99),after=token))

    def test_half_open_and_actual_sparse_depth_not_fabricated(self):
        with CoreBookReader(self.manifest) as reader:
            batches=list(reader.iter_batches(start_ms=self.start,end_ms=self.start+1,target_bytes=1024))
            self.assertEqual(sum(b.num_rows for b in batches),3)
            self.assertEqual(batches[0].column('bid_count').to_pylist(),[1,1,1])
        with CoreBookReader(self.manifest) as reader:
            with self.assertRaisesRegex(OkxArchiveError,'INSUFFICIENT_ACTUAL_DEPTH'):
                list(reader.iter_batches(**self.kwargs(),require_full_depth=True))

    def test_gate_and_cancel(self):
        with CoreBookReader(self.manifest) as reader:
            self.assertEqual(list(reader.iter_batches(**self.kwargs(),cancelled=lambda:True)),[])
            self.assertEqual(reader.stats['groups_read'],0)
        atomic_json(self.manifest,dict(self.doc,status='NUMERIC_ONLY'))
        with self.assertRaises(SourceProfileUnqualified):CoreBookReader(self.manifest)

    def test_snapshot_at_start_does_not_drop_same_timestamp_earlier_events(self):
        with CoreBookReader(self.manifest) as reader:
            rows=[r for b in reader.iter_batches(start_ms=self.start+13,end_ms=self.start+14,target_bytes=1024)
                  for r in b.column('row_offset').to_pylist()]
            self.assertEqual(rows,[39,40,41])

    def test_context_close_releases_paused_file_and_outside_coverage_rejected(self):
        reader=CoreBookReader(self.manifest)
        iterator=reader.iter_batches(**self.kwargs());next(iterator)
        self.assertIsNotNone(reader.reader)
        reader.close();self.assertIsNone(reader.reader)
        self.assertEqual(list(iterator),[])
        with CoreBookReader(self.manifest) as reader:
            with self.assertRaisesRegex(OkxArchiveError,'OUTSIDE_ACCEPTED_COVERAGE'):
                list(reader.iter_batches(**dict(self.kwargs(),start_ms=self.start-1)))

    def test_result_durable_before_checkpoint_and_no_trusted_partial(self):
        path=Path(self.refs[-1]['path']);doc=json.loads(path.read_text())
        self.assertEqual(verify_result(path,doc['raw'])['rows'],80)
        checkpoint=json.loads((path.parent/'checkpoint.json').read_text())
        self.assertEqual(checkpoint['result_sha256'],sha(path))
        self.assertEqual(checkpoint['part_sha256'],doc['part']['sha256'])
        self.assertEqual(len(doc['snapshots']),2)
        with Path(doc['part']['path']).open('ab') as f:f.write(b'x')
        with self.assertRaises(ArchiveError):verify_result(path,doc['raw'])

    def test_missing_day_rejected_and_changed_manifest_bound(self):
        bad=dict(self.doc,segments=list(reversed(self.refs)));atomic_json(self.manifest,bad)
        with self.assertRaises(OkxArchiveError):CoreBookReader(self.manifest)
