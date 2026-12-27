"""Tiny stdlib/temp monitor fixtures, no network/native/market store access."""
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.numeric_archive import ArchiveError
from tools.okx_overnight import f_finish_f2m_monitor as m


class Model:
    def __init__(self,root):
        self.path = root/'monitor.json'; self.epoch = dt.datetime(2026,11,16,tzinfo=dt.timezone.utc).timestamp()
        self.elapsed = 0; self.events = []; self.guards = 0; self.sleeps = []

    def write(self,**changes):
        doc = dict(status='pass',operational_status='pass_with_accepted_waivers',blocked_checks=[],
            updated_at=dt.datetime.fromtimestamp(self.epoch+self.elapsed,dt.timezone.utc).isoformat(),
            webhook={'secret':'NEVER_INCLUDE_SECRET'},misc='NEVER_INCLUDE_SECRET')
        doc.update(changes); raw = json.dumps(doc).encode(); self.path.write_bytes(raw); return raw

    def now(self): return self.epoch+self.elapsed
    def mono(self): return self.elapsed
    def hard(self): self.guards += 1
    def sleep(self,seconds): self.sleeps.append(seconds); self.elapsed += seconds
    def gate(self,**changes):
        kw = dict(persist=self.events.append,now=self.now,monotonic=self.mono,sleep=self.sleep)
        kw.update(changes); return m.MonitorPause(self.path,**kw)
    def preflight(self,**changes):
        kw = dict(persist=self.events.append,now=self.now,monotonic=self.mono); kw.update(changes)
        return m.Preflight(self.path,**kw)


class MonitorTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name); self.model = Model(self.root)

    def test_original_gate_healthy_is_quiet_and_exact_bounded_source_hash_is_retained(self):
        x = self.model; raw = x.write(); gate = x.gate(); gate.wait(hard_guard=x.hard)
        self.assertFalse(x.events); self.assertFalse(x.sleeps); self.assertGreaterEqual(x.guards,1)
        self.assertEqual(gate.last['source_sha256'],hashlib.sha256(raw).hexdigest())
        self.assertEqual(gate.last['source_bytes'],len(raw)); self.assertTrue(gate.last['healthy'])
        self.assertNotIn('NEVER_INCLUDE_SECRET',json.dumps(gate.last))
        self.assertEqual(m.snapshot(x.path,now=x.now()),gate.last)

    def test_transient_outage_persists_pause_before_sleep_and_recovery_before_forward_return(self):
        x = self.model; x.write(blocked_checks=['expected_heartbeats']); order = []
        def persist(doc): order.append(doc['event']); x.events.append(doc)
        def sleep(seconds):
            self.assertEqual(order[-1],'MONITOR_PAUSED'); order.append('SLEEP')
            x.sleep(seconds); x.write()
        gate = x.gate(persist=persist,sleep=sleep); gate.wait(hard_guard=x.hard)
        self.assertEqual(order,['MONITOR_PAUSED','SLEEP','MONITOR_RECOVERED'])
        self.assertEqual(x.events[0]['sample']['blocked_checks'],['expected_heartbeats'])
        self.assertEqual(x.events[-1]['waited_seconds'],10)
        self.assertGreaterEqual(x.guards,3); self.assertEqual(x.elapsed,10)

    def test_persistent_failure_is_bounded_300_seconds_and_terminal_without_retry(self):
        x = self.model; x.write(status='blocked')
        gate = x.gate()
        with self.assertRaisesRegex(ArchiveError,'monitor blocked for300s'): gate.wait(hard_guard=x.hard)
        self.assertEqual(x.elapsed,300); self.assertEqual(len(x.sleeps),30)
        self.assertEqual(x.events[-1]['event'],'MONITOR_TIMEOUT')
        self.assertGreaterEqual(x.guards,31)
        with self.assertRaisesRegex(ArchiveError,'TERMINAL_MONITOR_GATE'): gate.wait(hard_guard=x.hard)

    def test_durable_sink_failure_prevents_sleep_and_forward_work(self):
        x = self.model; x.write(status='blocked')
        def persist(doc): raise OSError('GENERATED_DURABLE_STORAGE_FAILURE')
        gate = x.gate(persist=persist)
        with self.assertRaisesRegex(OSError,'DURABLE_STORAGE_FAILURE'): gate.wait(hard_guard=x.hard)
        self.assertFalse(x.sleeps); self.assertTrue(gate.closed)

    def test_hard_guard_remains_active_during_pause_and_prevents_recovery(self):
        x = self.model; x.write(status='blocked')
        def hard():
            x.hard()
            if x.elapsed: raise ArchiveError('GENERATED_HARD_DISK_AUTHORITY_STOP')
        def sleep(seconds): x.sleep(seconds); x.write()
        with self.assertRaisesRegex(ArchiveError,'HARD_DISK_AUTHORITY'): x.gate(sleep=sleep).wait(hard_guard=hard)
        self.assertEqual([e['event'] for e in x.events],['MONITOR_PAUSED'])

    def test_unknown_arbitrary_status_checks_and_secret_fields_are_not_emitted(self):
        x = self.model
        x.write(status='NEVER_INCLUDE_SECRET',operational_status={'secret':'NEVER_INCLUDE_SECRET'},
                blocked_checks=['NEVER_INCLUDE_SECRET','expected_heartbeats'])
        doc = m.snapshot(x.path,now=x.now)
        self.assertFalse(doc['healthy']); self.assertEqual(doc['status'],'UNKNOWN_STATUS')
        self.assertEqual(doc['operational_status'],'UNKNOWN_OPERATIONAL_STATUS')
        self.assertIn('UNKNOWN_CONTROL',doc['blocked_checks']); self.assertNotIn('NEVER_INCLUDE_SECRET',json.dumps(doc))

    def test_missing_malformed_duplicate_nan_naive_and_oversize_samples_fail_closed(self):
        x = self.model
        inputs = [None,b'{broken',b'{"status":"pass","status":"pass"}',b'{"x":NaN}',b' '* (m.SAMPLE_CAP+1)]
        for raw in inputs:
            with self.subTest(raw=None if raw is None else len(raw)):
                if x.path.exists(): x.path.unlink()
                if raw is not None: x.path.write_bytes(raw)
                doc = m.snapshot(x.path,now=x.now)
                self.assertFalse(doc['healthy']); self.assertEqual(doc['reasons'],['MONITOR_MISSING_OR_INVALID'])
                self.assertNotIn('raw',doc)
        x.write(updated_at='2026-11-16T00:00:00')
        self.assertFalse(m.snapshot(x.path,now=x.now)['healthy'])

    def test_missing_sample_is_durably_recorded_then_can_recover(self):
        x = self.model
        def sleep(seconds): x.sleep(seconds); x.write()
        x.gate(sleep=sleep).wait(hard_guard=x.hard)
        self.assertEqual(x.events[0]['sample']['source_state'],'MISSING_OR_UNREADABLE')
        self.assertEqual(x.events[0]['sample']['reasons'],['MONITOR_MISSING_OR_INVALID'])
        self.assertEqual(x.events[-1]['event'],'MONITOR_RECOVERED')

    def test_symlink_and_nonregular_sample_never_block_or_read_target(self):
        x = self.model; target = self.root/'secret'; target.write_text('NEVER_INCLUDE_SECRET')
        x.path.symlink_to(target)
        self.assertFalse(m.snapshot(x.path,now=x.now)['healthy'])
        x.path.unlink(); os.mkfifo(x.path)
        self.assertFalse(m.snapshot(x.path,now=x.now)['healthy'])

    def test_invalid_patience_poll_and_clock_values_refused(self):
        x = self.model; x.write()
        for value in (-1,0,float('nan'),float('inf'),True,301):
            with self.subTest(value=value),self.assertRaises(ArchiveError): x.gate(patience=value)
        for value in (-1,0,float('nan'),float('inf'),True,11):
            with self.subTest(value=value),self.assertRaises(ArchiveError): x.gate(poll=value)
        with self.assertRaises(ArchiveError): x.gate(now=lambda:float('nan')).wait(hard_guard=x.hard)
        with self.assertRaises(ArchiveError): x.gate(monotonic=lambda:-1).wait(hard_guard=x.hard)
        with self.assertRaises(ArchiveError): m.snapshot(x.path,now=-1)

    def test_nonadvancing_sleep_cannot_busy_loop_or_renew_outage(self):
        x = self.model; x.write(status='blocked')
        gate = x.gate(sleep=lambda seconds:None)
        with self.assertRaisesRegex(ArchiveError,'SLEEP_MUST_ADVANCE'): gate.wait(hard_guard=x.hard)
        self.assertEqual(x.events[0]['event'],'MONITOR_PAUSED'); self.assertTrue(gate.closed)

    def test_late_recovery_after_scheduler_delay_is_durably_timed_out_not_forwarded(self):
        x=self.model; x.write(status='blocked')
        def sleep(seconds): x.elapsed=301; x.write()
        gate=x.gate(sleep=sleep)
        with self.assertRaisesRegex(ArchiveError,'RECOVERY_AFTER_BOUNDED_OUTAGE'):gate.wait(hard_guard=x.hard)
        self.assertEqual(x.events[-1]['event'],'MONITOR_TIMEOUT')
        self.assertEqual(x.events[-1]['waited_seconds'],301); self.assertTrue(gate.closed)


class PreflightTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.x = Model(Path(self.tmp.name))

    def test_nonblocking_three_distinct_updates_over_120_seconds_qualify_two_update_cycles(self):
        x = self.x; x.write(); pre = x.preflight()
        self.assertFalse(pre.observe(hard_guard=x.hard)['ready'])
        x.elapsed=30; self.assertEqual(pre.observe(hard_guard=x.hard)['observations'],1)
        x.elapsed=60; x.write(); self.assertFalse(pre.observe(hard_guard=x.hard)['ready'])
        x.elapsed=120; x.write(); doc=pre.observe(hard_guard=x.hard)
        self.assertTrue(doc['ready']); self.assertEqual(doc['observations'],3); self.assertFalse(x.sleeps)
        self.assertEqual([e['event'] for e in x.events],['PREFLIGHT_OBSERVED']*3+['PREFLIGHT_READY'])

    def test_same_update_changed_secret_or_three_fast_updates_are_not_preflight(self):
        x = self.x; x.write(); pre = x.preflight(); pre.observe(hard_guard=x.hard)
        x.elapsed=1; x.write(); pre.observe(hard_guard=x.hard)
        x.elapsed=2; x.write(); self.assertFalse(pre.observe(hard_guard=x.hard)['ready'])
        x.elapsed=120; self.assertFalse(pre.observe(hard_guard=x.hard)['ready'])
        x.write(); self.assertTrue(pre.observe(hard_guard=x.hard)['ready'])
        self.assertEqual(pre.observations,4)

    def test_bad_or_stale_sample_is_persisted_before_terminal_refusal(self):
        for change in (dict(status='blocked'),dict(blocked_checks=['expected_heartbeats']),
                dict(updated_at='2026-11-15T00:00:00+00:00'),dict(updated_at='2026-11-16T00:00:01+00:00')):
            x=self.x; x.events=[]; x.write(**change); pre=x.preflight()
            with self.subTest(change=change),self.assertRaisesRegex(ArchiveError,'BAD_SAMPLE_DURABLY_RETAINED'):
                pre.observe(hard_guard=x.hard)
            self.assertEqual(x.events[-1]['event'],'PREFLIGHT_REFUSED')
            with self.assertRaisesRegex(ArchiveError,'TERMINAL_PREFLIGHT'):pre.observe(hard_guard=x.hard)

    def test_update_regression_refused_without_silent_counter_reset(self):
        x=self.x; x.write(); pre=x.preflight(); pre.observe(hard_guard=x.hard)
        x.elapsed=60; x.write(); pre.observe(hard_guard=x.hard)
        x.elapsed=61; x.write(updated_at='2026-11-16T00:00:00+00:00')
        with self.assertRaisesRegex(ArchiveError,'BAD_SAMPLE_DURABLY_RETAINED'):pre.observe(hard_guard=x.hard)
        self.assertEqual(pre.observations,2); self.assertEqual(x.events[-1]['event'],'PREFLIGHT_REFUSED')


class EventJournalTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name); self.x=Model(self.root)

    def event(self):
        self.x.write(status='blocked'); value=m.snapshot(self.x.path,now=self.x.now)
        return dict(schema=m.SCHEMA,event='MONITOR_PAUSED',waited_seconds=0,sample=value,preflight_observations=0,ready=False)

    def test_failed_and_recovered_events_both_persist_fsynced_private_and_survive_reopen(self):
        x=self.x; x.write(status='blocked'); directory=self.root/'events'
        with m.EventJournal(directory) as journal:
            def sleep(seconds): x.sleep(seconds); x.write()
            x.gate(persist=journal,sleep=sleep).wait(hard_guard=x.hard)
            self.assertEqual(journal.count,2); before={p.name:p.read_bytes() for p in directory.iterdir()}
            self.assertEqual(os.stat(directory).st_mode&0o777,0o700)
            self.assertTrue(all(os.stat(p).st_mode&0o777==0o600 for p in directory.iterdir()))
        with m.EventJournal(directory) as journal:
            self.assertEqual(journal.count,2); self.assertEqual({p.name:p.read_bytes() for p in directory.iterdir()},before)
        self.assertEqual([json.loads(raw)['event'] for _,raw in sorted(before.items())],['MONITOR_PAUSED','MONITOR_RECOVERED'])

    def test_count_and_byte_caps_refuse_without_deleting_or_overwriting_evidence(self):
        with m.EventJournal(self.root/'events') as journal:
            event=self.event(); journal(event); first=next(journal.path.iterdir()); original=first.read_bytes()
            journal.count=m.JOURNAL_EVENTS
            with self.assertRaisesRegex(ArchiveError,'CAP_STOP_NO_OVERWRITE'):journal(event)
            journal.count=1; journal.bytes=m.JOURNAL_BYTES
            with self.assertRaisesRegex(ArchiveError,'CAP_STOP_NO_OVERWRITE'):journal(event)
            self.assertEqual(first.read_bytes(),original); self.assertEqual(len(list(journal.path.iterdir())),1)

    def test_foreign_partial_or_tampered_file_is_not_ignored_on_reopen(self):
        directory=self.root/'events'
        with m.EventJournal(directory) as journal:journal(self.event())
        path=next(directory.iterdir()); path.write_bytes(b'{}')
        with self.assertRaises(ArchiveError):m.EventJournal(directory)

    def test_raw_or_arbitrary_secret_fields_are_rejected_before_diagnostic_write(self):
        with m.EventJournal(self.root/'events') as journal:
            event=self.event();event['raw']='NEVER_INCLUDE_SECRET'
            with self.assertRaises(ArchiveError):journal(event)
            event=self.event();event['sample']['status']='NEVER_INCLUDE_SECRET'
            with self.assertRaises(ArchiveError):journal(event)
            self.assertFalse(list(journal.path.iterdir()))

    def test_symlinked_or_replaced_directory_refused(self):
        target=self.root/'target';target.mkdir(mode=0o700); alias=self.root/'alias';alias.symlink_to(target,target_is_directory=True)
        with self.assertRaises(OSError):m.EventJournal(alias)
        with m.EventJournal(self.root/'events') as journal:
            journal.path.rename(self.root/'old-events');journal.path.mkdir(mode=0o700)
            with self.assertRaisesRegex(ArchiveError,'ORIGINAL_PRIVATE'):journal(self.event())

    def test_inherited_sgid_private_mask_is_accepted_without_permission_mutation(self):
        parent=self.root/'volume-parent';parent.mkdir(mode=0o700);parent.chmod(0o2770)
        # Models inherited volume SGID with an owner-only child permission
        # mask; it does not claim a live-volume/default-ACL acceptance audit.
        directory=parent/'events'
        with m.EventJournal(directory) as journal:
            self.assertEqual(os.stat(directory).st_mode&0o7777,0o2700)
            self.assertEqual(os.stat(directory).st_gid,os.getgid())
            journal(self.event())
            self.assertTrue(all(os.stat(path).st_mode&0o7777==0o600 for path in directory.iterdir()))
            self.assertEqual(os.stat(directory).st_mode&0o7777,0o2700)
        with m.EventJournal(directory) as journal:self.assertEqual(journal.count,1)
        self.assertEqual(os.stat(parent).st_mode&0o7777,0o2770)

    def test_sticky_setuid_or_any_group_other_access_is_still_denied(self):
        for mode in (0o1700,0o4700,0o6700,0o2710,0o2750,0o701,0o777):
            directory=self.root/f'bad-{mode:o}';directory.mkdir(mode=0o700);directory.chmod(mode)
            with self.subTest(mode=oct(mode)),self.assertRaisesRegex(ArchiveError,'ORIGINAL_PRIVATE'):
                m.EventJournal(directory)
            self.assertEqual(os.stat(directory).st_mode&0o7777,mode)


if __name__=='__main__': unittest.main()
