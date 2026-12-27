import json
import os
import sqlite3
import unittest
from contextlib import closing
from unittest.mock import patch

from tests.test_okx_f4full import manifest
from tools.okx_overnight import f4reentry as a, f4r_context as c, f4full_manifest as m
from tools.okx_overnight import f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record


def encode(value):
    return (json.dumps(value, indent=2, sort_keys=True) + '\n').encode()


class F4ReentryTests(unittest.TestCase):
    def test_new_context_does_not_reopen_parent(self):
        with patch.dict(os.environ, {c.KEY: c.REENTRY_NAME}):
            self.assertIs(c.authority_module(c.REENTRY_NAME), a)
            self.assertEqual(c.context()['native_pair'], ('native-146-2g', 'native-147-1g'))
            self.assertEqual(c.context()['stage_name'], 'f4-stage-10')
            self.assertNotEqual(c.context()['root'], c.CONTROL/a.parent.ROOT_NAME)
            with self.assertRaises(f.Refused):
                a.parent.clock(a.ADMISSION_FIRST)

    def test_admission_keeps_wait_group_and_renewal_buffer(self):
        a.clock(a.ADMISSION_FIRST, initial=True)
        for when in (a.ADMISSION_FIRST-1, a.WAIT_END, a.PREP_END, float('inf'), True):
            with self.subTest(when=when), self.assertRaises(f.Refused):
                a.clock(when, initial=True)
        a.clock(a.PREP_END-1)
        with self.assertRaises(f.Refused):
            a.clock(a.PREP_END)
        self.assertEqual(a.WAIT_CAP-a.RETAINED_WAIT, 372)

    def test_only_bound_and_independently_audited_dec1_pin(self):
        value = manifest()
        value['updated_at'] = a.BASELINE_UPDATED
        value['datasets'][5]['audit_sha256'] = a.BASELINE_AUDIT
        previous = encode(value)
        audit = b'{"status":"pass","rows":6}'
        value['updated_at'] = '2026-12-01T01:12:18+00:00'
        value['datasets'][5]['audit_sha256'] = m.sha(audit)
        next_raw = encode(value)
        with patch.multiple(a, BASELINE=m.sha(previous), MANIFEST=m.sha(next_raw), AUDIT=m.sha(audit)):
            self.assertEqual(a.baseline(next_raw), previous)
            self.assertFalse(a.read_handoff(previous, next_raw, audit,
                                           now_ms=a.ADMISSION_FIRST*1000)['work_started'])
            with self.assertRaises(f.Refused):
                a.read_handoff(previous, next_raw, b'{"status":"fail"}', now_ms=a.ADMISSION_FIRST*1000)
            # Even a hash-pinned unexpected dataset change or wrong date refuses.
            for wrong in (dict(value, updated_at='2026-12-01T00:59:59+00:00'), dict(value, status='draft')):
                raw = encode(wrong)
                with patch.object(a, 'MANIFEST', m.sha(raw)), self.assertRaises(f.Refused):
                    a.read_handoff(previous, raw, audit, now_ms=a.ADMISSION_FIRST*1000)

    def test_worker_bridge_replays_exact_parent_then_both_forward_snapshots(self):
        value = manifest()
        value['updated_at'] = a.PARENT_UPDATED
        value['datasets'][5]['audit_sha256'] = a.parent.AUDIT
        closeout = encode(value)
        value['updated_at'] = a.BASELINE_UPDATED
        value['datasets'][5]['audit_sha256'] = a.BASELINE_AUDIT
        previous = encode(value)
        value['updated_at'] = '2026-12-01T01:13:13+00:00'
        value['datasets'][5]['audit_sha256'] = 'b'*64
        current = encode(value)
        old = b'retained pre-closeout origin'
        with patch.multiple(a, BASELINE=m.sha(previous), MANIFEST=m.sha(current), AUDIT='b'*64), \
                patch.multiple(a.parent, MANIFEST=m.sha(closeout)), patch.object(a.parent, 'bridge') as parent:
            result = a.bridge(old, current)
            parent.assert_called_once_with(old, closeout)
            self.assertEqual(result['old_sha256'], m.sha(previous))
            self.assertEqual(result['new_sha256'], m.sha(current))
            self.assertEqual({tuple(p) for p in result['changed_paths']}, m.ALLOWED)
            self.assertFalse(result['canonical_manifest_written'])
            for wrong in (closeout, previous):
                with self.assertRaisesRegex(f.Refused, 'F4REENTRY_EXACT_BRIDGE_TARGET'):
                    a.bridge(old, wrong)
            # Even repinning a modified OKX entry cannot reproduce the exact baseline.
            value['datasets'][-1]['foreign'] = 1
            drift = encode(value)
            with patch.object(a, 'MANIFEST', m.sha(drift)), \
                    self.assertRaisesRegex(f.Refused, 'F4REENTRY_EXACT_BASELINE_BYTES'):
                a.bridge(old, drift)
            parent.assert_called_once()

    def test_missing_bound_pin_and_extra_market_scope_refuse(self):
        with patch.multiple(a, MANIFEST=None, AUDIT=None), self.assertRaises(f.Refused):
            a.expected()
        with patch.multiple(a, MANIFEST='a'*64, AUDIT='b'*64):
            value = dict(a.expected(), source_commit='c'*40, source_sha256='d'*64, retained_sha256='e'*64)
            self.assertEqual(a.validate(value), value)
            self.assertEqual(value['new_holds'], 0)
            for changes in ({'new_gets': 1}, {'deadline_epoch': a.DEADLINE+1}, {'prep_delta': a.PREP}):
                with self.assertRaises(f.Refused):
                    a.validate(dict(value, **changes))

    def test_prep_allocation_is_charged_without_reservation_or_refund(self):
        with closing(sqlite3.connect(':memory:')) as db, patch.multiple(
                a, MANIFEST='a'*64, AUDIT='b'*64):
            f.create(db, binding='c'*64, now_ms=f.ACTIVATED*1000)
            old_pin = immutable_record(db, a.parent.TABLE, {'retained_test': 'fixture'})
            with patch.object(a, 'OLD_AUTHORITY', old_pin):
                value = dict(a.expected(), source_commit='c'*40, source_sha256='d'*64, retained_sha256='e'*64)
                self.assertEqual(f._totals(db)['cpu_millis'], 0)
                immutable_record(db, a.TABLE, value)
                self.assertEqual(f._totals(db)['cpu_millis'], 500000)
                self.assertEqual(f._totals(db, 'F4')['cpu_millis'], 500000)
                self.assertEqual(db.execute('SELECT count(*) FROM reservations').fetchone()[0], 0)
                self.assertEqual(f._totals(db)['requests'], 0)

    def test_only_dec1_installs_shared_exception_and_dec2_has_one_audit(self):
        with closing(sqlite3.connect(':memory:')) as db, patch.dict(os.environ, {c.KEY: c.REENTRY_NAME}), \
                patch.multiple(a, MANIFEST='a'*64, AUDIT='b'*64), \
                patch.object(a.parent, 'shared_caps', side_effect=lambda db, **kw: dict(kw['base'])):
            old_pin = immutable_record(db, a.parent.TABLE, {'retained_test': 'fixture'})
            with patch.object(a, 'OLD_AUTHORITY', old_pin):
                day, base = a.ADMISSION_FIRST//86400, a.DAY_CAPS
                status = lambda when, done=False: a.shared_caps(db, now_ms=when*1000, base=base, complete=done)
                self.assertEqual(status(a.ADMISSION_FIRST), base)
                immutable_record(db, a.TABLE, dict(a.expected(), source_commit='c'*40,
                    source_sha256='d'*64, retained_sha256='e'*64))
                self.assertEqual(status(a.ADMISSION_FIRST), a.DATED_CAPS[day])
                self.assertEqual(status(a.ADMISSION_FIRST, True), base)
                self.assertEqual(status(a.DEADLINE-1), base)
        self.assertEqual(a.metadata_limits(prior_handoffs=1, now_ms=(a.DEADLINE-3600)*1000)['requests'], 0)
        for count, when in ((5, a.DEADLINE-3600), (1, a.PREP_END), (1, a.DEADLINE)):
            with self.assertRaises(f.Refused):
                a.metadata_limits(prior_handoffs=count, now_ms=when*1000)

    def test_current_utc_audit_and_zero_get_same_metadata_profile(self):
        stamp = (a.DEADLINE-3600)*1000
        a.check_audit_day('2026-12-02T01:12:18+00:00', now_ms=stamp)
        for value in ('2026-12-01T23:59:59+00:00', '2026-12-02T08:00:01+00:00'):
            with self.assertRaises(f.Refused):
                a.check_audit_day(value, now_ms=stamp)
        finite = a.metadata_limits(prior_handoffs=1, now_ms=stamp)
        self.assertEqual(a.audit_work_limits(), finite)
        self.assertEqual(finite['requests'], 0)
        self.assertEqual(finite['response_bytes'], 0)

    def test_steady_state_requires_same_source_three_immutable_natural_modes(self):
        from tools.okx_overnight import f4now_day as day
        source = 'a'*64
        actual = {mode: dict(mode=mode, status='F4_ACTUAL_SCHEDULED_ONGOING_CYCLE_SETTLED',
            scheduled_execution_observed=True, report=dict(cycle=str(i)*64, source_zip_sha256=source))
            for i, mode in enumerate(day.ORDER, 1)}
        done = dict(status='THREE_REAL_MODES_OBSERVED_STEADY_CAPS_RESTORED', observations=actual,
                    source_zip_sha256=source, epoch=a.DEADLINE-60)
        with closing(sqlite3.connect(':memory:')) as db, patch.dict(os.environ, {c.KEY: c.REENTRY_NAME}), \
                patch.object(day, 'authenticated'), patch.object(day, 'observed', return_value=actual):
            after = (a.DEADLINE+24*3600)*1000
            self.assertIsNone(a.steady_completion(db, source_sha=source, now_ms=after))
            pin = immutable_record(db, day.DONE, done)
            self.assertEqual(a.steady_completion(db, source_sha=source, now_ms=after), pin)
            with self.assertRaises(f.Refused):
                a.steady_completion(db, source_sha='b'*64, now_ms=after)
            with patch.object(day, 'observed', return_value={}), self.assertRaises(f.Refused):
                a.steady_completion(db, source_sha=source, now_ms=after)
            with self.assertRaises(f.Refused):
                a.steady_completion(db, source_sha=source, now_ms=(a.DEADLINE-90)*1000)

    def test_expired_unfinished_updater_cannot_use_ordinary_lease(self):
        from tools.okx_overnight import f4now_day as day
        with closing(sqlite3.connect(':memory:')) as db, patch.dict(os.environ, {c.KEY: c.REENTRY_NAME}), \
                patch.object(day, 'authenticated'), patch.object(day, 'a', a):
            immutable_record(db, day.TABLE, {'test': True})
            ordinary_end = (a.DEADLINE+3600)*1000
            self.assertEqual(day.lease_end(db, now_ms=(a.DEADLINE-60)*1000, ordinary_end=ordinary_end),
                             a.DEADLINE*1000)
            with self.assertRaisesRegex(f.Refused, 'INCOMPLETE_COMMISSIONING_EXPIRED'):
                day.lease_end(db, now_ms=a.DEADLINE*1000, ordinary_end=ordinary_end)
            immutable_record(db, day.DONE, {'test': True})
            self.assertEqual(day.lease_end(db, now_ms=a.DEADLINE*1000, ordinary_end=ordinary_end),
                             ordinary_end)

    def test_steady_deferrals_share_day_budget_and_do_not_reset_commissioning_debits(self):
        import tempfile
        from pathlib import Path
        from tools.okx_overnight import f4now_day as day,n04_budget as daily
        source='a'*64
        actual={mode:dict(mode=mode,status='F4_ACTUAL_SCHEDULED_ONGOING_CYCLE_SETTLED',
            scheduled_execution_observed=True,report=dict(cycle=str(i)*64,source_zip_sha256=source))
            for i,mode in enumerate(day.ORDER,1)}
        value=dict(source_zip_sha256=source,provider_requests=0,updater_cycle_complete=False)
        stamp=(a.DEADLINE+86400)*1000
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ,{c.KEY:c.REENTRY_NAME}),\
                patch.object(day,'authenticated'),patch.object(day,'observed',return_value=actual),\
                daily.DailyLedger(Path(tmp)/'state.sqlite',binding='b'*64,now_ms=stamp) as ledger:
            db=ledger.db
            day.record_deferral(db,key='commissioning',value=value,cost=day.DEFER_CAP)
            old=db.execute('SELECT body,sha256 FROM '+day.DEFERS).fetchone()
            immutable_record(db,day.DONE,dict(status='THREE_REAL_MODES_OBSERVED_STEADY_CAPS_RESTORED',
                source_zip_sha256=source,observations=actual,epoch=a.DEADLINE-60))
            cost=dict(cpu_millis=250,read_bytes=4096,output_bytes=32768)
            with patch.object(day.time,'time',return_value=stamp/1000):
                with self.assertRaisesRegex(f.Refused,'METADATA_ONLY'):
                    day.record_deferral(db,key='bad',value=dict(value,provider_requests=1),cost=cost)
                day.record_deferral(db,key='first-utc-day',value=value,cost=cost)
                with self.assertRaises(sqlite3.IntegrityError):
                    day.record_deferral(db,key='first-utc-day',value=value,cost=cost)
                with self.assertRaisesRegex(f.Refused,'DAY_CAP'):
                    day.record_deferral(db,key='too-big',value=value,cost=day.DEFER_CAP)
            state=ledger.report(now_ms=stamp)
            self.assertEqual(state['charged'],daily.costs(**cost))
            self.assertEqual(state['caps'],daily.CAPS)
            self.assertEqual(state['pending_reservations'],0)
            with self.assertRaises(daily.AdmissionWait):
                ledger.reserve(kind='work',cycle='d'*64,item='e'*64,now_ms=stamp,
                    limits=daily.costs(cpu_millis=daily.CAPS['cpu_millis'],wall_millis=120000))
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute('DELETE FROM '+day.STEADY_DEFERS)
            tomorrow=stamp+daily.DAY
            with patch.object(day.time,'time',return_value=tomorrow/1000):
                day.record_deferral(db,key='second-utc-day',value=value,cost=cost)
            self.assertEqual(ledger.report(now_ms=tomorrow)['charged'],daily.costs(**cost))
            self.assertEqual(db.execute('SELECT count(*) FROM '+day.STEADY_DEFERS).fetchone()[0],2)
            self.assertEqual(db.execute('SELECT body,sha256 FROM '+day.DEFERS).fetchone(),old)
