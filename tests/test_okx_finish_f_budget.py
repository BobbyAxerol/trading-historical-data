"""Tiny generated SQLite only; no native imports, original DB, IO or network."""
import hashlib
import sqlite3
import unittest
from tools.okx_overnight import f_finish_budget as f


def pin(value):
    return hashlib.sha256(value.encode()).hexdigest()


class FinishBudgetTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:', isolation_level=None)
        self.addCleanup(self.db.close)
        self.binding = pin('approved-config')
        self.now = f.ACTIVATED*1000
        f.create(self.db, binding=self.binding, now_ms=self.now)

    def reserve(self, name='one', *, stage='F2', kind='WORKER', budget=None, **kw):
        f.reserve(self.db, binding=self.binding, token=pin(name), stage=stage, kind=kind,
            source_sha=pin('source-'+name), budget=budget or f.costs(cpu_millis=100),
            now_ms=self.now, **kw)

    def settle(self, name='one', *, outcome='PASS', fault=None, actual=None, **kw):
        f.settle(self.db, binding=self.binding, token=pin(name),
            actual=actual or f.costs(cpu_millis=100), outcome=outcome, fault=fault,
            now_ms=self.now, **kw)

    def status(self):
        return f.status(self.db, binding=self.binding, now_ms=self.now)

    def test_fixed_clock_and_allocation_sum(self):
        self.assertEqual(f.DEADLINE, 1795341038)
        for i, key in enumerate(('cpu_millis', 'read_bytes', 'output_bytes')):
            self.assertEqual(sum(v[i] for v in f.STAGES.values()), f.CAPS[key])
        self.assertEqual(self.status()['new_a1_full_starts'], 0)

    def test_no_recreate_or_policy_rebind(self):
        with self.assertRaisesRegex(f.Refused, 'NEW_DB'):
            f.create(self.db, binding=pin('another'), now_ms=self.now)
        with self.assertRaisesRegex(f.Refused, 'BINDING'):
            f.status(self.db, binding=pin('another'), now_ms=self.now)

    def test_reserve_pending_blocks_and_remains_fully_charged(self):
        self.reserve(budget=f.costs(cpu_millis=900, read_bytes=1000))
        self.assertEqual(self.status()['charged']['cpu_millis'], 900)
        with self.assertRaisesRegex(f.Refused, 'PENDING'):
            self.reserve('next', stage='F3')
        self.assertEqual(self.status()['pending'], 1)

    def test_no_a1_new_full_authority(self):
        for stage, kind in (('F1', 'WORKER'), ('A1', 'WORKER'), ('F0', 'WORKER')):
            with self.subTest(stage=stage), self.assertRaises(f.Refused):
                self.reserve(stage=stage, kind=kind)

    def test_only_three_starts_and_technical_corrections(self):
        for number in range(3):
            self.now += 1
            self.reserve(str(number))
            self.settle(str(number), outcome='FAILED', fault='HARNESS')
        with self.assertRaisesRegex(f.Refused, 'THREE_NEW'):
            self.reserve('four')
        self.assertEqual(self.status()['new_worker_starts']['F2'], 3)
        self.assertEqual(self.status()['charged']['cpu_millis'], 300)

    def test_pass_does_not_authorize_repeating_worker(self):
        self.reserve(); self.settle()
        with self.assertRaisesRegex(f.Refused, 'TECHNICAL'):
            self.reserve('next')

    def test_data_ambiguity_blocks_retry_but_not_independent_stage(self):
        self.reserve(); self.settle(outcome='BLOCKED', fault='SOURCE_LIFECYCLE')
        with self.assertRaisesRegex(f.Refused, 'TECHNICAL'):
            self.reserve('next')
        self.reserve('independent', stage='F3')
        self.assertEqual(self.status()['new_worker_starts']['F3'], 1)

    def test_hard_failure_stops_global(self):
        self.reserve(); self.settle(outcome='FAILED', fault='OOM')
        self.assertEqual(self.status()['stop_reason'], 'OOM')
        with self.assertRaisesRegex(f.Refused, 'STOPPED'):
            self.reserve('independent', stage='F3')

    def test_overrun_keeps_actual_charge_and_stops(self):
        self.reserve(); self.settle(actual=f.costs(cpu_millis=200))
        self.assertEqual(self.status()['charged']['cpu_millis'], 200)
        self.assertEqual(self.status()['stop_reason'], 'ACCOUNTING_OVERRUN')

    def test_no_double_settlement(self):
        self.reserve(); self.settle()
        with self.assertRaisesRegex(f.Refused, 'ONCE_ONLY'):
            self.settle()

    def test_exact_nonnegative_costs(self):
        for values in ({'cpu_millis': True}, {'requests': -1}, {'read_bytes': 1.2}, {'gpu': 1}):
            with self.subTest(values=values), self.assertRaises(f.Refused):
                f.costs(**values)

    def test_local_cap_and_temp_cap(self):
        with self.assertRaisesRegex(f.Refused, 'CAPS'):
            self.reserve(budget=f.costs(cpu_millis=f.STAGES['F2'][0]+1))
        with self.assertRaisesRegex(f.Refused, 'TEMP'):
            self.reserve(temp_peak_bytes=f.TEMP_CAP+1)

    def test_global_request_cap(self):
        self.reserve(budget=f.costs(requests=4000))
        self.settle(actual=f.costs(requests=4000))
        with self.assertRaisesRegex(f.Refused, 'CAPS'):
            self.reserve('other', stage='F3', budget=f.costs(requests=1))

    def test_gets_shared_spacing_and_actual_request_floor(self):
        self.reserve(budget=f.costs(requests=2, response_bytes=50))
        f.note_get(self.db, binding=self.binding, token=pin('one'), now_ms=self.now)
        self.now += 999
        with self.assertRaisesRegex(f.Refused, 'ONE_GET'):
            f.note_get(self.db, binding=self.binding, token=pin('one'), now_ms=self.now)
        self.now += 1
        f.note_get(self.db, binding=self.binding, token=pin('one'), now_ms=self.now)
        with self.assertRaisesRegex(f.Refused, 'REFUND'):
            self.settle(actual=f.costs(requests=1))
        self.settle(actual=f.costs(requests=2))
        self.reserve('other', stage='F3', budget=f.costs(requests=1))
        with self.assertRaisesRegex(f.Refused, 'ONE_GET'):
            f.note_get(self.db, binding=self.binding, token=pin('other'), now_ms=self.now)

    def test_response_overrun_is_retained_not_rolled_back(self):
        self.reserve(budget=f.costs(requests=1, response_bytes=5))
        f.note_get(self.db, binding=self.binding, token=pin('one'), now_ms=self.now)
        with self.assertRaisesRegex(f.Refused, 'OVERRUN'):
            f.note_response(self.db, binding=self.binding, token=pin('one'), size=6, now_ms=self.now)
        self.assertEqual(self.status()['stop_reason'], 'RESPONSE_OVERRUN')
        self.assertEqual(self.status()['pending'], 1)
        self.assertEqual(self.status()['charged']['response_bytes'], 6)
        self.settle(outcome='FAILED', fault='ACCOUNTING', actual=f.costs(requests=1,response_bytes=6))
        self.assertEqual(self.status()['charged']['response_bytes'], 6)

    def test_deadline_stops_admission_but_allows_cost_settlement(self):
        self.reserve(); self.now = f.DEADLINE*1000
        self.assertEqual(self.status()['status'], 'STOPPED_RETAINED')
        self.settle()
        self.assertEqual(self.status()['stop_reason'], 'DEADLINE')
        with self.assertRaises(f.Refused):
            self.reserve('other', stage='F3')

    def test_backdated_clock_and_reused_token(self):
        self.reserve(); self.settle(); self.now -= 1
        with self.assertRaisesRegex(f.Refused, 'BACKDATED'):
            self.reserve('other', stage='F3')
        self.now += 1
        with self.assertRaisesRegex(f.Refused, 'REUSED'):
            self.reserve(stage='F3')

    def test_readonly_status_never_advances_ledger_clock(self):
        before = self.db.total_changes
        self.now += 5000
        first = self.status(); self.status()
        self.assertEqual(self.db.total_changes, before)
        self.assertEqual(first['worker_admitted'], False)
        self.assertEqual(first['consumer_released'], False)
        self.assertEqual(first['updater_commissioned'], False)


if __name__ == '__main__':
    unittest.main()
