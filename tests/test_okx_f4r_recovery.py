"""Generated two-ledger fixtures. No original DB, Docker, provider or CAS."""
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_budget as finite
from tools.okx_overnight import f_finish_f4_amendment as old
from tools.okx_overnight import f4r_authority as r, f4r_stop as ack, n04_budget as daily


class Recovery(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory();self.addCleanup(self.folder.cleanup)
        self.db = sqlite3.connect(':memory:', isolation_level=None);self.addCleanup(self.db.close)
        self.raw = b'generated approved recovery card'
        self.old_raw = b'generated approved old amendment'
        for module, name, raw in ((r, 'PROPOSAL', self.raw), (old, 'PROPOSAL_SHA256', self.old_raw)):
            task = patch.object(module, name, hashlib.sha256(raw).hexdigest())
            task.start();self.addCleanup(task.stop)
        finite.create(self.db, binding=r.BINDING, now_ms=old.FIRST*1000)
        old.install(self.db, binding=r.BINDING, source_sha256='a'*64,
                    proposal_raw=self.old_raw, now_ms=old.FIRST*1000+1)
        self.limits = finite.costs(cpu_millis=3649430, read_bytes=67987715360,
            output_bytes=3412066304, requests=2700, response_bytes=857213580)
        finite.reserve(self.db, binding=r.BINDING, token=r.OLD_FINITE, stage='F4', kind='WORKER',
            source_sha=r.OLD_SOURCE, budget=self.limits, now_ms=1795026505209)
        self.shared_path = Path(self.folder.name)/'shared.sqlite'
        self.shared = daily.DailyLedger(self.shared_path, binding=ack.SHARED_BINDING,
            policy_digest=ack.SHARED_POLICY, now_ms=1795026533216)
        self.addCleanup(self.shared.db.close)
        self.work_limits = daily.costs(cpu_millis=1824715, read_bytes=33993857680,
            output_bytes=1706033152, wall_millis=6967877)
        work = self.shared.reserve(kind='work', cycle='88c7ea543a59132cd83f85f3191a58bfb60c1a13cb125fe3194f17233d3ecde6',
            item=r.OLD_SOURCE, limits=self.work_limits, now_ms=1795026533216)
        self.assertEqual(work['token'], r.OLD_SHARED)
        self.now = r.FIRST*1000+1000

    def install(self):
        return r.install(self.db, proposal_raw=self.raw, source_sha256='b'*64,
            precreate_proof_sha256='c'*64, manifest_bridge_sha256='d'*64, now_ms=self.now)

    def close(self):
        self.install()
        finite.settle(self.db, binding=r.BINDING, token=r.OLD_FINITE,
            actual=dict(self.limits, requests=0, response_bytes=0), outcome='BLOCKED',
            fault='PRECREATE_DECIMAL_REGISTRATION', now_ms=self.now)
        with self.assertRaisesRegex(QualificationError, 'CROSSED_UTC_DAY'):
            self.shared.settle(r.OLD_SHARED, actual=self.work_limits, growth_bytes=0, now_ms=self.now)

    def acknowledge(self):
        return ack.append(self.shared.db, finite_db=self.db,
            precreate_proof_sha256='c'*64, now_ms=self.now+1)

    def test_additive_output_only_and_original_policy_costs_preserved(self):
        before = finite.status(self.db, binding=r.BINDING, now_ms=self.now)
        self.install()
        after = finite.status(self.db, binding=r.BINDING, now_ms=self.now)
        self.assertEqual(before['charged'], after['charged'])
        self.assertEqual(before['policy_sha256'], after['policy_sha256'])
        self.assertEqual(after['effective_stage_caps']['F4'], r.STAGE_CAP)
        self.assertEqual(before['new_worker_starts'], after['new_worker_starts'])
        self.assertEqual(after['caps'], finite.CAPS)

    def test_exact_card_fixed_clock_and_one_authority(self):
        with self.assertRaises(finite.Refused):
            r.install(self.db, proposal_raw=b'wrong', source_sha256='b'*64,
                precreate_proof_sha256='c'*64, manifest_bridge_sha256='d'*64, now_ms=self.now)
        self.install()
        with self.assertRaises(finite.Refused):self.install()
        with self.assertRaises(sqlite3.IntegrityError):self.db.execute('DELETE FROM '+r.TABLE)

    def test_closeouts_retain_full_cost_and_late_actual_wall_without_ack(self):
        self.close()
        report = self.shared.report(now_ms=self.now)
        self.assertEqual(report['stop_reason'], ack.STOP)
        self.assertFalse(report['historical_stop_acknowledged'])
        self.assertEqual(self.shared.totals(20775)['cpu_millis'], self.work_limits['cpu_millis'])
        self.assertGreater(self.shared.totals(20775)['wall_millis'], self.work_limits['wall_millis'])
        self.assertEqual(finite.status(self.db, binding=r.BINDING, now_ms=self.now)['charged'],
            dict(self.limits, requests=0, response_bytes=0))

    def test_ack_reopens_same_db_but_retains_actual_stop_and_old_day_costs(self):
        self.close();result = self.acknowledge()
        report = self.shared.report(now_ms=self.now+2)
        self.assertIsNone(report['stop_reason']);self.assertEqual(report['retained_stop_reason'], ack.STOP)
        self.assertTrue(report['historical_stop_acknowledged'])
        self.assertEqual(report['charged'], daily.costs())
        self.assertEqual(self.shared.db.execute('SELECT state FROM reservations').fetchone()[0], 'OVERRUN_STOP')
        with daily.DailyLedger(self.shared_path, binding=ack.SHARED_BINDING,
                policy_digest=ack.SHARED_POLICY, now_ms=self.now+3) as reopened:
            self.assertTrue(reopened.report(now_ms=self.now+3)['historical_stop_acknowledged'])
        self.assertEqual(result['acknowledgement']['finite_row']['state'], 'BLOCKED')
        with self.assertRaises(sqlite3.IntegrityError):self.shared.db.execute('DELETE FROM '+ack.TABLE)
        with self.assertRaises(finite.Refused):self.acknowledge()

    def test_incomplete_cross_db_closeout_cannot_ack_or_reserve(self):
        self.install()
        with self.assertRaises(finite.Refused):self.acknowledge()
        with self.assertRaises(finite.Refused):
            finite.reserve(self.db, binding=r.BINDING, token=r.WORKER_TOKEN,
                stage='F4', kind='WORKER', source_sha='f'*64, budget=finite.costs(), now_ms=self.now)

    def test_only_exact_one_successor_not_foreign_token_or_third_generation(self):
        self.close();self.acknowledge()
        for token in ('a'*64, r.WORKER_TOKEN):
            if token != r.WORKER_TOKEN:
                with self.assertRaises(finite.Refused):
                    finite.reserve(self.db, binding=r.BINDING, token=token, stage='F4', kind='WORKER',
                        source_sha='f'*64, budget=finite.costs(cpu_millis=1), now_ms=self.now+2)
            else:
                finite.reserve(self.db, binding=r.BINDING, token=token, stage='F4', kind='WORKER',
                    source_sha='f'*64, budget=finite.costs(cpu_millis=1), now_ms=self.now+2)
        finite.settle(self.db, binding=r.BINDING, token=r.WORKER_TOKEN, actual=finite.costs(cpu_millis=1),
            outcome='BLOCKED', fault='TEST_FAILURE', now_ms=self.now+3)
        with self.assertRaises(finite.Refused):
            finite.reserve(self.db, binding=r.BINDING, token='d'*64, stage='F4', kind='WORKER',
                source_sha='f'*64, budget=finite.costs(), now_ms=self.now+4)

    def test_new_overrun_is_not_covered_even_if_same_reason(self):
        self.close();self.acknowledge()
        work = self.shared.reserve(kind='work', cycle='2'*64, item='3'*64,
            limits=daily.costs(wall_millis=120001), now_ms=self.now+2)
        with self.assertRaisesRegex(QualificationError, 'CROSSED_UTC_DAY'):
            self.shared.settle(work['token'], actual=daily.costs(), growth_bytes=0,
                now_ms=(self.now//daily.DAY+1)*daily.DAY+1)
        report = self.shared.report(now_ms=(self.now//daily.DAY+1)*daily.DAY+1)
        self.assertEqual(report['stop_reason'], ack.STOP)
        self.assertFalse(report['historical_stop_acknowledged'])

    def test_changed_old_cost_row_or_proof_refused(self):
        self.close()
        with self.assertRaises(finite.Refused):
            ack.append(self.shared.db, finite_db=self.db, precreate_proof_sha256='e'*64, now_ms=self.now+1)
        self.acknowledge()
        row = self.shared.db.execute('SELECT actual FROM reservations').fetchone()[0]
        value = json.loads(row);value['cpu_millis'] += 1
        self.shared.db.execute('UPDATE reservations SET actual=?', (json.dumps(value),))
        with self.assertRaises(finite.Refused):self.shared.report(now_ms=self.now+1)

    def test_clearing_original_stop_is_tampering_not_successful_recovery(self):
        self.close();self.acknowledge()
        self.shared.db.execute("UPDATE meta SET stop_reason=''")
        with self.assertRaisesRegex(finite.Refused, 'CLEARED_HISTORICAL_STOP'):
            self.shared.report(now_ms=self.now+1)


if __name__ == '__main__':unittest.main()
