"""Generated original temp SQLite; not an exchange/public-source claim."""
from dataclasses import replace
import hashlib
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_journal import encoded
from tools.okx_overnight import f_finish_f4_pauses as p
from tests.test_okx_finish_f4_pauses import fixture,stop,NOW,DAY,CYCLE,ACT,SCOPE


class InlinePauseTests(unittest.TestCase):
    def group(self):
        return tuple(p.Series('venue','okx_futures_metrics_5m_v1',kind,'ETH-USDT-SWAP')
            for kind in ('open_interest','account_long_short','top_account_long_short','top_position_long_short'))

    def evidence(self):return encoded(dict(schema='GENERATED_PUBLIC_REVISION',original_observed_ms=NOW))

    def test_atomic_all_four_evidence_hash_no_network_reservation_or_frontier(self):
        with fixture() as (_,shared,registry):
            before=shared.totals(NOW//DAY);raw=self.evidence()
            result=registry.pause_evidence(self.group(),cycle=CYCLE,evidence=raw,observed_ms=NOW,now_ms=NOW)
            self.assertEqual(len(result['first']),4)
            for row in result['first']:
                self.assertEqual(row['evidence_json'].encode(),raw)
                self.assertEqual(row['evidence_sha256'],hashlib.sha256(raw).hexdigest())
            self.assertEqual(shared.totals(NOW//DAY),before)
            self.assertEqual(shared.db.execute('SELECT count(*) FROM reservations').fetchone()[0],0)

    def test_reopen_after_day_rollover_checks_inline_evidence_and_keeps_first_stop(self):
        with fixture() as (_,shared,registry):
            result=registry.pause_evidence(self.group(),cycle=CYCLE,evidence=self.evidence(),observed_ms=NOW,now_ms=NOW)
            reopened=p.Registry(shared,activation=ACT,scope=SCOPE)
            later=reopened.pause_evidence(self.group(),cycle='e'*64,evidence=encoded(dict(later=True)),
                observed_ms=NOW+DAY,now_ms=NOW+DAY)
            self.assertEqual(later['first'],result['first'])
            for series in self.group():
                with self.assertRaisesRegex(QualificationError,'STOPPED_ACROSS_ALL_CYCLES'):
                    reopened.assert_open(series,now_ms=NOW+DAY)

    def test_old_external_first_evidence_is_not_replaced(self):
        with fixture() as (_,shared,registry):
            old=stop(registry,self.group()[0])['first']
            result=registry.pause_evidence(self.group(),cycle=CYCLE,evidence=self.evidence(),observed_ms=NOW,now_ms=NOW)
            self.assertEqual(result['first'][0],old);self.assertIsNone(old['evidence_json'])

    def test_group_cap_refuses_before_any_partial_stop_or_evidence_insert(self):
        with fixture() as (_,shared,registry),patch.object(p,'MAX_SERIES',3):
            with self.assertRaisesRegex(QualificationError,'NO_PARTIAL_GROUP'):
                registry.pause_evidence(self.group(),cycle=CYCLE,evidence=self.evidence(),observed_ms=NOW,now_ms=NOW)
            self.assertEqual(shared.db.execute('SELECT count(*) FROM '+p.TABLE).fetchone()[0],0)

    def test_malformed_noncanonical_oversize_or_duplicate_evidence_never_enters_ledger(self):
        with fixture() as (_,shared,registry):
            for raw in (b'{"bad":1,"bad":2}',b'{ "extra_space":1}',b'x'*65537,b'{"number":NaN}'):
                with self.subTest(raw=raw[:32]),self.assertRaises((QualificationError,ValueError)):
                    registry.pause_evidence(self.group(),cycle=CYCLE,evidence=raw,observed_ms=NOW,now_ms=NOW)
            with self.assertRaises(QualificationError):
                registry.pause_evidence((self.group()[0],)*2,cycle=CYCLE,evidence=self.evidence(),observed_ms=NOW,now_ms=NOW)
            self.assertEqual(shared.db.execute('SELECT count(*) FROM '+p.TABLE).fetchone()[0],0)

    def test_corrupt_inline_evidence_is_not_hidden_by_a_green_series_key(self):
        for fault in ('body','sha'):
            with self.subTest(fault=fault),fixture() as (_,shared,registry):
                registry.pause_evidence(self.group(),cycle=CYCLE,evidence=self.evidence(),observed_ms=NOW,now_ms=NOW)
                shared.db.execute('UPDATE '+p.TABLE+' SET '+('evidence_json' if fault=='body' else 'evidence_sha256')+'=?',
                    ('{}' if fault=='body' else '0'*64,))
                before=shared.db.total_changes
                with self.assertRaisesRegex(QualificationError,'INLINE_EVIDENCE'):
                    p.Registry(shared,activation=ACT,scope=SCOPE)
                self.assertEqual(shared.db.total_changes,before)


if __name__=='__main__':unittest.main()
