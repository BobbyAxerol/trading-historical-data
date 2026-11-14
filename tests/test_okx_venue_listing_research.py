"""Tiny synthetic metadata fixtures; not real listing/data qualification."""
import copy
from datetime import datetime, timezone
import hashlib
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_journal import encoded
from collectors.okx import venue_quarantine_resolution as resolution
from collectors.okx.venue_listing_research import (
    KIND, UNQUALIFIED_FIELDS, listing_candidates, plan_listing_research,
    plan_retained_listing_research,
)
from tests.test_okx_venue_quarantine_resolution import report


def for_symbol(symbol, *, market='SPOT'):
    result = report()
    result.update(symbol=symbol, market=market, classification=resolution.CLASSES[market])
    return result


def retained_fixture():
    """Generated70-series metadata; fixture hashes are NOT production pins."""
    symbols = [r['native_id'] for r in listing_candidates()]
    symbols += [f'SYNTH{i:02d}-USDT' for i in range(62)]
    reports = [for_symbol(symbol) for symbol in symbols]
    reports += [for_symbol(f'SYNTH-USD-27010{i+1}', market='FUTURES') for i in range(4)]
    for index, item in enumerate(reports):
        item['binding'] = f'{index+1:064x}'
    audit = encoded(dict(
        status='ALL70_QUARANTINE_SOURCE_AND_CURSOR_INTEGRITY_PASS_NOT_ACCEPTANCE',
        accepted_series=0, consumer_released=False, historical_pit_proved=False,
        cursor_advances=0, reports=reports))
    probe = encoded(dict(status='SOURCE_PROBE_CAPTURED_NOT_HISTORY_ACCEPTANCE',
        failure=None, attempts=24, results=[]))
    return audit, probe


class ListingResearchTests(unittest.TestCase):
    def test_four_explicit_usdt_spot_schedules_and_official_sources(self):
        expected = {'AAVE-USDT': '2020-10-22T06:00:00+00:00',
            'SOL-USDT': '2020-09-30T10:00:00+00:00',
            'UNI-USDT': '2020-09-17T02:30:00+00:00',
            'BETH-USDT': '2020-12-23T07:00:00+00:00'}
        records = listing_candidates()
        self.assertEqual({r['native_id'] for r in records}, set(expected))
        self.assertEqual(len(records), 4)
        for item in records:
            self.assertEqual(item['announced_pair'], item['native_id'].replace('-', '/'))
            self.assertEqual((item['venue'], item['product']), ('OKX', 'SPOT'))
            self.assertEqual(datetime.fromtimestamp(item['announced_listed_ms']/1000,
                timezone.utc).isoformat(), expected[item['native_id']])
            self.assertTrue(item['source_url'].startswith('https://www.okx.com/en-us/help/'))

    def test_identity_validity_hash_and_exact_vintage_fields_remain_missing(self):
        for item in listing_candidates():
            self.assertFalse(item['evidence_qualified'])
            self.assertEqual(item['kind'], KIND)
            self.assertNotIn(item['kind'], resolution.KINDS)
            self.assertEqual(item['unqualified_fields'], list(UNQUALIFIED_FIELDS))
            self.assertTrue(all(item[key] is None for key in UNQUALIFIED_FIELDS))

    def test_calendar_research_date_is_not_backdated_historical_knowledge(self):
        for item in listing_candidates():
            self.assertEqual(item['research_observed_on'], '2026-11-14')
            self.assertIsNone(item['observed_at_ms'])
            self.assertIsNone(item['published_at_ms'])
            self.assertIsNone(item['valid_from_ms'])
            self.assertIsNone(item['valid_to_ms'])

    def test_candidates_cannot_enter_the_qualified_resolution_planner(self):
        for item in listing_candidates():
            with self.subTest(symbol=item['native_id']), self.assertRaises(QualificationError):
                resolution.plan_resolution(for_symbol(item['native_id']), [item])

    def test_relabelling_kind_and_schedule_cannot_promote_incomplete_evidence(self):
        for item in listing_candidates():
            for kind in ('historical_identity', 'archived_listing', 'provider_listing_correction'):
                forged = dict(item, kind=kind, evidence_qualified=True,
                    listed_ms=item['announced_listed_ms'])
                with self.subTest(symbol=item['native_id'], kind=kind), self.assertRaises(QualificationError):
                    resolution.plan_resolution(for_symbol(item['native_id']), [forged])

    def test_register_returns_fresh_records_and_nested_missing_field_lists(self):
        original = listing_candidates()
        changed = listing_candidates()
        changed[0]['source_sha256'] = 'a'*64
        changed[0]['unqualified_fields'].clear()
        self.assertEqual(listing_candidates(), original)

    def test_annotation_preserves_every_existing_no_evidence_planner_field(self):
        for candidate in listing_candidates():
            source = for_symbol(candidate['native_id'])
            before = copy.deepcopy(source)
            base = resolution.plan_resolution(source)
            annotated = plan_listing_research(source)
            self.assertEqual(source, before)
            self.assertEqual({key: annotated[key] for key in base}, base)
            self.assertEqual(annotated['listing_research_candidates'], [candidate])
            self.assertEqual(annotated['qualified_evidence_added'], 0)
            self.assertNotIn('READY', annotated['route'])

    def test_unresearched_spot_and_delivery_never_borrow_candidate_proof(self):
        for symbol, market in (('BTC-USDT', 'SPOT'), ('BTC-USD-270326', 'FUTURES'),
                ('BETH-USDT', 'FUTURES')):
            with self.subTest(symbol=symbol, market=market):
                result = plan_listing_research(for_symbol(symbol, market=market))
                self.assertEqual(result['listing_research_candidates'], [])
                self.assertTrue(result['whole_series_quarantine_preserved'])
                self.assertFalse(result['accepted'])

    def test_invalid_report_still_fails_existing_planner_before_annotation(self):
        source = for_symbol('AAVE-USDT')
        source['accepted'] = True
        with self.assertRaises(QualificationError):
            plan_listing_research(source)

    def test_retained70_preserves_all_masks_and_production_pin_validation(self):
        audit, probe = retained_fixture()
        with self.assertRaisesRegex(QualificationError, 'EXACT_RETAINED_REPORT_PIN'):
            plan_retained_listing_research(audit, probe)
        with patch.object(resolution, 'AUDIT_SHA256', hashlib.sha256(audit).hexdigest()), \
                patch.object(resolution, 'PROBE_SHA256', hashlib.sha256(probe).hexdigest()):
            base = resolution.plan_retained70(audit, probe)
            result = plan_retained_listing_research(audit, probe)
        self.assertEqual({key: result[key] for key in base if key != 'plans'},
            {key: value for key, value in base.items() if key != 'plans'})
        self.assertEqual(result['series_count'], 70)
        self.assertEqual(result['markets'], {'SPOT': 66, 'FUTURES': 4})
        self.assertEqual(sum(len(p['listing_research_candidates']) for p in result['plans']), 4)
        for old, new in zip(base['plans'], result['plans']):
            self.assertEqual({key: new[key] for key in old}, old)
            self.assertTrue(new['whole_series_quarantine_preserved'])
            self.assertFalse(new['accepted'])
            self.assertFalse(new['cursor_advanced'])
            self.assertFalse(new['historical_pit_proved'])
            self.assertFalse(new['consumer_released'])
            self.assertEqual(new['evidence_sha256'], [])
        self.assertEqual(result['accepted_series'], 0)
        self.assertEqual(result['cursor_advances'], 0)
        self.assertFalse(result['source_recovery_authorized'])
        self.assertEqual(result['network_requests'], 0)
        self.assertEqual(result['raw_deleted'], 0)


if __name__ == '__main__':
    unittest.main()
