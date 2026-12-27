"""Tiny stdlib-only preparation fixtures; never qualify real source evidence."""
import copy
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import DAY
from collectors.okx.venue_source_audit import audit_quarantine
from collectors.okx.venue_quarantine_resolution import (
    AUDIT_SHA256, PROBE_SHA256, plan_pending, plan_resolution, plan_retained70,
)
from tests.test_okx_venue_source_audit import fixture


def report():
    return audit_quarantine(*fixture())


def evidence(kind, **updates):
    r = report()
    value = dict(kind=kind, venue='OKX', native_id=r['symbol'], product=r['market'],
        legal_scope='synthetic-example-entity', canonical_id='synthetic:ETH-USDT:v1',
        source_sha256={'historical_identity': '1', 'archived_listing': '2',
                      'provider_listing_correction': '3', 'source_bar_correction': '4',
                      'pagination_anomaly': '5'}[kind] * 64,
        observed_at_ms=r['listed_ms'] + 30 * DAY, published_at_ms=None,
        valid_from_ms=r['first_conflict_ms'], valid_to_ms=r['last_conflict_ms'] + DAY,
        listed_ms=r['first_conflict_ms'], current_snapshot_only=False)
    value.update(updates)
    return value


class QuarantineResolutionTests(unittest.TestCase):
    def test_missing_proof_preserves_whole_mask_and_current_metadata(self):
        r = report()
        before = copy.deepcopy(r)
        p = plan_resolution(r)
        self.assertEqual(r, before)
        self.assertEqual(p['current_listed_ms_preserved'], r['listed_ms'])
        self.assertTrue(p['whole_series_quarantine_preserved'])
        self.assertFalse(p['accepted'])
        self.assertFalse(p['historical_pit_proved'])
        self.assertFalse(p['cursor_advanced'])
        self.assertEqual(len(p['missing_evidence']), 2)

    def test_pending_reuses_existing_classifier(self):
        args = fixture()
        audited = audit_quarantine(*args)
        with patch('collectors.okx.venue_quarantine_resolution.audit_quarantine',
                   return_value=audited) as classifier:
            self.assertEqual(plan_pending(*args), plan_resolution(audited))
            classifier.assert_called_once_with(*args)

    def test_bad_raw_pending_binding_is_not_a_resolution_plan(self):
        args = list(fixture())
        args[0]['cursor_advanced'] = True
        with self.assertRaises(QualificationError):
            plan_pending(*args)

    def test_archived_identity_and_listing_only_admit_recovery_review(self):
        p = plan_resolution(report(), [evidence('historical_identity'), evidence('archived_listing')])
        self.assertEqual(p['route'], 'VERSIONED_LIFECYCLE_RECOVERY_REVIEW_READY')
        self.assertEqual(p['missing_evidence'], [])
        self.assertFalse(p['consumer_released'])
        self.assertTrue(p['whole_series_quarantine_preserved'])
        self.assertEqual(p['source_rows_rewritten'], 0)
        self.assertEqual(p['evidence_vintages'][0]['observed_at_ms'], evidence('historical_identity')['observed_at_ms'])
        self.assertIsNone(p['evidence_vintages'][0]['published_at_ms'])

    def test_current_snapshot_cannot_be_backdated(self):
        for changed in [dict(current_snapshot_only=True), dict(valid_from_ms=report()['listed_ms']),
                        dict(published_at_ms=report()['listed_ms'] + 100 * DAY)]:
            with self.subTest(changed=changed), self.assertRaises(QualificationError):
                plan_resolution(report(), [evidence('archived_listing', **changed)])

    def test_old_bar_page_is_not_independent_listing_evidence(self):
        for field in ('raw_sha256', 'source_response_sha256'):
            with self.subTest(field=field), self.assertRaises(QualificationError):
                plan_resolution(report(), [evidence('archived_listing', source_sha256=report()[field])])

    def test_identity_and_product_mismatches_refused(self):
        for changed in [dict(native_id='BTC-USDT'), dict(product='FUTURES'), dict(venue='OTHER'),
                        dict(legal_scope=''), dict(canonical_id='')]:
            with self.subTest(changed=changed), self.assertRaises(QualificationError):
                plan_resolution(report(), [evidence('historical_identity', **changed)])
        with self.assertRaisesRegex(QualificationError, 'CONFLICTING_CANONICAL_IDENTITY'):
            plan_resolution(report(), [evidence('historical_identity'),
                evidence('archived_listing', canonical_id='different:ETH-USDT')])

    def test_provider_correction_needs_explicit_supersession(self):
        r = report()
        with self.assertRaises(QualificationError):
            plan_resolution(r, [evidence('provider_listing_correction')])
        p = plan_resolution(r, [evidence('historical_identity'),
            evidence('provider_listing_correction', supersedes_listed_ms=r['listed_ms'],
                     explicit_provider_correction=True)])
        self.assertIn('REVIEW_READY', p['route'])
        self.assertEqual(p['current_listed_ms_preserved'], r['listed_ms'])

    def test_dated_future_requires_actual_expiry_and_contract_identity(self):
        r = report()
        r.update(market='FUTURES', classification='DELIVERY_HISTORY_VS_LIFECYCLE_UNRESOLVED')
        proof = [evidence('historical_identity', product='FUTURES'),
                 evidence('archived_listing', product='FUTURES')]
        with self.assertRaisesRegex(QualificationError, 'DELIVERY_CONTRACT_EXPIRY'):
            plan_resolution(r, proof)
        proof[1].update(expiry_ms=r['listed_ms'] + DAY, explicit_contract_identity=True)
        p = plan_resolution(r, proof)
        self.assertTrue(p['current_expiry_preserved'])
        self.assertFalse(p['accepted'])

    def test_pagination_anomaly_is_separate_and_never_eof(self):
        with self.assertRaisesRegex(QualificationError, 'REQUEST_BOUND_PAGINATION_WITNESS'):
            plan_resolution(report(), [evidence('pagination_anomaly')])
        p = plan_resolution(report(), [evidence('pagination_anomaly', request_binding=report()['binding'],
            cursor_advanced=False, reason='SOURCE_BOUNDARY_OVERLAP')])
        self.assertEqual(p['route'], 'REQUEST_BOUND_PAGINATION_REVIEW_REQUIRED')
        self.assertIn('RECONCILE_REQUEST_CURSOR_AND_WHOLE_PENDING_SOURCE_PAGE', p['missing_evidence'])
        self.assertFalse(p['accepted'])

    def test_source_revision_cannot_mean_drop_conflicting_rows(self):
        r = report()
        base = dict(supersedes_source_response_sha256=r['source_response_sha256'],
                    whole_series_reconciliation=True, preserve_original_vintage=True,
                    discard_conflicting_rows=False)
        p = plan_resolution(r, [evidence('source_bar_correction', **base)])
        self.assertEqual(p['route'], 'VERSIONED_SOURCE_CORRECTION_REVIEW_REQUIRED')
        self.assertEqual(p['source_rows_discarded'], 0)
        for changes in [dict(discard_conflicting_rows=True), dict(preserve_original_vintage=False),
                        dict(whole_series_reconciliation=False)]:
            with self.subTest(changes=changes), self.assertRaises(QualificationError):
                plan_resolution(r, [evidence('source_bar_correction', **dict(base, **changes))])

    def test_accepted_report_cannot_be_smuggled_as_quarantine(self):
        r = report()
        r['accepted'] = True
        with self.assertRaises(QualificationError):
            plan_resolution(r)

    def test_bounded_inputs_and_exact_retained_pins(self):
        self.assertEqual(len(AUDIT_SHA256), 64)
        self.assertEqual(len(PROBE_SHA256), 64)
        for raw in [b'{}', b'x' * (128 * 1024 + 1), '{}']:
            with self.subTest(kind=type(raw)), self.assertRaises(QualificationError):
                plan_retained70(raw, b'{}')
        with self.assertRaises(QualificationError):
            plan_resolution(report(), [evidence('historical_identity')] * 17)


if __name__ == '__main__':
    unittest.main()
