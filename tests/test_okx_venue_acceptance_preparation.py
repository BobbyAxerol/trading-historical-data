"""Tiny stdlib synthetic fixtures; NOT actual V06 payload/reader acceptance."""
from copy import deepcopy
from dataclasses import replace
from decimal import Decimal, localcontext
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import MINUTE, Instrument, normalize_candle
from collectors.okx.venue_acceptance_preparation import (audit_ordered_minutes,
    classify_settled_id_response, reader_scope, refuse_full_history_claim, stopped_writer_gate)

START = 1793491200000
SPOT = Instrument('ETH-USDT', 'SPOT', 'ETH', 'USDT')
SWAP = Instrument('ETH-USDT-SWAP', 'SWAP', 'ETH', 'USDT')
DELIVERY = Instrument('ETH-USD-261101', 'FUTURES', 'ETH', 'USD', START+5*MINUTE)


def bar(stamp=START, instrument=SWAP, *, close='3001.00', source='a'*64):
    return normalize_candle([str(stamp), '3000', '3002', '2999', close,
        '225', '2.25', '6751.125', '1'], instrument, interval='1m',
        observed_ms=START+100*MINUTE, source_sha256=source)


def audit(rows, instrument=SWAP, count=3, **kwargs):
    return audit_ordered_minutes(iter(rows), instrument, start_ms=START,
        end_ms=START+count*MINUTE, source_disposition='REQUEST_BOUNDARY_REACHED', **kwargs)


class AcceptancePreparationTests(unittest.TestCase):
    def test_complete_window_and_half_open_boundary(self):
        result = audit([bar(START+i*MINUTE) for i in range(3)])
        self.assertTrue(result['requested_window_complete'])
        self.assertEqual((result['unique_minutes'], result['missing_minutes']), (3, 0))
        self.assertFalse(result['source_history_complete'])
        self.assertFalse(result['data_accepted'])
        with self.assertRaisesRegex(QualificationError, 'HALF_OPEN_GRID'):
            audit([bar(START+3*MINUTE)])

    def test_grid_sorting_and_mixed_instrument_fail_closed(self):
        row = bar(); row['time'] += 1
        for rows in ([row], [bar(START+MINUTE), bar()], [bar(instrument=SPOT)]):
            with self.assertRaises(QualificationError):
                audit(rows)

    def test_exact_overlap_not_revision_and_digest_stable(self):
        first = bar()
        repeat = bar(close='3001', source='b'*64)
        expected = audit([first, bar(START+MINUTE)], count=2)
        actual = audit([first, repeat, bar(START+MINUTE)], count=2)
        self.assertEqual(actual['exact_overlap_rows'], 1)
        self.assertEqual(actual['revision_rows'], 0)
        self.assertEqual(actual['economic_digest_sha256'], expected['economic_digest_sha256'])
        self.assertTrue(actual['requested_window_complete'])

    def test_revision_retained_as_blocker_not_last_write_wins(self):
        result = audit([bar(), bar(close='3000.9', source='b'*64)], count=1)
        self.assertEqual(result['revision_rows'], 1)
        self.assertFalse(result['requested_window_complete'])
        self.assertEqual(result['revision_witnesses'][0]['source_sha256'], 'b'*64)

    def test_gap_count_includes_leading_internal_and_tail(self):
        result = audit([bar(START+MINUTE), bar(START+3*MINUTE)], count=5)
        self.assertEqual(result['missing_minutes'], 3)
        self.assertEqual(len(result['gap_witnesses']), 3)
        self.assertFalse(result['requested_window_complete'])

    def test_bounded_gap_and_revision_witnesses(self):
        rows = (bar(START+i*MINUTE) for i in range(1, 20, 2))
        result = audit_ordered_minutes(rows, SWAP, start_ms=START,
            end_ms=START+20*MINUTE, source_disposition='REQUEST_BOUNDARY_REACHED', witness_limit=2)
        self.assertEqual((result['missing_minutes'], len(result['gap_witnesses'])), (10, 2))
        with self.assertRaisesRegex(QualificationError, 'BOUNDED_WITNESSES'):
            audit([], witness_limit=1000)

    def test_contract_native_base_and_quote_not_aliased(self):
        row = bar()
        self.assertEqual(row['volume_native'], Decimal('225'))
        self.assertEqual(row['volume'], Decimal('2.25'))
        self.assertEqual(row['quote_volume'], Decimal('6751.125'))
        for field, value in (('volume', Decimal('225')), ('quote_volume_unit', 'USD'),
                ('volume_native_unit', 'ETH'), ('taker_buy_base_volume', Decimal('0'))):
            changed = deepcopy(row); changed[field] = value
            with self.assertRaises(QualificationError):
                audit([changed], count=1)

    def test_float_nan_and_missing_native_volume_refused(self):
        for field, value in (('open', 3000.0), ('volume', 2.25), ('volume_ccy', None),
                ('quote_volume', Decimal('NaN')), ('volume_native', Decimal('-1'))):
            changed = bar(); changed[field] = value
            with self.assertRaises(QualificationError):
                audit([changed], count=1)

    def test_spot_uses_native_base_and_separate_quote(self):
        row = bar(instrument=SPOT)
        self.assertEqual(row['volume'], Decimal('225'))
        self.assertEqual(row['volume_native_unit'], 'ETH')
        self.assertTrue(audit([row], instrument=SPOT, count=1)['requested_window_complete'])

    def test_delivery_expiry_is_exclusive_and_no_continuous_alias(self):
        result = audit([bar(START+i*MINUTE, DELIVERY) for i in range(5)],
            instrument=DELIVERY, count=8)
        self.assertEqual(result['expected_minutes'], 5)
        self.assertEqual(result['audited_end_exclusive_ms'], DELIVERY.expiry_ms)
        self.assertFalse(result['requested_window_complete'])
        self.assertTrue(result['effective_window_complete'])
        self.assertTrue(result['lifecycle_clipped'])
        self.assertEqual(result['status'], 'EFFECTIVE_LIFECYCLE_WINDOW_CANDIDATE_PASS')
        with self.assertRaises(QualificationError):
            audit([dict(bar(START+4*MINUTE, DELIVERY), time=DELIVERY.expiry_ms)],
                instrument=DELIVERY, count=8)
        with self.assertRaises(QualificationError):
            reader_scope([replace(DELIVERY, expiry_ms=None)], reader='CryptoOKXDelivery1m')
        with self.assertRaisesRegex(QualificationError, 'EXPIRY_DAY_MISMATCH'):
            reader_scope([replace(DELIVERY, inst_id='ETH-USD-261106')], reader='CryptoOKXDelivery1m')

    def test_listing_conflict_not_hidden_by_range_clipping(self):
        instrument = replace(SWAP, listed_ms=START+2*MINUTE)
        with self.assertRaisesRegex(QualificationError, 'PRE_LISTING'):
            audit([bar()], instrument=instrument)

    def test_incomplete_bar_and_future_availability_refused(self):
        row = bar(); row['ingested_at'] = START+MINUTE-1
        with self.assertRaisesRegex(QualificationError, 'CLOSED_UTC_BARS'):
            audit([row], count=1)
        row = bar(); row['known_from_ms'] = START
        with self.assertRaisesRegex(QualificationError, 'AVAILABILITY'):
            audit([row], count=1)

    def test_empty_or_capped_source_cannot_become_eof_or_pass(self):
        for disposition in ('SOURCE_EMPTY_UNRESOLVED', 'BUDGET_STOPPED',
                'PAGE_COMMITTED_NOT_COMPLETE', 'QUARANTINED_RETAINED_NOT_EOF',
                'SOURCE_UNAVAILABLE_FOR_EXACT_ID'):
            result = audit_ordered_minutes([bar()], SWAP, start_ms=START,
                end_ms=START+MINUTE, source_disposition=disposition)
            self.assertFalse(result['requested_window_complete'])
            self.assertFalse(result['empty_means_eof'])
        result = audit([], count=1)
        self.assertEqual(result['missing_minutes'], 1)
        self.assertFalse(result['requested_window_complete'])

    def test_settled_exact_id_50047_is_not_retry_eof_or_different_contract(self):
        result = classify_settled_id_response(http_status=200, code='50047', instrument=DELIVERY)
        self.assertEqual(result['status'], 'SOURCE_UNAVAILABLE_FOR_EXACT_ID')
        self.assertEqual(result['symbol'], DELIVERY.inst_id)
        self.assertTrue(result['nonretryable_for_same_request'])
        for key in ('source_eof', 'empty_response', 'request_succeeded',
                'suggested_instrument_followed', 'runtime_retry_authorized'):
            self.assertFalse(result[key])
        for status, code, instrument in [(500, '50047', DELIVERY),
                (200, '0', DELIVERY), (200, '50047', SWAP)]:
            with self.assertRaises(QualificationError):
                classify_settled_id_response(http_status=status, code=code, instrument=instrument)

    def test_spot_perpetual_delivery_default_discovery_is_separate(self):
        scope = [SPOT, SWAP, DELIVERY]
        for reader, symbol in [('CryptoOKX1m', SWAP.inst_id),
                ('CryptoOKXSpot1m', SPOT.inst_id), ('CryptoOKXDelivery1m', DELIVERY.inst_id)]:
            self.assertEqual(reader_scope(scope, reader=reader), [symbol])
        with self.assertRaises(QualificationError):
            reader_scope([SPOT, SPOT], reader='CryptoOKXSpot1m')

    def test_writer_gate_requires_actual_clean_settled_identity(self):
        receipt = dict(container_id='a'*64, source_sha256='b'*64,
            input_manifest_sha256='c'*64, status='exited', running=False,
            exit_code=0, oom_killed=False, restart_count=0,
            checkpoint_settled=True, accounting_settled=True)
        good = stopped_writer_gate(receipt)
        self.assertFalse(good['blocked'])
        self.assertFalse(good['payload_scan_authorized'])
        for field, value in [('running', True), ('exit_code', 1), ('oom_killed', True),
                ('restart_count', 1), ('accounting_settled', False), ('container_id', None)]:
            bad = stopped_writer_gate(dict(receipt, **{field: value}))
            self.assertTrue(bad['blocked'])
            self.assertEqual(bad['status'], 'BLOCKED_NO_PAYLOAD_SCAN')

    def test_requested_window_pass_never_certifies_full_history(self):
        report = refuse_full_history_claim([audit([bar()], count=1)])
        self.assertEqual(report['complete_requested_windows'], 1)
        self.assertFalse(report['source_history_complete'])
        self.assertFalse(report['consumer_released'])

    def test_digest_does_not_round_when_decimal_context_is_small(self):
        row = bar(); row['quote_volume'] = Decimal('6751.125123456789123456789')
        with localcontext() as context:
            context.prec = 3
            small = audit([row], count=1)
        normal = audit([row], count=1)
        self.assertEqual(small['economic_digest_sha256'], normal['economic_digest_sha256'])

    def test_signed_zero_does_not_change_economic_digest(self):
        zero = bar(); signed = bar()
        for field in ('volume', 'volume_ccy', 'volume_native', 'quote_volume'):
            zero[field] = Decimal('0')
            signed[field] = Decimal('-0.0000')
        self.assertEqual(audit([zero], count=1)['economic_digest_sha256'],
            audit([signed], count=1)['economic_digest_sha256'])


if __name__ == '__main__':
    unittest.main()
