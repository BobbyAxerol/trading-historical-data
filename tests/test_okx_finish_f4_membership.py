"""Generated one-day metadata only; no source qualification or native IO."""
from copy import deepcopy
from decimal import Decimal, localcontext
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_bars import DAY, Instrument, normalize_candle
from collectors.okx.venue_canonical_writer import canonical_encoded
from collectors.okx.venue_journal import encoded
from collectors.okx.venue_views import DAILY_PRESETS, daily_universe
from tools.okx_overnight import f_finish_f4_membership as membership

RANK = 20 * DAY


def series(base='ETH', market='SWAP', *, quote='USDT', interval='1Dutc', kind='bars', expiry=None):
    symbol = f'{base}-{quote}' + ('-SWAP' if market == 'SWAP' else '-261225' if market == 'FUTURES' else '')
    return (market, symbol, kind, interval, base, quote, expiry)


def row(value, *, time=RANK, quote_volume='1000'):
    market, symbol, _, interval, base, quote, expiry = value
    instrument = Instrument(symbol, market, base, quote, expiry)
    result = normalize_candle([str(time), '10', '12', '9', '11', '100', '100', str(quote_volume), '1'],
        instrument, interval=interval, observed_ms=time + 3 * DAY, source_sha256='a' * 64)
    result['base_currency'] = base
    result['quality_flags'].append('RETAIN_ORIGINAL_NATIVE_WARNING')
    return result


def full_scope(extra_swaps=25):
    swaps = [series(base) for base in ('BTC', 'ETH', 'SOL', 'BNB', 'DOGE')]
    swaps += [series(f'X{number:03}') for number in range(extra_swaps)]
    spots = [series('BTC', 'SPOT'), series('ETH', 'SPOT')]
    others = [series('BETH', 'SPOT', quote='ETH'),
        series('ETH', 'FUTURES', expiry=RANK + 400 * DAY),
        series('ETH', interval='1m'), series('ETH', interval='5m', kind='metrics')]
    return swaps + spots + others


def filled(scope=None):
    scope = full_scope() if scope is None else scope
    value = membership.DailyMembership(RANK, iter(scope))
    original = []
    for number, item in enumerate(scope):
        if value.eligible(item):
            current = row(item, quote_volume=str(number + 1))
            original.append(current)
            assert value.accept(current, series=item) is None
    return value, original


class MembershipTests(unittest.TestCase):
    def test_all_six_presets_exact_original_records_and_quality_contract(self):
        value, rows = filled()
        result = value.build()
        self.assertEqual(result['expected_series'], 32)
        self.assertEqual(tuple(item['preset'] for item in result['selections']), DAILY_PRESETS)
        selections = {item['preset']: item for item in result['selections']}
        for preset in DAILY_PRESETS:
            original = daily_universe(rows, preset=preset, effective_ms=RANK + DAY,
                membership_basis=membership.BASIS, strict_pit=False)
            self.assertEqual(selections[preset], original)
        counts = [len(selections[preset]['symbols']) for preset in DAILY_PRESETS]
        self.assertEqual(counts, [5, 30, 2, 25, 30, 30])
        expected = tuple((preset, RANK + DAY, RANK + 2 * DAY, symbol, RANK, 0)
            for preset in DAILY_PRESETS for symbol in selections[preset]['symbols'])
        self.assertEqual(result['memberships'], expected)
        self.assertIsInstance(result['memberships'], tuple)
        self.assertTrue(all(type(record) is tuple and len(record) == 6 for record in result['memberships']))
        self.assertFalse(result['strict_pit']); self.assertFalse(result['historical_universe_proof_verified'])
        self.assertFalse(result['consumer_released']); self.assertEqual(result['provider_gets'], 0)
        self.assertTrue(all('NO_HISTORICAL_LISTING_DELISTING_PROOF' in item['quality_flags']
            for item in result['selections']))
        self.assertLessEqual(len(encoded(result)), membership.MAX_BYTES)

    def test_missing_any_eligible_series_fails_even_if_core_or_requested_top_would_not_use_it(self):
        scope = [series(), series('OTHER'), series('ETH', 'SPOT')]
        value = membership.DailyMembership(RANK, scope)
        value.accept(row(scope[0]), series=scope[0])
        value.accept(row(scope[2]), series=scope[2])
        with self.assertRaisesRegex(QualificationError, 'MISSING_ELIGIBLE_SERIES'):
            value.build()
        with self.assertRaises(TypeError): value.build(preset='core5_usdt_swap')
        value.accept(row(scope[1]), series=scope[1])
        self.assertEqual(value.build()['expected_series'], 3)

    def test_captured_rows_and_flags_are_deep_immutable_and_results_are_fresh(self):
        metadata = [series(), series('ETH', 'SPOT')]
        value = membership.DailyMembership(RANK, metadata)
        first = row(metadata[0], quote_volume='0.123456789123456789')
        second = row(metadata[1])
        value.accept(first, series=metadata[0]); value.accept(second, series=metadata[1])
        baseline = value.build()
        first['quote_volume'] = Decimal('999'); first['quality_flags'].clear()
        second['symbol'] = 'OTHER-USDT'; metadata.clear()
        self.assertEqual(value.build(), baseline)
        returned = value.build(); returned['selections'][0]['quality_flags'].clear()
        returned['selections'][1]['symbols'].clear()
        self.assertEqual(value.build(), baseline)
        self.assertTrue(all('RETAIN_ORIGINAL_NATIVE_WARNING' in flags
            for _, _, flags in baseline['source_quality_flags']))

    def test_quote_volume_ranking_preserves_precision_ties_and_previous_close(self):
        scope = [series('A'), series('B'), series('C'), series('ETH', 'SPOT')]
        value = membership.DailyMembership(RANK, scope)
        amounts = ('9007199254740992.000000000000000001',
            '9007199254740992.000000000000000002',
            '9007199254740992.000000000000000002', '1')
        for item, amount in zip(reversed(scope), reversed(amounts)):
            value.accept(row(item, quote_volume=amount), series=item)
        with localcontext() as context:
            context.prec = 4
            result = value.build()
        top = next(item for item in result['selections'] if item['preset'] == 'top25_usdt_swap_previous_close')
        self.assertEqual(top['symbols'], ['B-USDT-SWAP', 'C-USDT-SWAP', 'A-USDT-SWAP'])
        self.assertEqual(top['effective_from_ms'], RANK + DAY)
        self.assertEqual(top['ranking_source_day_ms'], RANK)
        self.assertEqual(top['rank_by'], 'CLOSED_PREVIOUS_UTC_DAY_QUOTE_VOLUME')

    def test_future_row_or_late_known_close_is_not_a_previous_close_cell(self):
        for change in ('future', 'known'):
            with self.subTest(change=change):
                item = series(); value = membership.DailyMembership(RANK, [item])
                current = row(item, time=RANK + DAY) if change == 'future' else row(item)
                if change == 'known': current['known_from_ms'] = RANK + DAY + 1
                with self.assertRaisesRegex(QualificationError, 'NO_FUTURE_DAY_OR_NONCAUSAL'):
                    value.accept(current, series=item)
                with self.assertRaisesRegex(QualificationError, 'MISSING_ELIGIBLE'):
                    value.build()

    def test_wrong_interval_units_product_float_or_unsupported_field_are_rejected(self):
        changes = (dict(interval='1m'), dict(volume_unit='CONTRACTS'), dict(quote_volume_unit='USD'),
            dict(volume_native_unit='ETH'), dict(base_currency='BTC'), dict(quote_currency='USD'),
            dict(symbol='BTC-USDT-SWAP'), dict(volume=Decimal('99')), dict(quote_volume=1.0),
            dict(taker_buy_base_volume=Decimal('1')))
        for change in changes:
            with self.subTest(change=change):
                item = series(); value = membership.DailyMembership(RANK, [item])
                current = row(item); current.update(change)
                with self.assertRaises((QualificationError, TypeError)):
                    value.accept(current, series=item)

    def test_unknown_series_duplicate_cell_and_known_ineligible_are_distinct_errors(self):
        item = series(); minute = series(interval='1m')
        value = membership.DailyMembership(RANK, [item, minute])
        self.assertTrue(value.eligible(item)); self.assertFalse(value.eligible(minute))
        with self.assertRaisesRegex(QualificationError, 'UNKNOWN_OR_MUTATED'):
            value.eligible(series('BTC'))
        with self.assertRaisesRegex(QualificationError, 'UNKNOWN_OR_MUTATED'):
            value.accept(row(series('BTC')), series=series('BTC'))
        with self.assertRaisesRegex(QualificationError, 'ONLY_QUALIFIED_USDT_DAILY'):
            value.accept(row(minute), series=minute)
        current = row(item); value.accept(current, series=item)
        with self.assertRaisesRegex(QualificationError, 'DUPLICATE_RANKING_DAY_CELL'):
            value.accept(deepcopy(current), series=item)

    def test_earlier_rows_not_cached_or_substituted_for_missing_ranking_day(self):
        item = series(); value = membership.DailyMembership(RANK, [item])
        size = value._used
        for time in (RANK - DAY, RANK - 2 * DAY, RANK - 3 * DAY):
            self.assertIsNone(value.accept(row(item, time=time), series=item))
        self.assertEqual(value._used, size); self.assertEqual(value._rows, {})
        with self.assertRaisesRegex(QualificationError, 'MISSING_ELIGIBLE_SERIES'): value.build()
        value.accept(row(item), series=item)
        self.assertEqual(value.build()['expected_series'], 1)

    def test_zero_eligible_empty_or_unsupported_metadata_cannot_build_a_green_empty_universe(self):
        for scope in ([], [series(interval='1m')], [series('BETH', 'SPOT', quote='ETH')],
                [list(series())], [series(kind='funding')], [series(interval='1D')],
                [('SPOT', 'ETH-USDT', 'bars', '1Dutc', 'ETH', 'USD', None)]):
            with self.subTest(scope=scope), self.assertRaises(QualificationError):
                membership.DailyMembership(RANK, scope)
        for time in (True, -DAY, RANK + 1, 2**63):
            with self.subTest(time=time), self.assertRaises(QualificationError):
                membership.DailyMembership(time, [series()])

    def test_duplicate_and_conflicting_original_native_metadata_are_not_silently_deduped(self):
        first = series('ETH', 'FUTURES', expiry=RANK + 100 * DAY)
        conflict = series('ETH', 'FUTURES', interval='1m', expiry=RANK + 101 * DAY)
        for scope in ([series(), series()], [first, conflict, series()]):
            with self.subTest(scope=scope), self.assertRaises(QualificationError):
                membership.DailyMembership(RANK, scope)

    def test_all_prior_metadata_iterator_has_hard_1000_series_cap(self):
        seen = []
        def generate():
            for number in range(1000000):
                seen.append(number)
                yield series(f'X{number}')
        with self.assertRaisesRegex(QualificationError, 'ALL_PRIOR_SERIES_CAP'):
            membership.DailyMembership(RANK, generate())
        self.assertEqual(len(seen), 1001)

    def test_one_day_byte_cap_does_not_store_overflow_cell(self):
        item = series(); value = membership.DailyMembership(RANK, [item]); current = row(item)
        cap = value._used + len(canonical_encoded(current)) - 1
        with patch.object(membership, 'MAX_BYTES', cap):
            with self.assertRaisesRegex(QualificationError, 'ONE_DAY_METADATA_BYTE_CAP'):
                value.accept(current, series=item)
        self.assertEqual(value._rows, {})

    def test_complete_six_selection_output_has_a_separate_encoded_byte_cap(self):
        value, _ = filled([series(), series('ETH', 'SPOT')])
        cap = len(encoded(value.build())) - 1
        with patch.object(membership, 'MAX_BYTES', cap):
            with self.assertRaisesRegex(QualificationError, 'OUTPUT_METADATA_BYTE_CAP'):
                value.build()

    def test_empty_presets_are_explicit_not_fabricated_and_ranking_day_has_no_setter(self):
        value, _ = filled([series('ETH', 'SPOT')]); result = value.build()
        self.assertEqual(len(result['selections']), 6)
        self.assertEqual([len(item['symbols']) for item in result['selections']], [0, 0, 1, 0, 0, 0])
        self.assertEqual(result['selections'][0]['missing_core_symbols'],
            ['BTC-USDT-SWAP', 'ETH-USDT-SWAP', 'SOL-USDT-SWAP', 'BNB-USDT-SWAP', 'DOGE-USDT-SWAP'])
        self.assertEqual(result['memberships'],
            (('all_crypto_usdt_spot', RANK + DAY, RANK + 2 * DAY, 'ETH-USDT', RANK, 0),))
        with self.assertRaises(AttributeError): value.ranking_day_ms = RANK + DAY
        with self.assertRaises(AttributeError): value.effective_from_ms = RANK


if __name__ == '__main__': unittest.main()
