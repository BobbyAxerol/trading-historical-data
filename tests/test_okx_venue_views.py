"""Synthetic Decimal/causality/materialization fixtures; no transport or disk."""
from decimal import Decimal, localcontext
import unittest

from collectors.okx.venue_bars import (DAY, MINUTE, Instrument, normalize_candle,
                                      normalize_open_interest, normalize_ratio)
from collectors.okx.venue_journal import Request
from collectors.okx.venue_views import (CORE5, DAILY_PRESETS, NATIVE_METRIC_FIELDS,
    ViewLimits, daily_universe, daily_matrix, metrics_compatibility,
    funding_settlements, resample_ohlcv)

STAMP = 1767225600000  # 2026-01-01 00:00 UTC
D = Decimal


def bar(symbol='ETH-USDT-SWAP', *, stamp=STAMP, interval='1Dutc', quote='100',
        native='10', base='2', observed=None):
    market = 'SWAP' if symbol.endswith('-SWAP') else 'SPOT'
    pieces = symbol.split('-')
    instrument = Instrument(symbol, market, pieces[0], pieces[1])
    duration = DAY if interval == '1Dutc' else MINUTE
    return normalize_candle([str(stamp), '100', '103', '98', '102', native, base,
        quote, '1'], instrument, interval=interval,
        observed_ms=stamp+duration if observed is None else observed, source_sha256='a'*64)


def oi(stamp=STAMP, symbol='ETH-USDT-SWAP'):
    coin = symbol.split('-')[0]
    return normalize_open_interest([str(stamp), '100', '10', '1000'],
        Instrument(symbol, 'SWAP', coin, 'USDT'), period='5m',
        observed_ms=stamp+MINUTE*5, source_sha256='b'*64)


def ratio(kind='account_long_short', stamp=STAMP, value='1.234567890123456789012345'):
    return normalize_ratio([str(stamp), value], Instrument('ETH-USDT-SWAP', 'SWAP', 'ETH', 'USDT'),
        kind=kind, period='5m', observed_ms=stamp+MINUTE*5, source_sha256='c'*64)


class DailyUniverseTests(unittest.TestCase):
    def test_all_six_presets_are_observed_views_not_pit_certificates(self):
        rows = [bar(symbol, quote=str(index+1)) for index, symbol in enumerate(CORE5)]
        rows += [bar('ETH-USDT'), bar('XYZ-USD-SWAP')]
        for preset in DAILY_PRESETS:
            result = daily_universe(rows, preset=preset, effective_ms=STAMP+DAY)
            self.assertFalse(result['historical_universe_proof_verified'])
            self.assertNotIn('XYZ-USD-SWAP', result['symbols'])
            if preset == 'all_crypto_usdt_spot':
                self.assertEqual(result['symbols'], ['ETH-USDT'])
            elif preset.startswith('top'):
                self.assertEqual(result['symbols'], list(reversed(CORE5)))
            elif preset.startswith('core'):
                self.assertEqual(result['symbols'], list(CORE5))
            else:
                self.assertEqual(result['symbols'], sorted(CORE5))

    def test_previous_closed_day_is_causal_not_todays_ticker(self):
        for changes in ({'time': STAMP+DAY}, {'known_from_ms': STAMP+DAY+1},
                        {'interval': '1D'}, {'quote_volume': 100.0}):
            with self.assertRaises(ValueError):
                daily_universe([bar() | changes], preset=DAILY_PRESETS[3], effective_ms=STAMP+DAY)

    def test_decimal_rank_and_ties_do_not_use_ambient_decimal_context(self):
        rows = [bar('ZZZ-USDT-SWAP', quote='1720715375230781.123456789012345678'),
                bar('BBB-USDT-SWAP', quote='1720715375230781.123456789012345677'),
                bar('AAA-USDT-SWAP', quote='1720715375230781.123456789012345677')]
        with localcontext() as context:
            context.prec = 6
            result = daily_universe(rows, preset=DAILY_PRESETS[3], effective_ms=STAMP+DAY)
        self.assertEqual(result['symbols'], ['ZZZ-USDT-SWAP', 'AAA-USDT-SWAP', 'BBB-USDT-SWAP'])

    def test_top25_truncates_but_top400_never_pads_or_copies(self):
        rows = [bar(f'C{index:02}-USDT-SWAP', quote=str(index)) for index in range(30)]
        top25 = daily_universe(rows, preset=DAILY_PRESETS[3], effective_ms=STAMP+DAY)
        top400 = daily_universe(rows, preset=DAILY_PRESETS[5], effective_ms=STAMP+DAY)
        self.assertEqual(len(top25['symbols']), 25)
        self.assertEqual(len(top400['symbols']), 30)
        self.assertEqual(top25['symbols'][0], 'C29-USDT-SWAP')
        self.assertNotIn('rows', top400)

    def test_current_registry_is_labelled_not_backdated_and_strict_pit_fails(self):
        basis = 'CURRENT_REGISTRY_IDS_WITH_HISTORICAL_BARS_NOT_PIT'
        result = daily_universe([bar()], preset=DAILY_PRESETS[1],
            effective_ms=STAMP+DAY, membership_basis=basis)
        self.assertIn('CURRENT_REGISTRY_SELECTION_CAN_HAVE_SURVIVORSHIP_BIAS', result['quality_flags'])
        for candidate in (basis, 'SUPPLIED_BAR_COVERAGE_ONLY'):
            with self.assertRaisesRegex(ValueError, 'PIT_UNIVERSE_NOT_QUALIFIED'):
                daily_universe([bar()], preset=DAILY_PRESETS[1], effective_ms=STAMP+DAY,
                    membership_basis=candidate, strict_pit=True)

    def test_duplicate_future_and_unknown_presets_fail_closed(self):
        for rows, preset in (([bar(), bar()], DAILY_PRESETS[1]), ([bar()], 'today_top400'),
                             ([bar()], 'core5'), ([bar() | {'venue': 'BINANCE'}], DAILY_PRESETS[1])):
            with self.assertRaises(ValueError):
                daily_universe(rows, preset=preset, effective_ms=STAMP+DAY)

    def test_core_missing_symbol_is_reported_not_padded(self):
        result = daily_universe([bar()], preset=DAILY_PRESETS[0], effective_ms=STAMP+DAY)
        self.assertEqual(result['symbols'], ['ETH-USDT-SWAP'])
        self.assertEqual(len(result['missing_core_symbols']), 4)

    def test_caps_reject_unbounded_or_symbol_heavy_materialization(self):
        for limits in (ViewLimits(max_rows=1), ViewLimits(max_bytes=8), ViewLimits(max_symbols=1)):
            with self.assertRaises(ValueError):
                daily_universe([bar(), bar('BTC-USDT-SWAP')], preset=DAILY_PRESETS[1],
                    effective_ms=STAMP+DAY, limits=limits)
        with self.assertRaises(ValueError):
            daily_universe([], preset=DAILY_PRESETS[1], effective_ms=STAMP+DAY,
                limits=ViewLimits(max_rows=100001))


class DailyMatrixTests(unittest.TestCase):
    def test_query_time_six_features_remain_decimal_and_sparse(self):
        rows = [bar(), bar('BTC-USDT-SWAP'), bar(stamp=STAMP+DAY)]
        for feature in ('open', 'high', 'low', 'close', 'volume', 'quote_volume'):
            result = daily_matrix(rows, feature=feature, start_ms=STAMP+DAY,
                end_ms=STAMP+2*DAY, preset=DAILY_PRESETS[1])
            self.assertEqual(result['columns'], ['BTC-USDT-SWAP', 'ETH-USDT-SWAP'])
            self.assertIsNone(result['values'][0][0])
            self.assertIsInstance(result['values'][0][1], D)
            self.assertFalse(result['historical_universe_proof_verified'])

    def test_daily_effective_membership_cannot_look_at_same_day_volume(self):
        rows = [bar('AAA-USDT-SWAP', quote='100'), bar('BBB-USDT-SWAP', quote='1')]
        rows += [bar('AAA-USDT-SWAP', quote='1', stamp=STAMP+DAY),
                 bar('BBB-USDT-SWAP', quote='999', stamp=STAMP+DAY)]
        result = daily_matrix(rows, feature='quote_volume', start_ms=STAMP+DAY,
            end_ms=STAMP+2*DAY, preset=DAILY_PRESETS[3])
        self.assertEqual(result['memberships'][0]['symbols'], ['AAA-USDT-SWAP', 'BBB-USDT-SWAP'])

    def test_no_preroll_does_not_invent_membership(self):
        result = daily_matrix([bar(stamp=STAMP+DAY)], feature='close',
            start_ms=STAMP+DAY, end_ms=STAMP+2*DAY, preset=DAILY_PRESETS[1])
        self.assertEqual(result['columns'], [])
        self.assertEqual(result['values'], [[]])

    def test_duplicate_unpruned_range_and_cell_cap_fail(self):
        args = dict(feature='close', start_ms=STAMP+DAY, end_ms=STAMP+3*DAY, preset=DAILY_PRESETS[1])
        for rows in ([bar(), bar()], [bar(stamp=STAMP-DAY)]):
            with self.assertRaises(ValueError):
                daily_matrix(rows, **args)
        with self.assertRaises(ValueError):
            daily_matrix([bar(), bar('BTC-USDT-SWAP')], limits=ViewLimits(max_matrix_cells=3), **args)


class MetricsCompatibilityTests(unittest.TestCase):
    def view(self, rows, **kwargs):
        return metrics_compatibility(rows, start_ms=STAMP, end_ms=STAMP+MINUTE*20, **kwargs)

    def test_oi_base_usd_and_contracts_are_not_swapped(self):
        result = self.view([oi()])[0]
        self.assertEqual(tuple(result[field] for field in
            ('sum_open_interest', 'sum_open_interest_value', 'open_interest_contracts')),
            (D('10'), D('1000'), D('100')))
        self.assertEqual(result['open_interest_unit'], 'ETH')
        self.assertEqual(result['open_interest_value_unit'], 'USD')
        self.assertIsNone(result['sum_taker_long_short_vol_ratio'])
        self.assertEqual(result['metric_availability']['count_long_short_ratio'], 'NOT_OBSERVED')

    def test_three_native_ratios_are_exact_independent_features(self):
        rows = [oi()] + [ratio(kind) for kind in
            ('account_long_short', 'top_account_long_short', 'top_position_long_short')]
        result = self.view(rows, required_fields=NATIVE_METRIC_FIELDS)[0]
        for field in ('count_long_short_ratio', 'count_toptrader_long_short_ratio',
                      'sum_toptrader_long_short_ratio'):
            self.assertEqual(result[field], D('1.234567890123456789012345'))
            self.assertIn('NOT_BINANCE_POPULATION_EQUIVALENCE',
                          result['feature_sources'][field]['metric_definition'])
            self.assertEqual(result['feature_sources'][field]['known_time_basis'],
                'HISTORICAL_EVENT_TIME_ASSUMPTION_NOT_OBSERVED_PUBLICATION')
        self.assertNotIn('PARTIAL_NATIVE_METRIC_COVERAGE', result['quality_flags'])

    def test_sparse_outer_join_does_not_forward_fill_or_create_empty_timestamps(self):
        result = self.view([oi(), ratio(stamp=STAMP+MINUTE*10)])
        self.assertEqual([row['time'] for row in result], [STAMP, STAMP+MINUTE*10])
        self.assertIsNone(result[1]['sum_open_interest'])
        self.assertIsNone(result[0]['count_long_short_ratio'])
        self.assertIn('PARTIAL_NATIVE_METRIC_COVERAGE', result[1]['quality_flags'])

    def test_duplicate_revisions_and_taker_family_mapping_are_rejected(self):
        for rows in ([oi(), oi()], [ratio(), ratio()], [ratio() | {'series_kind': 'taker_volume'}],
                     [ratio() | {'metric': 'sum_taker_long_short_vol_ratio'}]):
            with self.assertRaises(ValueError):
                self.view(rows)

    def test_bad_alignment_units_population_and_precision_fail(self):
        for row in (oi() | {'time': STAMP+1}, oi() | {'open_interest_unit': 'CONTRACTS'},
                    oi() | {'open_interest_value_unit': 'USDT'}, ratio() | {'value': 1.25},
                    ratio() | {'metric_definition': 'BINANCE_SAME_POPULATION'},
                    ratio() | {'known_time_basis': 'OBSERVED_PUBLICATION'},
                    oi() | {'known_from_ms': STAMP+MINUTE*6}):
            with self.assertRaises(ValueError):
                self.view([row])

    def test_requested_unavailable_field_and_caps_fail(self):
        with self.assertRaises(ValueError):
            self.view([oi()], required_fields=('count_long_short_ratio',))
        with self.assertRaises(ValueError):
            self.view([oi()], required_fields=('sum_taker_long_short_vol_ratio',))
        with self.assertRaises(ValueError):
            self.view([oi()], limits=ViewLimits(max_bytes=10))

    def test_native_funding_settlement_rate_not_forecast_or_5m_series(self):
        req = Request('funding', dict(inst_id='ETH-USDT-SWAP', inst_type='SWAP',
            base='ETH', quote='USDT', expiry_ms=None, listed_ms=None), STAMP, STAMP+DAY)
        source = req.normalize(dict(instId='ETH-USDT-SWAP', fundingTime=str(STAMP),
            realizedRate='-0.000123456789012345678901', fundingRate='0.0002'),
            observed_ms=STAMP+MINUTE, source_sha256='d'*64)
        with localcontext() as context:
            context.prec = 6
            result = funding_settlements([source], start_ms=STAMP, end_ms=STAMP+DAY)
        self.assertEqual(result[0]['native_rate'], D('-0.000123456789012345678901'))
        self.assertEqual(result[0]['rate_role'], 'settled_funding')
        with self.assertRaises(ValueError):
            self.view([source])
        for rows in ([source, source], [source | {'source_rate_field': 'fundingRate'}]):
            with self.assertRaises(ValueError):
                funding_settlements(rows, start_ms=STAMP, end_ms=STAMP+DAY)


class ResampleTests(unittest.TestCase):
    def rows(self, *, symbol='ETH-USDT-SWAP', minutes=5, native='10', base='2', quote='100'):
        return [bar(symbol, stamp=STAMP+MINUTE*index, interval='1m', native=native, base=base, quote=quote)
                for index in range(minutes)]

    def test_ohlc_and_all_native_volumes_sum_exactly(self):
        rows = self.rows()
        rows[0].update(open=D('99'))
        rows[-1].update(close=D('103'))
        rows[2].update(high=D('105'), low=D('95'))
        result = resample_ohlcv(reversed(rows), timeframe='5min', require_complete=True)[0]
        self.assertEqual(tuple(result[key] for key in ('open', 'high', 'low', 'close')),
                         (D('99'), D('105'), D('95'), D('103')))
        self.assertEqual((result['volume'], result['volume_native'], result['quote_volume']),
                         (D('10'), D('50'), D('500')))
        self.assertTrue(result['complete_minute_bucket'])
        self.assertIsNone(result['number_of_trades'])

    def test_large_values_and_precision_do_not_round_in_notebook_context(self):
        rows = self.rows(symbol='BABYDOGE-USDT', native='1720715375230781.123456789012345678',
                         quote='1.234567890123456789')
        with localcontext() as context:
            context.prec = 6
            result = resample_ohlcv(rows, timeframe='5m')[0]
        self.assertEqual(result['volume'], D('8603576876153905.617283945061728390'))
        self.assertEqual(result['quote_volume'], D('6.172839450617283945'))

    def test_gaps_and_partial_edges_are_explicit_not_filled(self):
        rows = self.rows(minutes=7)
        del rows[2]
        result = resample_ohlcv(rows, timeframe='5m')
        self.assertEqual([row['missing_minute_count'] for row in result], [1, 3])
        self.assertEqual([row['observed_minute_count'] for row in result], [4, 2])
        with self.assertRaises(ValueError):
            resample_ohlcv(rows, timeframe='5m', require_complete=True)

    def test_empty_buckets_are_not_synthesized_and_products_stay_separate(self):
        rows = self.rows(minutes=1) + self.rows(minutes=1, symbol='ETH-USDT')
        rows += self.rows(minutes=1)[0:1]
        rows[-1] = rows[-1] | {'time': STAMP+MINUTE*10, 'known_from_ms': STAMP+MINUTE*11,
                             'ingested_at': STAMP+MINUTE*11}
        result = resample_ohlcv(rows, timeframe='5m')
        self.assertEqual(len(result), 3)
        self.assertEqual([row['time'] for row in result], [STAMP, STAMP, STAMP+MINUTE*10])

    def test_duplicate_float_native_unit_and_unsupported_fields_fail(self):
        base = self.rows()[0]
        for rows in ([base, base], [base | {'quote_volume': 1.0}],
                     [base | {'volume_native_unit': 'ETH'}],
                     [base | {'contract_type': 'SPOT'}],
                     [base | {'taker_buy_base_volume': D('1')}],
                     [base | {'volume': D('10')}]):
            with self.assertRaises(ValueError):
                resample_ohlcv(rows, timeframe='5m')

    def test_overflow_is_rejected_not_rounded_and_interval_is_bounded(self):
        rows = self.rows(symbol='BABYDOGE-USDT', native='99999999999999999999999999999999999999')
        with self.assertRaises(ValueError):
            resample_ohlcv(rows, timeframe='5m')
        for timeframe in ('5', '0m', '7m', '2D', '9999999999h', '1M'):
            with self.assertRaises(ValueError):
                resample_ohlcv([], timeframe=timeframe)


if __name__ == '__main__':
    unittest.main()
