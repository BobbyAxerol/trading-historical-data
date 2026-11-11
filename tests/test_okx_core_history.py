import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.core_history import HistoryRequest, collect, normalize, validate_request


class Client:
    def __init__(self, pages):
        self.pages = iter(pages)
        self.calls = []

    def get(self, path, params):
        self.calls.append(params)
        return next(self.pages)


def funding(stamp, **changes):
    return dict(dict(instId='ETH-USDT-SWAP', fundingTime=str(stamp), fundingRate='0.2', realizedRate='0.001'), **changes)


class CoreHistoryTests(unittest.TestCase):
    def test_settled_never_predicted_and_missing_not_zero(self):
        req = HistoryRequest('funding', 'ETH-USDT-SWAP', 0, 100)
        row = normalize(funding(10), req, observed_ms=200, source_sha256='a'*64)
        self.assertEqual(row['native_rate'], '0.001')
        self.assertEqual(row['source_rate_field'], 'realizedRate')
        self.assertEqual(row['predicted_rate_retrospective'], '0.2')
        with self.assertRaisesRegex(QualificationError, 'MISSING'):
            normalize(funding(10, realizedRate=''), req, observed_ms=200, source_sha256='a'*64)

    def test_borrow_annual_not_hourly_or_capacity(self):
        req = HistoryRequest('borrow', 'ETH', 0, 100)
        row = normalize(dict(ccy='ETH', ts='10', rate='0.05', lendingRate='0.04', amt='999'),
                        req, observed_ms=200, source_sha256='a'*64)
        self.assertEqual(row['native_rate_basis'], 'ANNUAL')
        self.assertEqual(row['native_rate'], '0.05')
        self.assertFalse(row['capacity_observed'])
        self.assertIsNone(row['annualization_convention_id'])

    def test_closed_candle_known_after_end_and_exact_prices(self):
        req = HistoryRequest('bars', 'ETH-USDT', 0, 120000)
        source = ['0', '1', '2', '0.5', '1.5', '10', '15', '15', '1']
        row = normalize(source, req, observed_ms=200000, source_sha256='a'*64)
        self.assertEqual(row['known_from_ms'], 60000)
        self.assertEqual(row['close'], '1.5')
        self.assertIsNone(normalize(source[:-1]+['0'], req, observed_ms=200000, source_sha256='a'*64))
        with self.assertRaises(QualificationError):
            normalize(['0', '4', '2', '0.5', '1.5', '10', '15', '15', '1'], req, observed_ms=1, source_sha256='a'*64)

    def test_cursor_page_durable_before_checkpoint_and_exact_resume(self):
        with tempfile.TemporaryDirectory() as folder:
            req = HistoryRequest('funding', 'ETH-USDT-SWAP', 10, 100)
            client = Client([[funding(90), funding(50)], [funding(40), funding(10)]])
            result = collect(client, req, folder, observed_clock=lambda: 200, guard=lambda: None, max_pages=1)
            self.assertEqual(result['status'], 'PAGE_BUDGET_REACHED')
            self.assertTrue((Path(folder)/result['pages'][0]['path']).exists())
            result = collect(client, req, folder, observed_clock=lambda: 200, guard=lambda: None, max_pages=2)
            self.assertEqual(result['status'], 'REQUEST_BOUNDARY_REACHED')
            self.assertEqual(client.calls[1]['after'], '50')
            self.assertEqual(sum(r['rows'] for r in result['pages']), 4)

    def test_empty_not_completeness_and_no_progress_not_success(self):
        with tempfile.TemporaryDirectory() as folder:
            result = collect(Client([[]]), HistoryRequest('borrow', 'ETH', 0, 100), folder,
                             observed_clock=lambda: 200, guard=lambda: None)
            self.assertEqual(result['status'], 'SOURCE_EMPTY_UNRESOLVED')
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaises(QualificationError):
                collect(Client([[funding(50)], [funding(50)]]), HistoryRequest('funding', 'ETH-USDT-SWAP', 0, 100),
                        folder, observed_clock=lambda: 200, guard=lambda: None)

    def test_trade_id_cursor_preserves_many_records_same_millisecond(self):
        def trade(ident):
            return dict(instId='ETH-USDT', ts='10', tradeId=str(ident), px='10', sz='1', side='buy')
        with tempfile.TemporaryDirectory() as folder:
            client = Client([[trade(9), trade(8)], [trade(7), trade(6)]])
            result = collect(client, HistoryRequest('trades', 'ETH-USDT', 0, 100), folder,
                             observed_clock=lambda: 200, guard=lambda: None, max_pages=2)
            self.assertEqual(client.calls[1]['after'], '8')
            self.assertEqual(sum(r['rows'] for r in result['pages']), 4)
            self.assertEqual(client.calls[0]['after'], '100')
            self.assertEqual(client.calls[0]['type'], '2')
            self.assertEqual(client.calls[1]['type'], '1')

    def test_trade_timestamp_seed_does_not_spend_budget_on_newer_data(self):
        req = HistoryRequest('trades', 'ETH-USDT', 10, 100)
        self.assertEqual(req.params(), dict(instId='ETH-USDT', limit='100', type='2', after='100'))
        self.assertEqual(req.params(900), dict(instId='ETH-USDT', limit='100', type='1', after='900'))
        with self.assertRaises(QualificationError):
            validate_request('/api/v5/market/history-trades', dict(instId='ETH-USDT', limit='100', type='2'))

    def test_allowlist_no_private_trading_or_extra_symbols(self):
        for path, params in (('/api/v5/account/interest-rate', {'ccy': 'ETH'}),
                             ('/api/v5/trade/order', {}),
                             ('/api/v5/market/history-candles', {'instId': 'DOGE-USDT', 'limit': '100', 'bar': '1m'})):
            with self.subTest(path=path), self.assertRaises(QualificationError):
                validate_request(path, params)


if __name__ == '__main__':
    unittest.main()
