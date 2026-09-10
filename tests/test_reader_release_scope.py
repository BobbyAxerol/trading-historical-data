from __future__ import annotations

import unittest

from data_loader import (
    DeribitOptionOverlay,
    DeribitOptionSnapshots5m,
    DeribitOptionTrades,
    VnDerivativesContinuous1m,
    VnDerivativesContracts1m,
    VnDerivativesContractsDaily,
    VnFutures1m,
    VnStock1m,
    VnStockDaily,
)


class TestReaderReleaseScope(unittest.TestCase):
    def test_vn_release_ids_keep_unaccepted_paths_fail_closed(self) -> None:
        self.assertEqual(VnStockDaily.RELEASE_DATASET_ID, "vn_stock_daily")
        self.assertEqual(VnDerivativesContinuous1m.RELEASE_DATASET_ID, "vn_derivatives_continuous")
        self.assertEqual(VnStock1m.RELEASE_DATASET_ID, "vn_stock_1m")
        self.assertEqual(VnFutures1m.RELEASE_DATASET_ID, "vn_futures_1m")
        self.assertEqual(VnDerivativesContracts1m.RELEASE_DATASET_ID, "vn_derivatives_contracts_1m")
        self.assertEqual(VnDerivativesContractsDaily.RELEASE_DATASET_ID, "vn_derivatives_contracts_1d")

    def test_deribit_release_ids_keep_raw_trades_separate_from_future_products(self) -> None:
        self.assertEqual(DeribitOptionTrades.RELEASE_DATASET_ID, "deribit_btc_options_v1_compact_liquid")
        self.assertEqual(DeribitOptionSnapshots5m.RELEASE_DATASET_ID, "deribit_btc_options_v1_snapshot_5m")
        self.assertEqual(DeribitOptionOverlay.RELEASE_DATASET_ID, "deribit_btc_options_v1_overlay_5m")


if __name__ == "__main__":
    unittest.main()
