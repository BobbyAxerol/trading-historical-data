from __future__ import annotations

import os
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from collectors.deribit.schema import TradeFlags, canonical_trade_schema, instrument_schema, snapshot_5m_schema
from collectors.deribit.execution_proxy import DeribitExecutionProxy, ExecutionProxyConfig
from collectors.deribit_phase_8_release import PHASE_8_EVIDENCE_RELATIVE, Phase8ReleaseIdentity, promote_phase8_release
from data_loader import DeribitOptionExecutionProxy, DeribitOptionOverlay, DeribitOptionSnapshots5m, load_data
from loaders.deribit_options import DeribitQuantBTAdapter
from storage_manifest import write_release_manifest


def _manifest() -> dict:
    def dataset(dataset_id: str) -> dict:
        return {
            "dataset_id": dataset_id,
            "canonical_schema_version": "phase8-unit-v1",
            "partition_layout_version": "hive-v1",
            "supported_loader_contract_versions": ["hmd-loader-v1"],
            "source_report_reference": "state/deribit_options/version=v1/phase_8_unit.json",
        }

    return {
        "schema_version": 1,
        "status": "pass",
        "environment_id": "phase8-unit",
        "created_at": "2026-09-10T00:00:00Z",
        "source_inventory_reference": "state/bootstrap/source_inventory.json",
        "git": {"commit": "0123456789abcdef", "tag": "phase8-unit"},
        "build": {
            "collector_image": "unit@sha256:abc",
            "python_base_image": "python@sha256:def",
            "python": "3.12.13",
            "duckdb": "1.5.5",
            "pyarrow": "24.0.0",
        },
        "storage": {
            "supported_loader_contract_versions": ["hmd-loader-v1"],
            "schema_migration_policy": "additive",
            "incompatible_reader_policy": "raise",
        },
        "datasets": [
            dataset("deribit_btc_options_v1_compact_liquid"),
            dataset("deribit_btc_options_v1_snapshot_5m"),
            dataset("deribit_btc_options_v1_overlay_5m"),
            dataset("deribit_btc_options_v1_execution_proxy_5m"),
        ],
    }


class Phase8Case(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.runtime = Path(self.tmp.name) / "runtime"
        self.storage = self.runtime / "storage"
        self.old_env = {name: os.environ.get(name) for name in ("HISTORICAL_MARKET_DATA_ROOT", "DATA_ROOT", "HMD_DERIBIT_OVERLAY_CACHE_ROOT")}
        os.environ["HISTORICAL_MARKET_DATA_ROOT"] = str(self.storage)
        os.environ.pop("DATA_ROOT", None)
        os.environ["HMD_DERIBIT_OVERLAY_CACHE_ROOT"] = str(self.runtime / "reader-cache")
        write_release_manifest(self.storage, _manifest())
        self.start = datetime(2024, 1, 1, tzinfo=timezone.utc)
        self.t0 = self.ms(self.start)
        self.t5 = self.ms(self.start + timedelta(minutes=5))
        self.t10 = self.ms(self.start + timedelta(minutes=10))
        self.expiry_one = self.ms(self.start + timedelta(days=10))
        self.expiry_two = self.ms(self.start + timedelta(days=20))
        self.write_dimension()
        self.write_snapshots()
        self.write_trades()

    def tearDown(self) -> None:
        for name, value in self.old_env.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        self.tmp.cleanup()

    @staticmethod
    def ms(value: datetime) -> int:
        return int(value.timestamp() * 1000)

    def write_dimension(self) -> None:
        rows = [
            self.dimension_row(1, "BTC-10JAN24-100-C", self.expiry_one, 100.0, 1),
            self.dimension_row(2, "BTC-20JAN24-100-P", self.expiry_two, 100.0, -1),
        ]
        target = self.storage / "options" / "deribit" / "instruments" / "version=v1"
        target.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows, schema=instrument_schema()), target / "instruments.parquet", compression="zstd")

    def dimension_row(self, instrument_id: int, name: str, expiry: int, strike: float, option_type: int) -> dict:
        return {
            "instrument_id": instrument_id,
            "instrument_name": name,
            "currency": "BTC",
            "expiry_timestamp_ms": expiry,
            "strike_usd": strike,
            "option_type": option_type,
            "creation_timestamp_ms": self.t0,
            "contract_size": 1.0,
            "tick_size": 0.0001,
            "min_trade_amount": 0.1,
            "settlement_currency": "BTC",
            "is_expired": False,
            "activated_at_ms": self.t0,
            "activation_seq": 1,
            "metadata_source": 1,
            "parse_status": 1,
            "quality_flags": 0,
            "dataset_version_id": 1,
        }

    def snapshot_row(self, timestamp_ms: int, instrument_id: int, *, eligible: bool) -> dict:
        return {
            "timestamp_ms": timestamp_ms,
            "instrument_id": instrument_id,
            "mark_price_btc": 0.10,
            "last_trade_price_btc": 0.10,
            "index_price_usd": 100.0,
            "iv_pct": 50.0,
            "model_delta": 0.5 if instrument_id == 1 else -0.5,
            "volume_5m": 4.0,
            "trade_count_5m": 4,
            "buy_volume_5m": 2.0,
            "sell_volume_5m": 2.0,
            "anchor_age_seconds": 0,
            "quality_flags": 1,
            "entry_eligible": eligible,
        }

    def write_snapshots(self) -> None:
        target = (
            self.storage
            / "options"
            / "deribit"
            / "snapshot_5m"
            / "version=v1"
            / "currency=BTC"
            / "year=2024"
            / "month=01"
            / "day=01"
        )
        target.mkdir(parents=True, exist_ok=True)
        # Instrument 1 is intentionally absent after t0.  The overlay must
        # retain its state when caller pins it as a held position.
        rows = [self.snapshot_row(self.t0, 1, eligible=True), self.snapshot_row(self.t0, 2, eligible=True), self.snapshot_row(self.t5, 2, eligible=True)]
        pq.write_table(pa.Table.from_pylist(rows, schema=snapshot_5m_schema()), target / "part-00000.parquet", compression="zstd")

    def trade_row(
        self,
        timestamp_ms: int,
        instrument_id: int,
        sequence: int,
        *,
        price: float,
        mark: float = 0.10,
        direction: int = 1,
    ) -> dict:
        return {
            "timestamp_ms": timestamp_ms,
            "instrument_id": instrument_id,
            "trade_seq": sequence,
            "trade_id_hash": sequence,
            "price_btc": price,
            "mark_price_btc": mark,
            "iv_pct": 50.0,
            "index_price_usd": 100.0,
            "amount_base": 1.0,
            "contracts": 1.0,
            "direction": direction,
            "tick_direction": 0,
            "flags": int(TradeFlags.IS_REGULAR),
            "dataset_version_id": 1,
        }

    def write_trades(self) -> None:
        prior = self.start - timedelta(days=1)
        rows: list[dict] = []
        # The production contract needs >=100 samples before it emits a proxy.
        # These rows share a DTE/side bucket and are all strictly before t0.
        for index in range(100):
            rows.append(
                self.trade_row(
                    self.ms(prior + timedelta(minutes=index)),
                    1,
                    index + 1,
                    price=0.11,
                    direction=1,
                )
            )
            rows.append(
                self.trade_row(
                    self.ms(prior + timedelta(minutes=index, seconds=1)),
                    1,
                    1_000 + index,
                    price=0.09,
                    direction=-1,
                )
            )
        rows.extend(
            [
                self.trade_row(self.t0, 1, 10_001, price=0.10, direction=1),
                # This later observation refreshes global index state, but the
                # held instrument has no trade at t5.
                self.trade_row(self.t5, 2, 10_002, price=0.10, direction=1),
            ]
        )
        by_day: dict[tuple[int, int, int], list[dict]] = {}
        for row in rows:
            stamp = datetime.fromtimestamp(row["timestamp_ms"] / 1000, tz=timezone.utc)
            by_day.setdefault((stamp.year, stamp.month, stamp.day), []).append(row)
        for (year, month, day), part in by_day.items():
            target = (
                self.storage
                / "options"
                / "deribit"
                / "trades"
                / "version=v1"
                / "currency=BTC"
                / f"year={year:04d}"
                / f"month={month:02d}"
                / f"day={day:02d}"
            )
            target.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.Table.from_pylist(part, schema=canonical_trade_schema()), target / "part-00000.parquet", compression="zstd")


class TestPhase8SnapshotAndOverlay(Phase8Case):
    def test_snapshot_date_projection_dte_and_option_type_filters(self) -> None:
        frame = DeribitOptionSnapshots5m().load(
            start_date="2024-01-01",
            end_date="2024-01-01 00:05:00",
            option_type="call",
            dte_min=1,
            dte_max=15,
            columns=["timestamp_ms", "instrument_id", "instrument_name", "dte_days", "mark_source"],
        )
        self.assertEqual(list(frame.columns), ["timestamp_ms", "instrument_id", "instrument_name", "dte_days", "mark_source"])
        self.assertEqual(frame[["timestamp_ms", "instrument_id"]].values.tolist(), [[self.t0, 1]])
        self.assertEqual(frame.loc[0, "instrument_name"], "BTC-10JAN24-100-C")
        self.assertEqual(frame.loc[0, "mark_source"], "exchange_mark_at_trade")
        self.assertGreater(float(frame.loc[0, "dte_days"]), 9.0)

    def test_overlay_pins_contract_after_it_leaves_candidate_tape(self) -> None:
        frame = DeribitOptionOverlay().load(
            instrument_ids=[1],
            start_date="2024-01-01",
            end_date="2024-01-01 00:10:00",
            columns="full",
        )
        self.assertEqual(frame["timestamp_ms"].tolist(), [self.t0, self.t5, self.t10])
        self.assertTrue(frame["overlay_pinned"].all())
        self.assertFalse(frame["entry_eligible"].any())
        later = frame.loc[frame["timestamp_ms"] == self.t5].iloc[0]
        self.assertGreater(float(later["mark_price_btc"]), 0.0)
        self.assertEqual(later["mark_source"], "anchored_iv_reconstruction")
        self.assertTrue(any((Path(os.environ["HMD_DERIBIT_OVERLAY_CACHE_ROOT"])).glob("overlay-*.parquet")))

    def test_router_accepts_phase8_snapshot_and_overlay_routes(self) -> None:
        snapshot = load_data(
            "deribit_option_snapshots_5m",
            start_date="2024-01-01",
            end_date="2024-01-01 00:05:00",
            instruments=1,
            option_type="C",
            columns=["timestamp_ms", "instrument_id"],
        )
        self.assertEqual(snapshot["instrument_id"].tolist(), [1])
        overlay = load_data(
            "deribit_option_overlay",
            start_date="2024-01-01",
            end_date="2024-01-01 00:05:00",
            instruments=1,
            columns=["timestamp_ms", "instrument_id", "overlay_pinned"],
        )
        self.assertEqual(overlay["instrument_id"].tolist(), [1, 1])


class TestPhase8ExecutionAndQuantBT(Phase8Case):
    def test_execution_proxy_uses_only_past_observations(self) -> None:
        prior = pd.DataFrame(
            [
                self.trade_row(self.t0 - 1_000, 1, 50_001, price=0.11, direction=1),
                self.trade_row(self.t0 - 900, 1, 50_002, price=0.09, direction=-1),
                # This would materially widen the quote if a fit looked ahead.
                self.trade_row(self.t0 + 1_000, 1, 50_003, price=0.19, direction=1),
            ]
        )
        prior["expiry_timestamp_ms"] = self.expiry_one
        prior["strike_usd"] = 100.0
        prior["option_type"] = 1
        fit = DeribitExecutionProxy(ExecutionProxyConfig(min_bucket_samples=1)).fit(prior, as_of_ms=self.t0)
        quote = fit.quote(
            {
                "timestamp_ms": self.t0,
                "expiry_timestamp_ms": self.expiry_one,
                "mark_price_btc": 0.10,
                "model_delta": 0.5,
                "volume_5m": 4.0,
                "trade_count_5m": 4,
            }
        )
        self.assertAlmostEqual(float(quote["ask_price_btc"]), 0.11, places=8)
        self.assertAlmostEqual(float(quote["bid_price_btc"]), 0.09, places=8)
        self.assertFalse(quote["proxy_bid_is_observed"])
        self.assertFalse(quote["proxy_ask_is_observed"])
        self.assertLess(int(quote["proxy_fit_end_ms"]), self.t0)

    def test_proxy_endpoint_and_quantbt_chain_are_long_and_provenanced(self) -> None:
        frame = DeribitOptionExecutionProxy().load(
            start_date="2024-01-01",
            end_date="2024-01-01 00:05:00",
            instruments=1,
            entry_eligible_only=True,
            columns="full",
        )
        self.assertEqual(len(frame), 1)
        self.assertFalse(bool(frame.loc[0, "proxy_bid_is_observed"]))
        self.assertFalse(bool(frame.loc[0, "proxy_ask_is_observed"]))
        self.assertLess(int(frame.loc[0, "proxy_fit_end_ms"]), int(frame.loc[0, "timestamp_ms"]))
        chain = DeribitQuantBTAdapter().to_chain(frame)
        self.assertEqual(len(chain), 1)
        self.assertIn("timestamp_ns", chain.columns)
        self.assertIn("execution_source", chain.columns)
        self.assertEqual(chain.attrs["deribit_quantbt_adapter"]["representation"], "long_ragged")
        self.assertFalse(chain.attrs["deribit_quantbt_adapter"]["dense_pivot_created"])
        public_chain = DeribitOptionSnapshots5m().load_quantbt(
            start_date="2024-01-01",
            end_date="2024-01-01 00:05:00",
            instruments=1,
        )
        self.assertEqual(public_chain["instrument_id"].tolist(), ["BTC-10JAN24-100-C"])


class TestPhase8AtomicRelease(Phase8Case):
    def setUp(self) -> None:
        super().setUp()
        manifest = _manifest()
        manifest["datasets"] = [manifest["datasets"][0]]
        write_release_manifest(self.storage, manifest)
        snapshot_path = next((self.storage / "options" / "deribit" / "snapshot_5m" / "version=v1" / "currency=BTC").rglob("*.parquet"))
        evidence = {
            "phase": "Phase 7",
            "status": "ok",
            "completed_at": "2026-09-10T00:00:00Z",
            "build": {"status": "ok"},
            "validation": {
                "status": "ok",
                "errors": [],
                "snapshot_bytes": snapshot_path.stat().st_size,
                "snapshot_files": 1,
                "config_hash": "unit-config",
                "stats": {
                    "rows": 3,
                    "min_timestamp_ms": self.t0,
                    "max_timestamp_ms": self.t5,
                    "duplicate_keys": 0,
                    "missing_dimension_rows": 0,
                    "post_expiry_rows": 0,
                    "off_grid_rows": 0,
                    "ambiguous_mark_source_rows": 0,
                    "invalid_entry_eligible_rows": 0,
                    "invalid_iv_rows": 0,
                    "negative_activity_rows": 0,
                    "negative_mark_rows": 0,
                    "max_rows_per_timestamp": 2,
                    "max_expiries_per_timestamp": 2,
                },
            },
        }
        evidence_path = self.runtime / "state" / "deribit_options" / "version=v1" / "phase_7_candidate_tape.json"
        evidence_path.parent.mkdir(parents=True, exist_ok=True)
        evidence_path.write_text(json.dumps(evidence), encoding="utf-8")
        self.wheel = self.runtime / "primus_historical_market_data-0.1.0rc5-py3-none-any.whl"
        self.wheel.write_bytes(b"phase8 unit wheel")

    def identity(self) -> Phase8ReleaseIdentity:
        return Phase8ReleaseIdentity(
            git_commit="0123456789abcdef0123456789abcdef01234567",
            git_tag="primus-historical-market-data-deribit-quantbt-v1.0.0rc1",
            wheel_path=self.wheel,
        )

    def test_atomic_promotion_adds_only_phase8_contracts_and_is_idempotent(self) -> None:
        report = promote_phase8_release(self.runtime, self.identity())
        self.assertFalse(report["manifest"]["idempotent"])
        manifest_path = self.storage / "_primus_metadata" / "release_manifest.json"
        manifest = json.loads(manifest_path.read_text())
        self.assertEqual(
            {item["dataset_id"] for item in manifest["datasets"]},
            {
                "deribit_btc_options_v1_compact_liquid",
                "deribit_btc_options_v1_snapshot_5m",
                "deribit_btc_options_v1_overlay_5m",
                "deribit_btc_options_v1_execution_proxy_5m",
            },
        )
        self.assertTrue((self.runtime / PHASE_8_EVIDENCE_RELATIVE).is_file())
        repeated = promote_phase8_release(self.runtime, self.identity())
        self.assertTrue(repeated["manifest"]["idempotent"])


if __name__ == "__main__":
    unittest.main()
