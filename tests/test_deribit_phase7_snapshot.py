from __future__ import annotations

import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from collectors.deribit.config import load_deribit_config
from collectors.deribit.pricing import AnchoredIvPricingAdapter, anchored_relative_reprice
from collectors.deribit.schema import TradeFlags, canonical_trade_schema, instrument_schema, snapshot_5m_schema
from collectors.deribit.snapshot_5m import (
    Candidate,
    DeribitSnapshot5mBuilder,
    DeribitSnapshot5mValidator,
    Instrument,
    SnapshotBuildOptions,
    SnapshotQualityFlags,
    ActivityStat,
)
from collectors.deribit_phase_7_snapshot import (
    PHASE_7_CONTAINER_CPUS,
    PHASE_7_CONTAINER_MEMORY_MIB,
    PHASE_7_DUCKDB_MEMORY_MB,
    PHASE_7_DUCKDB_THREADS,
    main as phase7_main,
)
from collectors.production_preflight import REPO_ROOT
from storage_manifest import write_release_manifest


def _manifest() -> dict:
    return {
        "schema_version": 1,
        "status": "pass",
        "environment_id": "phase7-unit",
        "created_at": "2026-09-10T00:00:00Z",
        "source_inventory_reference": "state/phase7-unit.json",
        "git": {"commit": "0123456789abcdef", "tag": "phase7-unit"},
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
            {
                "dataset_id": "deribit_btc_options_v1_compact_liquid",
                "canonical_schema_version": "trade_schema_v1",
                "partition_layout_version": "hive-currency-year-month-day-v1",
                "supported_loader_contract_versions": ["hmd-loader-v1"],
                "source_report_reference": "state/deribit_options/version=v1/phase_6_5_raw_trades_release.json",
            }
        ],
    }


class Phase7Case(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.runtime = Path(self.tmp.name) / "runtime"
        self.storage = self.runtime / "storage"
        self.state = self.runtime / "state"
        self.old_env = {name: os.environ.get(name) for name in ("DATA_ROOT", "STATE_ROOT", "LOG_ROOT", "CONFIG_ROOT")}
        os.environ["DATA_ROOT"] = str(self.storage)
        os.environ["STATE_ROOT"] = str(self.state)
        os.environ["LOG_ROOT"] = str(self.runtime / "logs")
        os.environ["CONFIG_ROOT"] = str(Path(__file__).resolve().parents[1] / "configs")
        write_release_manifest(self.storage, _manifest())
        self.day = datetime(2024, 1, 1, tzinfo=timezone.utc)

    def tearDown(self) -> None:
        for name, value in self.old_env.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        self.tmp.cleanup()

    def timestamp(self, *, minutes: int = 0, seconds: int = 0) -> int:
        return int((self.day + timedelta(minutes=minutes, seconds=seconds)).timestamp() * 1000)

    def write_dimension(self, instruments: list[tuple[int, int, float, int]]) -> None:
        rows = [
            {
                "instrument_id": instrument_id,
                "instrument_name": f"BTC-UNIT-{instrument_id}",
                "currency": "BTC",
                "expiry_timestamp_ms": expiry_ms,
                "strike_usd": strike,
                "option_type": option_type,
                "creation_timestamp_ms": self.timestamp(),
                "contract_size": 1.0,
                "tick_size": 0.0001,
                "min_trade_amount": 0.1,
                "settlement_currency": "BTC",
                "is_expired": False,
                "activated_at_ms": self.timestamp(),
                "activation_seq": 1,
                "metadata_source": 1,
                "parse_status": 1,
                "quality_flags": 0,
                "dataset_version_id": 1,
            }
            for instrument_id, expiry_ms, strike, option_type in instruments
        ]
        target = self.storage / "options" / "deribit" / "instruments" / "version=v1"
        target.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows, schema=instrument_schema()), target / "instruments.parquet", compression="zstd")

    def write_trades(self, rows: list[dict]) -> None:
        target = (
            self.storage
            / "options"
            / "deribit"
            / "trades"
            / "version=v1"
            / "currency=BTC"
            / "year=2024"
            / "month=01"
            / "day=01"
        )
        target.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows, schema=canonical_trade_schema()), target / "part-00000.parquet", compression="zstd")

    def trade(
        self,
        instrument_id: int,
        sequence: int,
        *,
        timestamp_ms: int,
        mark: float | None = 0.1,
        iv: float | None = 50.0,
        flags: int = int(TradeFlags.IS_REGULAR),
        amount: float = 1.0,
    ) -> dict:
        return {
            "timestamp_ms": timestamp_ms,
            "instrument_id": instrument_id,
            "trade_seq": sequence,
            "trade_id_hash": sequence,
            "price_btc": 0.1,
            "mark_price_btc": mark,
            "iv_pct": iv,
            "index_price_usd": 100.0,
            "amount_base": amount,
            "contracts": amount,
            "direction": 1,
            "tick_direction": 0,
            "flags": flags,
            "dataset_version_id": 1,
        }

    def builder(self) -> DeribitSnapshot5mBuilder:
        return DeribitSnapshot5mBuilder(load_deribit_config(), options=SnapshotBuildOptions(progress_every=1, duckdb_threads=1, duckdb_memory_limit_mb=256))


class TestPhase7SnapshotBuild(Phase7Case):
    def setUp(self) -> None:
        super().setUp()
        expiry = self.timestamp(minutes=24 * 60 * 4)
        expired = self.timestamp(minutes=5)
        self.write_dimension(
            [
                (1, expiry, 100.0, 1),
                (2, expiry, 100.0, -1),
                (3, expiry, 105.0, 1),
                (4, expiry, 110.0, 1),
                (5, expired, 100.0, 1),
            ]
        )
        self.write_trades(
            [
                self.trade(1, 1, timestamp_ms=self.timestamp()),
                self.trade(1, 2, timestamp_ms=self.timestamp(minutes=5), mark=0.12),
                self.trade(2, 3, timestamp_ms=self.timestamp()),
                # This maps to the bar ending 00:05, not the bar ending 00:00.
                self.trade(3, 4, timestamp_ms=self.timestamp(seconds=1)),
                # A block-only instrument must never be activity-selected.
                self.trade(4, 5, timestamp_ms=self.timestamp(), flags=int(TradeFlags.IS_REGULAR | TradeFlags.IS_BLOCK), amount=99.0),
                self.trade(5, 6, timestamp_ms=self.timestamp()),
            ]
        )

    def test_build_respects_bar_timing_anchor_and_activity_rules(self) -> None:
        builder = self.builder()
        result = builder.run()
        self.assertEqual(result["status"], "ok")
        validation = builder.validate()
        self.assertEqual(validation["status"], "ok", validation)

        output = builder._snapshot_path(self.day.date())
        table = pq.ParquetFile(output).read()
        rows = table.to_pylist()
        zero = self.timestamp()
        five = self.timestamp(minutes=5)
        self.assertFalse(any(row["timestamp_ms"] == zero and row["instrument_id"] == 3 for row in rows))
        self.assertTrue(any(row["timestamp_ms"] == five and row["instrument_id"] == 3 for row in rows))
        observed = next(row for row in rows if row["timestamp_ms"] == five and row["instrument_id"] == 1)
        self.assertAlmostEqual(float(observed["mark_price_btc"]), 0.12)
        self.assertTrue(int(observed["quality_flags"]) & int(SnapshotQualityFlags.MARK_EXCHANGE_OBSERVED))
        self.assertFalse(any(row["instrument_id"] == 4 for row in rows))
        self.assertFalse(any(row["timestamp_ms"] >= five and row["instrument_id"] == 5 for row in rows))
        self.assertEqual(table.schema.names, snapshot_5m_schema().names)

    def test_second_run_is_resume_safe_and_does_not_rewrite_parts(self) -> None:
        builder = self.builder()
        first = builder.run()
        self.assertEqual(first["result"], "built")
        self.assertGreater(
            first["permanent_deribit_bytes_after_snapshot"],
            first["preflight"]["permanent_deribit_bytes_before_snapshot"],
        )
        output = builder._snapshot_path(self.day.date())
        before = output.stat().st_mtime_ns
        second = self.builder().run()
        self.assertEqual(second["result"], "already_complete")
        self.assertEqual(
            second["permanent_deribit_bytes_after_snapshot"],
            second["preflight"]["permanent_deribit_bytes_before_snapshot"],
        )
        self.assertEqual(output.stat().st_mtime_ns, before)

    def test_validator_uses_dedicated_runtime_spill_directory(self) -> None:
        validator = DeribitSnapshot5mValidator(
            load_deribit_config(),
            options=SnapshotBuildOptions(duckdb_threads=1, duckdb_memory_limit_mb=256),
        )
        connection = MagicMock()
        with patch("collectors.deribit.snapshot_5m.duckdb.connect", return_value=connection):
            self.assertIs(validator._open_validation_duckdb(), connection)
        temp_dir = self.storage / "_tmp" / "duckdb" / "phase_7_validation"
        self.assertTrue(temp_dir.is_dir())
        self.assertIn(call("SET temp_directory = ?", [str(temp_dir)]), connection.execute.call_args_list)


class TestPhase7Semantics(Phase7Case):
    def test_no_default_iv_and_anchor_relative_pricing(self) -> None:
        adapter = AnchoredIvPricingAdapter()
        self.assertIsNone(adapter.price_and_greeks(index_price=100.0, strike=100.0, ttm_years=0.1, iv_pct=0.0, option_type=1).premium_btc)
        observed = anchored_relative_reprice(
            adapter,
            anchor_mark_price_btc=0.12,
            anchor_index_price=100.0,
            current_index_price=100.0,
            strike=100.0,
            anchor_ttm_years=0.1,
            current_ttm_years=0.1,
            iv_pct=50.0,
            option_type=1,
            observed_at_anchor=True,
        )
        self.assertEqual(observed.mark_price_btc, 0.12)
        self.assertEqual(observed.source, "exchange_mark_at_trade")

    def test_package_cluster_and_global_hard_cap_are_deterministic(self) -> None:
        expiry = self.timestamp(minutes=24 * 60 * 7)
        tier = dict(self.builder().snapshot_cfg["tiers"][0])
        candidates: list[Candidate] = []
        for offset, strike in enumerate(range(94, 107)):
            for option_type in (1, -1):
                instrument_id = 1000 + offset * 10 + (1 if option_type == 1 else 2)
                candidates.append(
                    Candidate(
                        instrument=Instrument(instrument_id, expiry, float(strike), option_type),
                        expiry_rank=0,
                        dte_days=7.0,
                        tier=tier,
                        activity=ActivityStat(3, 2.0, self.timestamp()),
                        mark_price_btc=0.1,
                        last_trade_price_btc=None,
                        index_price_usd=100.0,
                        iv_pct=50.0,
                        model_delta=0.5 if option_type == 1 else -0.5,
                        anchor_age_seconds=0,
                        quality_flags=int(SnapshotQualityFlags.MARK_EXCHANGE_OBSERVED),
                        entry_eligible=True,
                        liquidity_score=1.0,
                    )
                )
        selected = self.builder()._select_expiry_contracts(candidates, tier)
        selected_strikes = {item.instrument.strike_usd for item in selected}
        self.assertTrue({97.0, 98.0, 99.0, 100.0, 101.0, 102.0, 103.0}.issubset(selected_strikes))

        expanded = [
            Candidate(
                instrument=Instrument(10_000 + index, expiry + index, 100.0, 1),
                expiry_rank=index % 7,
                dte_days=7.0,
                tier=tier,
                activity=ActivityStat(3, 2.0, self.timestamp()),
                mark_price_btc=0.1,
                last_trade_price_btc=None,
                index_price_usd=100.0,
                iv_pct=50.0,
                model_delta=0.5,
                anchor_age_seconds=0,
                quality_flags=int(SnapshotQualityFlags.MARK_EXCHANGE_OBSERVED),
                entry_eligible=True,
                liquidity_score=1.0,
                priority=index % 5,
            )
            for index in range(80)
        ]
        capped = self.builder()._enforce_global_cap(expanded)
        self.assertEqual(len(capped), 64)


class TestPhase7RunnerContract(unittest.TestCase):
    def test_runner_accepts_no_operator_arguments(self) -> None:
        with self.assertRaises(SystemExit):
            phase7_main(["--start", "2024-01-01"])

    def test_compose_keeps_phase7_scoped_and_resource_bounded(self) -> None:
        compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text())
        service = compose["services"]["phase-7-deribit-options-snapshot-5m"]
        self.assertEqual(service["profiles"], ["phase-7"])
        self.assertEqual(service["restart"], "no")
        self.assertEqual(service["command"], ["python", "-m", "collectors.deribit_phase_7_snapshot"])
        self.assertEqual(service["cpus"], PHASE_7_CONTAINER_CPUS)
        self.assertEqual(service["mem_limit"], f"{PHASE_7_CONTAINER_MEMORY_MIB}m")
        self.assertEqual(service["pids_limit"], 256)
        self.assertEqual(
            service["environment"]["PRIMUS_HMD_PHASE_7_DERIBIT_SNAPSHOT_APPROVED"],
            "${PRIMUS_HMD_PHASE_7_DERIBIT_SNAPSHOT_APPROVED:-}",
        )
        self.assertEqual(PHASE_7_DUCKDB_MEMORY_MB, 2048)
        self.assertEqual(PHASE_7_DUCKDB_THREADS, 4)


if __name__ == "__main__":
    unittest.main()
