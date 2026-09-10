from __future__ import annotations

import hashlib
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from collectors.deribit.cleanup import DeribitSnapshot1mCacheLifecycle
from collectors.deribit.config import DeribitConfigError, load_deribit_config, validate_deribit_config
from collectors.deribit.schema import TradeFlags, canonical_trade_schema, instrument_schema, snapshot_1m_schema
from collectors.deribit.snapshot_1m import DeribitSnapshot1mCacheBuilder, Snapshot1mCacheError, Snapshot1mCacheOptions
from collectors.deribit_option_trades import main as deribit_cli_main
from storage_manifest import write_release_manifest


REPO_ROOT = Path(__file__).resolve().parents[1]


def _manifest() -> dict:
    return {
        "schema_version": 1,
        "status": "pass",
        "environment_id": "phase9-unit",
        "created_at": "2026-09-10T00:00:00Z",
        "source_inventory_reference": "state/bootstrap/source_inventory.json",
        "git": {"commit": "0123456789abcdef", "tag": "phase9-unit"},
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
                "source_report_reference": "state/deribit_options/version=v1/phase_6.json",
            }
        ],
    }


class Phase9Case(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.storage = self.root / "storage"
        self.state = self.root / "state"
        self.config_path = self.root / "deribit_phase9.yml"
        self.old_environment = {name: os.environ.get(name) for name in ("DATA_ROOT", "STATE_ROOT", "CONFIG_ROOT")}
        os.environ["DATA_ROOT"] = str(self.storage)
        os.environ["STATE_ROOT"] = str(self.state)
        os.environ["CONFIG_ROOT"] = str(REPO_ROOT / "configs")
        self.start = datetime(2024, 1, 1, tzinfo=timezone.utc)
        self.day = self.start.date()
        self.write_config()
        write_release_manifest(self.storage, _manifest())
        self.write_dimension()
        self.write_trades()

    def tearDown(self) -> None:
        for name, value in self.old_environment.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        self.tmp.cleanup()

    @staticmethod
    def ms(value: datetime) -> int:
        return int(value.timestamp() * 1000)

    def write_config(self) -> None:
        payload = yaml.safe_load((REPO_ROOT / "configs" / "deribit_historical_v1.yml").read_text(encoding="utf-8"))
        self.config_path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")

    def config(self):
        return load_deribit_config(self.config_path)

    def write_dimension(self) -> None:
        expiry = self.ms(self.start + timedelta(days=1, hours=12))
        rows = []
        instrument_id = 1
        for strike in (98.0, 99.0, 100.0, 101.0, 102.0):
            for option_type, suffix in ((1, "C"), (-1, "P")):
                rows.append(
                    {
                        "instrument_id": instrument_id,
                        "instrument_name": f"BTC-02JAN24-{int(strike)}-{suffix}",
                        "currency": "BTC",
                        "expiry_timestamp_ms": expiry,
                        "strike_usd": strike,
                        "option_type": option_type,
                        "creation_timestamp_ms": self.ms(self.start),
                        "contract_size": 1.0,
                        "tick_size": 0.0001,
                        "min_trade_amount": 0.1,
                        "settlement_currency": "BTC",
                        "is_expired": False,
                        "activated_at_ms": self.ms(self.start),
                        "activation_seq": 1,
                        "metadata_source": 1,
                        "parse_status": 1,
                        "quality_flags": 0,
                        "dataset_version_id": 1,
                    }
                )
                instrument_id += 1
        target = self.storage / "options" / "deribit" / "instruments" / "version=v1"
        target.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows, schema=instrument_schema()), target / "instruments.parquet", compression="zstd")

    def write_trades(self) -> None:
        rows = []
        sequence = 1
        for minute in range(3):
            timestamp = self.ms(self.start + timedelta(minutes=minute))
            for instrument_id in range(1, 11):
                rows.append(
                    {
                        "timestamp_ms": timestamp,
                        "instrument_id": instrument_id,
                        "trade_seq": sequence,
                        "trade_id_hash": sequence,
                        "price_btc": 0.10,
                        "mark_price_btc": 0.10,
                        "iv_pct": 150.0,
                        "index_price_usd": 100.0,
                        "amount_base": 1.0,
                        "contracts": 1.0,
                        "direction": 1 if instrument_id % 2 else -1,
                        "tick_direction": 0,
                        "flags": int(TradeFlags.IS_REGULAR),
                        "dataset_version_id": 1,
                    }
                )
                sequence += 1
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

    def builder(self) -> DeribitSnapshot1mCacheBuilder:
        return DeribitSnapshot1mCacheBuilder(
            self.config(),
            options=Snapshot1mCacheOptions(start_day=self.day, end_day=self.day, minimum_free_gib=1),
        )


class TestPhase9CacheBuild(Phase9Case):
    def test_build_is_bounded_profiled_atomic_and_noncanonical(self) -> None:
        manifest_path = self.storage / "_primus_metadata" / "release_manifest.json"
        before = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
        builder = self.builder()
        result = builder.run()
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["validation"]["status"], "ok")
        self.assertEqual(result["validation"]["max_rows_per_timestamp"], 10)
        self.assertEqual(result["validation"]["max_expiries_per_timestamp"], 1)
        self.assertTrue(builder.evidence_path.is_file())
        self.assertFalse((self.storage / "_tmp" / "duckdb" / "phase_9_snapshot_1m").exists())
        self.assertEqual(before, hashlib.sha256(manifest_path.read_bytes()).hexdigest())
        self.assertFalse((self.storage / "options" / "deribit" / "snapshot_1m").exists())

        part = builder._part_path(self.day)
        self.assertTrue(part.is_file())
        table = pq.ParquetFile(part).read()
        self.assertEqual(table.schema.names, snapshot_1m_schema().names)
        rows = table.to_pylist()
        self.assertGreater(len(rows), 0)
        for row in rows:
            self.assertEqual(row["timestamp_ms"] % 60_000, 0)
            self.assertLessEqual(abs(float(row["model_delta"])), 0.70)
            self.assertGreaterEqual(abs(float(row["model_delta"])), 0.30)
            self.assertLessEqual(int(row["anchor_age_seconds"]), 30 * 60)
            self.assertTrue(row["entry_eligible"])
            self.assertFalse(int(row["quality_flags"]) & int(1 << 2))

        replay = builder.run()
        self.assertEqual(replay["status"], "ok")
        self.assertEqual(replay["days"][0]["status"], "already_cached")

    def test_hard_window_cap_and_profile_validation_reject_unsafe_shapes(self) -> None:
        with self.assertRaises(Snapshot1mCacheError):
            DeribitSnapshot1mCacheBuilder(
                self.config(),
                options=Snapshot1mCacheOptions(start_day=self.day, end_day=self.day + timedelta(days=7), minimum_free_gib=1),
            ).preflight()

        payload = yaml.safe_load(self.config_path.read_text(encoding="utf-8"))
        payload["snapshot_1m"]["persistent_full_history"] = True
        with self.assertRaises(DeribitConfigError):
            validate_deribit_config(payload)
        payload["snapshot_1m"]["persistent_full_history"] = False
        payload["snapshot_1m"]["max_rows_per_timestamp"] = 21
        with self.assertRaises(DeribitConfigError):
            validate_deribit_config(payload)


class TestPhase9CacheLifecycleAndCli(Phase9Case):
    def test_ttl_cleanup_is_scoped_and_idempotent(self) -> None:
        builder = self.builder()
        builder.run()
        part = builder._part_path(self.day)
        os.utime(part, (0, 0))
        lifecycle = DeribitSnapshot1mCacheLifecycle(self.config())
        dry = lifecycle.run(confirm=False)
        self.assertTrue(dry["dry_run"])
        self.assertEqual(dry["expired_files"], 1)
        self.assertEqual(dry["files_deleted"], 0)
        applied = lifecycle.run(confirm=True)
        self.assertEqual(applied["files_deleted"], 1)
        self.assertFalse(part.exists())
        replay = lifecycle.run(confirm=True)
        self.assertEqual(replay["files_deleted"], 0)

    def test_lru_enforces_the_one_mib_floor_without_leaving_the_cache_root(self) -> None:
        payload = yaml.safe_load(self.config_path.read_text(encoding="utf-8"))
        payload["snapshot_1m"]["cache"]["max_size_mib"] = 1
        self.config_path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
        builder = self.builder()
        builder.run()
        oldest = builder._part_path(self.day)
        newest = builder.request_root / "manual" / "newer.parquet"
        newest.parent.mkdir(parents=True, exist_ok=True)
        newest.write_bytes(b"x" * (1024 * 1024 - 256))
        now = 1_800_000_000
        os.utime(oldest, (now - 60, now - 60))
        os.utime(newest, (now, now))

        lifecycle = DeribitSnapshot1mCacheLifecycle(self.config())
        dry = lifecycle.run(confirm=False)
        self.assertEqual(dry["lru_files"], 1)
        self.assertEqual(dry["files_deleted"], 0)
        self.assertLessEqual(dry["projected_bytes_after"], 1024 * 1024)

        applied = lifecycle.run(confirm=True)
        self.assertEqual(applied["lru_files"], 1)
        self.assertEqual(applied["files_deleted"], 1)
        self.assertFalse(oldest.exists())
        self.assertTrue(newest.exists())
        self.assertLessEqual(applied["bytes_after"], 1024 * 1024)

    def test_cli_requires_dates_then_builds_and_purge_requires_confirm(self) -> None:
        with redirect_stdout(StringIO()):
            self.assertEqual(deribit_cli_main(["build-snapshot-1m", "--config", str(self.config_path), "--json"]), 2)
            self.assertEqual(
                deribit_cli_main(
                    [
                        "cleanup-snapshot-1m-cache",
                        "--config",
                        str(self.config_path),
                        "--purge",
                        "--json",
                    ]
                ),
                2,
            )
            self.assertEqual(
                deribit_cli_main(
                    [
                        "build-snapshot-1m",
                        "--config",
                        str(self.config_path),
                        "--start",
                        self.day.isoformat(),
                        "--end",
                        self.day.isoformat(),
                        "--json",
                    ]
                ),
                0,
            )


if __name__ == "__main__":
    unittest.main()
