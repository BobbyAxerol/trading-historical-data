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

from collectors.deribit.config import DeribitConfigError, load_deribit_config, validate_deribit_config
from collectors.deribit.operations import DeribitOperationsError, DeribitOperationsReporter, PHASE_10_EVIDENCE_RELATIVE, SERVICE_NAME
from collectors.deribit.schema import TradeFlags, canonical_trade_schema, instrument_schema, snapshot_1m_schema, snapshot_5m_schema
from collectors.deribit_option_trades import main as deribit_cli_main
from collectors.production_preflight import REPO_ROOT
from storage_manifest import write_release_manifest


def _manifest() -> dict:
    datasets = []
    for dataset_id, schema in (
        ("deribit_btc_options_v1_compact_liquid", "trade_schema_v1"),
        ("deribit_btc_options_v1_snapshot_5m", "snapshot_5m_schema_v1"),
        ("deribit_btc_options_v1_overlay_5m", "held_overlay_on_demand_v1"),
        ("deribit_btc_options_v1_execution_proxy_5m", "execution_proxy_on_load_v1"),
    ):
        datasets.append(
            {
                "dataset_id": dataset_id,
                "canonical_schema_version": schema,
                "partition_layout_version": "unit-v1",
                "supported_loader_contract_versions": ["hmd-loader-v1"],
                "source_report_reference": "state/deribit_options/version=v1/unit.json",
            }
        )
    return {
        "schema_version": 1,
        "status": "pass",
        "environment_id": "phase10-unit",
        "created_at": "2026-09-10T00:00:00Z",
        "source_inventory_reference": "state/bootstrap/source_inventory.json",
        "git": {"commit": "0123456789abcdef", "tag": "phase10-unit"},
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
        "datasets": datasets,
    }


class Phase10Case(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.storage = self.root / "storage"
        self.state = self.root / "state"
        self.logs = self.root / "logs"
        self.config_path = self.root / "deribit_phase10.yml"
        self.old_environment = {
            name: os.environ.get(name)
            for name in ("DATA_ROOT", "STATE_ROOT", "LOG_ROOT", "CONFIG_ROOT", "HISTORICAL_MARKET_DATA_RUNTIME_ROOT", "PRIMUS_HMD_SKIP_DOTENV")
        }
        os.environ.update(
            {
                "DATA_ROOT": str(self.storage),
                "STATE_ROOT": str(self.state),
                "LOG_ROOT": str(self.logs),
                "CONFIG_ROOT": str(REPO_ROOT / "configs"),
                "HISTORICAL_MARKET_DATA_RUNTIME_ROOT": str(self.root),
                "PRIMUS_HMD_SKIP_DOTENV": "1",
            }
        )
        payload = yaml.safe_load((REPO_ROOT / "configs" / "deribit_historical_v1.yml").read_text(encoding="utf-8"))
        self.config_path.write_text(yaml.safe_dump(payload, sort_keys=False), encoding="utf-8")
        write_release_manifest(self.storage, _manifest())
        self.start = datetime(2024, 1, 1, tzinfo=timezone.utc)
        self.write_data()
        self.write_evidence()
        self.write_b0_status()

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

    def config(self):
        return load_deribit_config(self.config_path)

    def write_data(self) -> None:
        timestamp = self.ms(self.start)
        expiry = self.ms(self.start + timedelta(days=10))
        raw_target = self.storage / "options" / "deribit" / "trades" / "version=v1" / "currency=BTC" / "year=2024" / "month=01" / "day=01"
        raw_target.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "timestamp_ms": timestamp,
                        "instrument_id": 1,
                        "trade_seq": 1,
                        "trade_id_hash": 1,
                        "price_btc": 0.1,
                        "mark_price_btc": 0.1,
                        "iv_pct": 50.0,
                        "index_price_usd": 100.0,
                        "amount_base": 1.0,
                        "contracts": 1.0,
                        "direction": 1,
                        "tick_direction": 0,
                        "flags": int(TradeFlags.IS_REGULAR),
                        "dataset_version_id": 1,
                    }
                ],
                schema=canonical_trade_schema(),
            ),
            raw_target / "part-00000.parquet",
            compression="zstd",
        )
        dimension_target = self.storage / "options" / "deribit" / "instruments" / "version=v1"
        dimension_target.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "instrument_id": 1,
                        "instrument_name": "BTC-11JAN24-100-C",
                        "currency": "BTC",
                        "expiry_timestamp_ms": expiry,
                        "strike_usd": 100.0,
                        "option_type": 1,
                        "creation_timestamp_ms": timestamp,
                        "contract_size": 1.0,
                        "tick_size": 0.0001,
                        "min_trade_amount": 0.1,
                        "settlement_currency": "BTC",
                        "is_expired": False,
                        "activated_at_ms": timestamp,
                        "activation_seq": 1,
                        "metadata_source": 1,
                        "parse_status": 1,
                        "quality_flags": 0,
                        "dataset_version_id": 1,
                    }
                ],
                schema=instrument_schema(),
            ),
            dimension_target / "instruments.parquet",
            compression="zstd",
        )
        snapshot_target = self.storage / "options" / "deribit" / "snapshot_5m" / "version=v1" / "currency=BTC" / "year=2024" / "month=01" / "day=01"
        snapshot_target.mkdir(parents=True, exist_ok=True)
        self.snapshot_path = snapshot_target / "part-00000.parquet"
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "timestamp_ms": timestamp,
                        "instrument_id": 1,
                        "mark_price_btc": 0.1,
                        "last_trade_price_btc": 0.1,
                        "index_price_usd": 100.0,
                        "iv_pct": 50.0,
                        "model_delta": 0.5,
                        "volume_5m": 1.0,
                        "trade_count_5m": 1,
                        "buy_volume_5m": 1.0,
                        "sell_volume_5m": 0.0,
                        "anchor_age_seconds": 0,
                        "quality_flags": 0,
                        "entry_eligible": True,
                    }
                ],
                schema=snapshot_5m_schema(),
            ),
            self.snapshot_path,
            compression="zstd",
        )
        cache_target = self.storage / "_cache" / "deribit_options" / "snapshot_1m" / "version=v1" / "currency=BTC" / "request=unit" / "year=2024" / "month=01" / "day=01"
        cache_target.mkdir(parents=True, exist_ok=True)
        self.cache_path = cache_target / "part-00000.parquet"
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "timestamp_ms": timestamp,
                        "instrument_id": 1,
                        "mark_price_btc": 0.1,
                        "last_trade_price_btc": 0.1,
                        "index_price_usd": 100.0,
                        "iv_pct": 50.0,
                        "model_delta": 0.5,
                        "volume_1m": 1.0,
                        "trade_count_1m": 1,
                        "buy_volume_1m": 1.0,
                        "sell_volume_1m": 0.0,
                        "anchor_age_seconds": 0,
                        "quality_flags": 0,
                        "entry_eligible": True,
                    }
                ],
                schema=snapshot_1m_schema(),
            ),
            self.cache_path,
            compression="zstd",
        )

    def write_evidence(self) -> None:
        manifest_path = self.storage / "_primus_metadata" / "release_manifest.json"
        dimension_path = self.storage / "options" / "deribit" / "instruments" / "version=v1" / "instruments.parquet"
        evidence_root = self.state / "deribit_options" / "version=v1"
        evidence_root.mkdir(parents=True, exist_ok=True)
        (evidence_root / "phase_6_5_raw_trades_release.json").write_text(
            json.dumps(
                {
                    "phase": "Phase 6.5",
                    "status": "ok",
                    "raw_trades": {
                        "dataset_id": "deribit_btc_options_v1_compact_liquid",
                        "schema_files_verified": 1,
                        "rows": 1,
                    },
                }
            ),
            encoding="utf-8",
        )
        zero_stats = {
            "rows": 1,
            "duplicate_keys": 0,
            "missing_dimension_rows": 0,
            "post_expiry_rows": 0,
            "off_grid_rows": 0,
            "ambiguous_mark_source_rows": 0,
            "invalid_entry_eligible_rows": 0,
            "invalid_iv_rows": 0,
            "negative_activity_rows": 0,
            "negative_mark_rows": 0,
        }
        (evidence_root / "phase_7_candidate_tape.json").write_text(
            json.dumps(
                {
                    "phase": "Phase 7",
                    "status": "ok",
                    "build": {"status": "ok"},
                    "validation": {
                        "status": "ok",
                        "errors": [],
                        "snapshot_files": 1,
                        "snapshot_bytes": self.snapshot_path.stat().st_size,
                        "stats": zero_stats,
                    },
                }
            ),
            encoding="utf-8",
        )
        (evidence_root / "phase_8_quantbt_adapter_release.json").write_text(
            json.dumps(
                {
                    "phase": "Phase 8",
                    "status": "ok",
                    "manifest": {"current_sha256": hashlib.sha256(manifest_path.read_bytes()).hexdigest()},
                    "snapshot_5m": {
                        "inventory": {"files": 1, "rows": 1, "bytes": self.snapshot_path.stat().st_size}
                    },
                    "instrument_dimension": {"rows": 1, "bytes": dimension_path.stat().st_size},
                }
            ),
            encoding="utf-8",
        )

    def write_b0_status(self) -> None:
        now = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
        categories = {
            name: {"status": "pass"}
            for name in (
                "collector_exit_alert",
                "retry_rate_limit_alert",
                "validation_repair_alert",
                "rss_alert",
                "backup_failure_alert",
            )
        }
        (self.state / "bootstrap").mkdir(parents=True, exist_ok=True)
        (self.state / "bootstrap" / "monitoring.json").write_text(json.dumps({"active_heartbeat_datasets": []}), encoding="utf-8")
        (self.state / "monitoring").mkdir(parents=True, exist_ok=True)
        (self.state / "monitoring" / "discord_monitor.json").write_text(
            json.dumps({"status": "pass", "updated_at": now, "alert_categories": categories}), encoding="utf-8"
        )


class TestPhase10Operations(Phase10Case):
    def test_footer_only_report_matches_release_and_preserves_storage(self) -> None:
        manifest_path = self.storage / "_primus_metadata" / "release_manifest.json"
        manifest_before = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
        result = DeribitOperationsReporter(self.config()).run()
        self.assertEqual(result["status"], "pass_with_accepted_waivers")
        self.assertEqual(result["physical_inventory"]["raw_trades"], {"files": 1, "rows": 1, "bytes": next((self.storage / "options" / "deribit" / "trades").rglob("*.parquet")).stat().st_size})
        self.assertEqual(result["physical_inventory"]["snapshot_5m"]["rows"], 1)
        self.assertEqual(result["physical_inventory"]["phase_9_cache"]["inventory"]["rows"], 1)
        self.assertTrue(result["physical_inventory"]["phase_9_cache"]["lifecycle_dry_run"]["dry_run"])
        self.assertTrue(self.cache_path.is_file())
        self.assertEqual(hashlib.sha256(manifest_path.read_bytes()).hexdigest(), manifest_before)
        self.assertTrue((self.state / PHASE_10_EVIDENCE_RELATIVE).is_file())
        self.assertTrue((self.logs / "deribit_options" / "phase_10_operations.log").is_file())
        heartbeat = json.loads((self.state / "heartbeats" / f"{SERVICE_NAME}.json").read_text(encoding="utf-8"))
        self.assertEqual(heartbeat["status"], "ok")
        self.assertEqual(result["runtime_profile"]["parquet_scan"], "footer_only")
        self.assertIn("not used", result["runtime_profile"]["duckdb"])

    def test_schema_or_inventory_drift_fails_closed_without_manifest_write(self) -> None:
        manifest_path = self.storage / "_primus_metadata" / "release_manifest.json"
        manifest_before = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
        pq.write_table(
            pa.Table.from_pylist([], schema=canonical_trade_schema()),
            self.snapshot_path.with_name("wrong-schema.parquet"),
            compression="zstd",
        )
        with self.assertRaises(DeribitOperationsError):
            DeribitOperationsReporter(self.config()).run()
        payload = json.loads((self.state / PHASE_10_EVIDENCE_RELATIVE).read_text(encoding="utf-8"))
        self.assertEqual(payload["status"], "blocked")
        self.assertEqual(hashlib.sha256(manifest_path.read_bytes()).hexdigest(), manifest_before)

    def test_cli_command_is_implemented_and_config_rejects_unsafe_workers(self) -> None:
        stdout = StringIO()
        with redirect_stdout(stdout):
            self.assertEqual(deribit_cli_main(["storage-report", "--config", str(self.config_path), "--json"]), 0)
        self.assertEqual(json.loads(stdout.getvalue())["phase"], "Phase 10")
        payload = yaml.safe_load(self.config_path.read_text(encoding="utf-8"))
        payload["operations"]["max_footer_workers"] = 5
        with self.assertRaises(DeribitConfigError):
            validate_deribit_config(payload)

    def test_compose_and_entrypoint_expose_only_the_read_only_report(self) -> None:
        compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
        service = compose["services"][SERVICE_NAME]
        self.assertEqual(service["profiles"], ["phase-10"])
        self.assertEqual(service["restart"], "no")
        self.assertTrue(service["read_only"])
        self.assertEqual(service["pids_limit"], 128)
        self.assertEqual(service["cpus"], 1.0)
        self.assertEqual(service["mem_limit"], "1024m")
        self.assertEqual(service["env_file"], [])
        self.assertEqual(
            service["command"],
            ["python", "-m", "collectors.deribit_option_trades", "storage-report", "--version", "v1", "--json"],
        )
        self.assertTrue(any(str(item).endswith("/storage:/app/storage:ro") for item in service["volumes"]))
        self.assertTrue(any(str(item).endswith("/state:/app/state") for item in service["volumes"]))
        self.assertTrue(any(str(item).endswith("/logs:/app/logs") for item in service["volumes"]))
        self.assertNotIn("deribit-option-cycle-full", compose["services"])
        entrypoint = (REPO_ROOT / "docker" / "entrypoint.sh").read_text(encoding="utf-8")
        self.assertIn("PRIMUS_HMD_PHASE_10_DERIBIT_OPERATIONS_APPROVED", entrypoint)
        self.assertIn("collectors.deribit_option_trades storage-report --version v1 --json", entrypoint)
        self.assertNotIn("deribit-option-backfill-full", compose["services"])


if __name__ == "__main__":
    unittest.main()
