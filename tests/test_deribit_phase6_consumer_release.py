from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from collectors.deribit.schema import canonical_trade_schema
from collectors.deribit_phase_6_5_release import (
    FINAL_PHASE_6_EVIDENCE_RELATIVE,
    PHASE_6_5_EVIDENCE_RELATIVE,
    Phase65ReleaseError,
    ReleaseIdentity,
    preflight_raw_trades_release,
    promote_raw_trades_release,
)
from data_loader import DeribitOptionOverlay, DeribitOptionSnapshots5m, DeribitOptionTrades, load_data
from storage_manifest import StorageCompatibilityError, read_release_manifest, write_release_manifest


def _manifest() -> dict:
    return {
        "schema_version": 1,
        "status": "pass",
        "environment_id": "phase65-unit",
        "created_at": "2026-09-10T00:00:00Z",
        "source_inventory_reference": "state/bootstrap/source_inventory.json",
        "git": {"commit": "0123456789abcdef", "tag": "unit-before-phase65"},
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
                "dataset_id": "unrelated_unit_dataset",
                "canonical_schema_version": "unit-v1",
                "partition_layout_version": "hive-v1",
                "supported_loader_contract_versions": ["hmd-loader-v1"],
                "source_report_reference": "state/bootstrap/source_inventory.json#unit",
            }
        ],
    }


def _phase_6_evidence(rows: int, files: int) -> dict:
    return {
        "phase": "Phase 6",
        "status": "ok",
        "run_id": "phase-i-full-unit",
        "completed_at": "2026-09-01T00:00:00Z",
        "backfill": {"status": "ok"},
        "compaction": {"status": "ok"},
        "contract_repair": {"status": "ok"},
        "repair": {"status": "ok"},
        "cleanup": {"status": "ok"},
        "checkpoint_after_cycle": {
            "dead_letter_instruments": 0,
            "missing_output_ranges": 0,
            "retryable_instruments": 0,
        },
        "final_validation": {
            "status": "ok",
            "canonical_rows": rows,
            "canonical_files": files,
            "duplicate_keys": 0,
            "acquisition_errors": [],
            "canonical_errors": [],
            "warnings": [],
        },
    }


class Phase65RuntimeCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.runtime = Path(self.tmp.name) / "runtime"
        self.storage = self.runtime / "storage"
        self.old_reader_root = os.environ.get("HISTORICAL_MARKET_DATA_ROOT")
        os.environ["HISTORICAL_MARKET_DATA_ROOT"] = str(self.storage)
        self._write_canonical_fixture()
        evidence_path = self.runtime / FINAL_PHASE_6_EVIDENCE_RELATIVE
        evidence_path.parent.mkdir(parents=True, exist_ok=True)
        evidence_path.write_text(json.dumps(_phase_6_evidence(rows=3, files=2)), encoding="utf-8")
        write_release_manifest(self.storage, _manifest())
        self.wheel = self.runtime / "primus_historical_market_data-0.1.0rc4-py3-none-any.whl"
        self.wheel.write_bytes(b"unit wheel bytes")

    def tearDown(self) -> None:
        if self.old_reader_root is None:
            os.environ.pop("HISTORICAL_MARKET_DATA_ROOT", None)
        else:
            os.environ["HISTORICAL_MARKET_DATA_ROOT"] = self.old_reader_root
        self.tmp.cleanup()

    def _write_part(self, year: int, month: int, day: int, name: str, rows: list[dict]) -> None:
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
        table = pa.Table.from_pylist(rows, schema=canonical_trade_schema())
        pq.write_table(table, target / name, compression="zstd")

    def _row(self, timestamp_ms: int, instrument_id: int, trade_seq: int) -> dict:
        return {
            "timestamp_ms": timestamp_ms,
            "instrument_id": instrument_id,
            "trade_seq": trade_seq,
            "trade_id_hash": trade_seq,
            "price_btc": 0.01,
            "mark_price_btc": 0.011,
            "iv_pct": 50.0,
            "index_price_usd": 60000.0,
            "amount_base": 1.0,
            "contracts": 1.0,
            "direction": 1,
            "tick_direction": 0,
            "flags": 0,
            "dataset_version_id": 1,
        }

    def _write_canonical_fixture(self) -> None:
        # Deliberately unsorted inside files: the reader must impose the public
        # timestamp/instrument/sequence ordering itself.
        self._write_part(
            2026,
            9,
            1,
            "part-00000.parquet",
            [
                self._row(1788220860000, 2, 2),
                self._row(1788220800000, 1, 1),
            ],
        )
        self._write_part(2026, 9, 2, "part-00000.parquet", [self._row(1788307200000, 2, 3)])

    def _identity(self) -> ReleaseIdentity:
        return ReleaseIdentity(
            git_commit="0123456789abcdef0123456789abcdef01234567",
            git_tag="primus-historical-market-data-deribit-raw-v1.0.0rc1",
            wheel_path=self.wheel,
        )


class TestPhase65Preflight(Phase65RuntimeCase):
    def test_preflight_verifies_final_evidence_schema_counts_and_partition_pruning(self) -> None:
        report = preflight_raw_trades_release(self.runtime)
        self.assertEqual(report["status"], "ok")
        self.assertEqual(report["raw_trades"]["rows"], 3)
        self.assertEqual(report["raw_trades"]["schema_files_verified"], 2)
        self.assertEqual(report["raw_trades"]["duplicate_keys"], 0)
        self.assertEqual(report["raw_trades"]["partition_timestamp_mismatches"], 0)

    def test_preflight_rejects_timestamp_that_does_not_match_hive_day_partition(self) -> None:
        self._write_part(2026, 9, 2, "part-bad.parquet", [self._row(1788220800000, 9, 9)])
        evidence_path = self.runtime / FINAL_PHASE_6_EVIDENCE_RELATIVE
        evidence_path.write_text(json.dumps(_phase_6_evidence(rows=4, files=3)), encoding="utf-8")
        with self.assertRaises(Phase65ReleaseError):
            preflight_raw_trades_release(self.runtime)


class TestPhase65RawTradesReader(Phase65RuntimeCase):
    def setUp(self) -> None:
        super().setUp()
        self.release = promote_raw_trades_release(self.runtime, self._identity())

    def test_atomic_promotion_preserves_prior_datasets_and_records_evidence(self) -> None:
        manifest = read_release_manifest(self.storage)
        dataset_ids = {item["dataset_id"] for item in manifest["datasets"]}
        self.assertEqual(dataset_ids, {"unrelated_unit_dataset", "deribit_btc_options_v1_compact_liquid"})
        self.assertIn("phase_6_5_deribit_raw_trades", manifest)
        self.assertTrue((self.runtime / PHASE_6_5_EVIDENCE_RELATIVE).is_file())
        self.assertFalse(self.release["manifest"]["idempotent"])
        repeated = promote_raw_trades_release(self.runtime, self._identity())
        self.assertTrue(repeated["manifest"]["idempotent"])

    def test_reader_and_router_are_bounded_projected_and_ordered(self) -> None:
        direct = DeribitOptionTrades().load(
            start_date="2026-09-01",
            end_date="2026-09-02 23:59:59",
            instruments=[1, 2],
            columns=["timestamp_ms", "instrument_id", "trade_seq", "price_btc"],
            check_val=True,
        )
        self.assertEqual(list(direct.columns), ["timestamp_ms", "instrument_id", "trade_seq", "price_btc"])
        self.assertEqual(direct[["timestamp_ms", "instrument_id", "trade_seq"]].values.tolist(), [
            [1788220800000, 1, 1],
            [1788220860000, 2, 2],
            [1788307200000, 2, 3],
        ])
        routed = load_data(
            "deribit_btc_option_trades",
            start_date="2026-09-01",
            end_date="2026-09-02 23:59:59",
            instruments=2,
            limit=1,
            check_val=True,
        )
        self.assertEqual(len(routed), 1)
        self.assertEqual(int(routed.loc[0, "trade_seq"]), 2)

    def test_unimplemented_filters_and_unapproved_siblings_fail_closed(self) -> None:
        kwargs = {"start_date": "2026-09-01", "end_date": "2026-09-01 23:59:59"}
        with self.assertRaises(NotImplementedError):
            DeribitOptionTrades().load(option_type="C", **kwargs)
        with self.assertRaises(NotImplementedError):
            DeribitOptionTrades().load(dte_min=7, **kwargs)
        with self.assertRaises(StorageCompatibilityError):
            DeribitOptionSnapshots5m().load(**kwargs)
        with self.assertRaises(StorageCompatibilityError):
            DeribitOptionOverlay().load(instrument_ids=[1], **kwargs)
        with self.assertRaises(ValueError):
            load_data("deribit_option_trades", symbols="BTC-UNIT", **kwargs)

    def test_bounds_and_read_time_validation_are_enforced(self) -> None:
        with self.assertRaises(ValueError):
            DeribitOptionTrades().load(start_date="2026-09-01")
        with self.assertRaises(ValueError):
            DeribitOptionTrades().load(start_date="2026-09-01", end_date="2026-11-01")
        self._write_part(2026, 9, 1, "part-duplicate.parquet", [self._row(1788220800000, 1, 1)])
        with self.assertRaises(ValueError):
            DeribitOptionTrades().load(
                start_date="2026-09-01",
                end_date="2026-09-01 23:59:59",
                check_val=True,
            )


if __name__ == "__main__":
    unittest.main()
