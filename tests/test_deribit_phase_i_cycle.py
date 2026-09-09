from __future__ import annotations

import json
import os
import sqlite3
import tempfile
import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from collectors.deribit.checkpoints import DeribitCheckpointStore
from collectors.deribit.config import load_deribit_config
from collectors.deribit.tasks import DownloadTask
from collectors.deribit_phase_i_cycle import (
    MAX_TASKS,
    PHASE_I_COMPACTION_CHUNK_DAYS,
    PHASE_I_DUCKDB_MEMORY_MB,
    PHASE_I_DUCKDB_THREADS,
    PHASE_I_MIN_FREE_GIB,
    _compact_in_bounded_chunks,
    _downloader_options,
    _filesystem_preflight,
    _phase_i_config,
    main,
    run_cycle,
)


class EnvCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.old_data_root = os.environ.get("DATA_ROOT")
        self.old_state_root = os.environ.get("STATE_ROOT")
        os.environ["DATA_ROOT"] = str(Path(self.tmp.name) / "storage")
        os.environ["STATE_ROOT"] = str(Path(self.tmp.name) / "state")

    def tearDown(self) -> None:
        if self.old_data_root is None:
            os.environ.pop("DATA_ROOT", None)
        else:
            os.environ["DATA_ROOT"] = self.old_data_root
        if self.old_state_root is None:
            os.environ.pop("STATE_ROOT", None)
        else:
            os.environ["STATE_ROOT"] = self.old_state_root
        self.tmp.cleanup()

    def write_phase_gates(self, config) -> None:
        root = Path(os.environ["STATE_ROOT"]) / "deribit_options" / f"version={config.version}"
        root.mkdir(parents=True, exist_ok=True)
        (root / "api_probe_report.json").write_text(json.dumps({"status": "ok", "production_backfill_allowed": True, "selected_page_size": 10000, "safe_trade_rps": 2.0}))
        (root / "pilot_summary.json").write_text(json.dumps({"status": "ok"}))


class TestDeribitPhaseICycle(EnvCase):
    def test_scopes_are_fixed_at_ten_thousand_tasks(self) -> None:
        self.assertEqual(MAX_TASKS, 10000)
        self.assertEqual(_downloader_options("full", run_id="unit").max_tasks, 10000)
        self.assertIsNone(_downloader_options("full", run_id="unit").expiry_end_ms)
        self.assertIsNotNone(_downloader_options("2022", run_id="unit").expiry_end_ms)

    def test_partial_backfill_stops_before_compaction_and_keeps_evidence(self) -> None:
        config = load_deribit_config()
        DeribitCheckpointStore(config).initialize()
        self.write_phase_gates(config)
        task = DownloadTask("BTC-25JUN27-100000-C", 1001, 1, 10000, True, "NEW")
        with patch("collectors.deribit_phase_i_cycle.DeribitValidator") as validator, patch(
            "collectors.deribit_phase_i_cycle.plan_sequence_tasks", return_value=[task]
        ), patch("collectors.deribit_phase_i_cycle.DeribitTradeDownloader") as downloader, patch(
            "collectors.deribit_phase_i_cycle.DeribitCompactor"
        ) as compactor:
            validator.return_value.run.return_value = {"status": "ok"}
            downloader.return_value.run.return_value = {"status": "partial", "tasks_failed": 1}
            self.assertEqual(run_cycle("full", config=config, run_id="unit-partial"), 2)
        compactor.assert_not_called()
        evidence = Path(os.environ["STATE_ROOT"]) / "deribit_options" / "version=v1" / "phase_i_cycles" / "unit-partial.json"
        payload = json.loads(evidence.read_text())
        self.assertEqual(payload["status"], "blocked_backfill")
        self.assertEqual(payload["backfill"]["status"], "partial")
        self.assertFalse(payload["consumer_release_manifest_promoted"])

    def test_dead_letter_blocks_before_downloader(self) -> None:
        config = load_deribit_config()
        store = DeribitCheckpointStore(config)
        store.initialize()
        store.upsert_instruments([{"instrument_name": "BTC-25JUN27-100000-C", "instrument_id": 1001, "is_expired": True}])
        with sqlite3.connect(config.checkpoint_path) as con:
            con.execute("UPDATE instrument_state SET status='DEAD_LETTER' WHERE instrument_name='BTC-25JUN27-100000-C'")
            con.commit()
        self.write_phase_gates(config)
        with patch("collectors.deribit_phase_i_cycle.DeribitValidator") as validator, patch(
            "collectors.deribit_phase_i_cycle.DeribitTradeDownloader"
        ) as downloader:
            validator.return_value.run.return_value = {"status": "ok"}
            self.assertEqual(run_cycle("full", config=config, run_id="unit-dead-letter"), 2)
        downloader.assert_not_called()

    def test_runner_rejects_unreviewed_arguments(self) -> None:
        with self.assertRaises(SystemExit):
            main(["--max-tasks", "5000"])

    def test_phase_i_runtime_override_is_bounded_and_does_not_mutate_base_config(self) -> None:
        config = load_deribit_config()
        original_limit = config.raw["compaction"]["memory_limit_mb"]
        bounded = _phase_i_config(config)
        self.assertEqual(bounded.raw["compaction"]["memory_limit_mb"], PHASE_I_DUCKDB_MEMORY_MB)
        self.assertEqual(bounded.raw["compaction"]["threads"], PHASE_I_DUCKDB_THREADS)
        self.assertFalse(bounded.raw["compaction"]["preserve_insertion_order"])
        self.assertEqual(config.raw["compaction"]["memory_limit_mb"], original_limit)
        self.assertEqual(bounded.config_hash, config.config_hash)

    def test_bounded_compaction_restarts_after_durable_chunk_boundary(self) -> None:
        config = load_deribit_config()
        first = {
            "status": "ok",
            "staging_files": 11,
            "days_discovered": PHASE_I_COMPACTION_CHUNK_DAYS + 1,
            "days_compacted": PHASE_I_COMPACTION_CHUNK_DAYS,
            "output_files": PHASE_I_COMPACTION_CHUNK_DAYS,
            "output_rows": 2000,
            "conflict_groups": 0,
            "outputs": [{"day": "2025-07-19"}],
        }
        second = {
            "status": "ok",
            "staging_files": 11,
            "days_discovered": PHASE_I_COMPACTION_CHUNK_DAYS + 1,
            "days_compacted": 1,
            "output_files": 1,
            "output_rows": 10,
            "conflict_groups": 0,
            "outputs": [{"day": "2025-07-20"}],
        }
        checkpoints: list[dict] = []
        with patch("collectors.deribit_phase_i_cycle.DeribitCompactor") as compactor:
            compactor.return_value.run.side_effect = [first, second]
            result = _compact_in_bounded_chunks(config, on_chunk_compacted=checkpoints.append)
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["days_compacted"], PHASE_I_COMPACTION_CHUNK_DAYS + 1)
        self.assertEqual(len(result["chunks"]), 2)
        self.assertEqual(len(checkpoints), 2)
        calls = compactor.return_value.run.call_args_list
        self.assertEqual(calls[0].kwargs["after_day"], None)
        self.assertEqual(calls[1].kwargs["after_day"], date(2025, 7, 19))
        self.assertEqual(calls[0].kwargs["max_days"], PHASE_I_COMPACTION_CHUNK_DAYS)

    def test_filesystem_preflight_blocks_low_free_space(self) -> None:
        free = (PHASE_I_MIN_FREE_GIB - 1) * 1024**3
        usage = SimpleNamespace(total=64 * 1024**3, used=64 * 1024**3 - free, free=free)
        with patch("collectors.deribit_phase_i_cycle.shutil.disk_usage", return_value=usage):
            report, blockers = _filesystem_preflight()
        self.assertEqual(report["minimum_free_gib"], PHASE_I_MIN_FREE_GIB)
        self.assertTrue(blockers)


if __name__ == "__main__":
    unittest.main()
