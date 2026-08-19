from __future__ import annotations

import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from collectors.deribit.checkpoints import DeribitCheckpointStore
from collectors.deribit.config import load_deribit_config
from collectors.deribit.tasks import DownloadTask
from collectors.deribit_phase_i_cycle import MAX_TASKS, _downloader_options, main, run_cycle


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


if __name__ == "__main__":
    unittest.main()
