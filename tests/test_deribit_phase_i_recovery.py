from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from collectors.deribit.checkpoints import DeribitCheckpointStore
from collectors.deribit.compact import DeribitCompactor
from collectors.deribit.config import load_deribit_config
from collectors.deribit_phase_i_recovery import (
    RECOVERY_AFTER_DAY,
    SOURCE_STAGING_FILES,
    SOURCE_RUN_ID,
    _recovery_state_path,
    _verified_backfill,
    main,
    run_recovery,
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

    def seed_interrupted_cycle(self, config) -> Path:
        DeribitCheckpointStore(config).initialize()
        evidence = Path(os.environ["STATE_ROOT"]) / "deribit_options" / "version=v1" / "phase_i_cycles" / f"{SOURCE_RUN_ID}.json"
        evidence.parent.mkdir(parents=True, exist_ok=True)
        evidence.write_text(
            json.dumps(
                {
                    "run_id": SOURCE_RUN_ID,
                    "scope": "full",
                    "status": "running",
                    "consumer_release_manifest_promoted": False,
                    "backfill": {"status": "ok", "tasks_succeeded": 10000, "tasks_failed": 0},
                }
            )
        )
        staged = config.staging_root / "currency=BTC" / "shard=01" / f"run_id={SOURCE_RUN_ID}" / "instrument=1"
        staged.mkdir(parents=True, exist_ok=True)
        (staged / "seq_000000000001_000000010000.parquet").write_bytes(b"test")
        boundary = DeribitCompactor(config)._canonical_path(RECOVERY_AFTER_DAY)
        boundary.parent.mkdir(parents=True, exist_ok=True)
        boundary.write_bytes(b"already-published")
        return evidence


class TestDeribitPhaseIRecovery(EnvCase):
    def test_reconstructs_missing_post_backfill_evidence_from_durable_checkpoint_delta(self) -> None:
        config = load_deribit_config()
        payload = {"preflight": {"checkpoint": {"download_ranges": 2518}}}
        staged = [Path(f"/tmp/run-{index}.parquet") for index in range(SOURCE_STAGING_FILES)]
        with patch("collectors.deribit_phase_i_recovery._checkpoint_snapshot") as snapshot:
            snapshot.return_value = {"download_ranges": 12518, "missing_output_ranges": 0}
            recovered = _verified_backfill(config, payload, staging_files=staged)

        self.assertEqual(recovered["status"], "ok")
        self.assertEqual(recovered["tasks_succeeded"], 10000)
        self.assertEqual(recovered["files_written"], SOURCE_STAGING_FILES)

    def test_recovery_never_downloads_and_resumes_after_fixed_boundary(self) -> None:
        config = load_deribit_config()
        evidence = self.seed_interrupted_cycle(config)
        compact_result = {
            "status": "ok",
            "conflict_groups": 0,
            "days_compacted": 61,
            "days_discovered": 1061,
            "staging_files": 1,
            "outputs": [],
        }
        with patch("collectors.deribit_phase_i_recovery.DeribitCompactor") as compactor, patch(
            "collectors.deribit_phase_i_recovery.DeribitValidator"
        ) as validator, patch("collectors.deribit_phase_i_recovery.DeribitContractsRepair") as contracts_repair, patch(
            "collectors.deribit_phase_i_recovery.DeribitRepairPlanner"
        ) as repair, patch("collectors.deribit_phase_i_recovery.DeribitCleanup") as cleanup:
            compactor.return_value._canonical_path.return_value = DeribitCompactor(config)._canonical_path(RECOVERY_AFTER_DAY)
            def compact_remaining(**kwargs):
                for index in range(61):
                    kwargs["on_day_compacted"](
                        {
                            "day": "2026-04-10",
                            "progress": index + 1,
                            "days_planned": 61,
                            "output": {},
                            "conflict_groups": 0,
                            "conflict_report": None,
                        }
                    )
                return compact_result

            compactor.return_value.run.side_effect = compact_remaining
            validator.return_value.run.return_value = {"status": "ok"}
            contracts_repair.return_value.run.return_value = {"status": "ok"}
            repair.return_value.run.return_value = {"status": "ok"}
            cleanup.return_value.run.return_value = {"status": "ok"}
            self.assertEqual(run_recovery(config=config), 0)

        kwargs = compactor.return_value.run.call_args.kwargs
        self.assertEqual(kwargs["after_day"], RECOVERY_AFTER_DAY)
        self.assertTrue(callable(kwargs["on_day_compacted"]))
        payload = json.loads(evidence.read_text())
        self.assertEqual(payload["status"], "ok")
        self.assertTrue(payload["recovery"]["no_download"])
        self.assertEqual(payload["compaction"]["total_days_compacted"], 1061)
        state = json.loads(_recovery_state_path(config).read_text())
        self.assertEqual(state["status"], "ok")

    def test_recovery_rejects_arguments(self) -> None:
        with self.assertRaises(SystemExit):
            main(["--scope", "full"])


if __name__ == "__main__":
    unittest.main()
