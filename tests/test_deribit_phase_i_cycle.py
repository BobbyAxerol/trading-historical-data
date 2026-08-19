from __future__ import annotations

import subprocess
import unittest
from unittest.mock import patch

from collectors.deribit_phase_i_cycle import MAX_TASKS, _steps, main


class TestDeribitPhaseICycle(unittest.TestCase):
    def test_2022_scope_is_bounded_and_expiry_limited(self) -> None:
        steps = _steps("2022")
        self.assertEqual(MAX_TASKS, 500)
        self.assertEqual(steps[0][0], "phase_6_backfill")
        self.assertIn("--expiry-end", steps[0][1])
        self.assertIn("2022-12-31", steps[0][1])
        self.assertIn("500", steps[0][1])
        self.assertEqual(
            steps[0][1],
            (
                "backfill", "--version", "v1", "--expiry-end", "2022-12-31",
                "--max-tasks", "500", "--progress-every", "25", "--json",
            ),
        )
        self.assertEqual(steps[-1][0], "phase_6_final_validate")
        self.assertFalse(any("snapshot" in argument for _, args in steps for argument in args))

    def test_full_scope_remains_bounded(self) -> None:
        steps = _steps("full")
        self.assertIn("500", steps[0][1])
        self.assertNotIn("--expiry-end", steps[0][1])

    def test_runner_stops_on_first_failed_step(self) -> None:
        results = [subprocess.CompletedProcess([], 0), subprocess.CompletedProcess([], 2)]
        with patch("collectors.deribit_phase_i_cycle.subprocess.run", side_effect=results) as run:
            self.assertEqual(main(["--scope", "2022"]), 2)
        self.assertEqual(run.call_count, 2)

    def test_runner_rejects_unreviewed_arguments(self) -> None:
        with self.assertRaises(SystemExit):
            main(["--max-tasks", "5000"])


if __name__ == "__main__":
    unittest.main()
