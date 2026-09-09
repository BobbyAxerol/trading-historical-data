from __future__ import annotations

import subprocess
import unittest
from unittest.mock import patch

from collectors.deribit_phase_h_pilot import PILOT_SYMBOLS, _steps, main


class TestDeribitPhaseHPilot(unittest.TestCase):
    def test_fixed_workflow_is_pilot_only(self) -> None:
        self.assertEqual(len(PILOT_SYMBOLS), 18)
        steps = _steps()
        self.assertEqual(steps[0][0], "phase_0_init")
        self.assertEqual(steps[-1][0], "phase_5_final_validate")
        self.assertIn("--allow-blocked-pilot", steps[3][1])
        self.assertIn("--max-tasks", steps[3][1])
        self.assertIn("18", steps[3][1])
        self.assertFalse(any("sync-once" in arguments for _, arguments in steps))
        self.assertFalse(any("build-snapshot" in arguments for _, arguments in steps))

    def test_runner_stops_on_first_failed_step(self) -> None:
        results = [subprocess.CompletedProcess([], 0), subprocess.CompletedProcess([], 2)]
        with patch("collectors.deribit_phase_h_pilot.subprocess.run", side_effect=results) as run:
            self.assertEqual(main([]), 2)
        self.assertEqual(run.call_count, 2)

    def test_runner_rejects_arguments(self) -> None:
        with self.assertRaises(SystemExit):
            main(["--phase-6"])


if __name__ == "__main__":
    unittest.main()
