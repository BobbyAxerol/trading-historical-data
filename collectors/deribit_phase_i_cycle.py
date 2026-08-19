"""Bounded, checkpointed Deribit Phase 6 cycle runner.

The image entrypoint admits only the two fixed scope arguments below.  Each
invocation performs one bounded batch and its durable compaction/validation
cycle; neither variant accepts task counts or arbitrary collector arguments.
"""

from __future__ import annotations

import subprocess
import sys
from typing import Final


MAX_TASKS: Final = 500
SCOPES: Final = ("2022", "full")


def _steps(scope: str) -> tuple[tuple[str, tuple[str, ...]], ...]:
    if scope not in SCOPES:
        raise ValueError(f"unsupported Phase 6 scope: {scope}")
    backfill = [
        "backfill",
        "--version",
        "v1",
        "--max-tasks",
        str(MAX_TASKS),
        "--progress-every",
        "25",
        "--json",
    ]
    if scope == "2022":
        backfill[3:3] = ["--expiry-end", "2022-12-31"]
    return (
        ("phase_6_backfill", tuple(backfill)),
        ("phase_6_compact", ("compact", "--version", "v1", "--progress-every", "25", "--json")),
        ("phase_6_repair_contracts", ("repair-contracts", "--version", "v1", "--confirm", "--json")),
        ("phase_6_validate", ("validate", "--version", "v1", "--json")),
        ("phase_6_cleanup", ("cleanup", "--version", "v1", "--confirm", "--json")),
        ("phase_6_final_validate", ("validate", "--version", "v1", "--json")),
    )


def main(argv: list[str] | None = None) -> int:
    if not argv or len(argv) != 2 or argv[0] != "--scope" or argv[1] not in SCOPES:
        raise SystemExit("usage: collectors.deribit_phase_i_cycle --scope {2022|full}")
    scope = argv[1]
    for step_name, arguments in _steps(scope):
        print(f"deribit_phase_i_step_start scope={scope} step={step_name}", flush=True)
        completed = subprocess.run(
            [sys.executable, "-m", "collectors.deribit_option_trades", *arguments],
            check=False,
        )
        if completed.returncode:
            print(
                f"deribit_phase_i_step_failed scope={scope} step={step_name} exit_code={completed.returncode}",
                flush=True,
            )
            return completed.returncode
        print(f"deribit_phase_i_step_done scope={scope} step={step_name}", flush=True)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main(sys.argv[1:]))
