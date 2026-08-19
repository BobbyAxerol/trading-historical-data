"""Bounded clean-VPS Deribit Phase 0--5 runner.

The Docker entrypoint authorizes this module only through the dedicated Phase H
service.  It deliberately owns a fixed Phase 0 prerequisite plus the fresh
Phase 1--5 workflow and accepts no arguments, so it cannot become a Phase 6
full-history backfill by changing Compose arguments.
"""

from __future__ import annotations

import subprocess
import sys
from typing import Final


PILOT_SYMBOLS: Final[tuple[str, ...]] = (
    "BTC-25JUN21-40000-P",
    "BTC-25JUN21-40000-C",
    "BTC-25JUN21-50000-P",
    "BTC-25JUN21-50000-C",
    "BTC-25JUN21-56000-P",
    "BTC-25JUN21-56000-C",
    "BTC-30SEP22-19000-P",
    "BTC-30SEP22-19000-C",
    "BTC-30SEP22-20000-P",
    "BTC-30SEP22-20000-C",
    "BTC-30SEP22-21000-P",
    "BTC-30SEP22-21000-C",
    "BTC-31MAY24-65000-P",
    "BTC-31MAY24-65000-C",
    "BTC-31MAY24-70000-P",
    "BTC-31MAY24-70000-C",
    "BTC-31MAY24-75000-P",
    "BTC-31MAY24-75000-C",
)


def _steps() -> tuple[tuple[str, tuple[str, ...]], ...]:
    symbols = ",".join(PILOT_SYMBOLS)
    return (
        ("phase_0_init", ("init", "--version", "v1", "--json")),
        (
            "phase_1_probe",
            (
                "probe",
                "--version",
                "v1",
                "--rate-ramp",
                "--max-rps",
                "2",
                "--requests-per-rps",
                "1",
                "--json",
            ),
        ),
        ("phase_2_discover", ("discover", "--version", "v1", "--json")),
        (
            "phase_3_targeted_pilot_backfill",
            (
                "backfill",
                "--version",
                "v1",
                "--symbols",
                symbols,
                "--max-tasks",
                str(len(PILOT_SYMBOLS)),
                "--allow-blocked-pilot",
                "--progress-every",
                "1",
                "--json",
            ),
        ),
        ("phase_4_compact", ("compact", "--version", "v1", "--progress-every", "25", "--json")),
        ("phase_4_repair_contracts", ("repair-contracts", "--version", "v1", "--confirm", "--json")),
        ("phase_4_validate", ("validate", "--version", "v1", "--json")),
        ("phase_4_repair_plan", ("repair", "--version", "v1", "--only-unresolved", "--json")),
        ("phase_5_pilot", ("pilot", "--version", "v1", "--json")),
        ("phase_5_cleanup", ("cleanup", "--version", "v1", "--confirm", "--json")),
        ("phase_5_final_validate", ("validate", "--version", "v1", "--json")),
    )


def main(argv: list[str] | None = None) -> int:
    if argv:
        raise SystemExit("collectors.deribit_phase_h_pilot accepts no arguments")

    for step_name, arguments in _steps():
        print(f"deribit_phase_h_step_start step={step_name}", flush=True)
        completed = subprocess.run(
            [sys.executable, "-m", "collectors.deribit_option_trades", *arguments],
            check=False,
        )
        if completed.returncode:
            print(
                f"deribit_phase_h_step_failed step={step_name} exit_code={completed.returncode}",
                flush=True,
            )
            return completed.returncode
        print(f"deribit_phase_h_step_done step={step_name}", flush=True)
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main(sys.argv[1:]))
