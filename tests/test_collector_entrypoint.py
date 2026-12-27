from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from collectors.production_preflight import REPO_ROOT


ENTRYPOINT = REPO_ROOT / "docker" / "entrypoint.sh"
STAGED_TAIL_COMMANDS = {
    "PRIMUS_HMD_STAGED_CRYPTO_1M_APPROVED": [
        "python",
        "-m",
        "collectors.crypto_1m",
        "--mode",
        "live",
        "--symbols",
        "BTCUSDT",
    ],
    "PRIMUS_HMD_STAGED_BINANCE_USDM_QUARTERLY_1M_APPROVED": [
        "python",
        "-m",
        "collectors.binance_usdm_quarterly_1m",
        "--mode",
        "live",
        "--pairs",
        "BTCUSDT",
        "--symbols",
        "BTCUSDT_260925",
        "--no-archive-discovery",
        "--no-monthly",
        "--no-daily",
        "--sleep",
        "21600",
    ],
    "PRIMUS_HMD_STAGED_BINANCE_SPOT_1M_APPROVED": [
        "python",
        "-m",
        "collectors.binance_spot_1m",
        "--mode",
        "live",
        "--symbols",
        "BTCUSDT",
        "--no-monthly",
        "--no-daily",
        "--no-validate",
        "--sleep",
        "75",
    ],
    "PRIMUS_HMD_STAGED_BINANCE_ORDERBOOK_SNAPSHOT_1H_APPROVED": [
        "python",
        "-m",
        "collectors.binance_orderbook_snapshot_1h",
        "--mode",
        "live",
        "--symbols",
        "BTCUSDT",
        "--lookback-days",
        "2500",
        "--no-vision",
        "--no-validate",
        "--sleep",
        "3600",
    ],
    "PRIMUS_HMD_STAGED_BINANCE_FUTURES_METRICS_5M_APPROVED": [
        "python",
        "-m",
        "collectors.binance_futures_metrics_5m",
        "--mode",
        "live",
        "--symbols",
        "BTCUSDT",
        "--no-legacy",
        "--no-vision",
        "--rest-tail-days",
        "29",
        "--rest-overlap-hours",
        "24",
        "--no-validate",
        "--sleep",
        "300",
    ],
    "PRIMUS_HMD_STAGED_VN_DAILY_APPROVED": [
        "python",
        "-m",
        "collectors.vn_daily",
        "--mode",
        "live",
        "--symbols",
        "FPT",
        "--schedule",
        "16:30",
        "--skip-derived",
    ],
    "PRIMUS_HMD_STAGED_VN30F1M_VNDIRECT_APPROVED": [
        "python",
        "-m",
        "collectors.vn_derivatives",
        "sync-vndirect",
        "--resolution",
        "1d",
        "--mode",
        "live",
        "--schedule",
        "16:30",
        "--overlap-days",
        "14",
    ],
}
STAGED_CRYPTO_COMMAND = STAGED_TAIL_COMMANDS["PRIMUS_HMD_STAGED_CRYPTO_1M_APPROVED"]
PHASE_D_APPROVAL = "PRIMUS_HMD_PHASE_D_BINANCE_USDM_PERPETUAL_1M_APPROVED"
PHASE_D_COMMAND = [
    "python",
    "-m",
    "collectors.binance_usdm_perpetual_1m",
    "--mode",
    "once",
    "--symbols",
    "BTCUSDT",
    "--start-month",
    "2020-01",
    "--daily-bridge-days",
    "35",
    "--rest-bridge-days",
    "35",
    "--rest-window-minutes",
    "10080",
]
PHASE_D_SPOT_APPROVAL = "PRIMUS_HMD_PHASE_D_BINANCE_SPOT_1M_APPROVED"
PHASE_D_SPOT_COMMAND = [
    "python",
    "-m",
    "collectors.binance_spot_1m",
    "--mode",
    "once",
    "--symbols",
    "BTCUSDT",
    "--backfill-start",
    "2018-01-01",
    "--max-workers",
    "1",
    "--repair-gaps",
]
PHASE_D_VNDIRECT_APPROVAL = "PRIMUS_HMD_PHASE_D_VN30F1M_VNDIRECT_DAILY_APPROVED"
PHASE_D_VNDIRECT_COMMAND = [
    "python",
    "-m",
    "collectors.vn_derivatives",
    "sync-vndirect",
    "--resolution",
    "1d",
    "--mode",
    "once",
    "--start",
    "2017-08-10",
    "--overlap-days",
    "14",
    "--audit-phase-d",
    "--json",
]
PHASE_D_METRICS_APPROVAL = "PRIMUS_HMD_PHASE_D_BINANCE_FUTURES_METRICS_5M_APPROVED"
PHASE_D_METRICS_COMMAND = [
    "python",
    "-m",
    "collectors.binance_futures_metrics_5m",
    "--mode",
    "once",
    "--symbols",
    "BTCUSDT",
    "--start-date",
    "2020-01-01",
    "--max-workers",
    "2",
    "--no-legacy",
    "--rest-tail-days",
    "7",
    "--rest-overlap-hours",
    "24",
    "--audit-phase-d",
]
PHASE_D_QUARTERLY_APPROVAL = "PRIMUS_HMD_PHASE_D_BINANCE_USDM_QUARTERLY_1M_APPROVED"
PHASE_D_QUARTERLY_COMMAND = [
    "python",
    "-m",
    "collectors.binance_usdm_quarterly_1m",
    "--mode",
    "once",
    "--pairs",
    "BTCUSDT",
    "--start-month",
    "2021-02",
    "--rest-bridge-days",
    "7",
    "--repair-gaps",
    "--max-gap-minutes",
    "5",
    "--audit-phase-d",
]
PHASE_E_COMMANDS = {
    "PRIMUS_HMD_PHASE_E_BINANCE_USDM_CORE_PERPETUAL_1M_APPROVED": [
        "python", "-m", "collectors.binance_usdm_perpetual_1m", "--mode", "once",
        "--symbols", "ETHUSDT,SOLUSDT,BNBUSDT,DOGEUSDT", "--start-month", "2020-01",
        "--daily-bridge-days", "35", "--rest-bridge-days", "35", "--rest-window-minutes",
        "10080", "--phase-label", "e", "--allow-later-start",
    ],
    "PRIMUS_HMD_PHASE_E_BINANCE_DAILY_MATRIX_APPROVED": [
        "python", "-m", "collectors.binance_daily_matrix", "--mode", "once",
        "--backfill-start", "2020-01-01", "--top-n", "400", "--overlap-days", "5",
        "--min-history-days", "365", "--phase-e-audit",
    ],
    "PRIMUS_HMD_PHASE_E_BINANCE_ORDERBOOK_HISTORY_1H_APPROVED": [
        "python", "-m", "collectors.binance_orderbook_snapshot_1h", "--mode", "once",
        "--symbols", "BTCUSDT,BTCUSDT_260925,BTCUSDT_261225", "--lookback-days", "2500",
        "--phase-e-audit", "--fail-on-symbol-error",
    ],
    "PRIMUS_HMD_PHASE_E_VN_DAILY_UNIVERSE_1D_APPROVED": [
        "python", "-m", "collectors.vn_daily", "--mode", "once", "--configured-universe",
        "--backfill-start", "2016-01-01", "--force-history", "--resume-success-after", "2026-08-14T05:25:00+00:00",
        "--audit-phase-e", "--fail-on-symbol-error",
    ],
    "PRIMUS_HMD_PHASE_E_VN_DAILY_MATRIX_REBUILD_APPROVED": [
        "python", "-m", "collectors.vn_daily_matrix",
    ],
    "PRIMUS_HMD_PHASE_E_VN30F1M_VNDIRECT_1M_APPROVED": [
        "python", "-m", "collectors.vn_derivatives", "sync-vndirect", "--resolution", "1m",
        "--mode", "once", "--start", "2017-08-10", "--window-days", "31",
        "--min-window-days", "7", "--require-source-proof", "--audit-phase-e", "--json",
    ],
    "PRIMUS_HMD_PHASE_E_VN30_CONTRACT_SOURCE_PROBE_APPROVED": [
        "python", "-m", "collectors.vn_derivatives", "probe", "--version", "v1", "--contracts",
        "VN30F1709,VN30F2406,VN30F2508,VN30F2608", "--providers", "kbs,dnse", "--window-days", "30", "--json",
    ],
}
PHASE_E_TAIL_COMMANDS = {
    "PRIMUS_HMD_STAGED_CRYPTO_CORE_1M_APPROVED": [
        "python", "-m", "collectors.crypto_1m", "--mode", "live", "--symbols", "ETHUSDT,SOLUSDT,BNBUSDT,DOGEUSDT",
    ],
    "PRIMUS_HMD_STAGED_BINANCE_USDM_QUARTERLY_NEXT_1M_APPROVED": [
        "python", "-m", "collectors.binance_usdm_quarterly_1m", "--mode", "live", "--pairs", "BTCUSDT", "--symbols", "BTCUSDT_261225",
        "--no-archive-discovery", "--no-monthly", "--no-daily", "--sleep", "21600",
    ],
    "PRIMUS_HMD_STAGED_BINANCE_ORDERBOOK_EXPANDED_1H_APPROVED": [
        "python", "-m", "collectors.binance_orderbook_snapshot_1h", "--mode", "live", "--symbols", "BTCUSDT,BTCUSDT_260925,BTCUSDT_261225",
        "--lookback-days", "2500", "--no-vision", "--no-validate", "--sleep", "3600",
    ],
    "PRIMUS_HMD_STAGED_VN30F1M_VNDIRECT_1M_APPROVED": [
        "python", "-m", "collectors.vn_derivatives", "sync-vndirect", "--resolution", "1m", "--mode", "live",
        "--overlap-minutes", "10", "--sleep", "60",
    ],
}
PHASE_F_COMMANDS = {
    "PRIMUS_HMD_PHASE_F_VN30F1M_DNSE_PROBE_APPROVED": [
        "python", "-m", "collectors.vn30f1m_dnse_phase_f", "--mode", "probe", "--symbols", "VN30F1M",
        "--probe-start", "2025-01-06", "--probe-end", "2025-01-10", "--json",
    ],
    "PRIMUS_HMD_PHASE_F_VN30F1M_DNSE_BACKFILL_APPROVED": [
        "python", "-m", "collectors.vn30f1m_dnse_phase_f", "--mode", "backfill", "--symbols", "VN30F1M",
        "--backfill-start", "2025-01-01", "--backfill-end", "2026-08-18", "--window-days", "5",
        "--require-probe", "--audit-phase-f", "--json",
    ],
    "PRIMUS_HMD_PHASE_F_VN30F1M_CSV_BRIDGE_APPROVED": [
        "python", "-m", "collectors.vn30f1m_csv_bridge_phase_f", "--base-raw-path", "/input/vn30f1m_raw_1m.csv",
        "--extended-raw-path", "/input/vn30f1m_raw_1m_from_2024.csv", "--adjusted-path", "/input/vn30f1m_1m.csv",
        "--start", "2018-01-02", "--end", "2026-08-18", "--json",
    ],
}
PHASE_H_APPROVAL = "PRIMUS_HMD_PHASE_H_DERIBIT_OPTIONS_PILOT_APPROVED"
PHASE_H_COMMAND = ["python", "-m", "collectors.deribit_phase_h_pilot"]
PHASE_I_COMMANDS = {
    "PRIMUS_HMD_PHASE_I_DERIBIT_OPTIONS_2022_APPROVED": [
        "python", "-m", "collectors.deribit_phase_i_cycle", "--scope", "2022",
    ],
    "PRIMUS_HMD_PHASE_I_DERIBIT_OPTIONS_FULL_APPROVED": [
        "python", "-m", "collectors.deribit_phase_i_cycle", "--scope", "full",
    ],
}
PHASE_I_RECOVERY_APPROVAL = "PRIMUS_HMD_PHASE_I_DERIBIT_RECOVERY_APPROVED"
PHASE_I_RECOVERY_COMMAND = ["python", "-m", "collectors.deribit_phase_i_recovery"]
PHASE_7_APPROVAL = "PRIMUS_HMD_PHASE_7_DERIBIT_SNAPSHOT_APPROVED"
PHASE_7_COMMAND = ["python", "-m", "collectors.deribit_phase_7_snapshot"]


class TestCollectorEntrypoint(unittest.TestCase):
    def run_entrypoint(self, *arguments: str, environment: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryDirectory() as tmp:
            fake_python = Path(tmp) / "python"
            fake_python.write_text("#!/bin/sh\nprintf 'fake-python:%s\\n' \"$*\"\n", encoding="utf-8")
            fake_python.chmod(0o755)
            env = dict(os.environ)
            env["PATH"] = f"{tmp}{os.pathsep}{env['PATH']}"
            for name in [
                "PRIMUS_HMD_B0_APPROVED",
                "PRIMUS_HMD_B0_SEED_APPROVED",
                "PRIMUS_HMD_B0_SEED_RUNNER",
                PHASE_D_APPROVAL,
                PHASE_D_SPOT_APPROVAL,
                PHASE_D_VNDIRECT_APPROVAL,
                PHASE_D_METRICS_APPROVAL,
                PHASE_D_QUARTERLY_APPROVAL,
                *STAGED_TAIL_COMMANDS,
                *PHASE_E_COMMANDS,
                *PHASE_E_TAIL_COMMANDS,
                *PHASE_F_COMMANDS,
                PHASE_H_APPROVAL,
                *PHASE_I_COMMANDS,
                PHASE_I_RECOVERY_APPROVAL,
                PHASE_7_APPROVAL,
            ]:
                env.pop(name, None)
            env.update(environment or {})
            return subprocess.run(
                [str(ENTRYPOINT), *arguments],
                check=False,
                capture_output=True,
                text=True,
                env=env,
            )

    def test_legacy_global_approval_cannot_start_a_writer(self) -> None:
        result = self.run_entrypoint(
            *STAGED_CRYPTO_COMMAND,
            environment={"PRIMUS_HMD_B0_APPROVED": "approved"},
        )

        self.assertEqual(result.returncode, 64)
        self.assertIn("no service-scoped staged authorization", result.stderr)

    def test_each_staged_approval_accepts_only_its_exact_tail_command(self) -> None:
        for approval_name, command in STAGED_TAIL_COMMANDS.items():
            with self.subTest(approval_name=approval_name):
                approved = {approval_name: "approved"}
                permitted = self.run_entrypoint(*command, environment=approved)
                self.assertEqual(permitted.returncode, 0)
                self.assertEqual(permitted.stdout, f"fake-python:{' '.join(command[1:])}\n")

                extra_argument = self.run_entrypoint(*command, "--unreviewed", environment=approved)
                self.assertEqual(extra_argument.returncode, 64)

    def test_metrics_tail_rejects_superseded_bounds_and_cadence(self) -> None:
        approval = "PRIMUS_HMD_STAGED_BINANCE_FUTURES_METRICS_5M_APPROVED"
        for flag, superseded in [
            ("--rest-tail-days", "1"),
            ("--rest-overlap-hours", "1"),
            ("--sleep", "21600"),
        ]:
            with self.subTest(flag=flag):
                command = list(STAGED_TAIL_COMMANDS[approval])
                command[command.index(flag) + 1] = superseded
                result = self.run_entrypoint(*command, environment={approval: "approved"})
                self.assertEqual(result.returncode, 64)

    def test_crypto_tail_rejects_missing_symbol_scope(self) -> None:
        approved = {"PRIMUS_HMD_STAGED_CRYPTO_1M_APPROVED": "approved"}

        missing_symbol_scope = self.run_entrypoint(
            "python",
            "-m",
            "collectors.crypto_1m",
            "--mode",
            "live",
            environment=approved,
        )
        self.assertEqual(missing_symbol_scope.returncode, 64)

        wrong_symbol_scope = self.run_entrypoint(
            "python",
            "-m",
            "collectors.crypto_1m",
            "--mode",
            "live",
            "--symbols",
            "ETHUSDT",
            environment=approved,
        )
        self.assertEqual(wrong_symbol_scope.returncode, 64)

        wrong_module = self.run_entrypoint(
            "python",
            "-m",
            "collectors.binance_spot_1m",
            "--mode",
            "live",
            environment=approved,
        )
        self.assertEqual(wrong_module.returncode, 64)

        spot_with_crypto_approval = self.run_entrypoint(
            *STAGED_TAIL_COMMANDS["PRIMUS_HMD_STAGED_BINANCE_SPOT_1M_APPROVED"],
            environment=approved,
        )
        self.assertEqual(spot_with_crypto_approval.returncode, 64)

    def test_bounded_seed_exception_remains_exact(self) -> None:
        approved = {
            "PRIMUS_HMD_B0_SEED_APPROVED": "approved",
            "PRIMUS_HMD_B0_SEED_RUNNER": "bounded-v1",
        }
        permitted = self.run_entrypoint("python", "-m", "collectors.b0_bounded_seed", environment=approved)
        self.assertEqual(permitted.returncode, 0)
        self.assertEqual(permitted.stdout, "fake-python:-m collectors.b0_bounded_seed\n")

        altered = self.run_entrypoint(
            "python",
            "-m",
            "collectors.b0_bounded_seed",
            "--unreviewed",
            environment=approved,
        )
        self.assertEqual(altered.returncode, 64)

    def test_phase_d_approval_accepts_only_its_exact_archive_command(self) -> None:
        permitted = self.run_entrypoint(*PHASE_D_COMMAND, environment={PHASE_D_APPROVAL: "approved"})
        self.assertEqual(permitted.returncode, 0)
        self.assertEqual(permitted.stdout, f"fake-python:{' '.join(PHASE_D_COMMAND[1:])}\n")

        changed_symbol = list(PHASE_D_COMMAND)
        changed_symbol[6] = "ETHUSDT"
        rejected_symbol = self.run_entrypoint(*changed_symbol, environment={PHASE_D_APPROVAL: "approved"})
        self.assertEqual(rejected_symbol.returncode, 64)

        rejected_extra = self.run_entrypoint(*PHASE_D_COMMAND, "--no-validate", environment={PHASE_D_APPROVAL: "approved"})
        self.assertEqual(rejected_extra.returncode, 64)

        staged_only = self.run_entrypoint(*PHASE_D_COMMAND, environment={"PRIMUS_HMD_STAGED_CRYPTO_1M_APPROVED": "approved"})
        self.assertEqual(staged_only.returncode, 64)

    def test_phase_d_spot_approval_accepts_only_its_exact_archive_command(self) -> None:
        permitted = self.run_entrypoint(*PHASE_D_SPOT_COMMAND, environment={PHASE_D_SPOT_APPROVAL: "approved"})
        self.assertEqual(permitted.returncode, 0)
        self.assertEqual(permitted.stdout, f"fake-python:{' '.join(PHASE_D_SPOT_COMMAND[1:])}\n")

        changed_start = list(PHASE_D_SPOT_COMMAND)
        changed_start[8] = "2019-01-01"
        rejected_start = self.run_entrypoint(*changed_start, environment={PHASE_D_SPOT_APPROVAL: "approved"})
        self.assertEqual(rejected_start.returncode, 64)

        wrong_phase_approval = self.run_entrypoint(*PHASE_D_SPOT_COMMAND, environment={PHASE_D_APPROVAL: "approved"})
        self.assertEqual(wrong_phase_approval.returncode, 64)

    def test_phase_d_vndirect_approval_accepts_only_its_exact_history_command(self) -> None:
        permitted = self.run_entrypoint(*PHASE_D_VNDIRECT_COMMAND, environment={PHASE_D_VNDIRECT_APPROVAL: "approved"})
        self.assertEqual(permitted.returncode, 0)
        self.assertEqual(permitted.stdout, f"fake-python:{' '.join(PHASE_D_VNDIRECT_COMMAND[1:])}\n")

        changed_start = list(PHASE_D_VNDIRECT_COMMAND)
        changed_start[9] = "2018-01-01"
        rejected_start = self.run_entrypoint(*changed_start, environment={PHASE_D_VNDIRECT_APPROVAL: "approved"})
        self.assertEqual(rejected_start.returncode, 64)

        wrong_phase_approval = self.run_entrypoint(*PHASE_D_VNDIRECT_COMMAND, environment={PHASE_D_SPOT_APPROVAL: "approved"})
        self.assertEqual(wrong_phase_approval.returncode, 64)

    def test_phase_d_metrics_approval_accepts_only_its_exact_history_command(self) -> None:
        permitted = self.run_entrypoint(*PHASE_D_METRICS_COMMAND, environment={PHASE_D_METRICS_APPROVAL: "approved"})
        self.assertEqual(permitted.returncode, 0)
        self.assertEqual(permitted.stdout, f"fake-python:{' '.join(PHASE_D_METRICS_COMMAND[1:])}\n")

        changed_workers = list(PHASE_D_METRICS_COMMAND)
        changed_workers[10] = "8"
        rejected_workers = self.run_entrypoint(*changed_workers, environment={PHASE_D_METRICS_APPROVAL: "approved"})
        self.assertEqual(rejected_workers.returncode, 64)

        wrong_phase_approval = self.run_entrypoint(*PHASE_D_METRICS_COMMAND, environment={PHASE_D_VNDIRECT_APPROVAL: "approved"})
        self.assertEqual(wrong_phase_approval.returncode, 64)

    def test_phase_d_quarterly_approval_accepts_only_its_exact_history_command(self) -> None:
        permitted = self.run_entrypoint(*PHASE_D_QUARTERLY_COMMAND, environment={PHASE_D_QUARTERLY_APPROVAL: "approved"})
        self.assertEqual(permitted.returncode, 0)
        self.assertEqual(permitted.stdout, f"fake-python:{' '.join(PHASE_D_QUARTERLY_COMMAND[1:])}\n")

        changed_pair = list(PHASE_D_QUARTERLY_COMMAND)
        changed_pair[7] = "ETHUSDT"
        rejected_pair = self.run_entrypoint(*changed_pair, environment={PHASE_D_QUARTERLY_APPROVAL: "approved"})
        self.assertEqual(rejected_pair.returncode, 64)

        wrong_phase_approval = self.run_entrypoint(*PHASE_D_QUARTERLY_COMMAND, environment={PHASE_D_METRICS_APPROVAL: "approved"})
        self.assertEqual(wrong_phase_approval.returncode, 64)

    def test_phase_e_approvals_accept_only_the_reviewed_commands(self) -> None:
        for approval_name, command in PHASE_E_COMMANDS.items():
            with self.subTest(approval_name=approval_name):
                permitted = self.run_entrypoint(*command, environment={approval_name: "approved"})
                self.assertEqual(permitted.returncode, 0)
                self.assertEqual(permitted.stdout, f"fake-python:{' '.join(command[1:])}\n")

                rejected_extra = self.run_entrypoint(*command, "--unreviewed", environment={approval_name: "approved"})
                self.assertEqual(rejected_extra.returncode, 64)

                wrong_approval = self.run_entrypoint(*command, environment={PHASE_D_APPROVAL: "approved"})
                self.assertEqual(wrong_approval.returncode, 64)

    def test_phase_e_tail_approvals_accept_only_the_reviewed_commands(self) -> None:
        for approval_name, command in PHASE_E_TAIL_COMMANDS.items():
            with self.subTest(approval_name=approval_name):
                permitted = self.run_entrypoint(*command, environment={approval_name: "approved"})
                self.assertEqual(permitted.returncode, 0)
                self.assertEqual(permitted.stdout, f"fake-python:{' '.join(command[1:])}\n")

                changed = list(command)
                changed[-1] = "unexpected"
                rejected = self.run_entrypoint(*changed, environment={approval_name: "approved"})
                self.assertEqual(rejected.returncode, 64)

    def test_phase_f_approvals_accept_only_the_reviewed_commands(self) -> None:
        for approval_name, command in PHASE_F_COMMANDS.items():
            with self.subTest(approval_name=approval_name):
                permitted = self.run_entrypoint(*command, environment={approval_name: "approved"})
                self.assertEqual(permitted.returncode, 0)
                self.assertEqual(permitted.stdout, f"fake-python:{' '.join(command[1:])}\n")

                rejected_extra = self.run_entrypoint(*command, "--unreviewed", environment={approval_name: "approved"})
                self.assertEqual(rejected_extra.returncode, 64)

                wrong_approval = self.run_entrypoint(*command, environment={PHASE_D_APPROVAL: "approved"})
                self.assertEqual(wrong_approval.returncode, 64)

    def test_phase_h_approval_accepts_only_the_fixed_deribit_pilot_runner(self) -> None:
        permitted = self.run_entrypoint(*PHASE_H_COMMAND, environment={PHASE_H_APPROVAL: "approved"})
        self.assertEqual(permitted.returncode, 0)
        self.assertEqual(permitted.stdout, "fake-python:-m collectors.deribit_phase_h_pilot\n")

        rejected_extra = self.run_entrypoint(*PHASE_H_COMMAND, "--unreviewed", environment={PHASE_H_APPROVAL: "approved"})
        self.assertEqual(rejected_extra.returncode, 64)

        wrong_approval = self.run_entrypoint(*PHASE_H_COMMAND, environment={PHASE_D_APPROVAL: "approved"})
        self.assertEqual(wrong_approval.returncode, 64)

    def test_phase_i_approvals_accept_only_the_fixed_deribit_cycle_scope(self) -> None:
        for approval_name, command in PHASE_I_COMMANDS.items():
            with self.subTest(approval_name=approval_name):
                permitted = self.run_entrypoint(*command, environment={approval_name: "approved"})
                self.assertEqual(permitted.returncode, 0)
                self.assertEqual(permitted.stdout, f"fake-python:{' '.join(command[1:])}\n")

                rejected_extra = self.run_entrypoint(*command, "--unreviewed", environment={approval_name: "approved"})
                self.assertEqual(rejected_extra.returncode, 64)

                wrong_approval = self.run_entrypoint(*command, environment={PHASE_H_APPROVAL: "approved"})
                self.assertEqual(wrong_approval.returncode, 64)

    def test_phase_i_recovery_accepts_only_its_fixed_no_download_command(self) -> None:
        permitted = self.run_entrypoint(
            *PHASE_I_RECOVERY_COMMAND,
            environment={PHASE_I_RECOVERY_APPROVAL: "approved"},
        )
        self.assertEqual(permitted.returncode, 0)
        self.assertEqual(permitted.stdout, "fake-python:-m collectors.deribit_phase_i_recovery\n")

        rejected_extra = self.run_entrypoint(
            *PHASE_I_RECOVERY_COMMAND,
            "--scope",
            "full",
            environment={PHASE_I_RECOVERY_APPROVAL: "approved"},
        )
        self.assertEqual(rejected_extra.returncode, 64)

        wrong_approval = self.run_entrypoint(
            *PHASE_I_RECOVERY_COMMAND,
            environment={"PRIMUS_HMD_PHASE_I_DERIBIT_OPTIONS_FULL_APPROVED": "approved"},
        )
        self.assertEqual(wrong_approval.returncode, 64)

    def test_phase7_accepts_only_the_fixed_offline_snapshot_runner(self) -> None:
        permitted = self.run_entrypoint(*PHASE_7_COMMAND, environment={PHASE_7_APPROVAL: "approved"})
        self.assertEqual(permitted.returncode, 0)
        self.assertEqual(permitted.stdout, "fake-python:-m collectors.deribit_phase_7_snapshot\n")

        rejected_extra = self.run_entrypoint(
            *PHASE_7_COMMAND,
            "--start",
            "2024-01-01",
            environment={PHASE_7_APPROVAL: "approved"},
        )
        self.assertEqual(rejected_extra.returncode, 64)

        wrong_approval = self.run_entrypoint(*PHASE_7_COMMAND, environment={PHASE_I_RECOVERY_APPROVAL: "approved"})
        self.assertEqual(wrong_approval.returncode, 64)


if __name__ == "__main__":
    unittest.main()
