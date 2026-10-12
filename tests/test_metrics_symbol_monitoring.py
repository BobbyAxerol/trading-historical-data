"""Offline registry cutover must preserve other jobs and record real health."""
import json
import os
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from tools import activate_metrics_symbol_monitoring as monitoring


class MetricsSymbolMonitoringTests(unittest.TestCase):
    def run_cutover(self, *, registered=False, stale_monitor=False, failed_symbol=False):
        root = Path("/tmp/metrics-monitoring-test")
        now = datetime.now(timezone.utc)
        names = ["crypto_binance_futures_metrics_5m_" + s for s in ("BTCUSDT", "ETHUSDT")]
        documents = {}
        for name in names:
            documents[root / "state/heartbeats" / (name + ".json")] = {
                "service": name, "status": "ok", "updated_at": now.isoformat(),
            }
        if failed_symbol:
            documents[root / "state/heartbeats" / (names[0] + ".json")]["status"] = "error"
        documents[root / "state/bootstrap/monitoring.json"] = {
            "active_heartbeat_datasets": ["unrelated"] + (names if registered else ["crypto_binance_futures_metrics_5m"]),
            "observed_at": (now - timedelta(minutes=1)).isoformat(),
        }
        documents[root / "state/monitoring/discord_monitor.json"] = {
            "updated_at": (now - timedelta(minutes=2) if stale_monitor else now).isoformat(),
        }
        with patch.dict(os.environ, {"PRIMUS_HMD_METRICS_SYMBOL_MONITORING_APPROVED": "approved"}), \
                patch.object(monitoring, "_load_policy", return_value={}), \
                patch.object(monitoring, "_runtime_paths", return_value={"root": root}), \
                patch.object(Path, "read_text", autospec=True, side_effect=lambda path: json.dumps(documents[path])), \
                patch.object(monitoring, "set_active_heartbeat_datasets") as register, \
                patch.object(monitoring, "record_monitoring_evidence") as record:
            if stale_monitor or failed_symbol:
                with self.assertRaises(SystemExit):
                    monitoring.main()
            else:
                monitoring.main()
        return register, record, names

    def test_initial_registration_preserves_other_services_without_promoting_evidence(self):
        register, record, names = self.run_cutover()
        self.assertEqual(register.call_args.args[1], sorted(["unrelated", *names]))
        record.assert_not_called()

    def test_second_call_records_checked_evidence_without_resetting_registry(self):
        register, record, _ = self.run_cutover(registered=True)
        register.assert_not_called()
        record.assert_called_once_with({})

    def test_monitor_before_cutover_cannot_promote_evidence(self):
        register, record, _ = self.run_cutover(registered=True, stale_monitor=True)
        register.assert_not_called()
        record.assert_not_called()

    def test_failed_symbol_cannot_register_or_promote(self):
        register, record, _ = self.run_cutover(failed_symbol=True)
        register.assert_not_called()
        record.assert_not_called()


if __name__ == "__main__":
    unittest.main()
