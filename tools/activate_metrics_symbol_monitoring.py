"""Scoped, offline registry cutover after both metrics first cycles pass."""
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from collectors.production_preflight import (
    _load_policy, POLICY_PATH, _runtime_paths, set_active_heartbeat_datasets,
    record_monitoring_evidence,
)


def main():
    if os.getenv("PRIMUS_HMD_METRICS_SYMBOL_MONITORING_APPROVED") != "approved":
        raise SystemExit("missing scoped metrics-monitoring approval")
    policy = _load_policy(POLICY_PATH)
    root = _runtime_paths(policy)["root"]
    names = ["crypto_binance_futures_metrics_5m_" + s for s in ("BTCUSDT", "ETHUSDT")]
    for name in names:
        heartbeat = json.loads((root / "state/heartbeats" / (name + ".json")).read_text())
        age = (datetime.now(timezone.utc) - datetime.fromisoformat(heartbeat["updated_at"])).total_seconds()
        if heartbeat["service"] != name or heartbeat["status"] not in {"ok", "sleeping", "success"} or age > 600:
            raise SystemExit("metrics first cycle has not passed: " + name)
    previous = json.loads((root / "state/bootstrap/monitoring.json").read_text())
    active = [name for name in previous["active_heartbeat_datasets"] if name != "crypto_binance_futures_metrics_5m"]
    wanted = sorted(set(active + names))
    if sorted(previous["active_heartbeat_datasets"]) != wanted:
        previous = set_active_heartbeat_datasets(policy, wanted)
        print("Registered independent BTC/ETH metrics heartbeats; all other active services preserved.")
        print("After the next monitor cycle, rerun this command to record checked monitoring evidence.")
        return
    monitor = json.loads((root / "state/monitoring/discord_monitor.json").read_text())
    observed = datetime.fromisoformat(monitor["updated_at"].replace("Z", "+00:00"))
    cutover = datetime.fromisoformat(previous["observed_at"].replace("Z", "+00:00"))
    if observed <= cutover:
        raise SystemExit("waiting for the first monitor cycle after metrics registry cutover")
    record_monitoring_evidence(policy)
    print("Registered independent BTC/ETH metrics heartbeats; all other active services preserved.")
    print("Recorded fresh, checked monitoring evidence; no health gate was bypassed.")


if __name__ == "__main__":
    main()
