#!/usr/bin/env bash
set -euo pipefail
[[ "$#" == 1 ]] || { echo 'usage: run_data_health_maintenance.sh <reviewed-service>' >&2; exit 64; }
hmd_target="$1"
case "$hmd_target" in
  maintenance-btc-oi) hmd_job=btc_oi; hmd_mode=once ;;
  maintenance-vn30-stitch) hmd_job=vn30_stitch; hmd_mode=once ;;
  maintenance-vn30-stitch-live) hmd_job=vn30_stitch; hmd_mode=live ;;
  maintenance-binance-daily) hmd_job=binance_daily; hmd_mode=once ;;
  maintenance-binance-daily-live) hmd_job=binance_daily; hmd_mode=live ;;
  maintenance-vn-daily) hmd_job=vn_daily; hmd_mode=once ;;
  maintenance-vn-daily-live) hmd_job=vn_daily; hmd_mode=live ;;
  maintenance-native-gap-binance) hmd_job=native_gap_binance; hmd_mode=once ;;
  maintenance-native-gap-vn-coverage) hmd_job=native_gap_vn_coverage; hmd_mode=once ;;
  maintenance-native-gap-vn30-audit) hmd_job=native_gap_vn30_audit; hmd_mode=once ;;
  maintenance-native-gap-metrics-rest) hmd_job=native_gap_metrics_rest; hmd_mode=once ;;
  metrics-symbol-monitoring) hmd_job=existing; hmd_mode=offline ;;
  b0-discord-monitor|binance-futures-metrics-5m|binance-futures-metrics-5m-ethusdt) hmd_job=existing; hmd_mode=live ;;
  *) echo 'unreviewed maintenance service' >&2; exit 64 ;;
esac
hmd_repo="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
hmd_image='primus-historical-market-data:maintenance-20261012'
sudo -n docker image inspect "$hmd_image" >/dev/null
if [[ "$hmd_job" != existing && "$hmd_mode" == live ]]; then
  /home/bobby/pool_alpha/.venv/bin/python -B -c 'import json,sys; from pathlib import Path; p=Path("/srv/primus/historical-market-data/state/maintenance")/(sys.argv[1]+".json"); assert json.loads(p.read_text())["status"]=="pass", "initial maintenance cycle has not passed"' "$hmd_job"
fi
if [[ "$hmd_target" != b0-discord-monitor ]]; then
  PYTHONPATH="$hmd_repo" HISTORICAL_MARKET_DATA_RUNTIME_ROOT=/srv/primus/historical-market-data \
    /home/bobby/pool_alpha/.venv/bin/python -B - "$hmd_job" "$hmd_mode" <<'PY'
import json, sys
from datetime import datetime, timezone
from collectors.production_preflight import _load_policy, POLICY_PATH, _runtime_paths, set_active_heartbeat_datasets
policy = _load_policy(POLICY_PATH)
root = _runtime_paths(policy)["root"]
monitor = json.loads((root / "state/monitoring/discord_monitor.json").read_text())
observed = datetime.fromisoformat(monitor["updated_at"].replace("Z", "+00:00"))
assert (datetime.now(timezone.utc)-observed).total_seconds() < 180, "Discord monitor cycle is stale"
assert monitor["status"] == "pass", "Discord monitor is unhealthy"
assert monitor.get("operational_status") in {"pass", "pass_with_accepted_waivers"}, "operational controls are unhealthy"
job, mode = sys.argv[1:]
if job != "existing" and mode == "live":
    registry = json.loads((root / "state/bootstrap/monitoring.json").read_text())
    active = registry.get("active_heartbeat_datasets", [])
    names = ["maintenance_" + job]
    if job == "vn30_stitch":
        names.append("vn30f1m_vndirect_1m")
    if not set(names).issubset(active):
        set_active_heartbeat_datasets(policy, active + names)
PY
fi
if [[ "$hmd_target" == metrics-symbol-monitoring ]]; then
  exec env HISTORICAL_MARKET_DATA_RUNTIME_ROOT=/srv/primus/historical-market-data \
    PRIMUS_HMD_METRICS_SYMBOL_MONITORING_APPROVED=approved \
    /home/bobby/pool_alpha/.venv/bin/python -B "$hmd_repo/tools/activate_metrics_symbol_monitoring.py"
fi
if [[ "$hmd_mode" == once ]]; then
  [[ -z "$(sudo -n docker ps --filter name=primus-historical-market-data-maintenance- --filter status=running --format '{{.Names}}' | rg -v -- '-live-' || true)" ]] || { echo 'another maintenance one-shot is running' >&2; exit 75; }
fi
if [[ "$hmd_job" == existing ]]; then
  hmd_approval=PRIMUS_HMD_STAGED_BINANCE_FUTURES_METRICS_5M_APPROVED
  if [[ "$hmd_target" == binance-futures-metrics-5m-ethusdt ]]; then
    hmd_approval=PRIMUS_HMD_STAGED_BINANCE_FUTURES_METRICS_5M_ETHUSDT_APPROVED
  fi
elif [[ "$hmd_job" == native_gap_* ]]; then
  hmd_approval="PRIMUS_HMD_NATIVE_GAP_${hmd_job#native_gap_}_APPROVED"
  hmd_approval="${hmd_approval^^}"
else
  hmd_approval="PRIMUS_HMD_MAINTENANCE_${hmd_job^^}_${hmd_mode^^}_APPROVED"
fi
exec sudo -n env "PRIMUS_HMD_IMAGE_REF=$hmd_image" "$hmd_approval=approved" \
  docker compose --project-directory "$hmd_repo" \
  --env-file /srv/primus/historical-market-data/deploy/compose.env \
  -f "$hmd_repo/docker-compose.yml" up -d --no-deps --force-recreate "$hmd_target"
