#!/usr/bin/env bash
# Run exactly one bounded, offline Phase 9 cache request.  This launcher is
# deliberately not a collector: it consumes only the accepted raw release and
# can write only the disposable storage/_cache subtree plus its evidence JSON.
set -euo pipefail

if [[ "$#" -ne 2 ]]; then
  echo "usage: $0 START_UTC_DAY END_UTC_DAY" >&2
  exit 64
fi

if [[ "${PRIMUS_HMD_PHASE_9_DERIBIT_CACHE_APPROVED:-}" != "approved" ]]; then
  echo "Phase 9 cache build requires PRIMUS_HMD_PHASE_9_DERIBIT_CACHE_APPROVED=approved" >&2
  exit 77
fi

hmd_start_day="$1"
hmd_end_day="$2"
for hmd_day in "$hmd_start_day" "$hmd_end_day"; do
  if [[ ! "$hmd_day" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || [[ "$(date -u -d "$hmd_day" +%F 2>/dev/null || true)" != "$hmd_day" ]]; then
    echo "Phase 9 requires ISO UTC dates in YYYY-MM-DD form" >&2
    exit 64
  fi
done

hmd_start_epoch="$(date -u -d "$hmd_start_day" +%s)"
hmd_end_epoch="$(date -u -d "$hmd_end_day" +%s)"
if (( hmd_end_epoch < hmd_start_epoch || (hmd_end_epoch - hmd_start_epoch) / 86400 >= 7 )); then
  echo "Phase 9 accepts an inclusive request of at most 7 UTC days" >&2
  exit 64
fi

hmd_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
hmd_runtime_root="/srv/primus/historical-market-data"
hmd_python="/home/bobby/pool_alpha/.venv/bin/python"
hmd_min_free_kib=$((32 * 1024 * 1024))

if [[ ! -x "$hmd_python" ]]; then
  echo "required reviewed Python environment is unavailable: $hmd_python" >&2
  exit 69
fi
if [[ ! -d "$hmd_runtime_root/storage" || ! -d "$hmd_runtime_root/state" || ! -d "$hmd_runtime_root/logs" ]]; then
  echo "Phase 9 runtime roots are unavailable beneath $hmd_runtime_root" >&2
  exit 67
fi
hmd_free_kib="$(df -Pk "$hmd_runtime_root/storage" | awk 'NR == 2 { print $4 }')"
if [[ ! "$hmd_free_kib" =~ ^[0-9]+$ ]] || (( hmd_free_kib < hmd_min_free_kib )); then
  echo "Phase 9 requires at least 32 GiB free on the data filesystem before it starts" >&2
  exit 70
fi

# Do not contend with an active project writer or compactor.  This is a
# read-mostly cache job, but raw inputs must remain frozen during its run.
hmd_running="$(sudo -n docker ps --filter 'name=primus-historical-market-data-phase-' --format '{{.Names}}')"
hmd_deribit_running="$(sudo -n docker ps --filter 'name=primus-historical-market-data-deribit-option-' --format '{{.Names}}')"
if [[ -n "$hmd_running" || -n "$hmd_deribit_running" ]]; then
  echo "another Primus historical or Deribit service is running; Phase 9 requires frozen inputs" >&2
  exit 75
fi

cd "$hmd_root"
exec env \
  PYTHONDONTWRITEBYTECODE=1 \
  PRIMUS_HMD_SKIP_DOTENV=1 \
  DATA_ROOT="$hmd_runtime_root/storage" \
  STATE_ROOT="$hmd_runtime_root/state" \
  LOG_ROOT="$hmd_runtime_root/logs" \
  CONFIG_ROOT="$hmd_root/configs" \
  "$hmd_python" -m collectors.deribit_option_trades \
  build-snapshot-1m --version v1 --start "$hmd_start_day" --end "$hmd_end_day" --json
