#!/usr/bin/env bash
# Launch one reviewed, bounded Deribit Phase 6 cycle.  It never accepts a task
# count: the image-owned runner fixes each batch at 10,000 checkpointed tasks.
set -euo pipefail

if [[ "$#" -ne 1 ]]; then
  echo "usage: $0 {2022|full}" >&2
  exit 64
fi

case "$1" in
  2022)
    hmd_service="phase-i-deribit-options-cycle-2022"
    hmd_approval="PRIMUS_HMD_PHASE_I_DERIBIT_OPTIONS_2022_APPROVED"
    ;;
  full)
    hmd_service="phase-i-deribit-options-cycle-full"
    hmd_approval="PRIMUS_HMD_PHASE_I_DERIBIT_OPTIONS_FULL_APPROVED"
    ;;
  *)
    echo "unreviewed Phase I Deribit scope: $1" >&2
    exit 64
    ;;
esac

hmd_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
hmd_env="/srv/primus/historical-market-data/deploy/compose.env"
hmd_image="primus-historical-market-data:phase-i-$(git -C "$hmd_root" rev-parse --short=12 HEAD)"
hmd_min_free_kib=$((32 * 1024 * 1024))

if [[ ! -r "$hmd_env" ]]; then
  echo "protected Phase I Compose environment is unavailable" >&2
  exit 66
fi
hmd_runtime_root="$(awk -F= '$1 == "PRIMUS_HMD_RUNTIME_ROOT" { print substr($0, index($0, "=") + 1); exit }' "$hmd_env")"
if [[ ! "$hmd_runtime_root" = /* ]] || [[ ! -d "$hmd_runtime_root/storage" ]]; then
  echo "protected Phase I runtime storage is unavailable" >&2
  exit 67
fi
if ! sudo -n docker image inspect "$hmd_image" >/dev/null; then
  echo "required reviewed Phase I image is unavailable: $hmd_image" >&2
  exit 69
fi

hmd_free_kib="$(df -Pk "$hmd_runtime_root/storage" | awk 'NR == 2 { print $4 }')"
if [[ ! "$hmd_free_kib" =~ ^[0-9]+$ ]] || (( hmd_free_kib < hmd_min_free_kib )); then
  echo "Phase I requires at least 32 GiB free on the data filesystem before it starts" >&2
  exit 70
fi

hmd_running="$(sudo -n docker ps --format '{{.Names}}')"
if [[ "$hmd_running" == *"primus-historical-market-data-phase-d-"* || "$hmd_running" == *"primus-historical-market-data-phase-e-"* || "$hmd_running" == *"primus-historical-market-data-phase-f-"* || "$hmd_running" == *"primus-historical-market-data-phase-g-"* || "$hmd_running" == *"primus-historical-market-data-phase-h-"* || "$hmd_running" == *"primus-historical-market-data-phase-i-"* || "$hmd_running" == *"primus-historical-market-data-deribit-option-"* ]]; then
  echo "another historical Deribit or Phase D--I service is already running" >&2
  exit 75
fi

exec sudo -n env \
  PRIMUS_HMD_IMAGE_REF="$hmd_image" \
  "$hmd_approval=approved" \
  docker compose \
  --project-directory "$hmd_root" \
  --env-file "$hmd_env" \
  -f "$hmd_root/docker-compose.yml" \
  up -d --no-deps "$hmd_service"
