#!/usr/bin/env bash
# Launch the one reviewed fresh-VPS Deribit Phase 0--5 pilot workflow.
set -euo pipefail

if [[ "$#" -ne 0 ]]; then
  echo "usage: $0" >&2
  exit 64
fi

hmd_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
hmd_env="/srv/primus/historical-market-data/deploy/compose.env"
hmd_image="primus-historical-market-data:phase-h-$(git -C "$hmd_root" rev-parse --short=12 HEAD)"
hmd_service="phase-h-deribit-options-pilot"

if [[ ! -r "$hmd_env" ]]; then
  echo "protected Phase H Compose environment is unavailable" >&2
  exit 66
fi
if ! sudo -n docker image inspect "$hmd_image" >/dev/null; then
  echo "required reviewed Phase H image is unavailable: $hmd_image" >&2
  exit 69
fi

hmd_running="$(sudo -n docker ps --format '{{.Names}}')"
if [[ "$hmd_running" == *"primus-historical-market-data-phase-d-"* || "$hmd_running" == *"primus-historical-market-data-phase-e-"* || "$hmd_running" == *"primus-historical-market-data-phase-f-"* || "$hmd_running" == *"primus-historical-market-data-phase-g-"* || "$hmd_running" == *"primus-historical-market-data-phase-h-"* || "$hmd_running" == *"primus-historical-market-data-deribit-option-"* ]]; then
  echo "another historical Deribit or Phase D--H service is already running" >&2
  exit 75
fi

exec sudo -n env \
  PRIMUS_HMD_IMAGE_REF="$hmd_image" \
  PRIMUS_HMD_PHASE_H_DERIBIT_OPTIONS_PILOT_APPROVED=approved \
  docker compose \
  --project-directory "$hmd_root" \
  --env-file "$hmd_env" \
  -f "$hmd_root/docker-compose.yml" \
  up -d --no-deps "$hmd_service"
