#!/usr/bin/env bash
# Launch the single reviewed Phase 7 offline candidate-tape build.  The
# container command, approval variable, resource profile, and input release
# checks are fixed in source; this launcher accepts no scope/date/task knobs.
set -euo pipefail

if [[ "$#" -ne 0 ]]; then
  echo "usage: $0" >&2
  exit 64
fi

hmd_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
hmd_env="/srv/primus/historical-market-data/deploy/compose.env"
hmd_service="phase-7-deribit-options-snapshot-5m"
hmd_image="primus-historical-market-data:phase-7-$(git -C "$hmd_root" rev-parse --short=12 HEAD)"
hmd_min_free_kib=$((32 * 1024 * 1024))

if [[ ! -r "$hmd_env" ]]; then
  echo "protected Phase 7 Compose environment is unavailable" >&2
  exit 66
fi
if ! sudo -n docker image inspect "$hmd_image" >/dev/null; then
  echo "required reviewed Phase 7 image is unavailable: $hmd_image" >&2
  exit 69
fi

hmd_runtime_root="$(awk -F= '$1 == "PRIMUS_HMD_RUNTIME_ROOT" { print substr($0, index($0, "=") + 1); exit }' "$hmd_env")"
if [[ ! "$hmd_runtime_root" = /* ]] || [[ ! -d "$hmd_runtime_root/storage" ]]; then
  echo "protected Phase 7 runtime storage is unavailable" >&2
  exit 67
fi
hmd_free_kib="$(df -Pk "$hmd_runtime_root/storage" | awk 'NR == 2 { print $4 }')"
if [[ ! "$hmd_free_kib" =~ ^[0-9]+$ ]] || (( hmd_free_kib < hmd_min_free_kib )); then
  echo "Phase 7 requires at least 32 GiB free on the data filesystem before it starts" >&2
  exit 70
fi

# Scope the conflict query to this project only; do not inspect unrelated
# applications on the shared host.  Phase 7 is the sole project heavy job.
hmd_running="$(sudo -n docker ps --filter 'name=primus-historical-market-data-phase-' --format '{{.Names}}')"
if [[ -n "$hmd_running" ]]; then
  echo "another Primus historical Phase service is already running" >&2
  exit 75
fi
hmd_deribit_running="$(sudo -n docker ps --filter 'name=primus-historical-market-data-deribit-option-' --format '{{.Names}}')"
if [[ -n "$hmd_deribit_running" ]]; then
  echo "another Primus Deribit service is already running" >&2
  exit 75
fi

exec sudo -n env \
  PRIMUS_HMD_IMAGE_REF="$hmd_image" \
  PRIMUS_HMD_PHASE_7_DERIBIT_SNAPSHOT_APPROVED=approved \
  docker compose \
  --project-directory "$hmd_root" \
  --env-file "$hmd_env" \
  -f "$hmd_root/docker-compose.yml" \
  up -d --no-deps "$hmd_service"
