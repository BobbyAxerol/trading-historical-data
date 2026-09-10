#!/usr/bin/env bash
# Run the exact, read-only Phase 10 Deribit operations report once.  It accepts
# no scheduling/backfill parameters and cannot start a Deribit writer.
set -euo pipefail

if [[ "$#" -ne 0 ]]; then
  echo "usage: $0" >&2
  exit 64
fi

if [[ "${PRIMUS_HMD_PHASE_10_DERIBIT_OPERATIONS_APPROVED:-}" != "approved" ]]; then
  echo "Phase 10 report requires PRIMUS_HMD_PHASE_10_DERIBIT_OPERATIONS_APPROVED=approved" >&2
  exit 77
fi

hmd_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
hmd_env="/srv/primus/historical-market-data/deploy/compose.env"
hmd_service="phase-10-deribit-options-report"
hmd_image="primus-historical-market-data:phase-10-$(git -C "$hmd_root" rev-parse --short=12 HEAD)"
hmd_min_free_kib=$((32 * 1024 * 1024))

if [[ ! -r "$hmd_env" ]]; then
  echo "protected Phase 10 Compose environment is unavailable" >&2
  exit 66
fi
if ! sudo -n docker image inspect "$hmd_image" >/dev/null; then
  echo "required reviewed Phase 10 image is unavailable: $hmd_image" >&2
  exit 69
fi

hmd_runtime_root="$(awk -F= '$1 == "PRIMUS_HMD_RUNTIME_ROOT" { print substr($0, index($0, "=") + 1); exit }' "$hmd_env")"
if [[ ! "$hmd_runtime_root" = /* ]] || [[ ! -d "$hmd_runtime_root/storage" ]] || [[ ! -d "$hmd_runtime_root/state" ]] || [[ ! -d "$hmd_runtime_root/logs" ]]; then
  echo "protected Phase 10 runtime roots are unavailable" >&2
  exit 67
fi
hmd_free_kib="$(df -Pk "$hmd_runtime_root/storage" | awk 'NR == 2 { print $4 }')"
if [[ ! "$hmd_free_kib" =~ ^[0-9]+$ ]] || (( hmd_free_kib < hmd_min_free_kib )); then
  echo "Phase 10 requires at least 32 GiB free on the data filesystem before it starts" >&2
  exit 70
fi

# The footer scan can coexist with non-Deribit resident tails, but never with a
# Deribit historical/derived writer that could alter its frozen inputs.
hmd_deribit_running="$(sudo -n docker ps --format '{{.Names}}' | awk '/^primus-historical-market-data-(phase-h-|phase-i-|phase-7-|phase-10-|deribit-option-)/ { print }')"
if [[ -n "$hmd_deribit_running" ]]; then
  echo "another Primus Deribit phase service is already running" >&2
  exit 75
fi

exec sudo -n env \
  COMPOSE_IGNORE_ORPHANS=1 \
  PRIMUS_HMD_IMAGE_REF="$hmd_image" \
  PRIMUS_HMD_PHASE_10_DERIBIT_OPERATIONS_APPROVED=approved \
  docker compose \
  --project-directory "$hmd_root" \
  --env-file "$hmd_env" \
  -f "$hmd_root/docker-compose.yml" \
  up -d --no-deps "$hmd_service"
