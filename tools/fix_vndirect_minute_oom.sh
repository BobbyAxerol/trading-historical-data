#!/usr/bin/env bash
# Owner-approved, fixed-service repair. No bulk ingestion or release mutation.
set -euo pipefail
[[ "$#" == 0 && "${PRIMUS_HMD_VNDIRECT_OOM_FIX_APPROVED:-}" == approved ]] || { echo 'fixed repair approval required' >&2; exit 64; }
hmd_repo="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$hmd_repo"
[[ "$hmd_repo" == /srv/primus/src/historical-market-data ]] || exit 64
hmd_base=primus-historical-market-data:maintenance-20261012
[[ "$(sudo -n docker image inspect --format '{{.Id}}' "$hmd_base")" == sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45 ]] || { echo 'unreviewed base image' >&2; exit 65; }
/usr/bin/python3 -B - <<'PY'
import hashlib, json, shutil
from pathlib import Path
from datetime import datetime, timezone
root = Path('/srv/primus/historical-market-data')
monitor = json.loads((root/'state/monitoring/discord_monitor.json').read_text())
assert monitor['status'] == 'pass'
assert (datetime.now(timezone.utc)-datetime.fromisoformat(monitor['updated_at'].replace('Z','+00:00'))).total_seconds() < 180
assert set(monitor.get('blocked_checks', [])) <= {'expected_heartbeats'}
assert shutil.disk_usage(root).free > 105 * 1024**3
registry = json.loads((root/'state/bootstrap/monitoring.json').read_text())
assert 'vn30f1m_vndirect_1m' in registry['active_heartbeat_datasets']
assert hashlib.sha256((root/'storage/_primus_metadata/release_manifest.json').read_bytes()).hexdigest() == '7227a1b09fb53a0ef6599afe5c9a8f82d643e748491b1b42d87d8b36de330ac1'
print('Fixed-service preflight PASS; stale VN heartbeat recorded, not bypassed globally.')
PY
hmd_image=primus-historical-market-data:vn30-tail-oom-fix-20261107
tar -cf - docker/Dockerfile.vn30-tail-fix collectors/providers/vndirect_dchart_derivatives.py \
  collectors/vn_derivatives/vndirect.py collectors/vn_derivatives/minute_checkpoint.py \
  tests/test_vndirect_dchart_phase1.py tests/test_vndirect_minute_checkpoint.py \
  tests/test_phase_e_compose_contract.py docker-compose.yml configs/primus_hmd_phase_e.yml | \
  sudo -n docker build --pull=false --network none -f docker/Dockerfile.vn30-tail-fix -t "$hmd_image" -
hmd_id="$(sudo -n docker image inspect --format '{{.Id}}' "$hmd_image")"
timeout 120 sudo -n docker run --rm --pull never --network none --read-only --cap-drop ALL \
  --pids-limit 128 --cpus 1 --memory 768m --memory-swap 768m \
  --tmpfs /tmp:rw,noexec,nosuid,size=256m --entrypoint python "$hmd_id" -B -m unittest \
  tests.test_vndirect_dchart_phase1 tests.test_vndirect_minute_checkpoint tests.test_phase_e_compose_contract
# No downtime until source tests have passed. Preserve all old raw/window data.
sudo -n docker stop --time 15 primus-historical-market-data-vn30f1m-vndirect-1m-1
timeout 120 sudo -n docker run --rm --pull never --network none --read-only --cap-drop ALL \
  --user 1000:1000 --pids-limit 128 --cpus 1 --memory 2g --memory-swap 2g \
  --tmpfs /tmp:rw,noexec,nosuid,size=32m \
  --mount type=bind,src=/srv/primus/historical-market-data/state,dst=/app/state \
  -e STATE_ROOT=/app/state -e PRIMUS_HMD_VNDIRECT_OOM_FIX_APPROVED=approved \
  --entrypoint python "$hmd_id" -B -m collectors.vn_derivatives.minute_checkpoint --compact-approved
sudo -n env PRIMUS_HMD_IMAGE_REF="$hmd_id" PRIMUS_HMD_STAGED_VN30F1M_VNDIRECT_1M_APPROVED=approved \
  docker compose --project-directory "$hmd_repo" \
  --env-file /srv/primus/historical-market-data/deploy/compose.env \
  -f "$hmd_repo/docker-compose.yml" up -d --no-build --pull never --no-deps --force-recreate vn30f1m-vndirect-1m
echo "Patched only vn30f1m-vndirect-1m; image=$hmd_id. Verify fresh cycles/RSS/monitor before declaring health."
