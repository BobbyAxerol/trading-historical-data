"""Read-only H10-A readiness/metadata plan. There is NO publish/run flag."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sys

REPO = Path(__file__).resolve().parents[1]
RUNTIME = Path('/srv/primus/historical-market-data')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--candidate-root', type=Path, default=RUNTIME/'state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1')
    parser.add_argument('--storage-root', type=Path, default=RUNTIME/'storage')
    parser.add_argument('--release-id', default='20261110-native30-v1')
    parser.add_argument('--planned-at', default='2026-11-10T00:00:00Z')
    args = parser.parse_args(argv)
    sys.path.insert(0, str(REPO))
    from collectors.okx.derivative_release import readiness, plan_release
    from storage_manifest import read_release_manifest
    state = readiness(args.candidate_root)
    if state['status'] == 'NOT_READY_BATCH_INCOMPLETE':
        print(json.dumps(state, sort_keys=True))
        return 0
    authority = args.storage_root/'_primus_metadata/release_manifest.json'
    before = hashlib.sha256(authority.read_bytes()).hexdigest()
    plan = plan_release(args.candidate_root, read_release_manifest(args.storage_root),
                        release_id=args.release_id, planned_at=args.planned_at, stream_documents=True)
    if hashlib.sha256(authority.read_bytes()).hexdigest() != before:
        raise ValueError('canonical authority changed; no plan accepted')
    # No large JSON payload on stdout, no generated reports on disk.
    keys = ('status', 'dataset_id', 'files', 'instruments', 'member_days', 'rows', 'part_bytes',
            'metadata_bytes', 'metadata_read_bytes', 'proposed_manifest_sha256', 'limitations',
            'payload_rehashed', 'runtime_writes', 'network_requests', 'shared_release_approved', 'required_R_checks')
    print(json.dumps(dict({k:plan[k] for k in keys}, prior_manifest_sha256=before,
                          source_pins=plan['source_pins']), sort_keys=True))
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(json.dumps(dict(status='BLOCKED', error=f'{type(exc).__name__}: {exc}',
                              shared_release_approved=False)), file=sys.stderr)
        raise SystemExit(2)
