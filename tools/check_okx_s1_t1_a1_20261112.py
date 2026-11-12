"""Read-only exact R4→A1 gate. No run/force/retry or publication mode."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess

from collectors.okx.nonbook_a1_gate import R4_ID, inspect_a1_readiness, observe_r4

RUNTIME = Path('/srv/primus/historical-market-data')


def main():
    argparse.ArgumentParser(description=__doc__).parse_args()
    document = json.loads(subprocess.check_output(
        ['sudo', '-n', 'docker', 'inspect', R4_ID], text=True, timeout=10))[0]
    root = RUNTIME/'state/okx_historical'
    report = inspect_a1_readiness(root/'phase_h06_nonbook/20261112-T1-v1',
        root/'phase_h06_supplement/20261112-S1-v1', observe_r4(document), guard=lambda: None,
        manifest_sha256=hashlib.sha256((RUNTIME/'storage/_primus_metadata/release_manifest.json').read_bytes()).hexdigest(),
        policy_sha256=hashlib.sha256(Path('/etc/primus-hmd-volume/policy.json').read_bytes()).hexdigest())
    print(json.dumps(report, sort_keys=True, indent=2))


if __name__ == '__main__':
    main()
