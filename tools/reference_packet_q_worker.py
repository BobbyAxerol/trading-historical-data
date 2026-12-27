"""Frozen finite packet Q worker; never imported by an existing service."""
import datetime as dt
import json
import os
from pathlib import Path
import resource
import shutil
import signal
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.numeric_archive import sha, atomic_json
from collectors.okx.reference_q import LIMITS, run


def main():
    output = Path('/output')
    registration = json.loads((output/'registration.json').read_text())
    started = time.monotonic()
    resource.setrlimit(resource.RLIMIT_CPU, (240, 241))
    resource.setrlimit(resource.RLIMIT_FSIZE, (32*1024**2, 32*1024**2))
    def deadline(*_):
        raise TimeoutError('Q finite900s deadline; no restart')
    signal.signal(signal.SIGALRM, deadline)
    signal.alarm(900)
    identity = Path('/volume-identity.json')
    def guard():
        if time.monotonic()-started >= 890:
            raise TimeoutError('Q reserve final10s for durable result')
        if (sha('/canonical/release_manifest.json') != registration['manifest_sha256']
                or sha('/volume-policy.json') != registration['volume_policy_sha256']
                or sha(identity) != registration['volume_identity_sha256']
                or os.stat(output).st_dev != registration['output_device']):
            raise RuntimeError('Q authority/volume drift')
        if not monitor_health(Path('/monitor/discord_monitor.json'), time.time())['healthy']:
            raise RuntimeError('Q fresh passing monitor required')
        for path, floor in ((output, 305*1024**3), (Path('/local-check'), 105*1024**3)):
            stat = os.statvfs(path)
            if stat.f_bavail*stat.f_frsize < floor or stat.f_favail < 100000:
                raise RuntimeError('Q disk/inode reserve')
        # Reserve32MiB for one bounded page, exact readback/result/temp/log growth.
        size = sum(p.stat().st_size for p in output.rglob('*') if p.is_file())
        if size > LIMITS['output_bytes']-32*1024**2:
            raise RuntimeError('Q aggregate output reserve exhausted')
    guard()
    # Codec startup check, not an installed-reader release or full test rerun.
    import pyarrow
    import duckdb
    atomic_json(output/'started.json', dict(started_at=dt.datetime.now(dt.timezone.utc).isoformat(),
        deadline_epoch=time.time()+900, pyarrow=pyarrow.__version__, duckdb=duckdb.__version__))
    result = run(output, registration, guard)
    result['output_bytes'] = sum(p.stat().st_size for p in output.rglob('*') if p.is_file())
    result['manifest_unchanged'] = sha('/canonical/release_manifest.json') == registration['manifest_sha256']
    atomic_json(output/'result.json', result)
    signal.alarm(0)
    raise SystemExit(0 if result['status'] == 'FINITE_CAPTURE_COMPLETE_WITH_EXPLICIT_SCOPE_LIMITS' else 1)


if __name__ == '__main__':
    main()
