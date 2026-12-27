"""Exact approved590s Q recovery; original evidence read-only."""
import datetime as dt
import json
import os
from pathlib import Path
import resource
import signal
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.reference_q_recovery import run


def main():
    output, prior = Path('/output'), Path('/prior')
    registration = json.loads((output/'registration.json').read_text())
    deadline = float(os.environ['HMD_Q_RESUME_STARTED'])+590
    resource.setrlimit(resource.RLIMIT_CPU, (220, 222))
    resource.setrlimit(resource.RLIMIT_FSIZE, (32*1024**2, 32*1024**2))
    def stop(*_):
        raise TimeoutError('Q recovery finite CPU/wall cap')
    signal.signal(signal.SIGALRM, stop); signal.signal(signal.SIGXCPU, stop)
    signal.alarm(max(1, int(deadline-time.time())))
    def guard():
        if time.time() >= deadline-10:
            raise TimeoutError('Q recovery final10s reserve')
        if (sha('/canonical/release_manifest.json') != registration['manifest_sha256']
                or sha('/volume-policy.json') != registration['volume_policy_sha256']
                or sha('/volume-identity.json') != registration['volume_identity_sha256']
                or os.stat(output).st_dev != registration['output_device']):
            raise RuntimeError('Q recovery authority/volume drift')
        if not monitor_health(Path('/monitor/discord_monitor.json'), time.time())['healthy']:
            raise RuntimeError('Q recovery fresh passing monitor required')
        for path, floor in ((output, 305*1024**3), (Path('/local-check'), 105*1024**3)):
            st = os.statvfs(path)
            if st.f_bavail*st.f_frsize < floor or st.f_favail < 100000:
                raise RuntimeError('Q recovery disk/inode floor')
        # Count retained originals+recovery once per inode, including old spend.
        seen, size = set(), 0
        for path in prior.rglob('*'):
            if not path.is_file():
                continue
            st = path.stat(); key = (st.st_dev, st.st_ino)
            if key not in seen:
                size += st.st_size; seen.add(key)
        if size > 224*1024**2:
            raise RuntimeError('Q cumulative output reserve exhausted')
    guard()
    for name, expected in registration['prior_pins'].items():
        if sha(prior/name) != expected:
            raise RuntimeError('prior Q receipt changed')
    atomic_json(output/'started.json', dict(started_at=dt.datetime.now(dt.timezone.utc).isoformat(),
        deadline_epoch=deadline, prior_output_bytes=registration['prior_output_bytes']))
    result = run(output, registration, guard)
    result['prior_evidence_unchanged'] = all(sha(prior/n) == h for n, h in registration['prior_pins'].items())
    result['manifest_unchanged'] = sha('/canonical/release_manifest.json') == registration['manifest_sha256']
    atomic_json(output/'result.json', result)
    signal.alarm(0)
    raise SystemExit(0 if result['status']=='FINITE_CAPTURE_COMPLETE_WITH_EXPLICIT_SCOPE_LIMITS'
                     and result['prior_evidence_unchanged'] and result['manifest_unchanged'] else 1)


if __name__ == '__main__':
    main()
