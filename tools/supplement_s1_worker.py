"""Immutable S1 worker; dedicated private output, one bounded capture only."""
from contextlib import ExitStack
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import resource
import signal
import time

from collectors.okx.core30 import monitor_health
from collectors.okx.numeric_archive import atomic_json, sha
from collectors.okx.supplement_plan import supplement_plan
from collectors.okx.supplement_s1 import run


def main():
    os.umask(0o027)
    root = Path("/output")
    registration = json.loads((root / "registration.json").read_bytes())
    limits = supplement_plan()["proposed_limits"]
    if registration["limits"] != limits:
        raise RuntimeError("S1 exact source/limit mismatch")
    started = time.monotonic()
    last = 0
    resource.setrlimit(resource.RLIMIT_CPU, (limits["cpu_seconds"], limits["cpu_seconds"] + 1))
    # SQLite stores the per-event revision index, not only tiny reports. A
    # 32MiB file ceiling would kill a correct 259k-row capture; aggregate1GiB
    # remains enforced with a32MiB finalization reserve.
    resource.setrlimit(resource.RLIMIT_FSIZE, (256*1024**2, 256*1024**2))
    def expired(*_):
        raise TimeoutError("S1 absolute one-use deadline; retain checkpoint")
    signal.signal(signal.SIGALRM, expired)
    signal.alarm(max(1, int(registration["deadline_epoch"] - time.time())))
    def guard(force=False):
        nonlocal last
        if time.time() >= registration["deadline_epoch"] - 10:
            raise TimeoutError("S1 wall stop, final10s reserved")
        if not force and time.monotonic() - last < 5:
            return
        if (sha("/canonical/release_manifest.json") != registration["manifest_sha256"]
                or sha("/policy.json") != registration["policy_sha256"]
                or sha("/identity.json") != registration["identity_sha256"]
                or root.stat().st_dev != registration["output_device"]):
            raise RuntimeError("S1 authority/mount drift; no automatic repin")
        if not monitor_health(Path("/monitor/discord_monitor.json"), time.time())["healthy"]:
            raise RuntimeError("S1 fresh passing monitor required")
        for path, gib in ((root, 305), (Path("/local-check"), 105)):
            stat = os.statvfs(path)
            if stat.f_bavail * stat.f_frsize < gib*1024**3 or stat.f_favail < 100000:
                raise RuntimeError("S1 disk/inode reserve")
        total = sum(p.stat().st_size for p in root.rglob("*") if p.is_file())
        if total >= limits["output_bytes"] - 32*1024**2:
            raise RuntimeError("S1 all-output cap with32MiB stop reserve")
        atomic_json(root / "progress.json", dict(status="RUNNING_FINITE_S1", output_bytes=total,
            updated_at=dt.datetime.now(dt.timezone.utc).isoformat(), wall_seconds=time.monotonic()-started))
        last = time.monotonic()
    try:
        guard(force=True)
        with ExitStack() as stack:
            for path in ("/locks/maintenance__single_heavy.lock", *[f"/lease-{n}.lock" for n in range(4)]):
                fd = stack.enter_context(os.fdopen(os.open(path, os.O_RDWR | os.O_NOFOLLOW), "r+"))
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            import pyarrow, duckdb
            atomic_json(root / "started.json", dict(started_at=dt.datetime.now(dt.timezone.utc).isoformat(),
                pyarrow=pyarrow.__version__, duckdb=duckdb.__version__, manifest_sha256=sha("/canonical/release_manifest.json")))
            result = run(root, guard=guard)
            result.update(wall_seconds=time.monotonic()-started,
                process_cpu_seconds=resource.getrusage(resource.RUSAGE_SELF).ru_utime+resource.getrusage(resource.RUSAGE_SELF).ru_stime,
                peak_process_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                manifest_unchanged=sha("/canonical/release_manifest.json") == registration["manifest_sha256"])
            atomic_json(root / "result.json", result)
            atomic_json(root / "progress.json", dict(status=result["status"], attempts=result["attempts"],
                updated_at=dt.datetime.now(dt.timezone.utc).isoformat(), errors=result["errors"]))
            print(json.dumps(result, sort_keys=True), flush=True)
            failed = bool(result["errors"])
    except Exception as exc:
        failure = dict(status="STOPPED_RETAINED_NO_AUTOMATIC_RETRY", error_type=type(exc).__name__,
            reason=str(exc)[:512], wall_seconds=time.monotonic()-started, raw_deleted=0,
            canonical_manifest_sha256=sha("/canonical/release_manifest.json"))
        atomic_json(root / "failure.json", failure)
        atomic_json(root / "progress.json", dict(failure, updated_at=dt.datetime.now(dt.timezone.utc).isoformat()))
        print(json.dumps(failure, sort_keys=True), flush=True)
        failed = True
    signal.alarm(0)
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
