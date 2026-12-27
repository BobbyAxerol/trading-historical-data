"""Exact owner-approved S1, one-use. --plan/--check never launch or fetch."""
import argparse
from contextlib import ExitStack
import datetime as dt
import fcntl
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import zipfile

REPO = Path("/srv/primus/src/historical-market-data")
RUNTIME = Path("/srv/primus/historical-market-data")
OUTPUT = RUNTIME / "state/okx_historical/phase_h06_supplement/20261112-S1-v1"
NAME = "primus-hmd-okx-supplement-s1-20261112-v1"
IMAGE = "sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45"
MANIFEST = "185e9d173ff7c6d411f142ef39bcb108595dcdeef281bcf609d12e362c96064a"
POLICY = "40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9"
IDENTITY = Path("/mnt/primus_market_data_01/primus/historical-market-data/.volume-identity.json")
LEASES = [RUNTIME / "state/okx_historical" / name for name in (
    "phase_h03_numeric30/pilot.lock", "phase_h03_estimate/pilot.lock",
    "phase_h09_raw30/batch.lock", "phase_h02/metadata.lock")]
SOURCES = ["collectors/__init__.py", "collectors/okx/__init__.py",
    *[f"collectors/okx/{name}.py" for name in ("catalog", "client", "numeric_archive", "core30",
        "core_history", "history_storage", "history_ingest", "supplement_plan", "supplement_s1", "lifecycle")],
    "tools/supplement_s1_worker.py", "tools/run_okx_supplement_s1_20261112.py",
    "tools/okx_supplement_reuse_audit.py"]
TESTS = ["tests.test_okx_history_ingest", "tests.test_okx_supplement_plan", "tests.test_okx_supplement_s1",
         "tests.test_okx_core_history", "tests.test_okx_history_storage", "tests.test_okx_lifecycle"]


def main():
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group(required=True)
    for arg in ("plan", "check", "run-approved"):
        group.add_argument("--"+arg, action="store_true")
    args = parser.parse_args()
    sys.path.insert(0, str(REPO))
    from collectors.okx.supplement_plan import supplement_plan
    from collectors.okx.numeric_archive import sha, atomic_json
    from collectors.okx.core30 import monitor_health
    plan = supplement_plan()
    if args.plan:
        print(json.dumps(plan, sort_keys=True, indent=2)); return
    if os.getuid() != 1000 or Path.cwd().resolve() != REPO:
        raise SystemExit("exact Bobby checkout required")
    if subprocess.check_output(["git", "branch", "--show-current"], text=True).strip() != "feat/option-ingestion":
        raise SystemExit("wrong branch")
    if OUTPUT.exists():
        raise SystemExit("S1 already consumed; no second run/reset/retry")
    if sha(RUNTIME / "storage/_primus_metadata/release_manifest.json") != MANIFEST or sha("/etc/primus-hmd-volume/policy.json") != POLICY:
        raise SystemExit("authority/policy drift; no automatic repin")
    guard = json.loads(subprocess.check_output(["sudo", "-n", "python3", "-I", "-B",
        "/etc/primus-hmd-volume/guard.py", "--require-active"], text=True, timeout=20))
    if guard["status"] != "ACTIVE_BINDINGS_VERIFIED" or not monitor_health(RUNTIME / "state/monitoring/discord_monitor.json", time.time())["healthy"]:
        raise SystemExit("fresh health/exact mount required")
    for path, reserve in ((RUNTIME / "storage", 305), (RUNTIME / "logs", 105)):
        stat = os.statvfs(path)
        if stat.f_bavail*stat.f_frsize < reserve*1024**3 or stat.f_favail < 100000:
            raise SystemExit("disk/inode reserve")
    with ExitStack() as stack:
        for path in [RUNTIME / "state/locks/maintenance__single_heavy.lock", *LEASES]:
            handle = stack.enter_context(path.open("r+"))
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    subprocess.run(["sudo", "-n", "docker", "image", "inspect", IMAGE], check=True,
                   stdout=subprocess.DEVNULL, timeout=20)
    facts = dict(name=NAME, output=str(OUTPUT), image=IMAGE, manifest_sha256=MANIFEST,
        policy_sha256=POLICY, identity_sha256=sha(IDENTITY), limits=plan["proposed_limits"], plan=plan)
    if args.check:
        print(json.dumps(dict(facts, status="PREFLIGHT_PASS_NOT_STARTED"), sort_keys=True)); return
    if os.environ.get("PRIMUS_HMD_OKX_S1_20261112_APPROVED") != "approved":
        raise SystemExit("exact S1 owner approval required")
    before = {name: sha(REPO / name) for name in SOURCES}
    test_hashes = {name.replace(".", "/") + ".py": sha(REPO / (name.replace(".", "/") + ".py")) for name in TESTS}
    # Normal build slot. Refusal or failure consumes NO S1 registration/quota.
    test_command = ["/usr/local/bin/primus-build", "--", "/home/bobby/pool_alpha/.venv/bin/python", "-B", "-m", "unittest", *TESTS]
    tests_started = time.monotonic()
    tested = subprocess.run(test_command, text=True, capture_output=True, timeout=120)
    print(tested.stdout, end="")
    print(tested.stderr, end="", file=sys.stderr)
    tested.check_returncode()
    if (before != {name: sha(REPO / name) for name in SOURCES}
            or test_hashes != {name: sha(REPO / name) for name in test_hashes}):
        raise SystemExit("source moved during matching tests")
    os.umask(0o027)
    OUTPUT.mkdir(parents=True, exist_ok=False)
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for name in SOURCES:
            path = REPO / name
            if path.is_symlink() or path.stat().st_size > 1024**2:
                raise RuntimeError("unsafe source")
            archive.writestr(name, path.read_bytes())
    raw = buffer.getvalue()
    with (OUTPUT / "source.zip").open("xb") as handle:
        handle.write(raw); handle.flush(); os.fsync(handle.fileno())
    registration = dict(facts, status="OWNER_APPROVED_ONE_USE_S1", source_sha256=before,
        source_zip_sha256=hashlib.sha256(raw).hexdigest(), output_device=OUTPUT.stat().st_dev,
        registered_at=dt.datetime.now(dt.timezone.utc).isoformat(),
        deadline_epoch=time.time()+plan["proposed_limits"]["wall_seconds"],
        head=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        dirty_source=subprocess.run(["git", "diff", "--quiet", "HEAD", "--", *SOURCES]).returncode != 0,
        test_receipt=dict(command=test_command, returncode=tested.returncode, stdout=tested.stdout,
            stderr=tested.stderr, wall_seconds=time.monotonic()-tests_started, test_sha256=test_hashes),
        prior_budgets_reset=False, raw_deleted=0)
    atomic_json(OUTPUT / "registration.json", registration)
    bootstrap = ("import hashlib,sys,zipfile,runpy;from pathlib import Path;"
        "p=Path('/output/source.zip');"
        f"assert hashlib.sha256(p.read_bytes()).hexdigest()=={registration['source_zip_sha256']!r};"
        "z=zipfile.ZipFile(p);assert all(not Path(n).is_absolute() and '..' not in Path(n).parts for n in z.namelist());"
        "z.extractall('/tmp/source');sys.path.insert(0,'/tmp/source');"
        "runpy.run_path('/tmp/source/tools/supplement_s1_worker.py',run_name='__main__')")
    argv = ["sudo", "-n", "docker", "run", "-d", "--pull", "never", "--name", NAME,
        "--restart", "no", "--read-only", "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
        "--cpus", "1", "--memory", "1g", "--memory-swap", "1g", "--pids-limit", "128", "--user", "1000:1000",
        "--tmpfs", "/tmp:rw,nosuid,size=64m", "--log-opt", "max-size=1m", "--log-opt", "max-file=2",
        "-e", "PYTHONDONTWRITEBYTECODE=1", "-e", "OPENBLAS_NUM_THREADS=1", "-e", "OMP_NUM_THREADS=1",
        "--mount", f"type=bind,src={OUTPUT},dst=/output",
        "--mount", f"type=bind,src={RUNTIME}/storage/_primus_metadata,dst=/canonical,readonly",
        "--mount", f"type=bind,src={RUNTIME}/state/monitoring,dst=/monitor,readonly",
        "--mount", f"type=bind,src={RUNTIME}/logs,dst=/local-check,readonly",
        "--mount", f"type=bind,src={RUNTIME}/state/locks,dst=/locks",
        "--mount", f"type=bind,src={IDENTITY},dst=/identity.json,readonly",
        "--mount", "type=bind,src=/etc/primus-hmd-volume/policy.json,dst=/policy.json,readonly"]
    for ordinal, path in enumerate(LEASES):
        argv += ["--mount", f"type=bind,src={path},dst=/lease-{ordinal}.lock"]
    argv += ["--entrypoint", "python", IMAGE, "-I", "-B", "-c", bootstrap]
    atomic_json(OUTPUT / "argv.json", argv)
    cid = subprocess.check_output(argv, text=True, timeout=45).strip()
    atomic_json(OUTPUT / "launch.json", dict(container_id=cid, name=NAME, restart=False))
    print(json.dumps(dict(status="STARTED_FINITE_S1", container_id=cid, output=str(OUTPUT)), sort_keys=True))


if __name__ == "__main__":
    main()
