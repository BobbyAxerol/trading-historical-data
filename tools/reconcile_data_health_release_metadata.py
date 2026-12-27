"""Offline metadata-only reconciliation after accepted October maintenance.

Keep dataset contracts and frozen release evidence untouched. A same-lock,
digest-pinned dependency-layer/source rebuild is NOT a fresh registry install.
"""
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

if len(sys.argv) != 1 or os.getenv("PRIMUS_HMD_MAINTENANCE_RELEASE_METADATA_APPROVED") != "approved":
    raise SystemExit("requires the exact owner-approved metadata reconciliation")

ROOT = Path("/srv/primus/historical-market-data")
REPO = Path("/srv/primus/src/historical-market-data")
os.environ["STATE_ROOT"] = str(ROOT / "state")
sys.path.insert(0, str(REPO))
from collectors.common.locks import FileLock
from collectors.common.manifest import JsonState, utc_now_iso
from collectors.production_preflight import _reproducible_release_evidence_errors
from storage_manifest import read_release_manifest, write_release_manifest

def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

acceptance = json.loads((ROOT / "state/maintenance/acceptance_2026-10-12.json").read_text())
assert acceptance["validation"]["focused_tests_passed"] == 86
assert not acceptance["monitor"]["blocked_checks"]
for job in ("btc_oi", "vn30_stitch", "binance_daily", "vn_daily"):
    assert json.loads((ROOT / f"state/maintenance/{job}.json").read_text())["status"] == "pass"

wheel = ROOT / "releases/primus_historical_market_data-0.1.0rc6-py3-none-any.whl"
assert sha(wheel) == acceptance["reader"]["wheel_sha256"]
image = subprocess.check_output(["sudo", "-n", "docker", "inspect", "primus-historical-market-data-maintenance-vn-daily-live-1", "--format", "{{.Image}}"], text=True).strip()
assert image == acceptance["image_id"]

with FileLock("manifest/storage_release"):
    manifest = read_release_manifest(ROOT / "storage")
    assert manifest["status"] == "pass"
    datasets = copy.deepcopy(manifest["datasets"])
    original = JsonState("maintenance/pre_metadata_reconciliation_2026-10-12.json")
    if not original.path.exists():
        original.write(manifest)
    before_sha = sha(ROOT / "storage/_primus_metadata/release_manifest.json")
    now = utc_now_iso()
    manifest["build"].update(
        docker_engine=subprocess.check_output(["sudo", "-n", "docker", "version", "--format", "{{.Server.Version}}"], text=True).strip(),
        docker_compose=subprocess.check_output(["sudo", "-n", "docker", "compose", "version", "--short"], text=True).strip(),
    )
    manifest["artifacts"].update(
        collector_lock_sha256=sha(REPO / "requirements-collector.lock"),
        reader_lock_sha256=sha(REPO / "requirements-reader.lock"),
        wheel_filename=wheel.name, wheel_sha256=sha(wheel),
        reader_package="primus-historical-market-data==0.1.0rc6",
        reader_source_commit="622fd04", reader_wheel=wheel.name,
        reader_wheel_sha256=sha(wheel),
        clean_rebuild_verified_at="2026-10-12T08:39:32+00:00",
        clean_rebuild_scope="same-lock immutable dependency layer + reviewed source image + isolated no-network tests + clean hash-locked reader install; not a fresh collector registry install",
    )
    if isinstance(manifest["configuration_sha256"], str):
        manifest["configuration_sha256"] = {"accepted_baseline_aggregate": manifest["configuration_sha256"]}
    manifest["configuration_sha256"]["maintenance_b0_policy"] = sha(REPO / "configs/primus_hmd_b0.yml")
    manifest["maintenance_build_evidence"] = {
        "source_commit": acceptance["source_commit"], "image_id": image,
        "dependency_base_image_id": "sha256:74f5bf833593f48aa023109ea4906cd1e1c2747ccb944b4f642b554a28ead375",
        "collector_locked_versions_verified": 58, "isolated_image_tests_passed": 86,
        "clean_reader_install": "pass; eight hash-locked dependencies, rc6 wheel, 2018 VN30 read",
        "fresh_collector_registry_install": "blocked: vnai==2.5.6 no longer served; no dependency substitution",
        "original_metadata_reference": "state/maintenance/pre_metadata_reconciliation_2026-10-12.json",
        "verified_at": now,
    }
    manifest["updated_at"] = now
    assert manifest["datasets"] == datasets
    errors = _reproducible_release_evidence_errors(manifest, ROOT / "releases")
    assert not errors, errors
    path = write_release_manifest(ROOT / "storage", manifest)
    JsonState("maintenance/metadata_reconciliation_2026-10-12.json").write({
        "status": "pass", "updated_at": now, "before_sha256": before_sha,
        "after_sha256": sha(path), "dataset_contracts_unchanged": True,
        "canonical_data_changed": False,
    })
print("Metadata reconciled; all dataset contracts and frozen release evidence preserved.")
