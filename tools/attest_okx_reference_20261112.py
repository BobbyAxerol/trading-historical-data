"""Receipt-only QR closeout after successful CAS/users and telemetry failure.

NOT a worker retry. No network, build, install, payload conversion, ACL change,
market query, subprocess, publication, rollback or original-receipt overwrite.
"""
import argparse
import json
import math
import os
from pathlib import Path
import resource
import sys
import time

SOURCE=Path(__file__).resolve().parents[1];sys.path.insert(0,str(SOURCE))
from collectors.okx.numeric_archive import atomic_json,sha
from tools.finalize_okx_reference_20261112 import (
    JOB,PREVIOUS,ORIGINAL,RUNTIME,REPO,PREFIX,PRIOR,PROPOSED_SHA,BUNDLE_SHA,WHEEL,WHEEL_SHA,PINS,
    validate_limits,validate_projection,receipt_checks,
)

RESULT_PINS={
    'publication.json':'c1ae72cbca77d77b71c6d9d19844d45e11cf97c7e4967ebc14bf1733383fceac',
    'failure.json':'9757e3a5b7a9da98c5c9e08136e62741d28af2f642d154fe21529926d1b68101',
    'endpoint-bobby.json':'2124f0c149de63519707fd8ee9d161908ccc727123243fec52c5d552edb7e914',
    'endpoint-thanhvuong.json':'6d6d227bb2a0e83767f97a69ab069fc7e7b6411bf4a70dc788c13fb62acd63e5',
}


def reconcile():
    assert SOURCE==REPO and os.getuid()==1000 and Path.cwd().resolve()==REPO
    destination=RUNTIME/'storage'/PREFIX
    assert sha(RUNTIME/'storage/_primus_metadata/release_manifest.json')==PROPOSED_SHA
    receipt_checks(shadow_root=RUNTIME/'storage')
    assert all(sha(JOB/n)==h for n,h in RESULT_PINS.items())
    reg=json.loads((JOB/'registration.json').read_text());validate_limits(reg)
    assert all(sha(JOB/'source'/n)==h for n,h in reg['source_sha256'].items())
    prior=json.loads((PREVIOUS/'prior-manifest.json').read_text())
    manifest=json.loads((RUNTIME/'storage/_primus_metadata/release_manifest.json').read_text())
    validate_projection(prior,manifest)
    failed=json.loads((JOB/'failure.json').read_text())
    assert failed['published'] is True and failed['manifest_sha256']==PROPOSED_SHA
    assert failed['error'].startswith('FileNotFoundError:') and failed['error'].endswith("/memory.peak'")
    assert failed['cpu_seconds_total']<600 and failed['wall_seconds']<880
    tests=json.loads((JOB/'installed-tests.log').read_text().splitlines()[-1])
    assert tests==dict(tests=94,failures=0,errors=0,skipped=0)
    reuse=json.loads((JOB/'reuse-verification.json').read_text());assert reuse['status']=='PASS'
    assert reuse['inodes_reused'] and not reuse['parquet_reencoded'] and reuse['parts']==592
    for rel,expected in reuse['stats'].items():
        p=destination/rel;s=p.stat()
        assert (s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns)==tuple(expected),'published inode/stat changed'
    bundle=json.loads((destination/'bundle.json').read_text())
    assert sum(s['rows'] for s in bundle['series'])==59422 and len(bundle['series'])==9
    assert sha(destination/WHEEL)==WHEEL_SHA and sha(destination/'bundle.json')==BUNDLE_SHA
    users={}
    for user in ('bobby','thanhvuong'):
        result=json.loads((JOB/('endpoint-'+user+'.json')).read_text())
        assert result['status']=='PASS' and result['gap_rejection']
        assert result['reference_snapshot_id']==BUNDLE_SHA and result['native']['selected']==428
        assert result['native']['full_chain_payload_read_for_selection']==0
        assert result['native']['held_entry_eligible'] is False and len(result['native']['quotes'])==2
        assert result['module'].startswith(str(destination/WHEEL))
        users[user]=dict(wall_seconds=result['wall_seconds'],max_rss_kib=result['max_rss_kib'],
            atm_selected=428,held=result['native']['held'],held_entry_eligible=False,
            quotes=result['native']['quotes'],receipt_sha256=RESULT_PINS['endpoint-'+user+'.json'])
    seen=set();logical=allocated=0
    for root in (ORIGINAL,PREVIOUS,JOB,destination):
        for p in root.rglob('*'):
            if not p.is_file() or p.suffix=='.parquet':continue
            s=p.stat();key=(s.st_dev,s.st_ino)
            if key not in seen:seen.add(key);logical+=s.st_size;allocated+=s.st_blocks*512
    assert logical<256*1024**2
    volume=os.statvfs(RUNTIME/'storage');local=os.statvfs(RUNTIME/'releases')
    return dict(status='PUBLISHED_ACCEPTANCE_PASS_WITH_RETAINED_TELEMETRY_ERROR',
        reconciled_at_utc=time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime()),
        prior_manifest_sha256=PRIOR,current_manifest_sha256=PROPOSED_SHA,
        reference_snapshot_sha256=BUNDLE_SHA,wheel_sha256=WHEEL_SHA,rows=59422,parts=592,
        payload_bytes=12090924,new_parquet_payload_bytes=0,old15dataset_entries_unchanged=True,
        installed_tests=tests,users=users,index_intervals=result['index_intervals'],
        metadata_bytes_before_attestation=logical,metadata_allocated_bytes_before_attestation=allocated,
        worker_result='EXIT1_AFTER_ALL_ACCEPTANCE_GATES_AT_OPTIONAL_TELEMETRY',
        worker_failure_sha256=RESULT_PINS['failure.json'],original_receipts_unchanged=True,
        worker_systemd_cpu_seconds=12.182,worker_systemd_wall_seconds=16.360,
        charged_worker_cpu_total_seconds=31,charged_worker_wall_total_seconds=37,
        peak_cgroup_bytes=None,peak_cgroup_reason='KERNEL_MEMORY_PEAK_NOT_EXPOSED',
        free_volume_bytes=volume.f_bavail*volume.f_frsize,free_local_bytes=local.f_bavail*local.f_frsize,
        network_requests=0,worker_restarted=False,manifest_rewritten=False,wheel_rebuilt=False,
        raw_deleted=0,consumer_environments_changed=False,permanent_updater_enabled=False,
        native_selection_scope='NATIVE_ID_ATM_HELD_INVENTORY_NOT_HISTORICAL_FACTORS_OR_FILLS')


def main():
    parser=argparse.ArgumentParser();group=parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--check',action='store_true');group.add_argument('--write-approved',action='store_true')
    args=parser.parse_args();before=time.monotonic()
    # This tiny local closeout is not a fresh collector/release unit. Bound it
    # to one core/1GiB address space and at most5CPU seconds; no socket code.
    os.sched_setaffinity(0,{min(os.sched_getaffinity(0))})
    resource.setrlimit(resource.RLIMIT_AS,(1024**3,1024**3))
    resource.setrlimit(resource.RLIMIT_CPU,(5,5))
    report=reconcile()
    used=resource.getrusage(resource.RUSAGE_SELF)
    report['receipt_only_cpu_seconds']=used.ru_utime+used.ru_stime
    report['receipt_only_wall_seconds']=time.monotonic()-before
    report['charged_total_cpu_seconds']=31+math.ceil(report['receipt_only_cpu_seconds'])
    report['charged_total_wall_seconds']=37+math.ceil(report['receipt_only_wall_seconds'])
    if args.write_approved:
        assert os.getenv('PRIMUS_HMD_QR_FINAL_R2_20261112_APPROVED')=='approved'
        assert '/primus-build.slice/primus-build-' in Path('/proc/self/cgroup').read_text()
        path=JOB/'completion-attestation.json';assert not path.exists(),'never overwrite evidence'
        atomic_json(path,report)
    print(json.dumps(report,sort_keys=True))


if __name__=='__main__':main()
