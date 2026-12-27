"""Offline B3 acceptance accounting, never a consumer release certificate."""
from collections import Counter, defaultdict
from datetime import datetime, timezone, timedelta
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import signal
import sys

from .b3 import BASE, PACKET, GROUPS, process_limits
from .catalog import strict_json
from .inspection import CAPTURE
from .qualification import REPO, RUNTIME, atomic_evidence, encoded, require_unused_capture
from .supplement import PRIOR


def one(pattern):
    paths=list(BASE.glob(pattern))
    if len(paths)!=1:raise ValueError("expected one evidence object: "+pattern)
    return paths[0]


def audit():
    paths={"metadata":one("b3-metadata-*/report.json"),"confirm":one("b3-confirm-*/report.json"),
           "samples":one("b3-samples-*/report.json"),"inspection":one("b3-inspection-*/report.json"),
           "initial_inspection":BASE/"inspection-20261105T134907575882Z/report.json",
           "initial_samples":CAPTURE,"initial_metadata":PRIOR,
           "initial_supplement":BASE/"supplement-20261105T134119513171Z/report.json"}
    reports={k:strict_json(p.read_bytes()) for k,p in paths.items()}
    metadata,confirm,samples,inspection=[reports[k] for k in ("metadata","confirm","samples","inspection")]
    extra_attempts=metadata["http_attempts"]+confirm["http_attempts"]
    initial_attempts=reports["initial_metadata"]["http_attempts"]+reports["initial_supplement"]["http_attempts"]
    additional_body_bytes=metadata["response_bytes_including_error_bodies"]+confirm["response_bytes"]
    assert extra_attempts<=320 and additional_body_bytes<=64*1024**2
    assert samples["http_attempts"]==2 and samples["received_bytes"]<=256*1024**2
    assert inspection["additional_unique_expanded_bytes"]<=2*1024**3
    assert metadata["inventory"]["all_daily_windows_queried"] and metadata["completed_requests"]==276
    events=[]
    for name in ["metadata","confirm"]:
        for p in paths[name].parent.glob("attempt-*.json"):
            event=strict_json(p.read_bytes());started=datetime.fromisoformat(event["observed_at"])
            events.append((started,started+timedelta(seconds=float(event["elapsed_seconds"]))))
            body=paths[name].parent/"responses"/(event["response_sha256"]+".json")
            assert hashlib.sha256(body.read_bytes()).hexdigest()==event["response_sha256"]
    wall=(max(e[1] for e in events)-min(e[0] for e in events)).total_seconds()
    assert wall<=600, "aggregate supplementary metadata elapsed exceeds approved wall"
    rows={}
    for original in reports["initial_inspection"]["results"]:
        for member in original["members"]:
            rows[(original["raw_sha256"],member["name"])]=member["records_inspected"]
    for result in inspection["results"]:
        for member in result["members"]:
            key=(result["raw_sha256"],member["name"])
            rows[key]=max(rows.get(key,0),member["records"])
    profiles=[]
    for result in inspection["results"]:
        stats=Counter()
        for member in result["members"]:stats.update(member["hypotheses_not_crc"])
        profiles.append({"filename":result["filename"],"raw_sha256":result["raw_sha256"],
                         "gzip_crc_verified":result["gzip_crc_verified"],"inventory_complete":result["tar_inventory_complete"],
                         "member_count_observed":len(result["members"]),"inspected_member_prefixes":result["inspected_members"],
                         "shape_errors":result["shape_errors"],"hypothesis_support_not_checksum":dict(stats),
                         "stop":result["terminal_stop"],"production_replay_qualified":False})
    scopes=metadata["inventory"]["scopes"]
    catalog_gaps=[{"inst_type":s["inst_type"],"scope":s["scope"],"unlisted_days":s["unlisted_days_reason_unresolved"]} for s in scopes]
    path_profiles=[]
    for kind,raw_scopes in GROUPS:
        for scope in raw_scopes.split(","):
            groups=defaultdict(list)
            for file in metadata["inventory"]["files"]:
                if (file["inst_type"],file["scope"])==(kind,scope):
                    groups["pro_path" if "/pro/" in file["url_redacted"] else "old_path"].append(file["bucket_ms"])
            path_profiles.append({"inst_type":kind,"scope":scope,"paths":{
                key:{"count":len(values),"first_bucket_ms":min(values),"last_bucket_ms":max(values)} for key,values in groups.items()},
                "path_is_not_schema_or_semantics_proof":True})
    amount=Decimal(metadata["inventory"]["estimated_unique_mb"])
    stat=os.statvfs(RUNTIME);free=stat.f_bavail*stat.f_frsize
    manifest=RUNTIME/"storage/_primus_metadata/release_manifest.json"
    manifest_sha=hashlib.sha256(manifest.read_bytes()).hexdigest()
    assert manifest_sha=="cfa80eca1fef80648e06c1ba02116a9936dbcf124f7f49484fff22180cc8187b"
    legacy={"data_loader.py":"9c903e3f9c062b0097d246dd307dd5d10e1632503ef0331f5b4e3c786bfc34b6",
            "storage_manifest.py":"36c223ae567c4b730e126162b6c73b41f6b0265fd52621a54c32e84d7c7accfc",
            "loaders/deribit_options.py":"a45e1580fe03b20448b144746733aded6a3aaf30be095c085b1a03ab6a5a26b7"}
    assert all(hashlib.sha256((REPO/p).read_bytes()).hexdigest()==h for p,h in legacy.items())
    return {"packet_status":"APPROVED_B3_COMPLETED_WITH_DOCUMENTED_CAP_STOPS",
            "h02_status":"IN_PROGRESS_SOURCE_CAPABILITY_GATES_PENDING", "updated_at_utc":datetime.now(timezone.utc).isoformat(),
            "evidence_sha256":{str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in paths.values()},
            "source_sha256":{str(p.relative_to(REPO)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((REPO/"collectors/okx").glob("*.py"))},
            "packet_sha256":hashlib.sha256(PACKET.read_bytes()).hexdigest(),
            "supplementary_metadata_attempts":extra_attempts,"supplementary_metadata_unused_attempts":320-extra_attempts,
            "total_h02_metadata_attempts":initial_attempts+extra_attempts,"supplementary_metadata_body_bytes":additional_body_bytes,
            "supplementary_metadata_first_to_last_elapsed_seconds":wall,
            "supplementary_archive_gets":2,"total_archives":8,"additional_raw_bytes":samples["received_bytes"],
            "total_raw_bytes":reports["initial_samples"]["received_bytes"]+samples["received_bytes"],
            "total_full_gzip_crc_verified_archives":6+sum(r["gzip_crc_verified"] for r in inspection["results"] if r["additional_unique_source"]),
            "expanded_unique_bytes_observed_not_full_old_option_size":reports["initial_inspection"]["expanded_bytes"]+inspection["additional_unique_expanded_bytes"],
            "unique_parsed_prefix_records":sum(rows.values()),"unique_members_with_parsed_prefix":sum(n>0 for n in rows.values()),
            "catalog_windows_complete":True,"catalog_unique_files":metadata["inventory"]["unique_files"],
            "catalog_requested_days":673,"catalog_expected_source_days":673*6,"catalog_gaps":catalog_gaps,
            "confirmation_files_returned":[len(r["files"]) for r in confirm["results"]],
            "catalog_unlisted_not_confirmed_empty_market_data":True,"catalog_scopes":scopes,"source_path_observations":path_profiles,
            "catalog_estimated_unique_mb":str(amount),"approx_bytes_if_decimal_MB":str(amount*1_000_000),
            "approx_bytes_if_binary_MiB":str(amount*1_048_576),"catalog_estimates_not_actual_bulk_disk_usage":True,
            "filesystem_free_bytes_at_audit":free,"free_after_105_gib_reserve":max(0,free-105*1024**3),
            "full_local_raw_retention_fit":False,"full_raw_source_estimate_exceeds_current_free_space":amount*1_000_000>free,
            "profiles":profiles,"old_snapshot_mismatch_claim_correction":{
                "historical_counts_preserved":True,"prior_zero_of_778_diagnostic_is_not_proof_of_corruption":True,
                "reason":"A later snapshot is an atomic new state observation, not an independent checksum of the preceding event stream",
                "old_profile_still_unqualified":True,"no_automatic_replay_or_release_unlock":True},
            "current_beth_full_sample":"800 rows,96 snapshots,704 updates;84/84 diagnostic matches for absolute/delete-zero, additive0/84; one positive-price zero-quantity update supports deletion",
            "remaining_gates":["old option CRC/full inventory beyond expansion cap", "historical units and expired metadata revisions",
                               "historical point-index known-time/freshness profile", "broader non-book/provider fixtures",
                               "snapshot completeness/update semantics per admitted profile; no global certification",
                               "owner-reviewed storage/retention design and H03 capacity pilot"],
            "accepted_manifest_sha256":manifest_sha,"legacy_source_hashes":legacy,
            "canonical_writes":0,"release_promotions":0,"docker_builds_or_starts":0,"git_push_or_merge":False,
            "b0":"RECORDED_PASS_WITH_ACCEPTED_WAIVERS_NOT_FRESHLY_RERUN","h03_open":False,"source_qualified":False}


def run(final=False):
    if os.environ.get("PRIMUS_HMD_OKX_H02_B3_APPROVED")!="approved":
        raise ValueError("approved supplementary offline audit required")
    prefix="b3-final" if final else "b3-disposition"
    require_unused_capture(BASE,prefix)
    process_limits(60)
    try:
        result=audit()
    finally:
        signal.alarm(0)
    if final:
        prior=one("b3-disposition-*/report.json")
        result["prior_audit_preserved_sha256"]={str(prior):hashlib.sha256(prior.read_bytes()).hexdigest()}
        result["wording_correction"]="positive-price zero-quantity deletion; NOT zero-price liquidity"
    folder=BASE/datetime.now(timezone.utc).strftime(prefix+"-%Y%m%dT%H%M%S%fZ");folder.mkdir(mode=0o750)
    atomic_evidence(folder/"report.json",encoded(result))
    print(json.dumps({"evidence":str(folder/"report.json"),"packet_status":result["packet_status"],
                      "attempts":result["supplementary_metadata_attempts"],"unique_catalog_files":result["catalog_unique_files"],
                      "total_raw_bytes":result["total_raw_bytes"],"unique_parsed_prefix_records":result["unique_parsed_prefix_records"]}))


if __name__=="__main__":
    if sys.argv[1:] not in ([],["final"]):raise SystemExit("usage: python -m collectors.okx.b3_report [final]")
    run(final=sys.argv[1:]==["final"])
