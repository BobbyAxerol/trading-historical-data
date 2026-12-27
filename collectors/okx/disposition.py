"""Reconcile captured H02 evidence offline. No HTTP, extraction or promotion."""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
from zoneinfo import ZoneInfo

from .catalog import CATALOG_PATH, decode_catalog, strict_json
from .client import decode_envelope
from .inspection import CAPTURE
from .qualification import REPO, RUNTIME, atomic_evidence, encoded, review_identity
from .supplement import PRIOR

BASE = RUNTIME / "state/okx_historical/phase_h02"
SUPPLEMENT = BASE / "supplement-20261105T134119513171Z/report.json"
INSPECTION = BASE / "inspection-20261105T134907575882Z/report.json"


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def reconcile():
    reports = {key: strict_json(path.read_bytes()) for key, path in
               [("metadata", PRIOR), ("supplement", SUPPLEMENT), ("capture", CAPTURE), ("inspection", INSPECTION)]}
    metadata, extra, capture, inspection = [reports[k] for k in ("metadata", "supplement", "capture", "inspection")]
    corrected, indexes = [], []
    for attempt in sorted(PRIOR.parent.glob("attempt-*.json")):
        event = strict_json(attempt.read_bytes())
        if "response_sha256" not in event:
            continue
        raw_path = PRIOR.parent / "responses" / (event["response_sha256"] + ".json")
        raw = raw_path.read_bytes()
        if sha(raw_path) != event["response_sha256"]:
            raise ValueError("response hash changed")
        data = decode_envelope(raw)
        if event["path"] == CATALOG_PATH and event["params"]["module"] == "11":
            corrected.append({"original_attempt": str(attempt), "response_sha256": event["response_sha256"],
                              "original_result_preserved": True, "offline_correction": decode_catalog(data, event["params"])})
        if "index-candles" in event["path"]:
            indexes.append({"response_sha256": event["response_sha256"], "rows": len(data),
                            "first_candle_open_ms": min(int(x[0]) for x in data),
                            "last_candle_open_ms": max(int(x[0]) for x in data),
                            "confirm_flags": dict(Counter(x[-1] for x in data)),
                            "role": "INDEX_1M_CANDLE_NOT_POINT_INDEX", "historical_known_time_qualified": False})
    registry = {r["name"]: r["instruments"] for r in metadata["results"] if "instruments" in r}
    option_current = {x["raw_metadata"]["instId"] for x in registry["registry-OPTION"]}
    profiles, instruments = [], []
    for archive in inspection["results"]:
        members = archive["members"]
        hypotheses = Counter()
        for member in members:
            hypotheses.update(member["hypotheses"])
            instruments.append({"inst_id": member["inst_id"], "source_day": archive["filename"][-17:-7],
                                "raw_sha256": archive["raw_sha256"], "member": member["name"],
                                "member_ordinal": member["member_ordinal"],
                                "observed_in_archive_not_listing_history": True,
                                "historical_scales": "UNQUALIFIED", "listing_time": None,
                                "member_prefix_inspected": member["records_inspected"] > 0})
        old = archive["filename"].startswith("BETH-ETH")
        profiles.append({"filename": archive["filename"], "raw_sha256": archive["raw_sha256"],
                         "member_count": len(members), "inspected_members": sum(m["records_inspected"] > 0 for m in members),
                         "fully_parsed_members": sum(m["full_member_parsed"] for m in members),
                         "records_inspected": archive["records_inspected"],
                         "compressed_bytes": archive["compressed_bytes"], "expanded_bytes": archive["expanded_bytes"],
                         "gzip_crc_verified": archive["gzip_crc_verified"],
                         "shape_errors": sum(len(m["errors"]) for m in members),
                         "backwards_in_parsed_prefixes": sum(m["timestamp_decreases"] for m in members),
                         "hypothesis_diagnostics": dict(hypotheses),
                         "replay_disposition": "QUARANTINED_SNAPSHOT_REPLAY_MISMATCH" if old else "QUARANTINED_INCOMPLETE_SEMANTIC_OR_UNIT_PROOF",
                         "snapshot_view": "OBSERVED_ONLY_NOT_L2_REPLAY_CERTIFIED", "production_replay_qualified": False})
    archive_option = {i["inst_id"] for i in instruments if i["inst_id"].endswith(("-C", "-P"))}
    conversions = [r for r in extra["results"] if r["name"].startswith("convert-option-")]
    current_scale = all(r["data"][0]["unit"] == "coin" and
                        Decimal(r["data"][0]["sz"]) == Decimal(r["request"]["params"]["sz"]) * Decimal("0.1")
                        for r in conversions) and len(conversions) == 2
    total_attempts = metadata["http_attempts"] + extra["http_attempts"]
    if total_attempts != 40 or capture["http_attempts"] != 6 or capture["received_bytes"] > 512 * 1024**2 or inspection["expanded_bytes"] > 4 * 1024**3:
        raise ValueError("capture accounting does not match reviewed budget")
    result = {"phase": "OKX-H02", "status": "IN_PROGRESS_BLOCKED_SOURCE_QUALIFICATION",
              "owner_approval": "FULL_H02_A_AND_B", "source_qualified": False,
              "updated_at_utc": datetime.now(timezone.utc).isoformat(),
              "updated_at_asia_saigon": datetime.now(timezone.utc).astimezone(ZoneInfo("Asia/Ho_Chi_Minh")).isoformat(),
              "evidence": {str(p): sha(p) for p in [PRIOR, SUPPLEMENT, CAPTURE, INSPECTION]},
              "metadata_attempts": total_attempts, "archive_gets": capture["http_attempts"],
              "metadata_success_body_bytes": metadata["response_bytes"] + extra["response_bytes"],
              "http400_body_capture": "NOT_READ_BY_ORIGINAL_TRANSPORT_STATUS_ONLY",
              "book_monthly_requests_rejected_http400": sum(r.get("error") == "HTTP_400" for r in extra["results"]),
              "catalog_coverage": "TWO_SAMPLE_DAYS_NOT_FULL_2025_TO_PRESENT_INVENTORY",
              "unique_raw_bytes": capture["received_bytes"], "unique_gzip_expanded_bytes_streamed": inspection["expanded_bytes"],
              "archive_member_count": len(instruments), "archive_option_ids": len(archive_option),
              "archive_option_ids_not_in_current_registry": len(archive_option - option_current),
              "current_registry_counts": {k: len(v) for k, v in registry.items()},
              "registry": registry, "archive_instrument_observations": instruments,
              "profiles": profiles, "borrow_reparse_correction": corrected, "index_pages": indexes,
              "current_option_0_1_eth_per_contract_confirmed_at_capture_only": current_scale,
              "current_option_conversion_and_tickbands": [r for r in extra["results"] if r["name"].startswith(("convert-option-", "option-tick-"))],
              "historical_instrument_master": "PARTIAL_OBSERVATIONS_NO_BACKDATING",
              "causal_option_corridor": "CODE_POLICY_TESTED_REAL_INDEX_KNOWN_TIME_FRESHNESS_UNQUALIFIED",
              "unrun_profiles": ["non_book_archive_headers_and_rate_units", "historical_expired_scales_and_ticks",
                                 "additional_provider_option_fixtures", "live_WS_not_H02_sample_capture", "trade_overlap_crosscheck"],
              "blocked_next_gates": ["H03_RUNTIME_PILOT", "H09_BULK", "H10_RELEASE"],
              "next_requirements": ["qualify old book omissions or explicitly exclude affected intervals after owner review",
                                    "separate exact daily catalog pagination budget; monthly HTTP400 is not source absence",
                                    "complete per-profile unit and replay proof; inspect unparsed family members",
                                    "historical index known-time/freshness, expired registry revisions and broader source fixtures"],
              "canonical_writes": 0, "manifest_promotion": False, "new_docker_images": 0,
              "b0": "RECORDED_PASS_WITH_ACCEPTED_WAIVERS_NOT_FRESHLY_RERUN", "current_review": review_identity(),
              "source_sha256": {str(p.relative_to(REPO)): sha(p) for p in sorted((REPO/"collectors/okx").glob("*.py"))},
              "fixture_sha256": sha(REPO / "tests/okx_h02_real_public_fixtures.json")}
    return result


def run():
    result = reconcile()
    folder = BASE / datetime.now(timezone.utc).strftime("disposition-%Y%m%dT%H%M%S%fZ")
    folder.mkdir(mode=0o750)
    target = folder / "report.json"
    atomic_evidence(target, encoded(result))
    print(json.dumps({"status": result["status"], "evidence": str(target), "profiles": len(result["profiles"]),
                      "metadata_attempts": result["metadata_attempts"], "archive_gets": result["archive_gets"]}))


if __name__ == "__main__":
    run()
