"""Bounded fair member sampling, source snapshots are new events, not checksums.

Existing raw archives may be re-read, never recopied. Additional unique source
expansion stays within the approved B3 2 GiB ceiling. A cap stop is retained as
partial evidence, never a successful CRC/inventory/replay qualification.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import fcntl
import gzip
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import resource
import signal
import tarfile

from .b3 import BASE, PACKET, process_limits
from .catalog import QualificationError, strict_json
from .client import BudgetExceeded
from .inspection import CAPTURE, Hypotheses, MEMBER, initial_id, native_record
from .qualification import REPO, atomic_evidence, encoded, require_unused_capture


class BoundedExpanded:
    def __init__(self, handle, maximum):
        self.handle, self.maximum, self.received = handle, maximum, 0

    def read(self, size=-1):
        if size < 0:
            raise QualificationError("unbounded gzip read")
        remaining = self.maximum - self.received
        if remaining <= 0:
            raise BudgetExceeded("expanded-byte ceiling; CRC/inventory not certified")
        data = self.handle.read(min(size, remaining))
        self.received += len(data)
        return data


def inspect(path, item, *, expanded_max, member_records=2, parsed_max=64*1024**2):
    if path.is_symlink() or not path.is_file() or not 0 < path.stat().st_size <= 512*1024**2:
        raise QualificationError("raw identity/size")
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        if handle.read(2) != b"\x1f\x8b":
            raise QualificationError("gzip magic")
        handle.seek(0)
        for chunk in iter(lambda: handle.read(256*1024), b""):
            digest.update(chunk)
        handle.seek(-4, os.SEEK_END)
        isize = int.from_bytes(handle.read(4), "little")
    if digest.hexdigest() != item["raw_sha256"]:
        raise QualificationError("raw SHA256 changed")
    members, names, parsed_total, terminal = [], set(), 0, None
    crc, complete = False, False
    start = int(datetime.fromisoformat(item["day"]).replace(tzinfo=timezone.utc).timestamp())*1000
    observed = None
    try:
        with gzip.open(path, "rb") as zipped:
            observed = BoundedExpanded(zipped, expanded_max)
            with tarfile.open(fileobj=observed, mode="r|") as archive:
                for info in archive:
                    name = PurePosixPath(info.name)
                    match = MEMBER.fullmatch(info.name)
                    if (name.is_absolute() or ".." in name.parts or "\\" in info.name or not info.isfile()
                            or info.name in names or len(names) >= 2048 or not match
                            or match["day"] != item["day"] or not initial_id(match["id"], item["inst_type"])):
                        raise QualificationError("unsafe/unqualified tar member")
                    names.add(info.name)
                    row = {"name": info.name, "ordinal": len(members), "inst_id": match["id"],
                           "declared_bytes": info.size, "records": 0, "parsed_bytes": 0, "errors": [],
                           "actions": {}, "padding_entries": 0, "snapshot_depths": [],
                           "timestamps_backwards": 0, "first_ts_ms": None, "last_ts_ms": None,
                           "hypotheses_not_crc": {}, "full_member_parsed": False}
                    members.append(row)  # Retain in-progress identity on cap/CRC stop.
                    hypotheses, actions, previous = Hypotheses(), Counter(), None
                    stream = archive.extractfile(info)
                    if stream is None:
                        raise QualificationError("missing regular member stream")
                    with stream:
                        while row["records"] < member_records and parsed_total < parsed_max:
                            line = stream.readline(1024**2+1)
                            if not line:
                                break
                            row["parsed_bytes"] += len(line); parsed_total += len(line)
                            if len(line) > 1024**2 or parsed_total > parsed_max:
                                raise BudgetExceeded("bounded parsed bytes/line ceiling")
                            try:
                                record = native_record(strict_json(line), match["id"])
                                if not start <= record["ts"] < start+86_400_000:
                                    raise QualificationError("source timestamp outside UTC bucket")
                                if row["records"] == 0 and record["action"] != "snapshot":
                                    raise QualificationError("member missing initial snapshot")
                                if previous is not None:
                                    row["timestamps_backwards"] += record["ts"] < previous
                                previous = record["ts"]
                                row["last_ts_ms"] = previous
                                if row["first_ts_ms"] is None:
                                    row["first_ts_ms"] = previous
                                actions[record["action"]] += 1
                                row["padding_entries"] += record["padding"]
                                if record["action"] == "snapshot":
                                    if len(row["snapshot_depths"]) < 8:
                                        row["snapshot_depths"].append({s: len(record[s]) for s in ("bids", "asks")})
                                hypotheses.accept(record)
                                row["records"] += 1
                            except (ValueError, KeyError, TypeError) as exc:
                                row["errors"].append({"row_ordinal": row["records"], "error": str(exc)})
                                break
                    row["actions"] = dict(actions)
                    row["hypotheses_not_crc"] = dict(hypotheses.metrics)
                    row["full_member_parsed"] = row["parsed_bytes"] == info.size and not row["errors"]
            complete = True
            while observed.read(256*1024):
                pass
            crc = True
    except (OSError, ValueError, tarfile.TarError, EOFError) as exc:
        terminal = type(exc).__name__ + ": " + str(exc)
    return {"filename": item["filename"], "raw_sha256": digest.hexdigest(), "raw_bytes": path.stat().st_size,
            "gzip_isize_mod_2_32_not_size_proof": isize, "expanded_bytes_read": observed.received if observed else 0,
            "expanded_cap": expanded_max, "parsed_bytes": parsed_total, "members": members,
            "gzip_crc_verified": crc, "tar_inventory_complete": complete, "terminal_stop": terminal,
            "records": sum(m["records"] for m in members), "inspected_members": sum(m["records"] > 0 for m in members),
            "shape_errors": sum(len(m["errors"]) for m in members),
            "snapshot_barrier_interpretation": "LATER_SNAPSHOT_IS_NEW_SOURCE_EVENT_NOT_INDEPENDENT_CHECKSUM",
            "mismatch_alone_proves_missing_updates": False, "sequence_continuity": "UNVERIFIABLE_NO_SEQUENCE",
            "production_replay_qualified": False}


def run():
    if os.environ.get("PRIMUS_HMD_OKX_H02_B3_APPROVED") != "approved":
        raise QualificationError("approved B3 inspection required")
    capture_paths = list(BASE.glob("b3-samples-*/report.json"))
    if len(capture_paths) != 1:
        raise QualificationError("expected one immutable B3 capture")
    samples = strict_json(capture_paths[0].read_bytes())
    if len(samples["results"]) != 2:
        raise QualificationError("B3 sample capture incomplete")
    originals = strict_json(CAPTURE.read_bytes())
    reread = [x for x in originals["results"] if x["inst_type"] in {"FUTURES", "OPTION"}]
    packet = strict_json(PACKET.read_bytes())
    lockfd = os.open(BASE / "metadata.lock", os.O_RDWR | os.O_NOFOLLOW)
    with os.fdopen(lockfd,"r+") as lock:
        fcntl.flock(lock.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
        require_unused_capture(BASE,"b3-inspection")
        folder = BASE / datetime.now(timezone.utc).strftime("b3-inspection-%Y%m%dT%H%M%S%fZ")
        folder.mkdir(mode=0o750)
        sources = [Path(__file__), REPO/"collectors/okx/inspection.py", REPO/"collectors/okx/catalog.py", REPO/"collectors/okx/b3.py", PACKET]
        atomic_evidence(folder/"review.json",encoded({"source_sha256":{str(p.relative_to(REPO)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sources},
                                                      "sample_report":str(capture_paths[0]),"original_report":str(CAPTURE),
                                                      "additional_unique_expansion_cap":packet["limits"]["expanded_bytes"]}))
        process_limits(300)
        results, additional = [], 0
        try:
            for item in samples["results"] + reread:
                new = item in samples["results"]
                path = Path(item["raw_path"])
                parent = capture_paths[0].parent/"raw" if new else CAPTURE.parent/"raw"
                if path.parent != parent:
                    raise QualificationError("raw outside pinned capture")
                maximum = packet["limits"]["expanded_bytes"] - additional if new else 2*1024**3
                result = inspect(path,item,expanded_max=maximum,member_records=20000 if item["scope"]=="BETH-ETH" else (128 if item["inst_type"]=="FUTURES" else 2))
                if new:
                    additional += result["expanded_bytes_read"]
                result["additional_unique_source"] = new
                results.append(result)
                atomic_evidence(folder/f"result-{len(results):02}.json",encoded(result))
                print(json.dumps({"file":item["filename"],"members":len(result["members"]),"inspected":result["inspected_members"],
                                  "crc":result["gzip_crc_verified"],"stop":result["terminal_stop"]}),flush=True)
                if result["terminal_stop"] and "B3 hard wall deadline" in result["terminal_stop"]:
                    break
        finally:
            signal.alarm(0)
        report = {"results":results,"additional_unique_expanded_bytes":additional,
                  "all_four_requested_objects_accounted_for":len(results)==4,
                  "existing_raw_reprocessed_bytes":sum(r["expanded_bytes_read"] for r in results if not r["additional_unique_source"]),
                  "cpu_seconds":resource.getrusage(resource.RUSAGE_SELF).ru_utime+resource.getrusage(resource.RUSAGE_SELF).ru_stime,
                  "max_rss_kib":resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                  "source_qualified":False,"canonical_writes":0,"network_requests":0}
        atomic_evidence(folder/"report.json",encoded(report))
        print(json.dumps({"evidence":str(folder/"report.json"),"additional_expanded_bytes":additional}))


if __name__ == "__main__":
    run()
