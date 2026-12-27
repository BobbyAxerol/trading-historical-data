"""H02 offline source forensics. Never a canonical decoder or replay reader.

Read captured tar.gz streams without extracting. Empirical hypotheses are
compared with later source snapshots; they do not certify venue continuity,
unseen depth, historical units, or production replay.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal, localcontext
import fcntl
import gzip
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import resource
import signal
import tarfile
import time

from .archive import BOOK_FIELDS
from .catalog import QualificationError, epoch_ms, exact_decimal, strict_json
from .client import BudgetExceeded
from .qualification import REPO, RUNTIME, atomic_evidence, encoded

CAPTURE = RUNTIME / "state/okx_historical/phase_h02/samples-20261105T133627799659Z/report.json"
MEMBER = re.compile(r"(?P<id>[A-Z0-9.-]+)-L2orderbook-400lv-(?P<day>\d{4}-\d{2}-\d{2})\.data\Z")
PROFILE = "okx_l400_tar_jsonl_three_fields_observed_v1"


class ExpandedReader:
    """Counts gzip output including tar headers, skipped members and trailers."""
    def __init__(self, handle, maximum):
        self.handle, self.maximum, self.received = handle, maximum, 0

    def read(self, size=-1):
        if size < 0:
            raise QualificationError("unbounded expanded read forbidden")
        data = self.handle.read(min(size, self.maximum - self.received + 1))
        self.received += len(data)
        if self.received > self.maximum:
            raise BudgetExceeded("actual expanded archive byte cap")
        return data


def native_record(row, expected_id):
    if not isinstance(row, dict) or set(row) != BOOK_FIELDS:
        raise QualificationError("SOURCE_SCHEMA_CHANGED: exact book field fingerprint")
    if row["instId"] != expected_id or row["action"] not in {"snapshot", "update"}:
        raise QualificationError("member identity/action mismatch")
    parsed = {"action": row["action"], "ts": epoch_ms(row["ts"])}
    padding = 0
    for side in ("asks", "bids"):
        entries = row[side]
        if not isinstance(entries, list) or len(entries) > 400:
            raise QualificationError("unqualified message level count")
        levels, seen, padded = [], set(), False
        for level in entries:
            if not isinstance(level, list) or len(level) != 3:
                raise QualificationError("SOURCE_SCHEMA_CHANGED: native three-field level")
            px, qty = exact_decimal(level[0]), exact_decimal(level[1])
            count = epoch_ms(level[2])
            # Observed old archive has trailing [0,0,0] snapshot placeholders.
            # This exception is deliberately NOT valid for updates or other zeros.
            if px == 0 and qty == 0 and count == 0 and row["action"] == "snapshot":
                padded = True
                padding += 1
                continue
            if padded or px <= 0 or qty < 0 or px in seen:
                raise QualificationError("invalid/interior padding, price or quantity")
            if row["action"] == "snapshot" and (qty == 0 or count == 0):
                raise QualificationError("nonpositive snapshot liquidity")
            if qty == 0 and count != 0:
                raise QualificationError("zero quantity with nonzero order count")
            seen.add(px)
            levels.append((px, qty, count))
        if row["action"] == "snapshot":
            prices = [item[0] for item in levels]
            if prices != sorted(prices, reverse=side == "bids"):
                raise QualificationError("unsorted snapshot")
        parsed[side] = levels
    parsed["padding"] = padding
    return parsed


def initial_id(inst_id, kind):
    if kind == "SPOT":
        return inst_id in {"ETH-USDT", "BETH-ETH"}
    if kind == "SWAP":
        return inst_id in {"ETH-USDT-SWAP", "ETH-USD-SWAP"}
    if kind == "FUTURES":
        return re.fullmatch(r"ETH-USD-\d{6}", inst_id) is not None
    if kind == "OPTION":
        return re.fullmatch(r"ETH-USD-\d{6}-\d+(?:\.\d+)?-[CP]", inst_id) is not None
    return False


class Hypotheses:
    """Bounded diagnostic only; keep all observed keys, do NOT rank-trim deltas."""
    def __init__(self):
        self.states = None
        self.updates = self.zero_updates = 0
        self.metrics = Counter()

    def accept(self, row):
        if row["action"] == "snapshot":
            actual = {side: {p: (q, n) for p, q, n in row[side]} for side in ("asks", "bids")}
            if self.states is not None and self.updates:
                self.metrics["snapshot_barriers_after_updates"] += 1
                for mode, state in self.states.items():
                    match = all(state[s] == actual[s] for s in actual)
                    self.metrics[mode + "_full_state_matches"] += match
                    top_match = all(
                        sorted(state[s].items(), reverse=s == "bids")[:100]
                        == sorted(actual[s].items(), reverse=s == "bids")[:100]
                        for s in actual)
                    self.metrics[mode + "_top100_matches"] += top_match
                    if self.zero_updates:
                        self.metrics[mode + "_matches_after_zero_updates"] += match
            self.states = {mode: {s: dict(v) for s, v in actual.items()}
                           for mode in ("absolute_delete_zero", "additive_delete_zero", "absolute_ignore_zero")}
            self.updates = self.zero_updates = 0
            return
        if self.states is None:
            self.metrics["updates_before_snapshot"] += 1
            return
        self.updates += 1
        for side in ("asks", "bids"):
            for px, qty, orders in row[side]:
                self.zero_updates += qty == 0
                self.metrics["positive_price_zero_quantity_entries"] += qty == 0
                for mode, state in self.states.items():
                    if qty == 0:
                        if mode != "absolute_ignore_zero":
                            state[side].pop(px, None)
                    elif mode == "additive_delete_zero":
                        with localcontext() as ctx:
                            ctx.prec = 512  # bounded 128-digit/scale inputs; no binary float
                            state[side][px] = (state[side].get(px, (Decimal(0), 0))[0] + qty, orders)
                    else:
                        state[side][px] = (qty, orders)
                    if len(state[side]) > 4096:
                        raise QualificationError("hypothesis state bound; no rank-trim fallback")


def inspect_tar(path, item, *, expanded_max=2 * 1024**3, parse_max=64 * 1024**2,
                member_parse_max=8 * 1024**2, records_max=200_000, line_max=1024**2):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 512 * 1024**2:
        raise QualificationError("raw path/size")
    digest = hashlib.sha256()
    with path.open("rb") as raw:
        if raw.read(2) != b"\x1f\x8b":
            raise QualificationError("expected gzip magic")
        raw.seek(0)
        for block in iter(lambda: raw.read(256 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != item["raw_sha256"]:
        raise QualificationError("captured source hash changed")
    members, names, total_parse, total_records = [], set(), 0, 0
    day_start = int(datetime.fromisoformat(item["day"]).replace(tzinfo=timezone.utc).timestamp()) * 1000
    started = time.monotonic()
    with gzip.open(path, "rb") as compressed:
        expanded = ExpandedReader(compressed, expanded_max)
        with tarfile.open(fileobj=expanded, mode="r|") as archive:
            for member in archive:
                name = PurePosixPath(member.name)
                if (name.is_absolute() or ".." in name.parts or "\\" in member.name
                        or str(name) in names or len(names) >= 2048 or not member.isfile()
                        or member.size < 0 or member.size > expanded_max):
                    raise QualificationError("unsafe tar member or member bound")
                names.add(str(name))
                match = MEMBER.fullmatch(member.name)
                if not match or match["day"] != item["day"] or not initial_id(match["id"], item["inst_type"]):
                    raise QualificationError("unqualified member name/date/instrument family")
                event = {"name": member.name, "member_ordinal": len(members), "inst_id": match["id"],
                         "declared_expanded_bytes": member.size, "profile": PROFILE}
                actions, deltas, errors = Counter(), Counter(), []
                hypothesis = Hypotheses()
                parsed_bytes = records = padding = backwards = equal = crossed = 0
                previous = first_ts = last_ts = None
                minimum = {"asks": 401, "bids": 401}
                maximum = {"asks": 0, "bids": 0}
                thin = empty_updates = 0
                handle = archive.extractfile(member)  # stream only; never extract to disk
                if handle is None:
                    raise QualificationError("missing regular member stream")
                with handle:
                    while parsed_bytes < member_parse_max and total_parse < parse_max and total_records < records_max:
                        line = handle.readline(line_max + 1)
                        if not line:
                            break
                        parsed_bytes += len(line)
                        total_parse += len(line)
                        if len(line) > line_max or total_parse > parse_max:
                            raise BudgetExceeded("line/aggregate parsed byte cap")
                        try:
                            row = native_record(strict_json(line), match["id"])
                            ts = row["ts"]
                            if not day_start <= ts < day_start + 86_400_000:
                                raise QualificationError("timestamp unit/day outside qualified UTC bucket")
                            if previous is not None:
                                backwards += ts < previous
                                equal += ts == previous
                                if ts >= previous:
                                    deltas[ts - previous] += 1
                            previous = last_ts = ts
                            if first_ts is None:
                                first_ts = ts
                            actions[row["action"]] += 1
                            padding += row["padding"]
                            if row["action"] == "snapshot":
                                for side in minimum:
                                    minimum[side] = min(minimum[side], len(row[side]))
                                    maximum[side] = max(maximum[side], len(row[side]))
                                thin += any(len(row[s]) < 100 for s in minimum)
                                crossed += bool(row["asks"] and row["bids"] and row["bids"][0][0] >= row["asks"][0][0])
                            else:
                                empty_updates += not row["asks"] and not row["bids"]
                            hypothesis.accept(row)
                            records += 1
                            total_records += 1
                        except (ValueError, TypeError, KeyError) as exc:
                            errors.append({"physical_row_ordinal": records, "error": str(exc)})
                            break
                event.update(records_inspected=records, bytes_parsed=parsed_bytes,
                             full_member_parsed=parsed_bytes == member.size and not errors,
                             actions=dict(actions), padding_entries=padding, first_ts_ms=first_ts, last_ts_ms=last_ts,
                             timestamp_decreases=backwards, same_ts_adjacent=equal,
                             event_delta_ms_top20=deltas.most_common(20), snapshot_depth_min=minimum,
                             snapshot_depth_max=maximum, thin_snapshots=thin, crossed_snapshots=crossed,
                             empty_array_updates=empty_updates, hypotheses=dict(hypothesis.metrics), errors=errors,
                             shape_qualified=records > 0 and not errors and backwards == 0)
                members.append(event)
        # tar EOF is not gzip EOF. Drain to verify CRC and count trailing bytes.
        while expanded.read(256 * 1024):
            pass
    return {"filename": item["filename"], "raw_sha256": digest.hexdigest(),
            "compressed_bytes": path.stat().st_size, "expanded_bytes": expanded.received,
            "gzip_crc_verified": True, "tar_inventory_complete": True,
            "parsed_bytes": total_parse, "records_inspected": total_records, "members": members,
            "seconds": round(time.monotonic() - started, 3), "shape_qualified_all_members": all(m["shape_qualified"] for m in members),
            "sequence_available": False, "continuity": "UNVERIFIABLE_NO_SEQUENCE",
            "cadence": "MEASURED_PREFIX_DISTRIBUTION_NOT_FIXED_GRID",
            "historical_units_qualified": False, "production_replay_qualified": False,
            "snapshot_completeness": "OBSERVED_DEPTH_ONLY_NOT_INDEPENDENTLY_CERTIFIED"}


def run():
    capture = strict_json(CAPTURE.read_bytes())
    if capture["status"] != "CAPTURED_NOT_QUALIFIED" or len(capture["results"]) != 6:
        raise QualificationError("expected complete six-sample capture")
    base = RUNTIME / "state/okx_historical/phase_h02"
    lockfd = os.open(base / "metadata.lock", os.O_RDWR | os.O_NOFOLLOW)
    with os.fdopen(lockfd, "r+") as lock:
        fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        folder = base / datetime.now(timezone.utc).strftime("inspection-%Y%m%dT%H%M%S%fZ")
        folder.mkdir(mode=0o750)
        resource.setrlimit(resource.RLIMIT_AS, (4 * 1024**3, 4 * 1024**3))
        resource.setrlimit(resource.RLIMIT_CPU, (120, 120))
        resource.setrlimit(resource.RLIMIT_NOFILE, (128, 128))
        os.sched_setaffinity(0, set(sorted(os.sched_getaffinity(0))[:2]))
        def deadline(signum, frame):
            raise BudgetExceeded("offline inspection 300s deadline")
        signal.signal(signal.SIGALRM, deadline)
        signal.alarm(300)
        results, total, terminal = [], 0, None
        try:
            for item in capture["results"]:
                path = Path(item["raw_path"])
                if path.parent != CAPTURE.parent / "raw":
                    raise QualificationError("raw path outside pinned capture")
                per_member = 128 * 1024 if item["inst_type"] == "OPTION" else 8 * 1024**2
                if item["scope"] == "BETH-ETH":
                    per_member = 32 * 1024**2
                result = inspect_tar(path, item, expanded_max=min(2 * 1024**3, 4 * 1024**3 - total), member_parse_max=per_member)
                results.append(result)
                total += result["expanded_bytes"]
                atomic_evidence(folder / f"result-{len(results):02}.json", encoded(result))
                print(json.dumps({"sample": item["filename"], "members": len(result["members"]),
                                  "records": result["records_inspected"], "expanded_bytes": result["expanded_bytes"]}), flush=True)
        except (OSError, ValueError, tarfile.TarError, EOFError) as exc:
            terminal = type(exc).__name__ + ": " + str(exc)
        finally:
            signal.alarm(0)
        report = {"capture_report": str(CAPTURE), "source_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  "results": results, "expanded_bytes": total, "terminal_stop": terminal,
                  "status": "INSPECTED_WITH_EXPLICIT_QUALIFICATION_LIMITS" if len(results) == 6 else "INCOMPLETE",
                  "max_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                  "cpu_seconds": resource.getrusage(resource.RUSAGE_SELF).ru_utime + resource.getrusage(resource.RUSAGE_SELF).ru_stime,
                  "source_qualified": False, "canonical_writes": 0, "network_requests": 0}
        atomic_evidence(folder / "report.json", encoded(report))
        print(json.dumps({"evidence": str(folder / "report.json"), "status": report["status"], "terminal_stop": terminal}))


if __name__ == "__main__":
    run()
