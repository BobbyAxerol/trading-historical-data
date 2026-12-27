"""Bounded ZIP/CSV/JSONL shape inspection; NEVER qualifies update semantics."""
from __future__ import annotations

import csv
import hashlib
import stat
import zipfile
from collections import Counter
from pathlib import Path, PurePosixPath

from .catalog import QualificationError, epoch_ms, exact_decimal, strict_json

BOOK_FIELDS = {"instId", "action", "asks", "bids", "ts"}


def inspect_book_record(row: dict, expected_ids: set[str]) -> dict:
    if not isinstance(row, dict) or set(row) != BOOK_FIELDS:
        raise QualificationError("unknown book field fingerprint; explicit profile required")
    if row["instId"] not in expected_ids or row["action"] not in {"snapshot", "update"}:
        raise QualificationError("unknown instrument/action")
    counts = {}
    for side in ("asks", "bids"):
        entries = row[side]
        if isinstance(entries, str):
            try:
                entries = strict_json(entries)
            except ValueError:
                raise QualificationError("malformed quoted level array") from None
        if not isinstance(entries, list) or len(entries) > 400:
            raise QualificationError("unqualified L400 message entry count")
        seen_prices = set()
        for item in entries:
            if not isinstance(item, list) or len(item) != 3:
                raise QualificationError("unknown archive level layout (not REST/WS four-field)")
            px, qty = exact_decimal(item[0], positive=True), exact_decimal(item[1])
            if qty < 0 or px in seen_prices:
                raise QualificationError("negative quantity/duplicate price")
            seen_prices.add(px)
            epoch_ms(item[2])  # Non-negative integral order count, not event time.
        counts[side] = len(entries)
    return {"ts_ms": epoch_ms(row["ts"]), "action": row["action"],
            "message_entry_counts_not_state_depth": counts}


def inspect_book_zip(path: Path, *, expected_ids: set[str], max_compressed: int = 512*1024**2,
                     max_expanded: int = 2*1024**3, max_records: int = 100_000,
                     max_line_bytes: int = 1024**2) -> dict:
    """No extraction, input-order preserved, finite bytes/rows/members/ratio."""
    if path.is_symlink() or not path.is_file() or path.stat().st_size > max_compressed:
        raise QualificationError("archive path/compressed byte cap")
    if not expected_ids or not zipfile.is_zipfile(path):
        raise QualificationError("missing IDs or ZIP magic")
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(64*1024), b""):
            digest.update(block)
    total, count, previous, backwards, equal = 0, 0, None, 0, 0
    actions, members = Counter(), []
    old_field_limit = csv.field_size_limit()
    try:
        csv.field_size_limit(max_line_bytes)
        with zipfile.ZipFile(path) as archive:
            infos, names = archive.infolist(), set()
            if not 1 <= len(infos) <= 8 or sum(i.file_size for i in infos) > max_expanded:
                raise QualificationError("member count/declared expansion cap")
            for info in infos:
                name = PurePosixPath(info.filename)
                mode = stat.S_IFMT(info.external_attr >> 16)
                if (name.is_absolute() or ".." in name.parts or "\\" in info.filename
                        or str(name) in names or info.is_dir() or info.flag_bits & 1
                        or mode not in (0, stat.S_IFREG) or info.file_size > max_expanded
                        or info.file_size / max(1, info.compress_size) > 200):
                    raise QualificationError("unsafe member/encryption/expansion ratio")
                names.add(str(name))
                if name.suffix.lower() not in {".csv", ".jsonl", ".ndjson"}:
                    raise QualificationError("unknown archive member extension")
                with archive.open(info) as handle:
                    def lines():
                        nonlocal total
                        first_line = True
                        while True:
                            line = handle.readline(max_line_bytes + 1)
                            if not line:
                                break
                            total += len(line)
                            if len(line) > max_line_bytes or total > max_expanded:
                                raise QualificationError("actual expansion/line byte cap")
                            yield line.decode("utf-8-sig" if first_line else "utf-8")
                            first_line = False
                    if name.suffix.lower() == ".csv":
                        reader = csv.DictReader(lines(), strict=True)
                        if reader.fieldnames is None or len(reader.fieldnames) != len(BOOK_FIELDS) or set(reader.fieldnames) != BOOK_FIELDS:
                            raise QualificationError("unknown CSV header fingerprint")
                        records = reader
                    else:
                        records = (strict_json(line) for line in lines())
                    for row in records:
                        count += 1
                        if count > max_records:
                            raise QualificationError("record inspection cap; not a complete parse")
                        parsed = inspect_book_record(row, expected_ids)
                        ts = parsed["ts_ms"]
                        if previous is not None:
                            backwards += ts < previous
                            equal += ts == previous
                        previous = ts
                        actions[parsed["action"]] += 1
                    members.append({"name": info.filename, "compressed_bytes": info.compress_size,
                                    "expanded_bytes": info.file_size, "crc_checked_by_zip_reader": True})
    except (zipfile.BadZipFile, UnicodeError, csv.Error, ValueError) as exc:
        if isinstance(exc, QualificationError):
            raise
        raise QualificationError("archive decode/CRC failure") from None
    finally:
        csv.field_size_limit(old_field_limit)
    if count == 0:
        raise QualificationError("empty archive is not valid market coverage")
    return {"status": "SHAPE_ONLY_SEMANTICS_UNQUALIFIED", "raw_sha256": digest.hexdigest(),
            "compressed_bytes": path.stat().st_size, "expanded_bytes": total,
            "members": members, "records": count, "actions": dict(actions),
            "physical_order_preserved": True, "timestamp_decreases": backwards,
            "same_timestamp_adjacent_records": equal, "sequence_observability": "NONE_IN_THIS_SHAPE",
            "snapshot_completeness": "UNQUALIFIED", "quantity_mutation_and_zero_rule": "UNQUALIFIED",
            "cadence": "UNKNOWN", "bootstrap_allowed": False, "replay_qualified": False}
