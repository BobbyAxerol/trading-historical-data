"""Exact numeric archive normalization/pilot. Never certifies unknown book semantics.

This file is also a standalone offline worker, delivered through stdin to the
existing pinned image. It has no provider client, release writer, or unlink(raw).
"""
from __future__ import annotations

import collections
import datetime as dt
from decimal import Decimal
import gzip
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import resource
import shutil
import tarfile
import time

MIB = 1024**2
GIB = 1024**3
SCALE = 9
FIELDS = {"instId", "action", "ts", "asks", "bids"}
MEMBER = re.compile(r"(?P<id>[A-Z0-9.-]+)-L2orderbook-400lv-(?P<day>\d{4}-\d{2}-\d{2})\.data")


class ArchiveError(RuntimeError):
    pass


def sha(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for data in iter(lambda: stream.read(MIB), b""):
            h.update(data)
    return h.hexdigest()


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_json(path, value):
    path = Path(path)
    tmp = path.with_name(path.name + ".tmp")
    with tmp.open("w") as stream:
        json.dump(value, stream, indent=2, sort_keys=True)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(tmp, path)
    sync_dir(path.parent)


def numeric(value, encoding="i64"):
    # String grammar and exact integer arithmetic avoid Decimal context rounding.
    if not isinstance(value, str) or len(value) > 80 or not re.fullmatch(r"\d+(?:\.\d+)?", value):
        raise ArchiveError("unsupported/nonfinite/negative native decimal")
    whole, _, fraction = value.partition(".")
    scale = SCALE if encoding == "i64" else 18
    if len(fraction) > scale:
        if any(c != "0" for c in fraction[scale:]):
            raise ArchiveError("native precision exceeds encoding; never round")
        fraction = fraction[:scale]
    integer = int(whole + fraction.ljust(scale, "0"))
    if encoding == "i64":
        if integer > 2**63 - 1:
            raise ArchiveError("native magnitude exceeds int64; decimal profile required")
        return integer
    if len(str(integer)) > 38:
        raise ArchiveError("native magnitude exceeds Decimal128")
    return Decimal(value)


def parse_message(raw, instrument, encoding="i64"):
    def pairs(values):
        result = {}
        for key, value in values:
            if key in result:
                raise ArchiveError("duplicate JSON field")
            result[key] = value
        return result
    row = json.loads(raw, object_pairs_hook=pairs)
    if not isinstance(row, dict) or set(row) != FIELDS or row["instId"] != instrument:
        raise ArchiveError("message identity/schema drift")
    if row["action"] not in ("snapshot", "update"):
        raise ArchiveError("unknown action")
    if not isinstance(row["ts"], str) or not re.fullmatch(r"[0-9]{13}", row["ts"]):
        raise ArchiveError("timestamp must be canonical milliseconds")
    result = [instrument, int(row["action"] == "update"), int(row["ts"])]
    for side in ("bids", "asks"):
        # L400 describes state depth, NOT the maximum mutations in one
        # update. A replacement can contain removals plus new price levels.
        # Preserve every mutation; this is not a Module5/L5000 qualification.
        limit = 400 if row["action"] == "snapshot" else 4096
        if not isinstance(row[side], list) or len(row[side]) > limit:
            raise ArchiveError("unsupported native snapshot/mutation shape or safety cap")
        levels = []
        for entry in row[side]:
            if not isinstance(entry, list) or len(entry) != 3:
                raise ArchiveError("expected exact three-field native level")
            if not isinstance(entry[2], str) or not re.fullmatch(r"[0-9]{1,18}", entry[2]):
                raise ArchiveError("invalid native order count")
            count = int(entry[2])
            if count > 2**63-1:
                raise ArchiveError("native order count overflow")
            levels.append((numeric(entry[0], encoding), numeric(entry[1], encoding), count))
        # Keep all native levels, original order, zeros/padding; no interpretation.
        result.append(levels)
    return result


def schema_for(encoding="i64"):
    import pyarrow as pa
    value = pa.int64() if encoding == "i64" else pa.decimal128(38, 18)
    level = pa.list_(pa.struct([("price", value), ("quantity", value), ("order_count", pa.int64())]))
    return pa.schema([
        ("member_ordinal", pa.int32()), ("row_offset", pa.int64()),
        ("instrument", pa.string()), ("action", pa.uint8()), ("event_ts_ms", pa.int64()),
        ("bids", level), ("asks", level),
    ], metadata={b"schema": b"okx.native_messages.numeric.v1",
                 b"encoding": encoding.encode(), b"native_scale": str(SCALE if encoding == "i64" else 18).encode(),
                 b"quantity_semantics": b"UNQUALIFIED_NATIVE_NO_ECONOMIC_CONVERSION",
                 b"source_order": b"archive/member_ordinal/row_offset; not venue sequence"})


def table_for(rows, encoding="i64"):
    import pyarrow as pa
    schema = schema_for(encoding)
    arrays = [pa.array([row[i] for row in rows], type=schema[i].type) for i in range(5)]
    for index in (5, 6):
        offsets, prices, quantities, counts = [0], [], [], []
        for row in rows:
            for price, qty, count in row[index]:
                prices.append(price); quantities.append(qty); counts.append(count)
            offsets.append(len(prices))
        struct = pa.StructArray.from_arrays([
            pa.array(prices, type=schema[index].type.value_type[0].type),
            pa.array(quantities, type=schema[index].type.value_type[1].type),
            pa.array(counts, type=pa.int64()),
        ], names=["price", "quantity", "order_count"])
        arrays.append(pa.ListArray.from_arrays(pa.array(offsets, type=pa.int32()), struct))
    return pa.Table.from_arrays(arrays, schema=schema)


def table_digest(table):
    import pyarrow as pa
    # Parquet may call nested list children "element" instead of Arrow's
    # "item". Canonicalize the schema before IPC hashing logical values.
    encoding = table.schema.metadata[b"encoding"].decode()
    table = table.cast(schema_for(encoding)).combine_chunks()
    output = pa.BufferOutputStream()
    with pa.ipc.new_stream(output, table.schema) as writer:
        writer.write_table(table, max_chunksize=table.num_rows)
    return hashlib.sha256(output.getvalue()).hexdigest()


def verified_adoption(result_path, item, expected_sha):
    """Reuse a complete immutable numeric result, never trust progress alone."""
    result_path=Path(result_path)
    if result_path.is_symlink() or sha(result_path)!=expected_sha:
        raise ArchiveError('adopted result SHA/path mismatch')
    doc=json.loads(result_path.read_text())
    if (doc.get('status')!='EXACT_NUMERIC_TRANSPORT_VALIDATED_NOT_REPLAY_RELEASED'
            or doc.get('raw')!=item or not doc.get('variants') or doc.get('consumer_released') is not False):
        raise ArchiveError('adopted result scope/status mismatch')
    for meta in doc['variants'].values():
        path=result_path.parent/meta['path']
        if (path.is_symlink() or path.resolve().parent!=result_path.parent.resolve()
                or meta.get('logical_readback')!='PASS' or meta.get('gzip_eof_crc')!='PASS'
                or meta.get('rows')!=doc['rows'] or path.stat().st_size!=meta['bytes'] or sha(path)!=meta['sha256']):
            raise ArchiveError('adopted part integrity/readback mismatch')
    return doc


class Counted(io.RawIOBase):
    def __init__(self, stream, budget):
        self.stream, self.budget, self.count = stream, budget, 0

    def readable(self):
        return True

    def read(self, size=-1):
        data = self.stream.read(min(size if size >= 0 else MIB, MIB))
        self.count += len(data)
        self.budget["expanded"] += len(data)
        if self.budget["expanded"] > self.budget["expanded_cap"]:
            raise ArchiveError("expanded byte ceiling; preserve partial output")
        return data


def messages(path, item, budget):
    """Safe sequential tar/gzip iterator; drain gzip to EOF to verify CRC."""
    names = set()
    with gzip.open(path, "rb") as compressed:
        counter = Counted(compressed, budget)
        with tarfile.open(fileobj=counter, mode="r|") as archive:
            for ordinal, member in enumerate(archive):
                name = PurePosixPath(member.name)
                match = MEMBER.fullmatch(member.name)
                if (not member.isfile() or name.is_absolute() or ".." in name.parts or "\\" in member.name
                        or member.name in names or ordinal >= 4096 or not match
                        or match["day"] != item["day"] or member.size > 32*GIB):
                    raise ArchiveError("unsafe/unqualified member")
                ident = match["id"]
                kind = item["inst_type"]
                valid = ident == item["product"] if kind in ("SPOT", "SWAP") else bool(re.fullmatch(
                    r"ETH-USD-\d{6}" + (r"-\d+(?:\.\d+)?-[CP]" if kind == "OPTION" else ""), ident))
                if not valid:
                    raise ArchiveError("member outside approved product")
                names.add(member.name)
                stream = archive.extractfile(member)
                with stream:
                    offset = 0
                    while True:
                        raw = stream.readline(4*MIB + 1)
                        if not raw:
                            break
                        if len(raw) > 4*MIB or not raw.endswith(b"\n"):
                            raise ArchiveError("oversized/nonterminated record")
                        yield ordinal, offset, ident, raw, member.name
                        offset += 1
        while counter.read(MIB):
            pass


def encode_archive(path, item, output, budget, guard, *, variants=(("i64", 3),),
                   max_group_bytes=32*MIB, on_group=None):
    # A qualified derivative batch reuses this exact transport, but admits at
    # most 8MiB decoded groups and audits each physical group before writing it.
    # Historical pilots retain their original default/profile and receipts.
    if not 0 < max_group_bytes <= 32*MIB:
        raise ArchiveError("invalid decoded group bound")
    if on_group is not None and (len(variants) != 1 or variants[0][0] != 'i64'):
        raise ArchiveError("qualification callback requires one exact int64 variant")
    import pyarrow as pa
    import pyarrow.parquet as pq
    output.mkdir(parents=True, exist_ok=False)
    start, cpu = time.monotonic(), time.process_time()
    if sha(path) != item["raw_sha256"]:
        raise ArchiveError("input SHA mismatch")
    writers, metadata, rows, source_bytes = {}, {}, [], 0
    members, row_count, actions, last_ts = {}, 0, collections.Counter(), {}
    regressions = outside_day = same_ts = 0
    native_maxima={action:{side:0 for side in ('bids','asks')} for action in ('snapshot','update')}
    wide_updates=[]
    day_start = int(dt.datetime.fromisoformat(item["day"]).replace(tzinfo=dt.timezone.utc).timestamp())*1000
    expanded_before = budget["expanded"]
    for encoding, level in variants:
        key = f"{encoding}-zstd{level}"
        pending = output/(key + ".pending.parquet")
        writers[key] = pq.ParquetWriter(pending, schema_for(encoding), compression="zstd",
                                        compression_level=level, use_dictionary=True, write_statistics=True,
                                        version="2.6", data_page_size=MIB)
        metadata[key] = {"encoding": encoding, "codec": f"zstd{level}", "row_groups": [], "table_bytes": 0}

    def flush():
        nonlocal rows, source_bytes, row_count
        if not rows:
            return
        guard()
        for encoding in sorted(set(v[0] for v in variants)):
            converted = [(o, r, *parse_message(raw, ident, encoding)) for o, r, ident, raw in rows]
            def write_group(values):
                table = table_for(values, encoding)
                size = table.get_total_buffer_size()
                if size > max_group_bytes:
                    del table
                    if len(values) == 1:
                        raise ArchiveError("one decoded record exceeds admitted group bound")
                    middle = len(values)//2
                    write_group(values[:middle]); write_group(values[middle:])
                    return
                guard()
                digest = table_digest(table)
                for key, writer in writers.items():
                    if metadata[key]["encoding"] != encoding:
                        continue
                    if on_group is not None:
                        on_group(values, len(metadata[key]["row_groups"]))
                    writer.write_table(table, row_group_size=table.num_rows)
                    group = {"logical_sha256": digest, "rows": table.num_rows, "arrow_bytes": size,
                             "first_cursor": list(values[0][:2]), "last_cursor": list(values[-1][:2]),
                             "min_ts_ms": min(r[4] for r in values), "max_ts_ms": max(r[4] for r in values),
                             "instruments": sorted({r[2] for r in values})}
                    metadata[key]["row_groups"].append(group)
                    metadata[key]["table_bytes"] += table.nbytes
            write_group(converted)
            del converted
        row_count += len(rows)
        rows, source_bytes = [], 0
        atomic_json(output/"progress.json", {"rows": row_count, "expanded_bytes": budget["expanded"]-expanded_before,
                                             "updated_at": dt.datetime.now(dt.timezone.utc).isoformat()})

    try:
        for ordinal, offset, ident, raw, member in messages(path, item, budget):
            if rows and (source_bytes + len(raw) > 4*MIB or len(rows) >= 8192):
                flush()
            # Shape/order stats independent of book mutation assumptions.
            row = json.loads(raw)
            stamp = int(row["ts"])
            if ordinal in last_ts:
                regressions += stamp < last_ts[ordinal]
                same_ts += stamp == last_ts[ordinal]
            last_ts[ordinal] = stamp
            outside_day += not day_start <= stamp < day_start + 86400000
            actions[row["action"]] += 1
            for side in ('bids','asks'):
                native_maxima[row['action']][side]=max(native_maxima[row['action']][side],len(row[side]))
            if row['action']=='update' and max(len(row['bids']),len(row['asks']))>400 and len(wide_updates)<10:
                wide_updates.append(dict(member_ordinal=ordinal,row_offset=offset,ts_ms=stamp,
                                         bids=len(row['bids']),asks=len(row['asks'])))
            members.setdefault(ordinal, {"name": member, "instrument": ident, "first_action": row["action"],
                                          "first_ts_ms": stamp, "rows": 0})
            members[ordinal]["last_ts_ms"] = stamp
            members[ordinal]["rows"] += 1
            rows.append((ordinal, offset, ident, raw))
            source_bytes += len(raw)
        flush()
    finally:
        for writer in writers.values():
            writer.close()
    for key, meta in metadata.items():
        pending = output/(key+".pending.parquet")
        with pending.open("rb") as stream:
            os.fsync(stream.fileno())
        reader = pq.ParquetFile(pending)
        if reader.schema_arrow != schema_for(meta["encoding"]):
            raise ArchiveError("Parquet schema changed")
        if reader.num_row_groups != len(meta["row_groups"]) or reader.metadata.num_rows != row_count:
            raise ArchiveError("Parquet count mismatch")
        for index, expected in enumerate(meta["row_groups"]):
            guard()
            table = reader.read_row_group(index, use_threads=False)
            if table_digest(table) != expected["logical_sha256"]:
                raise ArchiveError("Parquet readback exact digest mismatch")
        reader.close()
        final = pending.with_name(key+".parquet")
        os.replace(pending, final)
        sync_dir(output)
        meta.update(path=final.name, bytes=final.stat().st_size, sha256=sha(final),
                    rows=row_count, gzip_eof_crc="PASS", logical_readback="PASS")
    result = {"status": "EXACT_NUMERIC_TRANSPORT_VALIDATED_NOT_REPLAY_RELEASED", "raw": item,
              "rows": row_count, "actions": dict(actions), "members": list(members.values()),
              "timestamp_regressions": regressions, "outside_bucket_records": outside_day,
              "same_ts_records": same_ts, "expanded_bytes": budget["expanded"]-expanded_before,
              "native_level_array_maxima":native_maxima,"wide_update_examples":wide_updates,
              "seconds": time.monotonic()-start, "cpu_seconds": time.process_time()-cpu,
              "peak_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
              "variants": metadata, "replay_qualified": False, "consumer_released": False}
    atomic_json(output/"result.json", result)
    return result


def worker_main():
    os.umask(0o027)
    import pyarrow as pa
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    import pyarrow.parquet as pq
    for encoding in ("i64", "decimal"):
        raw = b'{"instId":"BETH-ETH","action":"snapshot","ts":"1793491200007","bids":[["0.9999","1.000000001","2"]],"asks":[]}'
        expected = table_for([(0, 0, *parse_message(raw, "BETH-ETH", encoding))], encoding)
        sink = pa.BufferOutputStream()
        pq.write_table(expected, sink, compression="zstd")
        actual = pq.read_table(pa.BufferReader(sink.getvalue()))
        if table_digest(actual) != table_digest(expected):
            raise ArchiveError("numeric nested Parquet selftest failed before raw processing")
    if os.environ.get("PRIMUS_HMD_OKX_NUMERIC30_APPROVED") != "approved":
        raise ArchiveError("exact approved offline worker only")
    packet = json.loads(Path("/output/packet.json").read_text())
    if packet["mode"] != "PILOT_EXISTING_RAW_ONLY" or len(packet["inputs"]) != 6:
        raise ArchiveError("unreviewed pilot scope")
    deadline = time.monotonic()+packet["limits"]["wall_seconds"]
    resource.setrlimit(resource.RLIMIT_CPU, (packet["limits"]["cpu_seconds"],)*2)
    os.nice(10)
    budget = {"expanded": 0, "expanded_cap": packet["limits"]["expanded_bytes"]}
    reports = []

    def guard():
        if time.monotonic() > deadline:
            raise ArchiveError("wall deadline")
        if shutil.disk_usage("/output").free < 105*GIB:
            raise ArchiveError("105GiB disk floor")
        used = sum(p.stat().st_size for p in Path("/output").rglob("*") if p.is_file())
        if used > packet["limits"]["output_bytes"]:
            raise ArchiveError("pilot output budget")
        monitor = json.loads(Path("/monitor/discord_monitor.json").read_text())
        age = (dt.datetime.now(dt.timezone.utc)-dt.datetime.fromisoformat(monitor["updated_at"])).total_seconds()
        if age > 180 or monitor["status"] != "pass" or monitor.get("blocked_checks"):
            raise ArchiveError("new/stale monitor health failure")

    try:
        for item in packet["inputs"]:
            guard()
            adopted=packet.get('adopted',{}).get(item['product'])
            if adopted:
                source=Path('/input')/adopted['result_relative_path']
                if not source.resolve().is_relative_to(Path('/input')):
                    raise ArchiveError('adopted result path escape')
                result=verified_adoption(source,item,adopted['result_sha256'])
                result['adopted_source_result']=adopted['result_relative_path']
                reports.append(result)
                print(json.dumps(dict(event='ARCHIVE_ADOPTED_VERIFIED',product=item['product'],rows=result['rows'])),flush=True)
                continue
            path = Path("/input")/Path(item["raw_path"]).relative_to(packet["input_root"])
            if path.is_symlink() or not path.resolve().is_relative_to(Path("/input")):
                raise ArchiveError("input path escape")
            out = Path("/output")/(item["product"]+"-"+item["day"])
            print(json.dumps({"event": "ARCHIVE_START", "product": item["product"], "day": item["day"]}), flush=True)
            result = encode_archive(path, item, out, budget, guard,
                                    variants=(("i64", 1), ("i64", 3), ("i64", 6), ("decimal", 3)))
            reports.append(result)
            atomic_json("/output/progress.json", {"status": "RUNNING", "completed": len(reports),
                       "total": 6, "expanded_bytes": budget["expanded"], "last_product": item["product"],
                       "updated_at": dt.datetime.now(dt.timezone.utc).isoformat()})
            print(json.dumps({"event": "ARCHIVE_COMPLETE", "product": item["product"], "rows": result["rows"],
                              "seconds": result["seconds"], "bytes": {k:v["bytes"] for k,v in result["variants"].items()}}), flush=True)
        atomic_json("/output/result.json", {"status": "PILOT_COMPLETE_NOT_REPLAY_RELEASED", "reports": reports,
                    "expanded_bytes": budget["expanded"], "unique_completed_expanded_bytes":sum(x['expanded_bytes'] for x in reports),
                    "cumulative_expanded_bytes":packet.get('prior_expanded_bytes',0)+budget['expanded'],
                    "adopted_count":len(packet.get('adopted',{})),"consumer_released": False, "raw_pruned": False})
    except BaseException as exc:
        atomic_json("/output/failure.json", {"status": "STOPPED_PRESERVE_RAW_AND_PARTIALS", "error": f"{type(exc).__name__}: {exc}",
                    "completed": len(reports), "expanded_bytes": budget["expanded"]})
        raise


if __name__ == "__main__":
    worker_main()
