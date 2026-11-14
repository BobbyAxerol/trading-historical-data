"""Measure exactly A1's incoming-row preparation, without INSERT or final sort.

Only a complete physical part is a valid denominator. No input receipt or
seven prefix-proof semantic modules are amended; this is not acceptance.
"""
import json
from pathlib import Path
import time

from collectors.okx.history_storage import LEGACY_NUMERIC_PROFILE
from collectors.okx.history_snapshot import safe
from collectors.okx.nonbook_archive import market_digest
from collectors.okx.nonbook_input import groups
from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import sha
from tools.okx_overnight.a1_exact import exact_checker
from tools.okx_overnight.a1_pipeline import promote_checked_table
from tools.okx_overnight.a1_meter import process_io


def incoming(table, report, ordinal, guard):
    """Same all-row check/digest/promotion/ordinal fields as unchanged build."""
    import pyarrow as pa
    require(type(ordinal) is int and ordinal >= 0, 'NORM_EXACT_START_ORDINAL')
    check = exact_checker(report)
    values = table.to_pylist(); digests = []
    for number, row in enumerate(values):
        if number % 256 == 0: guard()
        check(row); digests.append(market_digest(row))
    promoted = promote_checked_table(table, report.get('numeric_profile', LEGACY_NUMERIC_PROFILE))
    promoted = promoted.append_column('_market_digest', pa.array(digests, pa.string()))
    promoted = promoted.append_column('_ingest_ordinal', pa.array(range(ordinal, ordinal+len(values)), pa.int64()))
    promoted = promoted.append_column('_trade_digits', pa.array([str(int(row['trade_id'] or '0')) for row in values], pa.string()))
    return promoted.append_column('_trade_len', pa.array([len(str(int(row['trade_id'] or '0'))) for row in values], pa.int32()))


def measure(item, *, guard, charge):
    """Full SHA/schema/rows for one authentic whole part; writes no DB/payload."""
    import pyarrow.parquet as pq
    root = Path(item['artifact']['root']); part_ref = item['part']
    require(root.is_absolute() and root.resolve() == root, 'NORM_PHYSICAL_SOURCE')
    receipt = safe(root, 'candidate.json'); charge(2*receipt.stat().st_size)
    require(sha(receipt) == item['artifact']['report_sha256'], 'NORM_RECEIPT_HASH')
    report = json.loads(receipt.read_bytes())
    matches = [ref for ref in report['parts'] if ref['path'] == part_ref['path']]
    require(len(matches) == 1 and all(matches[0][k] == part_ref[k] for k in ('path','sha256','bytes','rows')),
        'NORM_EXACT_WHOLE_PART')
    ref = matches[0]; path = safe(root, ref['path']); before = path.stat()
    signature = lambda st: [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]
    require(0 < ref['rows'] <= 65536 and before.st_size == ref['bytes'] <= 16*1024**2,
        'NORM_BOUNDED_WHOLE_PART')
    guard(); cpu = time.process_time(); start = time.monotonic(); reads = process_io()['rchar']
    charge(3*ref['bytes']); require(sha(path) == ref['sha256'], 'NORM_PART_HASH')
    rows = batches = 0
    with pq.ParquetFile(path) as part:
        for table in groups(report, part, ref, numeric_profile=report.get('numeric_profile', LEGACY_NUMERIC_PROFILE)):
            prepared = incoming(table, report, rows, guard)
            rows += prepared.num_rows; batches += 1; del prepared, table
    require(rows == ref['rows'] and signature(before) == signature(path.stat())
        and sha(receipt) == item['artifact']['report_sha256'], 'NORM_ALL_ROWS_UNCHANGED_SOURCE')
    return dict(status='WHOLE_PART_NORMALIZATION_MEASURED_NOT_ACCEPTANCE', rows=rows,
        batches=batches, cpu_seconds=time.process_time()-cpu, wall_seconds=time.monotonic()-start,
        rchar_bytes=process_io()['rchar']-reads, physical_bytes=ref['bytes'],
        report_sha256=item['artifact']['report_sha256'], part=dict(part_ref),
        db_opened=False, inserted_rows=0, full_sort_measured=False, source_accepted=False)
