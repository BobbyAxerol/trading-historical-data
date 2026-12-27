"""Read-only V06 page auditor, not a launcher or an acceptance certificate.

Reuse the native request/normalizer/schema. Parse each retained response once
and decode at most one <=300-row part. Do not instantiate a writable journal,
repair SQLite, fetch, infer EOF, publish, or clear revisions/unchanged rows.
The separately budgeted caller owns actual writer/pin/accounting admission,
the immutable page inventory, global reconciliation and reader benchmarks.
"""
from contextlib import ExitStack
from dataclasses import asdict
from decimal import Decimal
import hashlib
import os
from pathlib import Path
import re
import stat

from .catalog import epoch_ms, strict_json
from .client import decode_envelope
from .venue_bars import RATIO_FIELDS, require
from .venue_journal import INTS, NUMERIC, TEXT, Request, encoded, schema
from .venue_native_rest import CORE5, MinuteRequest

MIB = 1024**2
COLUMNS = frozenset((*INTS, *NUMERIC, *TEXT, 'quality_flags'))
KINDS = frozenset(('open_interest', *RATIO_FIELDS))


def request_binding(request):
    """Reuse the frozen request profile, including empty-window validation."""
    require(type(request) in (MinuteRequest, Request), 'V06_PAGE_EXPLICIT_REQUEST')
    request.params()
    require(type(request) is MinuteRequest or (request.kind in KINDS
        and request.instrument['inst_id'] in {s+'-USDT-SWAP' for s in CORE5}),
        'V06_PAGE_ONLY_CAPTURED_MINUTE_OR_CORE5_METRICS')
    binding = hashlib.sha256(encoded(asdict(request))).hexdigest()
    return binding, 300 if type(request) is MinuteRequest else 100


def header(page, request):
    """Validate the exact bounded request/page binding before any file access."""
    binding, limit = request_binding(request)
    require(isinstance(page, dict) and page.get('binding') == binding
        and all(type(page.get(k)) is int and 0 <= page[k] <= 150000
            for k in ('ordinal', 'selected', 'written', 'unchanged', 'revisions')),
        'V06_PAGE_EXACT_BINDING_AND_COUNTS')
    require(page['selected'] <= limit and page['written']+page['unchanged'] == page['selected']
        and page['revisions'] <= page['written'], 'V06_PAGE_COUNTS_RECONCILE')
    prefix = binding+'/page-'+format(page['ordinal'], '06d')
    require(page.get('raw_path') == prefix+'.json' and isinstance(page.get('raw_sha'), str)
        and re.fullmatch('[0-9a-f]{64}', page['raw_sha']), 'V06_PAGE_RAW_PATH_PIN')
    if page['written']:
        require(page.get('part_path') == prefix+'.parquet' and isinstance(page.get('part_sha'), str)
            and re.fullmatch('[0-9a-f]{64}', page['part_sha']), 'V06_PAGE_PART_PATH_PIN')
    else:
        require(page.get('part_path') is None and page.get('part_sha') is None,
            'V06_PAGE_ZERO_WRITTEN_HAS_NO_PART')
    return binding, limit


def audit_page(raw, part_rows, page, request):
    """Exact raw->normalized projection for one committed page, without IO.

    The returned source rows include unchanged overlaps: a later global audit
    must reconcile them, not silently discard them based on the journal count.
    Footer/physical codec/hash validation belongs to read_and_audit_page.
    """
    binding, limit = header(page, request)
    require(type(raw) is bytes and 0 < len(raw) <= 4*MIB
        and hashlib.sha256(raw).hexdigest() == page['raw_sha'], 'V06_PAGE_RAW_HASH_OR_BOUND')
    require(isinstance(part_rows, (list, tuple)) and len(part_rows) == page['written'] <= limit,
        'V06_PAGE_BOUNDED_DECODED_PART')
    doc = strict_json(raw)
    require(isinstance(doc, dict) and set(doc) == {'binding', 'cursor', 'observed_at_ms', 'response'}
        and doc['binding'] == binding and type(doc['observed_at_ms']) is int
        and doc['observed_at_ms'] > 0 and isinstance(doc['response'], str),
        'V06_PAGE_ORIGINAL_ENVELOPE_BINDING')
    cursor = doc['cursor']
    require(cursor is None or isinstance(cursor, str) and cursor.isdigit(), 'V06_PAGE_CURSOR_TYPE')
    require((cursor is None) == (page['ordinal'] == 0), 'V06_PAGE_CURSOR_ORDINAL_BINDING')
    request.params(cursor)  # preserve the native request's grid/interval checks
    upper = request.end_ms if cursor is None else int(cursor)
    require(request.start_ms < upper <= request.end_ms, 'V06_PAGE_CURSOR_WITHIN_REQUEST')
    response = doc['response'].encode()
    require(len(response) <= 2*MIB, 'V06_PAGE_RESPONSE_BOUND')
    original = decode_envelope(response)
    require(len(original) <= limit, 'V06_PAGE_SOURCE_ROW_BOUND')
    source_sha = hashlib.sha256(response).hexdigest()
    stamps, normalized = [], {}
    for value in original:
        stamp = epoch_ms(value[0] if isinstance(value, list) else value['fundingTime'])
        stamps.append(stamp)
        row = request.normalize(value, observed_ms=doc['observed_at_ms'], source_sha256=source_sha)
        if row is not None and request.start_ms <= row['time'] < request.end_ms:
            normalized[row['time']] = row
    require(len(stamps) == len(set(stamps)), 'V06_PAGE_NO_DUPLICATE_NATIVE_KEYS')
    if stamps:
        require(min(stamps) < upper and max(stamps) <= upper, 'V06_PAGE_STRICT_OLDER_PROGRESS')
    require(page.get('min_ms') == (min(stamps) if stamps else None)
        and page.get('max_ms') == (max(stamps) if stamps else None)
        and page['selected'] == len(normalized), 'V06_PAGE_SOURCE_BOUNDS_OR_SELECTION')
    times = []
    for row in part_rows:
        require(isinstance(row, dict) and set(row) == COLUMNS, 'V06_PAGE_EXACT_SCHEMA_COLUMNS')
        require(all(row[k] is None or isinstance(row[k], Decimal) and row[k].is_finite() for k in NUMERIC)
            and all(row[k] is None or type(row[k]) is int for k in INTS)
            and all(row[k] is None or isinstance(row[k], str) for k in TEXT),
            'V06_PAGE_EXACT_PHYSICAL_TYPES_NO_FLOAT')
        stamp = row['time']; expected = normalized.get(stamp)
        require(expected is not None and all(row[k] == expected.get(k) for k in COLUMNS),
            'V06_PAGE_NATIVE_VALUE_OR_PROVENANCE_MISMATCH')
        times.append(stamp)
    require(times == sorted(set(times)), 'V06_PAGE_PART_ORDER_AND_UNIQUE_KEYS')
    next_cursor = min(stamps) if stamps else cursor
    disposition = ('SOURCE_EMPTY_UNRESOLVED' if not stamps else
        'REQUEST_BOUNDARY_REACHED' if next_cursor <= request.start_ms else 'PAGE_COMMITTED_NOT_COMPLETE')
    return dict(status='EXACT_PAGE_PROJECTION_PASS_NOT_GLOBAL_ACCEPTANCE', binding=binding,
        ordinal=page['ordinal'], source_sha256=source_sha, source_cursor=cursor,
        next_cursor=next_cursor,
        source_disposition=disposition, source_rows=len(original), written_rows=len(part_rows),
        unchanged_rows_require_global_reconciliation=page['unchanged'],
        revision_rows=page['revisions'], revision_blocks_clean_candidate=page['revisions'] > 0,
        normalized_source_rows=[normalized[k] for k in sorted(normalized)],
        written_source_times=times,
        data_accepted=False, source_history_complete=False, empty_means_eof=False,
        consumer_released=False, runtime_writes=0, raw_deleted=0)


def _identity(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _read(root, relative, pin, maximum, guard, charge):
    path = root/relative
    require(path.resolve() == path and not path.is_symlink(), 'V06_PAGE_PHYSICAL_MEMBER_ONLY')
    root_before = root.stat(follow_symlinks=False)
    guard()
    # Anchor both components to directory FDs. Checking resolve() followed by
    # a full-path open alone permits an ancestor swap between those calls.
    directory_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    binding, leaf = relative.split('/')
    with ExitStack() as stack:
        root_fd = os.open(root, directory_flags)
        stack.callback(os.close, root_fd)
        require(_identity(os.fstat(root_fd)) == _identity(root_before),
            'V06_PAGE_ROOT_IDENTITY_CHANGED')
        folder_before = os.stat(binding, dir_fd=root_fd, follow_symlinks=False)
        folder_fd = os.open(binding, directory_flags, dir_fd=root_fd)
        stack.callback(os.close, folder_fd)
        require(stat.S_ISDIR(folder_before.st_mode)
            and _identity(os.fstat(folder_fd)) == _identity(folder_before),
            'V06_PAGE_FOLDER_IDENTITY_CHANGED')
        # Nonblocking is harmless on regular files and avoids hanging on a
        # substituted FIFO before fstat can reject its nonregular type.
        fd = os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=folder_fd)
        handle = stack.enter_context(os.fdopen(fd, 'rb'))
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_dev == root_before.st_dev
            and 0 < before.st_size <= maximum, 'V06_PAGE_REGULAR_SAME_DEVICE_AND_BOUND')
        charge('read_bytes', before.st_size)  # reserve before reading, never refund
        raw = handle.read(before.st_size+1)
        require(len(raw) == before.st_size and _identity(before) == _identity(os.fstat(fd))
            == _identity(os.stat(leaf, dir_fd=folder_fd, follow_symlinks=False))
            and hashlib.sha256(raw).hexdigest() == pin,
            'V06_PAGE_FILE_IDENTITY_OR_HASH_CHANGED')
        require(_identity(os.fstat(root_fd)) == _identity(root_before)
            == _identity(root.stat(follow_symlinks=False))
            and _identity(os.fstat(folder_fd)) == _identity(folder_before)
            == _identity(os.stat(binding, dir_fd=root_fd, follow_symlinks=False))
            and root.resolve() == root and path.resolve() == path,
            'V06_PAGE_DIRECTORY_IDENTITY_CHANGED_DURING_READ')
    guard()
    return raw, dict(path=relative, sha256=pin, identity=list(_identity(before)),
        root_identity=list(_identity(root_before)),
        directory_identity=list(_identity(folder_before)))


def read_and_audit_page(root, page, request, *, guard, charge, terminal_guard):
    """Actual immutable byte/Arrow audit; only after separate scan admission.

    terminal_guard MUST independently confirm the exact writer is quiescent;
    a caller-supplied fixture callback is not actual container evidence. This
    API never opens SQLite or acquires/recreates a writer lock. One bounded
    raw read and one part read; hash and Arrow use those same bytes, not a
    second path open. The outer worker must also meter actual rchar/RSS/CPU.
    """
    require(callable(terminal_guard) and callable(guard) and callable(charge),
        'V06_PAGE_EXPLICIT_ADMISSION_AND_METERS')
    terminal_guard(); guard(); header(page, request)
    root = Path(root)
    require(root.is_absolute() and root.resolve() == root and root.is_dir()
        and not root.is_symlink(), 'V06_PAGE_PHYSICAL_JOURNAL_ROOT')
    raw, raw_proof = _read(root, page['raw_path'], page['raw_sha'], 4*MIB, guard, charge)
    proofs = [raw_proof]
    rows = []
    if page['part_path'] is not None:
        import pyarrow as pa
        import pyarrow.parquet as pq
        part, part_proof = _read(root, page['part_path'], page['part_sha'], 16*MIB, guard, charge)
        proofs.append(part_proof)
        with pq.ParquetFile(pa.BufferReader(part), thrift_string_size_limit=MIB,
                thrift_container_size_limit=8192) as reader:
            require(reader.schema_arrow.equals(schema(), check_metadata=True)
                and reader.metadata.num_rows == page['written'] and reader.num_row_groups == 1
                and reader.metadata.row_group(0).total_byte_size <= 8*MIB,
                'V06_PAGE_PHYSICAL_SCHEMA_FOOTER_OR_DECODE_BOUND')
            charge('decode_bytes', reader.metadata.row_group(0).total_byte_size)
            table = reader.read(use_threads=False)
            require(table.get_total_buffer_size() <= 8*MIB, 'V06_PAGE_OWNED_ARROW_BYTES')
            rows = table.to_pylist()
    result = audit_page(raw, rows, page, request)
    terminal_guard(); guard()
    require(root.resolve() == root and all(
        (root/p['path']).resolve() == root/p['path']
        and list(_identity(root.stat(follow_symlinks=False))) == p['root_identity']
        and list(_identity((root/p['path']).parent.stat(follow_symlinks=False))) == p['directory_identity']
        and list(_identity((root/p['path']).stat(follow_symlinks=False))) == p['identity']
        for p in proofs),
        'V06_PAGE_PHYSICAL_IDENTITY_CHANGED_DURING_AUDIT')
    result['physical_files'] = proofs
    return result
