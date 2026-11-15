"""Private V06 minute shard writer; NOT lifecycle/global/release authority.

Consumes one reconciled MinuteBatches callback, never a full series/month.
Reuse the public schema/projection/row validator. Caller owns original-source
audit, quarantine/lifecycle, finite admission, full-window close and global
overlap/index/reader/user gates. Shards remain private even after readback.
"""
import hashlib
from decimal import Decimal
import os
from pathlib import Path
import re
import stat

from .venue_bars import Instrument, require
from .venue_journal import encoded
from .venue_native_rest import MinuteRequest
from .venue_page_acceptance import request_binding
from .venue_views import _bar

MIB = 1024**2
MAX_ROWS, MAX_ENCODED, MAX_ARROW, MAX_FILE = 4096, 8*MIB, 16*MIB, 16*MIB


def input_digest(rows):
    """Length-framed exact native values/provenance; no whole-series buffer."""
    result = hashlib.sha256()
    for row in rows:
        raw = encoded(row)
        result.update(len(raw).to_bytes(8, 'big')); result.update(raw)
    return result.hexdigest()


def validate_batch(batch, request):
    """Pure bounded contract checks, not source-proof authentication."""
    require(type(request) is MinuteRequest, 'V06_CANONICAL_MINUTE_REQUEST')
    binding, _ = request_binding(request)
    require(isinstance(batch, dict) and batch.get('binding') == binding
        and type(batch.get('ordinal')) is int and 0 <= batch['ordinal'] < 150000
        and batch.get('status') == 'PRIVATE_BATCH_NOT_CANONICAL_ACCEPTANCE'
        and batch.get('consumer_released') is False, 'V06_CANONICAL_PRIVATE_BOUND_BATCH')
    rows = batch.get('rows')
    require(isinstance(rows, list) and 0 < len(rows) <= MAX_ROWS,
        'V06_CANONICAL_INPUT_ROW_BOUND')
    instrument = Instrument(**request.instrument).validate()
    previous = None; total = 0
    for row in rows:
        require(isinstance(row, dict), 'V06_CANONICAL_INPUT_ROW')
        native = _bar(row, '1m')
        require((native.inst_id,native.inst_type,native.base,native.quote,native.expiry_ms)
            == (instrument.inst_id,instrument.inst_type,instrument.base,instrument.quote,instrument.expiry_ms),
            'V06_CANONICAL_EXACT_NATIVE_PRODUCT')
        stamp = row['time']
        require(request.start_ms <= stamp < request.end_ms
            and (previous is None or previous < stamp), 'V06_CANONICAL_SORTED_OWNED_RANGE')
        require(instrument.listed_ms is None or stamp+60000 > instrument.listed_ms,
            'V06_CANONICAL_NO_PRE_LISTING_OVERRIDE')
        total += len(encoded(row)); previous = stamp
        require(total <= MAX_ENCODED, 'V06_CANONICAL_ENCODED_BYTE_BOUND')
    require(type(batch.get('encoded_row_bytes')) is int and batch['encoded_row_bytes'] == total
        and type(batch.get('first_ms')) is type(batch.get('last_ms')) is int
        and batch['first_ms'] == rows[0]['time'] and batch['last_ms'] == rows[-1]['time'],
        'V06_CANONICAL_EXACT_BATCH_SIZE_RANGE')
    return dict(binding=binding, ordinal=batch['ordinal'], rows=len(rows),
        encoded_row_bytes=total, first_ms=rows[0]['time'], last_ms=rows[-1]['time'],
        native_codec_validated=False, data_accepted=False, consumer_released=False)


def _node(info):
    return info.st_dev, info.st_ino


def _identity(info):
    return (*_node(info), info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def canonical_encoded(row):
    """Lossless bounded evidence encoding; never coerce decimals to float."""
    require(isinstance(row, dict), 'V06_CANONICAL_ENCODED_MAPPING')
    converted = {}
    for key, value in row.items():
        require(isinstance(key, str), 'V06_CANONICAL_ENCODED_FIELD')
        if isinstance(value, Decimal):
            require(value.is_finite(), 'V06_CANONICAL_FINITE_DECIMAL_EVIDENCE')
            value = {'decimal': str(value)}
        else:
            require(value is None or type(value) in (str, int)
                or isinstance(value, list) and all(type(v) is str for v in value),
                'V06_CANONICAL_EXACT_EVIDENCE_TYPES')
        converted[key] = value
    raw = encoded(converted)
    require(len(raw) <= 16384, 'V06_CANONICAL_ENCODED_SINGLE_ROW_BOUND')
    return raw


def write_canonical_rows(root, relative, rows, *, guard, charge):
    """Write a NEW bounded canonical shard; no input/release authority.

    Parent root/child directories must already exist and be private. Caller
    reserves room for one MAX_FILE shard, process/native buffers and all failed
    generations before entry. Guard/charge are mandatory, synchronous callbacks;
    this helper does not itself prove the worker's cgroup/whole-packet quota.
    Retain a partial on failure; never retry/replace/delete it here.
    """
    require(callable(guard) and callable(charge), 'V06_CANONICAL_METERED_CALLBACKS')
    root = Path(root)
    require(root.is_absolute() and root.resolve() == root and not root.is_symlink(),
        'V06_CANONICAL_PHYSICAL_PRIVATE_ROOT')
    relative = Path(relative)
    require(not relative.is_absolute() and len(relative.parts) == 2
        and re.fullmatch('[A-Za-z0-9_-]{1,128}', relative.parts[0]) is not None
        and re.fullmatch(r'part-[0-9]{8}\.parquet', relative.name) is not None,
        'V06_CANONICAL_NEW_RELATIVE_SHARD')
    folder = relative.parts[0]
    require(isinstance(rows, list) and 0 < len(rows) <= MAX_ROWS,
        'V06_CANONICAL_INPUT_ROW_BOUND')
    require(sum(len(canonical_encoded(row)) for row in rows) <= MAX_ENCODED,
        'V06_CANONICAL_ENCODED_BYTE_BOUND')
    path = root/relative
    guard()
    # Lazy native imports: generated contract tests do not acquire a native
    # codec qualification by importing this source helper.
    import pyarrow as pa
    import pyarrow.parquet as pq
    from loaders.okx_venue import expected_schema
    from tools.okx_overnight.night_n2_release_data import validate_row
    schema = expected_schema('bars', 24)
    dimensions = ('symbol','market','interval','base_currency','quote_currency','expiry_ms')
    identity = tuple(rows[0].get(key) for key in dimensions)
    previous = None
    for row in rows:
        require(set(row) == set(schema.names) and row['interval'] == '1m'
            and tuple(row[key] for key in dimensions) == identity
            and (previous is None or previous < row['time']),
            'V06_CANONICAL_EXACT_FIELDS_SORTED_IMMUTABLE_PRODUCT')
        validate_row(row, 'bars')
        previous = row['time']
    table = pa.Table.from_pylist(rows, schema=schema)
    require(table.get_total_buffer_size() <= MAX_ARROW
        and table.to_pylist() == rows, 'V06_CANONICAL_ARROW_EXACT_VALUES_AND_BOUND')
    guard()
    directory_flags = os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW
    root_fd = os.open(root, directory_flags)
    try:
        root_node = os.fstat(root_fd)
        require(stat.S_ISDIR(root_node.st_mode), 'V06_CANONICAL_ROOT_DIRECTORY')
        folder_fd = os.open(folder, directory_flags, dir_fd=root_fd)
        try:
            folder_node = os.fstat(folder_fd)
            require(stat.S_ISDIR(folder_node.st_mode) and folder_node.st_dev == root_node.st_dev,
                'V06_CANONICAL_FOLDER_SAME_DEVICE')
            fd = os.open(relative.name, os.O_RDWR|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,
                         0o600, dir_fd=folder_fd)
            with os.fdopen(fd, 'w+b') as handle:
                require(os.fstat(handle.fileno()).st_dev == root_node.st_dev,
                    'V06_CANONICAL_NEW_SHARD_SAME_DEVICE')
                pq.write_table(table, handle, compression='zstd', compression_level=6,
                    row_group_size=MAX_ROWS, write_statistics=True)
                handle.flush(); os.fsync(handle.fileno())
                before = os.fstat(handle.fileno())
                require(0 < before.st_size <= MAX_FILE, 'V06_CANONICAL_PHYSICAL_SHARD_BOUND')
                charge('output_bytes', before.st_size)
                charge('read_bytes', before.st_size+table.get_total_buffer_size())
                guard(); handle.seek(0)
                reader = pq.ParquetFile(handle)
                require(reader.metadata.num_rows == len(rows) and reader.num_row_groups == 1
                    and reader.metadata.row_group(0).total_byte_size <= MAX_ARROW
                    and reader.schema_arrow.equals(schema, check_metadata=True),
                    'V06_CANONICAL_EXACT_FOOTER_SCHEMA')
                actual = reader.read(use_threads=False)
                require(actual.get_total_buffer_size() <= MAX_ARROW
                    and actual.equals(table, check_metadata=True), 'V06_CANONICAL_FULL_NATIVE_READBACK')
                # Hash through the original inode, not a potentially substituted
                # path opened after validation. Close/readback remains same FD.
                charge('read_bytes', before.st_size)
                guard(); handle.seek(0); digest = hashlib.sha256()
                while True:
                    chunk = handle.read(MIB)
                    if not chunk:break
                    digest.update(chunk);guard()
                require(_identity(before) == _identity(os.fstat(handle.fileno()))
                    == _identity(os.stat(relative.name, dir_fd=folder_fd, follow_symlinks=False))
                    and _node(root_node) == _node(root.stat(follow_symlinks=False))
                    and _node(folder_node) == _node(os.stat(folder, dir_fd=root_fd, follow_symlinks=False))
                    and path.resolve() == path, 'V06_CANONICAL_UNCHANGED_ANCHORED_SHARD')
                os.fsync(folder_fd)
        finally:
            os.close(folder_fd)
    finally:
        os.close(root_fd)
    guard()
    return dict(status='PRIVATE_CANONICAL_SHARD_TYPED_READBACK_NOT_ACCEPTANCE',
        rows=len(rows), first_ms=rows[0]['time'], last_ms=rows[-1]['time'],
        relative_path=relative.as_posix(), sha256=digest.hexdigest(), bytes=before.st_size,
        native_codec_validated=True, schema_contract='hmd-okx-venue-consumer-v1',
        amount_scale=24, source_proof_verified=False, lifecycle_proof_verified=False,
        global_overlap_reconciled=False, data_accepted=False, consumer_released=False,
        provider_gets=0, raw_deleted=0)


def write_batch(root, batch, request, *, guard, charge):
    """Project one already reconciled native batch using the SAME writer."""
    checked = validate_batch(batch, request)
    require(callable(guard) and callable(charge), 'V06_CANONICAL_METERED_CALLBACKS')
    guard()
    binding = checked['binding']
    require(re.fullmatch('[a-f0-9]{64}', binding) is not None, 'V06_CANONICAL_BINDING_PATH')
    from tools.okx_overnight.night_n2_release_data import bar_projection
    receipt = write_canonical_rows(root, Path(binding)/f"part-{checked['ordinal']:08d}.parquet",
        [bar_projection(row) for row in batch['rows']], guard=guard, charge=charge)
    return {**receipt, **checked, 'status':'PRIVATE_MINUTE_SHARD_TYPED_READBACK_NOT_ACCEPTANCE',
        'native_codec_validated':True, 'input_sha256':input_digest(batch['rows'])}
