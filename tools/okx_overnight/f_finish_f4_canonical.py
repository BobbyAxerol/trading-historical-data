"""One bounded NEW venue tail shard; source/user/release gates still owed.

Keep original minute writer; add explicit daily amount18 and joined metrics24
profiles without changing frozen original V06 code. No float/rescaling, full
history buffer, overwrite/retry, manifest mutation, provider or entry point.
"""
import hashlib
import os
from pathlib import Path
import re
import stat

from collectors.okx.venue_bars import require
from collectors.okx import venue_canonical_writer as original
from tools.okx_overnight.f_finish_f4_venue_group import group,METRIC_FIELDS
from tools.okx_overnight import night_n2_release_data as projection

MAX_ROWS=300
MIB=1024**2


def validate_tail(windows,rows):
    """Pure shape/value checks (schema field list is lazy native); not trust."""
    shape=group(windows);first=windows[0];instrument=first.frontier.instrument
    require(type(rows) is list and 0<len(rows)<=MAX_ROWS
        and [row.get('time') for row in rows]==list(range(first.frontier.certified_end_ms,
            first.end_ms,first.frontier.validate())),
        'F4_CANONICAL_ONLY_FULL_NEW_TAIL_NO_OLD_OVERLAP_REWRITE')
    fields=set(projection.fields(shape['kind'],shape['amount_scale']));weight=0
    for row in rows:
        require(type(row) is dict and set(row)==fields and row['symbol']==instrument.inst_id
            and row['market']==instrument.inst_type and row['venue']=='OKX'
            and (row['base_currency'],row['quote_currency'],row['expiry_ms'])
                ==(instrument.base,instrument.quote,instrument.expiry_ms)
            and row['interval']==('1Dutc' if first.frontier.kind=='daily' else
                '1m' if first.frontier.kind=='minute' else '5m'),
            'F4_CANONICAL_EXACT_EXISTING_PROFILE_AND_FROZEN_PRODUCT')
        projection.validate_row(row,shape['kind']);weight+=len(original.canonical_encoded(row))
        require(weight<=original.MAX_ENCODED,'F4_CANONICAL_ENCODED_TAIL_BOUND')
        if shape['kind']=='metrics':
            require(all(row[name] is not None for name in METRIC_FIELDS)
                and row['sum_taker_long_short_vol_ratio'] is None,'F4_CANONICAL_ALL_NATIVE_FEATURES_NO_TAKER')
    return shape


def write_tail(root,relative,windows,rows,*,guard,charge):
    """Original anchored/fsynced same-FD exact readback for ONE new shard.

    Parent folders pre-exist private on the same physical volume. Caller
    reserves all partial generations/native buffers before entry. Every failed
    partial remains; this helper cannot resume/replace it or certify release.
    """
    require(callable(guard) and callable(charge),'F4_CANONICAL_ACCOUNTED_CALLBACKS');guard()
    shape=validate_tail(windows,rows)
    if windows[0].frontier.kind=='minute':
        result=original.write_canonical_rows(root,relative,rows,guard=guard,charge=charge)
        return {**result,'group_sha256':shape['group_sha256'],'old_rows_rewritten':0}
    root=Path(root);relative=Path(relative)
    require(root.is_absolute() and root.resolve()==root and not root.is_symlink()
        and not relative.is_absolute() and len(relative.parts)==2
        and re.fullmatch('[A-Za-z0-9_-]{1,128}',relative.parts[0]) is not None
        and re.fullmatch(r'part-[0-9]{8}\.parquet',relative.name) is not None,
        'F4_CANONICAL_PHYSICAL_PRIVATE_ROOT_NEW_RELATIVE_SHARD')
    import pyarrow as pa
    import pyarrow.parquet as pq
    from loaders.okx_venue import expected_schema
    schema=expected_schema(shape['kind'],shape['amount_scale'])
    table=pa.Table.from_pylist(rows,schema=schema)
    require(table.get_total_buffer_size()<=original.MAX_ARROW and table.to_pylist()==rows,
        'F4_CANONICAL_EXACT_ARROW_PROFILE_VALUES_NO_ROUNDING')
    path=root/relative;flags=os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW
    guard();root_fd=os.open(root,flags)
    try:
        root_node=os.fstat(root_fd);require(stat.S_ISDIR(root_node.st_mode),'F4_CANONICAL_ROOT_DIRECTORY')
        folder_fd=os.open(relative.parts[0],flags,dir_fd=root_fd)
        try:
            folder_node=os.fstat(folder_fd)
            require(stat.S_ISDIR(folder_node.st_mode) and folder_node.st_dev==root_node.st_dev,
                'F4_CANONICAL_ANCHORED_SAME_VOLUME_FOLDER')
            fd=os.open(relative.name,os.O_RDWR|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600,dir_fd=folder_fd)
            with os.fdopen(fd,'w+b') as handle:
                require(os.fstat(handle.fileno()).st_dev==root_node.st_dev,'F4_CANONICAL_SHARD_SAME_VOLUME')
                pq.write_table(table,handle,compression='zstd',compression_level=6,
                    row_group_size=MAX_ROWS,write_statistics=True)
                handle.flush();os.fsync(handle.fileno());before=os.fstat(handle.fileno())
                require(0<before.st_size<=original.MAX_FILE,'F4_CANONICAL_PHYSICAL_SHARD_BYTE_CAP')
                charge('output_bytes',before.st_size);charge('read_bytes',before.st_size)
                charge('decode_bytes',table.get_total_buffer_size());guard();handle.seek(0)
                with pq.ParquetFile(handle,thrift_string_size_limit=MIB,thrift_container_size_limit=8192) as part:
                    require(part.metadata.num_rows==len(rows) and part.num_row_groups==1
                        and 0<part.metadata.row_group(0).total_byte_size<=original.MAX_ARROW
                        and part.schema_arrow.equals(schema,check_metadata=True),
                        'F4_CANONICAL_EXACT_NATIVE_FOOTER_METADATA')
                    actual=part.read(use_threads=False)
                require(actual.get_total_buffer_size()<=original.MAX_ARROW
                    and actual.equals(table,check_metadata=True),'F4_CANONICAL_FULL_NATIVE_EXACT_READBACK')
                charge('read_bytes',before.st_size);guard();handle.seek(0);digest=hashlib.sha256()
                while True:
                    block=handle.read(MIB)
                    if not block:break
                    digest.update(block);guard()
                require(original._identity(before)==original._identity(os.fstat(handle.fileno()))
                    ==original._identity(os.stat(relative.name,dir_fd=folder_fd,follow_symlinks=False))
                    and original._node(root_node)==original._node(root.stat(follow_symlinks=False))
                    and original._node(folder_node)==original._node(os.stat(relative.parts[0],dir_fd=root_fd,follow_symlinks=False))
                    and path.resolve()==path,'F4_CANONICAL_UNCHANGED_ORIGINAL_ANCHORED_INODE')
                os.fsync(folder_fd)
        finally:os.close(folder_fd)
    finally:os.close(root_fd)
    guard()
    return dict(status='F4_PRIVATE_EXACT_TYPED_TAIL_READBACK_NOT_ACCEPTANCE',
        group_sha256=shape['group_sha256'],rows=len(rows),first_ms=rows[0]['time'],last_ms=rows[-1]['time'],
        relative_path=relative.as_posix(),sha256=digest.hexdigest(),bytes=before.st_size,
        native_codec_validated=True,amount_scale=shape['amount_scale'],old_rows_rewritten=0,
        source_proof_verified=False,data_accepted=False,accepted_frontier_advanced=False,
        consumer_released=False,provider_gets=0,raw_deleted=0)
