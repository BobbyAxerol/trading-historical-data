"""Versioned PRIVATE capture inputs; canonical reader bounds stay unchanged.

Import is stdlib-only. A batched receipt cannot masquerade as legacy input.
Decode one <=4096-row/8MiB group, never a complete 65536-row private shard.
"""
from .history_storage import NONBOOK_NUMERIC_PROFILE, schema
from .nonbook_t1 import require

MIB = 1024**2
BATCH_TRANSPORT = 'HMD_NONBOOK_BATCHED_PRIVATE_V1'
BATCH_STATUS = 'BATCHED_ZIP_EOF_PRIVATE_CANDIDATE_NOT_OLD_A1_COMPATIBLE'
LEGACY_STATUS = 'ZIP_EOF_EXACT_NUMERIC_PRIVATE_CANDIDATE'
API_STATUS = 'PRIVATE_FIXED_REVISION_SNAPSHOT_NOT_RELEASED'


def layout(report):
    status = report['status']
    if status == BATCH_STATUS:
        require(report.get('transport_profile') == BATCH_TRANSPORT
            and report.get('numeric_profile') == NONBOOK_NUMERIC_PROFILE,
            'A1_BATCH_EXPLICIT_TRANSPORT_V2')
        return 65536, 128, 'selected_rows'
    require(status in {LEGACY_STATUS, API_STATUS}
        and report.get('transport_profile') is None, 'A1_UNKNOWN_OR_DISGUISED_TRANSPORT')
    return 4096, 1, 'rows' if status == API_STATUS else 'selected_rows'


def validate_ref(report, ref):
    rows, groups, _ = layout(report)
    require(type(ref['rows']) is int and 0 < ref['rows'] <= rows
        and type(ref['bytes']) is int and 0 < ref['bytes'] <= 16*MIB,
        'A1_VERSIONED_PART_BOUNDS')
    if groups == 1:
        require(ref.get('row_groups', 1) == 1, 'A1_LEGACY_SINGLE_GROUP')
        return [ref['rows']]
    counts = ref.get('row_group_rows')
    require(type(ref.get('row_groups')) is int and isinstance(counts, list)
        and 0 < len(counts) == ref['row_groups'] <= groups
        and all(type(n) is int and 0 < n <= 4096 for n in counts)
        and sum(counts) == ref['rows'], 'A1_BATCH_DECLARED_GROUP_BOUNDS')
    return counts


def groups(report, reader, ref, *, numeric_profile, selected=None):
    counts = validate_ref(report, ref)
    require(reader.schema_arrow.equals(schema(numeric_profile), check_metadata=True)
        and reader.num_row_groups == len(counts)
        and reader.metadata.num_rows == ref['rows'], 'A1_PART_SCHEMA')
    # Check every footer before the first allocation, including a pilot read.
    for index, count in enumerate(counts):
        footer = reader.metadata.row_group(index)
        require(footer.num_rows == count and 0 < footer.total_byte_size <= 8*MIB,
            'A1_PART_GROUP_FOOTER_BOUND')
    require(selected is None or (type(selected) is int and 0 <= selected < len(counts)),
        'A1_SELECTED_ROW_GROUP')
    for index in range(len(counts)) if selected is None else (selected,):
        table = reader.read_row_group(index, use_threads=False)
        require(table.num_rows == counts[index] and table.get_total_buffer_size() <= 8*MIB,
            'A1_ARROW_GROUP_CAP')
        yield table


def measurement_key(pin, ref):
    """An explicit group selector is for measurement only, not partial EOF."""
    return (pin, ref['path'], ref['row_group']) if 'row_group' in ref else (pin, ref['path'])
