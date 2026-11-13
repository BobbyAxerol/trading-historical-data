"""Prepare immutable native checks once; re-normalize EVERY original row.

Pure stdlib at import/runtime: no Arrow/DuckDB, capture or release effects.
Semantics match nonbook_acceptance._exact; CSV profile hash is checked once
per authentic artifact, not once per event. This is not source qualification.
"""
import json

from collectors.okx.core_history import HistoryRequest, normalize
from collectors.okx.history_storage import LEGACY_NUMERIC_PROFILE, numeric_row
from collectors.okx.nonbook_archive import CsvProfile, normalize_record
from collectors.okx.nonbook_t1 import require


def exact_checker(report):
    api = report['status'] == 'PRIVATE_FIXED_REVISION_SNAPSHOT_NOT_RELEASED'
    if api:
        request = HistoryRequest(**report['request'])
    else:
        require(report['status'] == 'ZIP_EOF_EXACT_NUMERIC_PRIVATE_CANDIDATE'
            and report['all_source_rows_validated'] is True and report['members']
            and all(m['crc_eof_checked'] is True for m in report['members']),
            'A1_AUTHENTIC_EOF_RECEIPT')
        profile = CsvProfile(**dict(report['profile'], header=tuple(report['profile']['header']),
            columns=tuple(report['profile']['columns'])))
        require(profile.sha256 == report['profile_sha256'], 'A1_PROFILE_SHA')
        numeric_profile = report.get('numeric_profile', LEGACY_NUMERIC_PROFILE)
        source = dict(report['source'])
        raw_sha, observed_ms = report['raw_sha256'], report['observed_at_ms']

    def check(row):
        require(row['venue'] == 'OKX' and row['capacity_observed'] is False
            and row['series_kind'] in {'bars', 'mark', 'index', 'trades'}
            and isinstance(row['source_sha256'], str) and len(row['source_sha256']) == 64
            and all(c in '0123456789abcdef' for c in row['source_sha256'])
            and len((row['raw_json'] or '').encode()) <= 65536, 'A1_ROW_PROVENANCE')
        raw = json.loads(row['raw_json'])
        if api:
            expected = numeric_row(normalize(raw, request, observed_ms=row['observed_at_ms'],
                source_sha256=row['source_sha256']))
        else:
            require(row['source_sha256'] == raw_sha, 'A1_ARCHIVE_SOURCE_PIN')
            lineage = raw['__hmd_archive_lineage']
            require(lineage['logical_file_key'] == source['logical_file_key'], 'A1_ARCHIVE_LINEAGE')
            expected = normalize_record([raw[k] for k in profile.header], profile, source,
                observed_ms=observed_ms, raw_sha256=raw_sha,
                member_name=lineage['member'], member_row_ordinal=lineage['member_row_ordinal'],
                source_row_ordinal=lineage['source_row_ordinal'], numeric_profile=numeric_profile)
        require(row == expected and row['known_from_ms'] >= row['event_ts_ms'], 'A1_EXACT_SOURCE_ROW')
    return check
