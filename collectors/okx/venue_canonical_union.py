"""Streaming old-public preservation / overlap, NOT publication authority.

The caller authenticates both snapshots, physical shards and full original
source acceptance. This helper compares every economic/causal field, emits
only uncovered OLD rows and records all dual acquisition provenance. Never
accept a revision, fill a gap, claim EOF or silently drop an old product.
"""
import hashlib

from .venue_bars import MINUTE, require
from .venue_canonical_writer import canonical_encoded, MAX_ROWS, MAX_ENCODED
from .venue_journal import encoded

ACQUISITION = frozenset(('source', 'source_sha256', 'ingested_at'))
IDENTITY = ('symbol','venue','market','interval','base_currency','quote_currency','expiry_ms')


def complete_ranges(values):
    """Validate nominated NEW full-window coverage, not its authentication."""
    require(isinstance(values, list) and len(values) <= 4096,
        'V06_UNION_BOUNDED_NEW_COVERAGE')
    previous = None
    for start, end, expected, observed, missing in values:
        require(all(type(n) is int for n in (start,end,expected,observed,missing))
            and 0 <= start < end and start % MINUTE == end % MINUTE == 0
            and expected == observed == (end-start)//MINUTE and missing == 0
            and (previous is None or previous <= start), 'V06_UNION_EXACT_COMPLETE_NONOVERLAP')
        previous = end
    return [(value[0],value[1]) for value in values]


def _ordered(rows, *, identity, fields, guard, validate, first_ms=None, last_ms=None):
    previous = None
    for row in rows:
        guard()
        require(isinstance(row,dict) and set(row) == fields
            and tuple(row.get(key) for key in IDENTITY) == identity
            and type(row.get('time')) is int and row['time'] >= 0
            and row['time'] % MINUTE == 0
            and (previous is None or row['time'] > previous)
            and (first_ms is None or row['time'] >= first_ms)
            and (last_ms is None or row['time'] <= last_ms),
            'V06_UNION_EXACT_SORTED_UNIQUE_CANONICAL_ROWS')
        validate(row); canonical_encoded(row)
        previous = row['time']
        yield row


def reconcile_old(old_rows, new_rows, coverage, *, identity, fields, expected_old_rows,
                  expected_first_ms, expected_last_ms, guard, validate, retain, overlap):
    """One old product, two bounded iterators; retain<=4096rows/8MiB.

    new_rows must cover EXACTLY the intersection with the old outer range.
    It can include extra new timestamps where OLD has declared missing data.
    Three acquisition fields may differ, but all their values are recorded;
    quantities/units/known-time/flags/contract type must match without rounding.
    Failure may leave private output/evidence: never certify it or delete it.
    """
    ranges = complete_ranges(coverage)
    fields = frozenset(fields)
    require(set(IDENTITY)|ACQUISITION|{'time','known_from_ms','known_time_basis','quality_flags'} <= fields
        and isinstance(identity,tuple) and len(identity) == len(IDENTITY)
        and type(expected_old_rows) is int and 0 < expected_old_rows <= 100000
        and type(expected_first_ms) is type(expected_last_ms) is int
        and 0 <= expected_first_ms <= expected_last_ms
        and all(callable(value) for value in (guard,validate,retain,overlap)),
        'V06_UNION_EXPLICIT_BOUNDED_OLD_SERIES_CONTEXT')
    old = _ordered(old_rows,identity=identity,fields=fields,guard=guard,validate=validate,
        first_ms=expected_first_ms,last_ms=expected_last_ms)
    new = iter(_ordered(new_rows,identity=identity,fields=fields,guard=guard,validate=validate,
        first_ms=expected_first_ms,last_ms=expected_last_ms))
    current = next(new,None); range_number = 0
    count = compared = kept = batches = weight = 0
    first = last = None; batch = []; evidence = hashlib.sha256()
    def flush():
        nonlocal batch,weight,batches
        if batch:
            guard(); retain(batch); batches += 1; batch = []; weight = 0
    def in_new(stamp):
        nonlocal range_number
        while range_number < len(ranges) and ranges[range_number][1] <= stamp:
            range_number += 1
        return range_number < len(ranges) and ranges[range_number][0] <= stamp < ranges[range_number][1]
    for row in old:
        stamp = row['time']; count += 1
        require(count <= expected_old_rows, 'V06_UNION_OLD_COUNT_CAP')
        if first is None:first = stamp
        last = stamp
        while current is not None and current['time'] < stamp:
            require(in_new(current['time']), 'V06_UNION_NEW_ROW_OUTSIDE_COMPLETE_COVERAGE')
            current = next(new,None)
        covered = in_new(stamp)
        if covered:
            flush()
            require(current is not None and current['time'] == stamp,
                'V06_UNION_COVERAGE_WITHOUT_NATIVE_ROW')
            require(all(row[key] == current[key] for key in fields-ACQUISITION),
                'V06_UNION_ECONOMIC_OR_CAUSAL_REVISION_NOT_ACCEPTED')
            record = dict(time=stamp,symbol=row['symbol'],
                old={key:row[key] for key in sorted(ACQUISITION)},
                new={key:current[key] for key in sorted(ACQUISITION)})
            # Hash exact old/new acquisition evidence, not merely a row count.
            raw = encoded(record)
            require(len(raw) <= 16384, 'V06_UNION_PROVENANCE_RECORD_BOUND')
            evidence.update(len(raw).to_bytes(8,'big')); evidence.update(raw)
            overlap(record); compared += 1; current = next(new,None)
        else:
            require(current is None or current['time'] != stamp,
                'V06_UNION_UNDECLARED_NEW_OVERLAP')
            size = len(canonical_encoded(row))
            if len(batch) == MAX_ROWS or weight+size > MAX_ENCODED \
                    or batch and batch[-1]['time']+MINUTE != stamp:flush()
            batch.append(row); weight += size; kept += 1
    while current is not None:
        require(in_new(current['time']), 'V06_UNION_NEW_ROW_OUTSIDE_COMPLETE_COVERAGE')
        current = next(new,None)
    require(count == expected_old_rows and first == expected_first_ms and last == expected_last_ms
        and count == compared+kept, 'V06_UNION_EVERY_OLD_ROW_PRESERVED_OR_EXACTLY_RECONCILED')
    flush();guard()
    return dict(status='PRIVATE_OLD_PUBLIC_ROWS_RECONCILED_NOT_RELEASE',old_rows=count,
        overlap_rows=compared,retained_old_rows=kept,retained_batches=batches,
        overlap_provenance_sha256=evidence.hexdigest(),old_product_preserved=True,
        economic_causal_fields_exact=True,source_history_complete=False,
        installed_reader_tested=False,data_accepted=False,consumer_released=False)
