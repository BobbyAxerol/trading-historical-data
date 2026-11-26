"""Exact live witness bytes, not cached admission or a new authority.

One bounded SQLite statement re-reads ALL pinned rows on every call. Only
unchanged, already authenticated bytes avoid JSON/hash work. Full authority
validation still runs initially and every15s, with a second snapshot after it.
The caller continues its mutable STOP/clock/lease/ACK/resource checks unchanged.
"""
from functools import lru_cache
import math
import re
from tools.okx_overnight import f_finish_budget as f


@lru_cache(maxsize=16)
def query(tables):
    f.require(type(tables) is tuple and 0<len(tables)<=16
        and len(set(tables))==len(tables)
        and all(type(t) is str and re.fullmatch('[a-z][a-z0-9_]{0,127}',t) for t in tables),
        'F4_WITNESS_EXACT_BOUNDED_TABLE_NAMES')
    # LIMIT2 exposes a duplicate without accepting unbounded rows. Oversized
    # or non-text payloads become NULL before SQLite transfers them to Python.
    return ' UNION ALL '.join(
        'SELECT '+str(i)+',body,sha256 FROM (SELECT '
        "CASE WHEN typeof(body)='text' AND length(CAST(body AS BLOB))<=65536 THEN body END AS body,"
        "CASE WHEN typeof(sha256)='text' AND length(sha256)=64 THEN sha256 END AS sha256 "
        'FROM '+table+' LIMIT 2)' for i,table in enumerate(tables))+' ORDER BY 1'


def snapshot(db,tables):
    rows=tuple(tuple(row) for row in db.execute(query(tables)).fetchall())
    f.require(len(rows)==len(tables) and tuple(row[0] for row in rows)==tuple(range(len(tables))),
        'F4_WITNESS_EXACT_ONE_ROW_PER_TABLE')
    return rows


def deadline(db,*,cache,read_records,validate,now,deadline_epoch):
    """The private cache belongs to ONE explicit authority/context, max4DBs.

    read_records is the original independently hashed witness inventory;
    validate is the original complete authority validator. No new pin is
    adopted once a connection has a successful initial snapshot.
    """
    previous=cache.get(db)
    if previous is None:
        records=tuple(read_records(db));tables=tuple(table for table,_ in records)
        rows=snapshot(db,tables)
        f.require(tuple(row[2] for row in rows)==tuple(pin for _,pin in records)
            and all(type(row[1]) is str for row in rows),'F4_WITNESS_ORIGINAL_HASHED_INVENTORY')
    else:
        tables=previous[3];rows=snapshot(db,tables)
        f.require(rows==previous[0],'F4_WITNESS_CHANGED_BYTES_NO_REPIN')
    stamp=now()
    f.require(type(stamp) in (int,float) and math.isfinite(stamp), 'F4_WITNESS_FINITE_MONOTONIC')
    if previous is not None:
        f.require(stamp>=previous[2],'F4_WITNESS_NO_MONOTONIC_REWIND')
    if previous is None or stamp-previous[1]>=15:
        validate(db)
        f.require(snapshot(db,tables)==rows,'F4_WITNESS_CHANGED_DURING_VALIDATION')
        checked=stamp
    else:checked=previous[1]
    # No failed check updates or inserts a cached success.
    if previous is None and len(cache)>=4:cache.popitem(last=False)
    cache[db]=(rows,checked,stamp,tables);cache.move_to_end(db)
    return deadline_epoch
