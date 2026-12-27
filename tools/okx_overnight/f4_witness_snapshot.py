"""Exact live witness bytes, not cached admission or a new authority.

One bounded SQLite statement re-reads ALL pinned rows on every call. Exact
BLOB comparisons happen inside SQLite after initial authentication; no full
proof payload is transferred back to Python on an unchanged call. Independent
LIMIT2 aggregates are combined with bitwise AND, not a sorted UNION or a
short-circuit boolean AND. Every table is read, including after a mismatch.
Full authority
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


def exact_query(tables,rows):
    """Compile only authenticated bytes, never an observed replacement pin.

    Hex literals avoid SQL escaping/collation and repeated large parameter
    binding. SQLite's prepared statement still reads EVERY live row on each
    execution. LIMIT2 exposes duplicates; NULL/BLOB/type changes compare false.
    The existing sixteen-table/64KiB-per-body fence is not enlarged.
    """
    query(tables)  # Same bounded identifier validation as the initial read.
    f.require(type(rows) is tuple and len(rows)==len(tables),
        'F4_WITNESS_EXACT_COMPARISON_INVENTORY')
    branches=[]
    for i,(table,row) in enumerate(zip(tables,rows)):
        f.require(type(row) is tuple and len(row)==3 and type(row[0]) is int
            and row[0]==i and type(row[1]) is str and len(row[1].encode())<=65536
            and type(row[2]) is str and len(row[2])==64,
            'F4_WITNESS_EXACT_COMPARISON_PIN_TYPES')
        body,pin=row[1].encode().hex(),row[2].encode().hex()
        branches.append('(SELECT count(*)=1 AND min(matched)=1 FROM (SELECT CASE WHEN '
            "typeof(body)='text' AND CAST(body AS BLOB)=X'"+body+"' AND "
            "typeof(sha256)='text' AND CAST(sha256 AS BLOB)=X'"+pin+"' "
            'THEN 1 ELSE 0 END AS matched FROM '+table+' LIMIT 2))')
    # Per-table cardinality matters: one missing row plus one duplicated row
    # must NOT cancel out in a global count. Bitwise &, unlike boolean AND,
    # evaluates every scalar subquery; no live witness is skipped on failure.
    # No ordering, proof-row transfer, wider table fence or admission cache.
    return 'SELECT '+str(len(tables))+', '+' & '.join(branches)


def exact_matches(db,statement,count):
    return tuple(tuple(row) for row in db.execute(statement).fetchall())==((count,1),)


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
        statement=exact_query(tables,rows)
    else:
        rows,tables,statement=previous[0],previous[3],previous[4]
        f.require(exact_matches(db,statement,len(tables)),'F4_WITNESS_CHANGED_BYTES_NO_REPIN')
    stamp=now()
    f.require(type(stamp) in (int,float) and math.isfinite(stamp), 'F4_WITNESS_FINITE_MONOTONIC')
    if previous is not None:
        f.require(stamp>=previous[2],'F4_WITNESS_NO_MONOTONIC_REWIND')
    if previous is None or stamp-previous[1]>=15:
        validate(db)
        f.require(exact_matches(db,statement,len(tables)),'F4_WITNESS_CHANGED_DURING_VALIDATION')
        checked=stamp
    else:checked=previous[1]
    # No failed check updates or inserts a cached success.
    if previous is None and len(cache)>=4:cache.popitem(last=False)
    cache[db]=(rows,checked,stamp,tables,statement);cache.move_to_end(db)
    return deadline_epoch
