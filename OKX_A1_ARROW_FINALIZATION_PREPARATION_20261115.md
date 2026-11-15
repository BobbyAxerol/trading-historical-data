# A1 Arrow finalization — source candidate, NOT activated

1. **Status/authority:** additive source preparation within the ordered goal.
   Not a new worker/start, recovered-prefix certificate, wall extension or
   consumed-launcher retry. Original V06/M2 ZIPs and running queues unchanged.
2. **Objective:** prepare exact native Arrow→Parquet finalization instead of
   reconstructing every numeric field as a Python dict and JSON size string.
3. **Scope/non-goals:** a private finalizer and source/native fixtures. It does
   not open a reconciliation/source database, execute the dedupe/sort query,
   replace source/revision/unit checks, produce candidate.json, publish, fetch,
   build a wheel/image, change either user's environment or activate timers.
4. **Actual evidence:** bounded metadata reads authenticated original inventory
   SHA0f10e7aa… and CAL1 measurement SHAd9da8198…,265440+18793bytes. Of T1's
   144853961rows,105235646 are ETH-USDT swap trades and25564927 option bars.
   CAL1's33076swap-row sample used5.899900ingest/2.218613finalizeCPU seconds,
   8.416778whole-pipeline wall seconds,33canonical parts. Option-bar32383rows
   used8.115837ingest/2.548027finalizeCPU,11.084636wall,37parts. These are actual
   complete-part samples, not the full data's observed throughput or ETA.
5. **Guide/reuse:** H06/H07 acceptance/DuckDB+RAM and H10 immutable release;
   same V2 exact schema, original PUBLIC_DDL, bounded sink, Zstd6,4096row groups,
   exact full-table Parquet readback, fsync, hashes, per-shard index and coverage.
   DuckDB1.5 documents bounded `to_arrow_reader(batch_size=...)` in its
   [versioned Python API](https://duckdb.org/docs/1.5/clients/python/reference/).
   Native1.5.5/Arrow20 execution remains untested for this helper.
6. **Deliverables:** tools/okx_overnight/a1_arrow_finalize.py and separate
   tiny/native fixtures. No existing source or active pipeline is amended.
7. **Ordered logic:** caller first authenticates ALL inputs, source rows,
   conflicts, units and exact dedupe/order SQL. Helper consumes256rows/batch
   (explicit maximum1024/64MiB); only seven metadata columns become Python
   scalars. Strict numeric schema must ALREADY match: no float→decimal cast.
   Every row's series/order/exact128digit trade ID and unit are checked.
   Native TAKE trims source-parent buffers; pending Arrow<=4096rows/8MiB,
   Parquet<=16MiB. Each part has full exact readback/hash/index. Missing1m
   reference buckets remain missing; expected intervals cannot overlap or start
   with pre-counted observations. No interpolation, factor or quote inference.
8. **Tests/results:**44tiny stdlib tests PASS/0skip (6new ordering+38existing
   transaction/exact/digest/oracle),0.440880wall/0.266876CPU seconds,27060KiB
   peak RSS,1CPU/512MiB AS/20CPU/40wall with socket audit denial. Neither
   pyarrow nor duckdb was imported. Seven native fixtures are prepared but
   NOT_RUN: original-pipeline full-value/index parity,8product/series cases,
   numeric-type rejection, missing coverage,4097row bounded split, ordering
   failure and invalid intervals. No native or generated speed ratio is claimed.
9. **Runtime/resource gate:** ordinary build slot and separately frozen native
   measurement are mandatory before integration. V06 still owns that slot;
   M2 waits unchanged. Carry NEW60CPU/64MiBread/1MiBout prep into any successor,
   in addition to separate prepared-exact60/transaction60, FULL M2600CPU/1GiB/
   128MiB/32MiB and all historical known+UNKNOWN costs. Original A1 master
   15Nov17:30:40UTC/110000TOTALCPU and other caps are not renewed/enlarged.
10. **Exit criteria:** SOURCE_ORDER_ORACLE_PASS_ONLY. Actual native full-column
    and schema/index/gap equivalence, source/profile checks, peak RAM/temp and
    all six measured remaining-wall/resource stages still required. The
    helper's generic262144part ceiling is NOT a packet increase: actual old
    bound54187input parts yields unchanged caller cap157526parts.
11. **Stop/recovery:** schema/order/unit/grid/readback/size/hash/guard failures
    stop without candidate/publication or retry. Retain private partial parts
    and index as failure evidence; never infer an authenticated input prefix
    from these outputs. Caller still owns measured SQL interrupt/watchdog.
12. **Handoff:** qualify combined normalization+transaction+Arrow finalization
    only after actual V06/M2 terminal and matching native fixtures. Preserve
    legacy original pipeline as independent parity reference. CAL1 has only
    whole-pipeline wall wrappers, not separate sort/write/benchmark timings:
    its linear144.85M scaling40048.05s (2x80096.10s) is NOT a new admission or
    external-sort promise. Do not divide Python time by a2CPU requested cap.
    New whole-stage measurements and genuine prefix proof precede full A1.

All130V06/127M2 Python bytes and both original ZIP SHA pins MATCH after source
preparation. Last live observation: V06 running/noOOM/restart0,71808/116131
pages; actual M2 PID2170508 still locks_lock_inode_wait/zero worker starts.
Current published reader, manifest, all248inputs and old failed evidence stay.
