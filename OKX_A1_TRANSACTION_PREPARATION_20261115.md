# A1 bounded staging transactions — source candidate, NOT activated

1. **Status/authority:** additive source preparation within the ordered goal.
   No new runtime context, worker, execution clock, retry or publication grant.
   V06 and queued M2 sources, budgets, starts and checkpoints stay immutable.
2. **Objective:** prepare a measured alternative to per-group DuckDB autocommit
   without retaining Arrow groups in a Python cache or dropping native checks.
3. **Scope/non-goals:** a staging-connection helper and tiny/native fixtures.
   It opens no DB or payload, authenticates no retained prefix, advances no
   source cursor/checkpoint, changes no running pipeline and publishes nothing.
4. **Inputs/evidence:** the current a1_pipeline.build invokes CREATE/INSERT for
   each checked Arrow group without an explicit transaction batch. This source
   observation is NOT proof of the proportion of actual wall/CPU spent there.
5. **Guide/reuse:** H06/H07 acceptance and DuckDB/RAM gates; checked incoming
   tables retain original fields/digest/ordinal/trade ordering, exact decimal
   schema and source-check requirements. Original pipeline is still reference.
6. **Deliverables:** tools/okx_overnight/a1_transaction_batch.py plus separate
   stdlib and native regression files. No existing source module is amended.
7. **Ordered behavior:** guard and validate each input; require exactly matching
   schema+metadata; commit BEFORE the next group would exceed64groups,
   131072rows or64MiB decoded buffers. Individual groups stay<=65536rows/8MiB.
   SQL consumes/unregisters each Arrow view; helper retains no Arrow table.
   Caller must provide its own isolated staging connection, not a source DB.
8. **Tests/results:**38tiny stdlib fixtures PASS/0skip, including12new transaction
   tests plus26prepared-exact/digest/original-oracle regressions. Actual run:
   0.481358wall/0.297274processCPU seconds,26964KiB peak RSS,1CPU/512MiB AS,
   20CPU/40wall fence and Python socket audit denial, NOT kernel network
   isolation. Native DuckDB/Arrow fixtures are prepared but NOT_RUN while V06
   owns the ordinary build slot; no performance ratio or real-data PASS.
9. **Runtime/resource gate:** no helper integration before actual native parity
   and representative full-stage measurement. Preserve original master
   15Nov17:30:40UTC/110000TOTALCPU and all old known/UNKNOWN charges. Carry an
   additional60CPU/64MiBread/1MiBout preparation debit into any A1 successor,
   separate from prepared-exact60CPU/64MiB/1MiB and FULL M2600CPU/1GiB/128MiB/
   32MiB. No native slot exception or new worker is created by these fixtures.
10. **Exit criteria:** SOURCE_STATE_MACHINE_PASS_ONLY. Actual all-field native
    transaction parity, rollback behavior, wall/CPU, WAL/temp peaks and readback
    remain unproven. Transaction COMMIT is NOT an authenticated resume proof;
    original source and prefix reconciliation cannot be skipped.
11. **Stop/recovery:** guard/schema/group/SQL failures poison the instance and
    roll back only its open transaction; previously committed groups remain.
    Failed COMMIT marks its outcome UNKNOWN, never success or a retry cursor.
    Cleanup failures are recorded without hiding the primary exception. Caller
    retains evidence and must not reuse this poisoned writer or infer a prefix.
12. **Handoff:** once V06 and M2 are actually terminal, use matching-codec/native
    fixtures and actual representative parts before choosing an integrated A1
    variant. Measure normalization, reconciliation/sort, canonical write/readback
    and benchmark separately, then require all six wall-fit stages and caps.
    No GET/image/env/manifest/timer/raw cleanup/push/merge occurred here.

At the last read-only observation V06 was running/noOOM/restart0 at54272/116131
pages. Exact host M2 PID2170508 remained alive in locks_lock_inode_wait, with
zero worker containers. Both source ZIPs and all130V06/127M2 Python member
bytes were checked against the worktree and matched. These are live/immutability
observations, not completed V06 acceptance or a native M2 measurement.
