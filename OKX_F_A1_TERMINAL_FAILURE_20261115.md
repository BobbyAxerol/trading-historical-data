# F predecessor A1 terminal failure — 15 November 2026 UTC

1. **Status/authority:** read-only diagnosis under approved packet F. A1 is
   `BLOCKED_A1_FAILED_NO_NEW_START`, not running and not released. This report
   neither changes F nor grants an A1 retry. The original one full start is
   consumed; no fresh worker, publisher or updater was started.
2. **Objective:** record actual terminal facts, preserve recoverable work and
   distinguish an internal DuckDB allocation failure from a host OOM kill.
3. **Scope/non-goals:** exact original container, unit, bounded control files,
   frozen source checks and directory/stat metadata only. No original database
   connection, payload scan, source hotpatch, GET, image build/pull, publication,
   environment change, cleanup, push or merge.
4. **Inputs/prerequisites:** approved
   `OKX_FINISH_F_APPROVED_PACKET_20261115.md` sections 3/7/11; original
   `OKX_A1_COMPLETE_EXECUTION_20261115.md`; source e5949b3/config c402794.
   Original CID:
   `60fff3e7adf735e67d780497908a5a34140a89f86ab8d727abdd0d1ea21a6c7d`.
5. **Actual terminal:** Docker exited 1 at **2026-11-15 19:50:31 UTC /
   2026-11-16 02:50:31 VN**, PID 0, OOMKilled=false, restart count 0. Unit
   `primus-hmd-okx-a1-complete-20261115.service` is failed/MainPID 0.
   Worker status `A1_COMPLETE_STOP_RETAINED`; controller status
   `COMPLETE_STOP_RETAINED`, failure `COMPLETE_ACTUAL_CLEAN_SETTLEMENT`.
   The stale progress file still says PRIVATE_RUNNING; terminal container,
   worker and controller facts take precedence. There is no result/publication.
6. **Failure evidence/interpretation:** original worker reports
   `OutOfMemoryException` at coarse stage `FORWARD_RECONCILIATION`:
   `failed to allocate data of size 128.0 KiB (953.6 MiB/953.6 MiB used)`.
   Original `a1_batched_pipeline.py` sets threads=2 and memory_limit=1GB.
   Its remaining reconciliation includes grouped distinct-value/unit checks,
   window dedupe and global ordering. The retained error does not contain an
   exact SQL/traceback or final per-operator profile: attributing the failure
   to a specific one of these queries is NOT proved. Do not label a data
   conflict, corrupt input or host/kernel OOM from this allocator error.
7. **Retained work:** all raw/capture/parts and receipts retained. Metadata
   shows `full/shadow/_scratch/reconciliation.duckdb` logical size
   29,548,621,824 bytes, allocated 29,548,638,208 bytes (27.52 GiB).
   No connection, row count, integrity check or hash of this new database was
   performed during diagnosis; its size is NOT authentication of a complete,
   reusable checkpoint. The earlier prefix proof covers 27,876,073 rows /
   14,473 groups and explicitly says NOT_FULL_ACCEPTANCE. Preserve it, the
   original DB/WAL, new staging DB and all failures separately.
8. **Accounting:** actual full-worker 42,819.021409 CPU-s /
   40,908.083419 wall-s; charged read 86,967,703,756 bytes. Process peak RSS
   1,655,944 KiB; final cgroup memory 2,497,126,400 bytes; cgroup peak
   unavailable, not invented. Terminal retained temp 29,548,638,208 bytes /
   output 147,456 bytes are NOT lifetime peaks. Last stale progress temp was
   38,257,033,216 bytes, a lower-bound observation, not a measured peak.
   Controller debit retains new 54,819.021409 CPU-s and cumulative
   132,463.386998 CPU-s, including conservative reserves and every old debit /
   UNKNOWN. No unused old allowance/start is transferred into F.
9. **Independent F preparation:** committed e708c59 / 81ca829 / 681b796 add
   exact incremental tails, immutable index union, atomic revision evidence
   and original-observation replay bridge. Latest bounded stdlib result:
   213 PASS / zero skips/errors/failures, including unchanged frozen
   A1/F2/F3 checks. Twenty-five new native cases remain NOT_RUN. No actual
   commissioning, source qualification, user release or scheduled cycle is
   claimed. F2/F3/F4/F5 worker starts remain zero. Sole pending F4 prep2 is
   retained; the stopped metadata queue is not restored on failed A1.
10. **Manifest/resources:** observation epoch 1794772602.8003333 verifies all
    186 original A1 source members/ZIP unchanged; canonical manifest remains
    `754bb1421bd7b48b7f0c3a67a688ad4db94cba66fd06659f6296485108cf7284`.
    Volume free 1,069,620,695,040 bytes (996.16 GiB); root free
    206,198,476,800 bytes (192.04 GiB), both above F floors. These are free
    space observations, not a new disk-delta/peak claim. New F accounting
    remains 17,500 CPU-s / 39,460,012,032 read bytes / 289,406,976 output
    bytes conservatively charged/reserved; one pending reservation, GET 0.
11. **Next allowed gate:** retain failed A1 and do not promote its output or
    admit a success-dependent F successor. A separate A1 recovery authority
    is needed before another native measurement/full start. Candidate design,
    NOT yet tested/authorized: authenticate the retained staging DB against
    original source identities, profile the exact remaining query, separate
    blocking operations or use independently reconciled bounded partitions,
    then compare exact all-field dedupe/order/coverage to the original
    contract. Avoid normalization/download replay only where proved reusable;
    do not just raise RAM or disable ordering. Establish whole remaining
    CPU/read/temp/output/clock fit, including tests/benchmark/users/publication,
    before asking for an execution grant. F remains open, not complete.
12. **Evidence/cleanup:** terminal metadata SHA256
    `fffa054b92f4af4e303018f90c2e685a23eaf1d51a3336212419c6a19b9c270d`;
    completion SHA256
    `7d2a79489c654d092becd297805fc25fa29e3c8bdebfabbbc6d31f78e910a675`;
    prefix-proof SHA256
    `a3897face5522dc4ccf024b049480984eda30c6cc4b62b2f9920da6d69ac9afe`.
    Controls live under physical volume
    `state/okx_historical/phase_h06_acceptance/20261115-A1-COMPLETE-v1`.
    No material data/image/volume was removed. B0 was not rerun/reclassified;
    this report concerns the later A1/F release gates only.

DuckDB's official [OOM troubleshooting](https://duckdb.org/docs/stable/guides/troubleshooting/oom_errors.html)
distinguishes allocator exceptions from Linux OOM kills; its
[workload tuning guide](https://duckdb.org/docs/stable/guides/performance/how_to_tune_workloads.html)
notes that combined blocking operators can still exhaust memory despite
out-of-core support. These general recommendations support investigation,
not proof of this run's exact failing operator or a dependency-upgrade grant.
