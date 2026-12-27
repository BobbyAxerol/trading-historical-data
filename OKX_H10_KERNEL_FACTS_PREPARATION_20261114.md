# H10 — in-worker kernel evidence collector,14Nov2026

1. **Status / authority:** SOURCE_PREPARED_NOT_COMMISSIONED under the approved
   ordered completion goal. Source commit ec15b8e. No runtime source packet,
   clock, unit, container, HTTP request, timer or publication was activated.
   The consumed/withdrawn N204 native runner remains withdrawn.
2. **Objective:** complete the missing in-worker collection half of the
   existing `commissioning_readiness.execution_evidence` contract. A Docker
   inspect alone cannot establish actual kernel limits/security; neither
   generated fixtures nor this report can attest their own collection.
3. **Scope / non-goals:** new stdlib-only collector and generated source
   fixtures. A future frozen worker reads its exact `/source.zip`, bounded
   `/proc/self` metadata and unified cgroup files. No PID1, environment,
   credentials, market-data payload, original journal or consumer directory
   is read by the collector. No new reader, endpoint, controller or policy.
4. **Inputs / prerequisites:** one declared source SHA256; regular nonsymlink
   source file at most4MiB with unchanged integer-nanosecond stat identity;
   unified cgroup-v2 path without traversal/ambiguous aliases. Future actual
   host exact-ID inspect/host namespaces and authenticated kernel receipt
   remain separate inputs to the existing validator. The pinned image and
   rest/venue1CPU1GiB/archive2CPU2GiB policies are unchanged.
5. **Guide / reuse:** implementation_plan H10; N2 approval packet§N204;
   `OKX_S1_T1_ACCEPTANCE_READER_OPERATIONS_20261112.md` and
   `OKX_H10_SHARED_BACKOFF_PREPARATION_20261114.md`. Reuse the existing
   commissioning validator; do not introduce a second profile, cursor,
   snapshot publisher or per-service quota implementation.
6. **Files / deliverables:** `collectors/okx/commissioning_kernel.py` and
   `tests/test_okx_commissioning_kernel.py`. `kernel_facts(source_zip_sha256)`
   emits exact integer source signatures/timestamps, UID/eUID/hostname,
   root-readonly/NoNewPrivs/capabilities, self net/pid/ipc namespace identities,
   observed interfaces, CPU/memory/swap/PID limits and observed oom_kill.
   `actual_collection_attested`, `commissioned`, `permanent_updater` remain
   false. There is no launcher or main entry that can start a worker.
7. **Ordered handoff:** source fixtures and commit → genuine relevant data
   acceptance/publication → new finite pinned-container commissioning packet
   and committed source/config → ordinary-slot matching tests → collect real
   in-worker facts before native imports → exact-ID host observation and
   authentication → existing validator → bounded source/canary/overlap/alert/
   user gates and actual clean terminal accounting. Only complete actual
   commissioning may authorize the six already-scoped N2 service/timer files.
8. **Tests / results:** final37tests across kernel collector, existing
   commissioning readiness and withdrawn N2 runner PASS/zero skips. Generated
   offline and live rest/venue/archive profile documents feed the SAME
   validator; all remain explicitly uncommissioned. Negative cases cover
   missing/oversized metadata, changed/wrong source hashes, integer-ns drift,
   symlinks, cgroup traversal/hybrid/duplicate rows, security-field encoding,
   duplicate interfaces/events and real nonzero OOM observation. Initial
  35tests passed; a later37-test attempt exposed a fixture-local NameError
   after adding coverage, fixed before the final run. No runtime failed.
9. **Resources / accounting:** tiny stdlib/source fixtures with1CPU affinity,
  512MiB address-space cap,20CPU-s/40wall-s before imports and denied network
   connect. Final combined fixtures/source-closure check measured2.540306wall/
  2.515617processCPU seconds, VmHWM42136KiB/VmPeak63756KiB. These process
   facts are NOT a native-container/kernel-profile certificate or heavy-slot
   bypass. Prior test/preparation costs are retained; no DR3/R1/N204/P1 costs,
   quotas, clocks or starts are refunded/reused/reset by this source work.
10. **Exit / limits of evidence:** source helper and fixture integration only.
    No real worker has collected this report. No image-profile, canary,
    accepted new snapshot, live updater or user-environment claim follows.
    The source does not create/reset a ledger or change existing budgets.
11. **Stop / recovery:** missing facts/errors propagate; never substitute
    requested Docker limits, a host report, zero OOM, static namespace values
    or boolean readiness for measured evidence. Final exit/OOM/restart and
    process-tree costs still belong to the future actual controller. Preserve
    old receipts/raw/Parquet/checkpoints and the unfixed H07 midnight defect.
12. **Next gate / isolation:** actual execution still requires the relevant
    release, a separate finite registered packet and ordinary slot. Both new
    files are outside all126DR3/128R1 frozen members and the194member P1
    closure. Actual byte checks MATCH both live ZIPs; P1 ZIP remains
    `be9bd2e865110dbcda7bfcb510e5c7b526cc9a03873aca2647c94d427760365c`.
    No live hotpatch/repin, manifest/env/timer/permission/cleanup or Git push.
