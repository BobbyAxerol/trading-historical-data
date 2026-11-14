# DR3 publication controller — source preparation, 14 November 2026

1. **Status / authority:** SOURCE_ONLY under Bobby's auto-approved ordered
   H06/H07 → H10 completion goal. This card does not activate a publisher,
   create a clock, register a runtime source packet or consume a child start.
   The active DR3 and V06 workers retain their original sources and budgets.
2. **Objective:** complete the actual-schema DR3 path from genuinely accepted
   S1/T1 to the existing immutable non-book reader, without fabricating an
   older DR1/DR2 PASS, duplicating the publication pipeline or changing users'
   environments. Source regression alone is not data/release certification.
3. **Scope / non-goals:** original 248 T1 inputs and six qualified S1
   projections only. Expanded V06 requires independent acceptance. No GET,
   image/wheel build, pip/uv install, timer, worker hotpatch, raw/evidence
   deletion, other-project change or Git push/merge.
4. **Prerequisites / inputs:** authentic DR3 full acceptance and benchmark,
   final controller settlement and immutable receipts; all four exact known
   manifest holders terminal; fresh monitor/mount/identity/manifest pins;
   ordinary Bobby build slot and five project leases. A terminal V06 is a
   quiescence gate, not acceptance of V06 coverage. No old launcher retry.
5. **Detailed guide / reuse:**
   [genuine DR3 handoff](OKX_DR3_RELEASE_HANDOFF_PREPARATION_20261114.md),
   [DR3 acceptance](OKX_A1_DR3_PROJECTED_REUSE_ACCEPTANCE_20261114.md),
   [ordered plan](implementation_plan.md#ordered-completion-goal-auto-approved-14nov2026),
   unified guide H06/H07/H10. Reuse DR1's streaming hash/hardlink, immutable
   index/catalogue, wheel and actual-user probe implementation through an
   explicit DR3 context; preserve the legacy default behavior.
6. **Deliverables / files:** new `dr3_release_contract.py`,
   `dr3_release_entry.py` and `tests/test_okx_dr3_release_control.py` under
   their existing source directories. Shared controller, worker, package and
   probe helpers now accept the reviewed DR3 context/profile. No global
   monkeypatch or old-success receipt transformation. The committed-source
   check matches every frozen byte against Git objects, tolerating unrelated
   dirty files only when they are outside the actual closure.
7. **Ordered execution:** source regression and focused commit → actual DR3
   PASS/settlement and all manifest holders quiescent → separately commit the
   exact source/caps/current-manifest registration → normal-slot preparation
   and one immutable activation → actual offline package and matching tests →
   post-ACL shard hashes → real Bobby/Thanhvuong read/write-denial probes →
   exact additive CAS → both users' endpoint smoke → final charged receipt.
   Manifest holders are re-inspected after leases and immediately before CAS.
8. **Tests / actual results:** 113 tiny source/stdlib fixtures PASS, zero
   skips, 4.018 seconds on the existing Python 3.12. This includes legacy
   DR1 behavior, genuine DR3 context/clock/receipt isolation, four-holder
   interlocks, exact matching wheel-test selection, preparation/kernel-fact
   predicates, resource accounting, actual-user command construction and
   dirty/untracked/symlink/HEAD-race rejection. Synthetic kernel/user facts
   are not actual native-unit evidence; full installed/native tests remain
   mandatory inside the future stage.
9. **Finite runtime / resources:** prepared policy only, NOT_ACTIVATED:
   maximum 5,400 wall seconds from preparation entry, 3,600 total CPU-seconds,
   192 GiB charged reads, 2 GiB temporary and 512 MiB non-payload output;
   one package plus four user units, zero retry. Preparation is bounded to
   2 CPU/1 GiB before heavy imports, then controller 0.25 CPU/256 MiB.
   Package and user probes share one 1 CPU/2 GiB/no-swap/128-PID slice within
   the unchanged 3 CPU/8 GiB parent. Full 120 CPU/64 MiB read/8 MiB output
   preparation reserve, 360 CPU/4 GiB controller read reserve, 64 GiB worker
   and four 5 GiB native-read reserves are charged nonrefundably. All old
   worker costs remain separate and retained. An actual fixed clock and
   measured fit must be registered before any execution, not inferred here.
10. **Exit criteria:** source implementation is ready only after its focused
    commit and committed-byte check. The actual exit requires genuine full
    acceptance, all-source hash/link verification, dependency-matched tests,
    four fresh native-user receipts, additive manifest readback and clean
    settlement. Existing published rc12 may be reused only if every reader
    module and its exact published artifact/dependencies match. No consumer
    environment is reinstalled or modified.
11. **Risks / stop / recovery:** any missing/partial/changed receipt, active
    holder, uncommitted closure member, profile/cap/deadline/pin disagreement
    stops before the next mutation. Keep source, partial shadow and all
    failure evidence. No automatic retry, rollback, quota reset, payload
    copy fallback across mounts or raw cleanup. Actual same-volume physical
    paths preserve the existing EXDEV protections.
12. **Evidence / handoff:** all seven actual DR3 startup pins independently
    MATCH; DR3 frozen ZIP `4bb31d34…` and V06 `b5285c84…` MATCH. Every edited
    publisher file is outside both live closures; their runtime guards have
    no continuing HEAD dependency. Fresh exact-ID checks show both workers
    running/no OOM/restart 0. Canonical manifest remains `dfdf36ca…`.
    Runtime config `configs/okx_dr3_p1_source_20261114.json` has NOT been
    created, and no publisher/ACL/CAS/user-probe unit has started.

## Actual post-commit source check

Source commit `5cd3b0f64d2706302f7d4bc637667a45d39428ec` passes the real
committed-byte check for all 172 closure members, including 25 reader modules.
The deterministic code-only ZIP is 640,699 bytes, SHA256
`11d76e6afa47c4d43ec465988bea5f13f096b4f0457a1ac10cab1b24f018b113`.
The same guard refused the pre-commit dirty bytes as expected. Unrelated
worktree changes remain outside the closure and were neither staged nor
released. This is not a runtime registration or an installed-reader test.

At 16:24 UTC, both exact DR3/V06 IDs remain running/no OOM/restart 0;
both live ZIP hashes and canonical manifest `dfdf36ca…` independently MATCH.
DR3 is still `AUTHENTIC_PREFIX_REUSE_THEN_FORWARD`, acceptance false;
the outstanding full-data, native-user and publication gates are unchanged.
