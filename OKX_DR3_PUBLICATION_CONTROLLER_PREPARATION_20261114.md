# DR3 publication controller — source preparation, 14 November 2026

**Current scope override:** all four original holders PLUS the registered
V06-SA1 R1 queue/worker must be quiescent; see the interlock evidence below.
The old zero-start queue must remain demonstrably stopped. Publisher not active.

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

## Pending V06-SA1 R1 manifest interlock,14Nov2026

### Scope / actual registration

Audit successor R1 was committed/registered before this change: registration
97c7bb9b.../ZIPd9d92b79..., exact unit
`primus-hmd-okx-v06-source-audit-20261114-r1.service`, hostPID3886077. It waits
ordinary flock and has no container/launch/worker-registration. A queue is a
real future manifest reader even though no Docker ID exists. All four older
container holders remain tracked, without synthetic ID replacement.

### Implementation / gates

`dr3_manifest_interlock.py` validates authentic bounded registration/ZIP,
preserved predecessor zero-start terminal/pins/costs, exact actual unit and
exact Docker name/ID. Once started, require original worker-registration
projection, actual image/user/entrypoint/bootstrap/mounts and terminal state.
Fractional control epochs stay numeric; exact integer signatures unchanged.
The frozen worker takes two adjacent clock samples, so the observer tolerates
less than1s sampling skew, NEVER extends its fixed hard deadline or grants work.

Shared DR1 controller adds this check ONLY in explicit DR3 context, preserving
legacy behavior. Check before clock/start, after leases and immediately before
CAS. A pending unit blocks without inventing container IDs. A controller crash
does not make a live worker terminal; observation errors and missing recorded
handles fail closed. A failed/OOM terminal may be quiescent, never accepted data.
Original audit acceptance remains independent of DR3 release qualification.

### Source tests / measurements

107 tiny source/stdlib fixtures PASS/0skip across explicit DR1/DR3 controller,
package/handoff and new interlock suites. New fixtures cover real pending-unit
gate, fractional lineage, actual running ID, controller failure, failed terminal,
missing handle, pin/mount/command drift and observation timeout. Simulated facts
are not actual user/data/codec acceptance; future matching tests remain required.

First diagnostic reported ru_maxrss629120KiB, origin not established; do not
use it to certify a512MiB peak. An explicit /proc-based bounded repeat passed107/0skip,
4.833882wall/4.852433CPU, VmHWM41740KiB/VmPeak63936KiB/VmSize62252KiB, with
RLIMIT_AS536870912 still enforced. Preserve both observations; no claimed
host/container memory-profile certification follows from source tests.

### Actual read-only observer / remaining work

Correct existing Python3.12 bounded --check observed DR3 CIDed0f49a5... running
and R1 service active/hostPID3886077, running auditIDs empty, pending stage set
to its exact service, manifest_write_allowed/publication_authorized/worker_started/
manifest_changed false. It returned WAIT before predecessor metadata, payload
reads, clock or package/user start. SystemPython lacked tomllib at import; that
diagnostic failed before observation/mutation and was not a worker/start retry.

These edits are outside all three frozen closures. No publication source config,
activation clock, child unit, ACL/CAS, venv/timer/GET/image/raw cleanup or push.
Full DR3 acceptance/settlement, actual audit-stage quiescence, separately committed
fresh publication source/config and real Bobby/Thanhvuong checks still required.

### Post-commit interlock closure verification

At sourcecommite7168acf0dfbeb99e25bcb4bb67f69d37eba4c75, the actual
committed-source checker verifies all194closure members/25reader modules;
ZIP728502B/SHA256be9bd2e865110dbcda7bfcb510e5c7b526cc9a03873aca2647c94d427760365c,
1.964671wall seconds. Unrelated dirty files are excluded. This supersedes the
older172member source candidate ONLY for future registration; no runtime
publication config/clock was created. Fresh exact DR3 still running/noOOM/
restart0; R1 unit active/MainPID3886077 and no named audit container. Existing
manifest/reader environments remain unchanged; all actual release gates remain.

### Committed source config and actual code-only wheel audit —14Nov2026

The missing code/config prerequisite is now committed separately at c3fe8b0:
`configs/okx_dr3_p1_source_20261114.json`, SHA256
`8f36df123a61285dd2e008f92ab976c514f88ed3e6d2029c72e817fff3accd27`.
It pins194source members/25reader modules and source ZIP
`be9bd2e865110dbcda7bfcb510e5c7b526cc9a03873aca2647c94d427760365c`,
728502bytes, against the exact current whole manifest
`dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8`.
Every source byte matches committed Git objects at e208474; unrelated dirty
files are excluded. The config is outside its own ZIP, avoiding a circular
checksum. It creates NO activation epoch, runtime registration or child start.

Actual code-only audit opened the existing public rc12 wheel, not merely its
manifest reference. SHA256
`fd95ac1de9b0861254d54f0850854f1600bd4e4953b54c928c3fc579dc280c14`
matches all25pinned reader modules, pure-Python metadata and exact dependencies;
390602expanded bytes/500722charged read bytes. There was no wheel-code
execution, user-environment install or build. A byte-identical reuse does NOT
fix/certify the separately documented H07 UTC-midnight selector defect.

Seven existing pure source suites (DR1/DR3 handoff, package, control and the R1
interlock) passed107tests/zero skips. Combined measured config/source/wheel/
fixture run:7.133478wall/7.137655processCPU seconds, VmHWM43220KiB,
VmPeak65892KiB;1CPU affinity/512MiBAS/20CPU-s/40wall-s applied before imports,
network connect denied. These are tiny source/code audits, not a heavy-slot
bypass or actual native/user/full-data evidence. An initial SystemPython
attempt lacked tomllib and stopped at import; it created no runtime/start.
All preparation observations/costs remain retained; no old DR3/R1/P1 cost is
refunded or reset and the existing full P1 preparation reserve is not lowered.

Fresh checks also compare all126DR3 and128R1 frozen members byte-for-byte:
both ZIP hashes/current source closures MATCH. DR3 remained running in
FORWARD_RECONCILIATION, noOOM/restart0; R1 PID3886077 remained the ordinary
slot waiter, not an audit worker. Publication still waits for genuine full
DR3 acceptance/benchmark/final settlement and every registered holder to
quiesce. Afterwards fresh monitor/mount/floors/manifest/source/admission,
normal slot/five leases, actual native profiles, four user probes and CAS/
post-publication smoke are mandatory. No automatic successor waiter has
been installed, and no publication unit/clock/ACL/CAS/GET/timer/raw deletion
or push/merge was performed by this preparation.
