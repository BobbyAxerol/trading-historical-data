# F4 DATED bootstrap clock routing — narrow corrective proposal

Status: PROPOSED ONLY. No source patch, runtime retry or authority activation
is granted by this document. Original approved card `0661263` stopped at
bootstrap on26Nov06:06:54UTC; exact evidence is in the execution journal.

## Actual fault and risk

`6b5c20b` calls the old DATED parent's pending checks before installing the
new correction witness. The selected new context has no witness yet, so
`f_finish_budget.effective_deadline` chooses an older expired commissioning
deadline1795417200, rather than the independently authenticated parent DATED
deadline1795935908. No witness/root/native/GET/market was created. This was
our controller integration error, not a data or RAM failure.

Changing deadline routing carelessly could bypass financial authority. The
proposed fix must authenticate the exact existing parent witness, not take
the new context's constant, current time, a latest manifest or a guessed cap.
The existing no-retry condition and auto-review block mean this requires a
specific new approval before source correction or a second bootstrap.

## Proposed one complete correction, then original conditional transitions

1. Only in `F4_DATED_QUALIFICATION_RECOVERY_20261126`, only BEFORE its correction
   witness exists, require the exact already-existing parent authority SHA
   `416fa0002852345f92f8c4d1e7cda7bf297167d4a47f3344037a84c7de951f03`.
   Use that parent's fully authenticated deadline for the pending/bootstrap
   checks. Missing/changed parent fails closed. If the new witness exists,
   use its full validation and NEVER fall back after its validation failure.
   Do not change other contexts, immutable policy bytes, clocks, caps or holds.
2. Generated regression first: valid parent, missing/changed parent, registered
   correction failure, unchanged older contexts, and the pending/bootstrap
   chain. A bounded READ-ONLY verification of original finite/shared budget
   metadata may exercise the new path in memory; no original row update,
   payload DB open, new reservation or provider request. Commit exact source
   and independently reviewed pins; keep all previous failed source/evidence.
3. Permit exactly ONE additional `begin`, original new root still UNUSED.
   Retain the failed bootstrap explicitly; do not relabel it successful.
   Normal Bobby build slot/profile only. Append the SAME approved correction
   witness to both original ledgers; no fourth hold or financial WORKER.
4. Only actual PASS resumes the already-approved remaining card gates:
   native126(2GiB) →127(1GiB), SAME corrected ZIP/IDs →one finite/ongoing
   matching pair →one CREATE/noSTART →full fresh FIT →original unused20GET
   renewal →same original canary/scheduled/publication/updater observations.
   No native125, market retry, old PASS substitution or source hotpatch.

## Full retained accounting, unchanged limits and clocks

Keep all original costs/UNKNOWN plus the FULL failed bootstrap100CPU-s/
128MiB-read/16MiB-output upper. Compared with original whole posted plan3465s,
the new maximum is3565CPU-s/55.5GiB-read/1536MiB-output, still inside original
3600s/64GiB/2GiB PREP. Remaining35CPU-s is NOT a retry grant. No new financial
hold or quota increase. All source fixtures/controller/retention are included;
if the actual all-root accounting cannot fit, STOP before runtime.

FIRST1795331851, PREP end26Nov11:00UTC (=18:00VN), hard end
29Nov07:05:08UTC (=14:05:08VN), daily exception ending27Nov00:00UTC unchanged.
Require the original8400s whole remaining qualification/handoff upper,
including1800s TOTAL normal-slot wait, to fit before PREP end. Deduct actual
wait already spent; never restart this allowance or a launch-relative clock.
Keep existing1CPU2GiB/1GiB worker profiles, shared3CPU8GiB and original
financial/stage/global/day/provider limits. Any new failure stops; no retry.

No image build/pull, payload copy/delete/rewrite, historical expansion,
environment install, unrestricted manifest repin, other-project change,
push/merge or forged natural observation. The existing approved narrow read
bridge remains unchanged. F4 is not complete until real commissioning passes.

Requested exact approval:
**Duyệt F4 DATED BOOTSTRAP ROUTING đúng card.**
