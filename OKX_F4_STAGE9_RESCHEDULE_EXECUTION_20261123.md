# F4 STAGE9 RESCHEDULE23 — execution record

## HOLD-JOIN approved successor —23Nov2026

The separate HOLD-JOIN card is now explicitly owner approved; its append-only
qualification SHA is740774b91c718dce76ce24823b040e3397a60f3ff863eaa06cf673abf4e408ba.
Same PREP/financial/clock history, unused93/95 retired. [Current execution](OKX_F4_STAGE9_HOLD_JOIN_EXECUTION_20261123.md).
Historical STOP/proposal-only notes below describe earlier checkpoints and
are not overwritten as successful executions.

Native96/2GiB frozen, NOT_RUN at this pin checkpoint:

```text
source_commit 95ba1bf9aa56dd04237d85b21954d6b7b76ebbf0
source_zip_sha256 86a588b303ef05f8a729060a9a660d19c01423b856ced0db9b548f113935ccab
config_sha256 6ef42815b7e209cbac08465682436a82f54a3510d287a0f2ce9377acc6ff985e
expected_test_ids_sha256 38d4175f284d98c89ed25c452ac8bdd61944185aa41d3264421ae118d089041c
expected_tests 1278
members 474
```

Native96 actually PASS:1278executions/errors0/failures0/skips0,
CPU81.724055s/wall82.627445s/read1474595570B/peakRSS311532KiB,
actual exit0/PID0/noOOM/restart0; zeroGET. Retain92/94 unchanged.
Native97/1GiB frozen with the SAME ZIP/474members/1278ordered IDs above,
NOT_RUN at this pin checkpoint:

```text
config_sha256 0d006aa02eab131c4c79ae8b4748daa64ab67090f0237b75d4df6d3be6588e83
source_zip_sha256 86a588b303ef05f8a729060a9a660d19c01423b856ced0db9b548f113935ccab
expected_test_ids_sha256 38d4175f284d98c89ed25c452ac8bdd61944185aa41d3264421ae118d089041c
```

Native97 now actually PASS:1278executions/errors0/failures0/skips0,
CPU88.652410s/wall89.777257s/read1474596172B/peakRSS311552KiB,
exit0/PID0/noOOM/restart0; zeroGET. Both final profiles qualified,
not market commissioning. See current HOLD-JOIN execution above.

Owner approved the exact card at commit420a39f, SHA256
399456605aeb0c7f20f8f8c3978325f52c48770d4605b0b06451e396d6fc9808.

Original first1795331851 is unchanged. PREP ends23Nov15:00UTC
(22:00VN); whole hard end24Nov07:00UTC (14:00VN). First admission
requires the full11760s strictly before23Nov11:44UTC (18:44VN).
This is the SAME unused5000CPU/96GiBread/4GiBout PREP, not a second
grant. All old failed costs, starts, stop/ACK and checkpoint evidence stay.

## Source preparation

Explicit rescheduled context and append-only witness preserve legacy CLOCK
semantics. Native92/93 and optional94/95 retain their original start pool.
Initial pin is exactly d3dd5a1e1c31271c0d5695b5522ab744e3a9d73e97dd05aee0e6485cc36e6653;
the c64 preimage is explicitly reconstructed and SHA-verified, not described
as a recovered original file.

The new root-only pre-Work audit handoff reuses the original immutable
metadata anchor, physical manifest lock and shared day ledger. It accepts
exactly both approved leaves, a forward nonfuture UTC timestamp and exact
PASS source-audit bytes. A deterministic policy/day Work key and immutable
day receipt permit at most one handoff perUTCday across ALL modes/sources.
Known own metadata Work reserves10CPU-s/64MiBread/1MiBout/120wall-s from
the EXISTING day quota; its full upper is settled conservatively, growth
uses newly allocated blocks, and interrupted/unknown Work remains blocking.
The existing original market/finalization charge is not reset or discounted.

No source freeze, native profile qualification, matching measurement,
CREATE, market, publication or timer success is claimed by this source note.

B0: `pass_with_accepted_waivers`. Next gate: source regression, then fresh
normal-slot/health/clock/mount/ledger/pin admission and actual native pair.

## Actual admission and native92 freeze

At23Nov07:54UTC, normal-slot admission returned
`STAGE9_CLOCK_PREP_RESERVED_NO_MARKET` in the new reschedule directory.
All original financial baselines matched; the SAME unspent PREP was reserved
once. Source planning UNKNOWN remains included in its full conservative debit.
No provider request or market worker has started at this checkpoint.

Focused regressions:59PASS and89PASS; after matching physical host paths,
the15new focused cases PASS (subsets overlap; not163unique tests).

Native92/2GiB is frozen but NOT YET executed:

```text
source_commit 4786503825bc16d6bdf70b2991a4769c281371f6
source_zip_sha256 1a416db8a914055e1a63989815ae2f4cfb0d06c4057fb00ba0b017ff96ee0328
config_sha256 83024b56d27aab3e276c4d3f41d8be6c816457c26ac475460c600d42f2b2c9ab
expected_test_ids_sha256 5154f0c38964beab5ef60e47e1395cb22ef13f807fa8f3f81949bfdaf1a95ca2
expected_tests 1261
members 472
```

## Actual final check —23Nov08:03UTC /15:03VN

Native94 actually PASS:1262executions/errors0/failures0/skips0,
CPU87.791669s/wall89.302206s/read1470534758B/peakRSS304072KiB,
exit0/PID0/noOOM/restart0. Native92 and94 both remain immutable PASS.
No93/95/matching/CREATE/renewal/market/timer start has been made.

Finite pending1 is ONLY the same PREP, gets0/response0. Its full reserved
20GET/16MiB appears in conservative charged totals; that is NOT traffic
performed. Actual shared pending0/stopnull/today charges0, growth highwater
310841344B retained. Stage9 worker reservation is absent. Three N2 timers
are actually not-found/inactive. Both Docker containers exited safely.
PREP retained allocation4231168B (~4.04MiB), volume free1071378718720B
(~997.8GiB), root free145228148736B (~135.3GiB). No payload deletion.

STOP BEFORE further starts: source review found a second lifecycle conflict.
The exact passive installed-network accounting hold stays finite PENDING
until all three natural observations, but the new metadata gate requires
finite pending0. The archive natural trigger follows tomorrow's expected
daily audit, so these gates can conflict. No market was launched into this
known issue.95 remains unused to preserve two actual starts for one final
pair without increasing the original start pool; no second source correction
has been performed. The SAME PREP stays pending, NOT reset or closed/reopened.

[Proposed exact HOLD-JOIN amendment](OKX_F4_STAGE9_HOLD_JOIN_PROPOSAL_20261123.md)
requests only the authenticated passive-hold exception and a second source
correction within the original financial/start/clock ceilings. It is NOT
approved by the RESCHEDULE23 reply. Next gate is that explicit decision;
B0 remains`pass_with_accepted_waivers`, updater not commissioned.

Config/doc pin commit is separate from functional source; native93 must
reuse the same ZIP, ordered execution inventory and source-member hashes.

## Native92 PASS and one approved source-only correction

Actual92 exited0/PID0/noOOM/restart0:1261 executions, errors0/failures0/
skips0, CPU80.047523s, wall81.015243s, read1470473018B, peakRSS311188KiB.
Kernel cgroup memory.peak is unavailable, not invented.

Before any matching/market/93 start, production service review identified a
path/open-mode defect: the existing manifest lock was unnecessarily opened
O_RDWR although the root foreman has ProtectSystem=strict. A new fixture
reproduced the defect (flags2 instead of0). Commit3089c21 changes only the
open toO_RDONLY (exclusive flock still applies) and adds that regression.
The focused60cases PASS.92 stays PASS;93 is unused and not substituted for
the corrected source. The card's ONE source-only correction is now used;
no further source retry or market retry is authorized. All costs remain in
the SAME PREP. Immutable correction marker retains92 terminal hash
39ddfbb5b73fcf3d556b3ecb89131a7d776a5d606317b33335dfed552792e160.

Native94/2GiB frozen, NOT YET executed at this pin checkpoint:

```text
source_commit 3089c21780cd582de53221892c7f0769aa2b1015
source_zip_sha256 7e0688a2fb68486aa3612caead93f188805e206ef0603da0a7cc2c7c8dffe3d9
config_sha256 7c4de3f81932625e1efb126fe9fb42ad558632e99a9a7a7f9ae7bd8c93458979
expected_test_ids_sha256 c2e6388821b1097b290e6fdb0533b8aaedfe04cee53afdbb0b8608aaa24f8b53
expected_tests 1262
members 472
```
