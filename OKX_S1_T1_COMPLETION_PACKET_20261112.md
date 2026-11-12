# S1/T1 completion → acceptance → publication → H10/H09A

## Approved execution order —12Nov2026

1. **Status/approval:** owner APPROVED continuing R3, then clean248-file
   acceptance/benchmark, publication only after PASS, then H10 and finite H09A.
   This is a sequence approval, NOT permission to reset/extend R3's literal
   resource/deadline envelope or bypass per-source resource/manifest gates.
2. **Goal:** finish existing30-day non-book sources with exact amounts, stable
   consumer semantics and resource-bounded reads before longer ETH history.
3. **Scope/non-goals:** existing S1 six mark/bar series plus lifecycle evidence;
   existing T1eight-group248file inventory. Preserve QR/R/L and all other
   datasets. No new current capture batch, hotpatch, image build/pull, raw prune,
   consumer install, BTC/pre2025book expansion or other-project work.
4. **Inputs:** pinned original T1registration763c2d62..., R3registration35af6459...,
   sourceZIP4ebad161..., amendmentf2125ff6..., original248inventoryadfbe58a...,
   S1result8cc9e9a1..., canonical185e9d17... and existing volume/policy pins.
5. **Guide:** [overall remaining objective](OKX_H06_H10_CONTINUATION_20261112.md#4-remaining-end-to-end-objective--not-silently-deferred-by-s1),
   [precision/R3 card](OKX_T1_PRECISION_RECOVERY_20261112.md),
   [acceptance/reader source](OKX_S1_T1_ACCEPTANCE_READER_OPERATIONS_20261112.md),
   unified guide§§18/20/22/26/28.7–28.11/44 and implementation_plan.md H06/H07/H10/H09.
6. **Artifacts:** metadata-only completion/quota planner, exact candidate
   acceptance and bounded reader already implemented, truthful consumer schema,
   final evidence-bound resource proposals. No alternate ingestion pipeline.
7. **Order:** R3within existing limits → final source/exit/checkpoint pins →
   finite offline S1/T1acceptance+query/RSS benchmark → source-proof/ACL/installed
   wheel acceptance → retained-catalogue + manifest-lock/CAS → separately bounded
   H10operations and H09Afirst7days. No automatic new attempt after a failed gate.
8. **Tests:**11new tiny stdlib completion fixtures PASS0.285s: running248still
   waits, partial/OOM/failure never ready, exact ordered inventory, old pins,
   quota/deadline/manifest drift, bounded reads and sanitized observations.
   Invalid/boolean/negative cost and capture-count checks included. Existing
   R3source288PASS; new focused dependency admission result recorded below.
9. **Resources:** R3unchanged2CPU/2GiB/noSwap,5000TOTALCPU-s,600GET/24REST,
   2GiBresponses/12GiBALLoutput,deadline20:00:37VN. Planner≤32MiB metadata,
   zero market-payload reads/GET/runtime writes. Heavy local fixtures use normal
   primus-build admission. Acceptance/publication need their own finite caps,
   not an accidental reuse/reset of the capture envelope.
10. **Exit:**248complete files AND clean exit0/noOOM/no failure, matching final
    result/checkpoint, source proof and actual acceptance/benchmark. Readiness
    is NOT acceptance, an accepted private shadow is NOT consumer publication.
11. **Stop:** R3quota/deadline, partial/unclean exit, precision/CRC/hash/source/
    mount/health drift: retain checkpoints/raw/partials/costs. No generic retry,
    silently promoted source or consumer access to private SQLite.
12. **Handoff:** continue current worker now. The measured quota risk below
    needs an explicit amendment before any later recovery; do not infer that
    the approved phase sequence grants that increase.

## Actual metadata-only measurement at18:49:23VN

- R3RUNNING,noOOM/restart/failure. **114/248files,7154805rows,3751parts**;
  current task remains the existing inventory. Three31-file trade groups are
  complete; ETH-USDTspot17/31, other swaps/candle groups still mostly pilot-only.
- CumulativeCPU1841.442129s, **3158.557871CPU-s remaining**. RAM sample783.4MiB
  of2GiB; no memory increase is justified by this observation.
- Planner read468686metadata bytes; **0payload bytes,0GET,0runtime writes**.
  It never scans a current event ledger or live Parquet to derive this status.
- From committed new rows plus in-flight CPU, observed cost~191CPU-s per
  million rows. Applying ONE actual pinned pilot day to each remaining group
  gives a **scenario** of~59.33million remaining rows/~11348CPU-s. This is not
  a forecast, guaranteed source count, reserved budget or permission to spend.
  Days differ; in-flight CPU is charged before its rows enter the checkpoint.
- The scenario exceeds3159remainingCPU-s substantially. **Do not promise R3
  can finish the248files under its current grant.** Let it retain progress and
  stop under its existing guards; no hidden increase/hotpatch is performed.
- Later bounded sample **18:56:34VN**:120/248files,8629997rows,still running,
  noOOM/restarts0. All-output1857201054bytes. Eight pinned pilot receipts and
  raw-file stats give a remaining9139897822byte scenario: aggregate10997098876
  bytes (~10.24GiB),below12GiBcap but NOT a worst-case guarantee. Keep the disk
  cap rather than expanding it without evidence. No raw/Parquet payload read.

Read-only command, repository cwd as Bobby:

```bash
/home/bobby/pool_alpha/.venv/bin/python -B -m tools.plan_okx_s1_t1_acceptance
```

This has no run/resume/publish mode. It reports `WAITING_FOR_CLEAN_SOURCE_COMPLETION`,
`BLOCKED_TERMINAL_PARTIAL_RETAIN_ALL`, or
`READY_FOR_BOUNDED_ACCEPTANCE_NOT_YET_ACCEPTED`. It never starts a successor.

## Owner-approved quota amendment + ONE R4 —12Nov2026

1. **Status/approval:** owner explicitly APPROVED this exact R4card in chat.
   This is a separate grant,not inferred from the phase sequence. R3continues
   unchanged until its existing CPU/time guard stops it cleanly.
2. **Goal:** finish the SAME248files without repeating successful downloads
   or conversions when R3settles on its finite CPU/time limit.
3. **Scope:** only missing/incomplete file outcomes of existing T1inventory;
   no S1refetch, new dates/symbols, book capture or raw deletion.
4. **Inputs:** exact stopped R3CID492b0d2b.../registration/source/amendment pins,
   newly settled checkpoint/failure/source-cost receipt. Bind their actual
   final SHAvalues before activation; never pick an arbitrary latest receipt.
5. **Guide:** this packet, R3preservation/precision card and original T1scope
   in continuation§8. Original packet, ledger binding and consumed grants stay.
6. **Artifacts:** one new frozen R4source, exact full-prefix review, durable
   one-use registration/amendment and new output namespace. Retain all old
   source/partials/receipts. Source implementation/preparation is separate
   from actual activation; final terminal hashes do not exist while R3runs.
7. **Order:** R3must stop cleanly on an allowlisted CPU/time guard, noOOM or
   forced kill → verify exact final evidence/resources → matching regression
   → verify/reuse ALL complete files → one R4for remaining files. An unrelated
   schema/CRC/output/monitor/source failure requires diagnosis, not this retry.
8. **Tests:** full profile/reuse/refusal/ledger accounting/worker tests before
   launch; preserved raw with CAPTURED state must be reused without GET.
9. **Approved resources:** **20000TOTAL processCPU-s across original T1 and all
   attempts**, subtract ceil(actual final R3cumulative cost), never reset it;
   conservatively debit one extra second for final receipt fsync/process exit.
   ONE R4with **5hours from activation** persisted once as absolute deadline.
   Keep2CPU/2GiB/noSwap/128PIDs,600TOTALGET/24REST/2GiBresponse/12GiBALLoutput
   INCLUDING old partials; same five locks/boot/manifest/policy/monitor≤300s
   hold/305GiBvolume+105GiBlocal/100kinodes. Full completed-prefix hash review
   ≤16GiBread including receipt rereads, not a raw CSV reparse. No image build/pull.
10. **Exit:** all248private numeric outcomes or explicit finite retained stop.
    This does not guarantee finish, waive overflow/size guards, or grant release.
11. **Stop:** any pin/health/mount/precision/CRC/budget failure retains evidence;
    no second R4, extra retry, latest-pin refresh or original-receipt overwrite.
12. **Handoff:** implement/test then activate this already-approved ONE envelope
    only after exact clean terminal evidence; do not request the same grant again.
    Actual
    acceptance/benchmark/publication remain separate from capture accounting;
    permanent H10and each H09Adate/file/resource packet must still be bound.

### R4 execution mechanics

- `tools.resume_okx_nonbook_t1_r4_20261112 --check` is read-only. Running R3
  returns WAIT,not permission to stop it or create R4authority files.
- `--run-approved --wait-for-r3`,with the exact R4approval flag, first runs
  normal matching regression,then observes ONLY the pinned R3container for
  at most its old deadline+60s. No source locks or build slot held while waiting;
  no new capture deadline starts. If R3finishes248cleanly,no R4is created.
- Otherwise require exact exit1/noOOM/no restart and allowlisted CPU/time
  failure. Bind final checkpoint/failure/progress and original SQLite hash/
  counters. Schema/CRC/precision/monitor/output failure is NOT a generic retry.
- After fresh volume/monitor/space/source checks under the same five locks,
  exclusive R4registration persists one absolute5hdeadline,frozen source and
  all old costs. Worker rechecks these pins before a ≤16GiB full-prefix hash
  review; only then creates numeric-recovery-v4 and continues the missing tail.
- CAPTURED/sealed next-file raw is reused without GET. A CPU/time-interrupted
  next-file transport partial remains charged and retained; original two
  attempts/file and all other limits still apply. IN_FLIGHT/REVIEW_REQUIRED
  are not silently considered clean. No second R4after any failure.
- No acceptance/benchmark/publication is launched by this capture runner.
  All248 ordered complete files AND actual clean writer exit are mandatory.
- Finite host waiter: `primus-hmd-okx-t1-r4-wait-20261112.service`,Bobby UID/GID,
  0.5CPU/256MiB/noSwap/128tasks,75minute maximum,Restart=no. Its normal test
  child enters the unchanged shared primus-build envelope/slot; no bypass.
  Waiter holds no source locks while waiting. Detached R4worker keeps its own
  approved2CPU/2GiB and separate absolute5hclock; host waiter exits after launch.
  Source commit `8690c74`; actual unit activation/terminal evidence recorded
  separately below,not inferred from this prepared execution description.

## Acceptance/release checklist prepared, not executed

Owner has APPROVED the acceptance/benchmark scope after248clean completion.
The [separate 12-field A1 card](OKX_S1_T1_ACCEPTANCE_BENCHMARK_PACKET_20261112.md)
records the numerical envelope and final-size/measurement gate. Owner has now
explicitly APPROVED its caps; A1execution is NOT activated/not charged to R4.
R3subsequently failed158/248 on SQLite capacity; the exact amendment below
has now also been explicitly OWNER_APPROVED.

<a id="r4-s-sqlite-capacity-repair"></a>

### R4-S SQLite capacity repair — OWNER_APPROVED

1. **Status/action:** owner explicitly APPROVED this exact repair/resume card
   after A1approval. Source implementation/preflight prepared; regression and
   actual activation evidence are separate below,not inferred from approval.
2. **Goal:** finish the same248files after a verified internal per-file SQLite
   cap stop, preserving158completed outcomes and the captured159thraw file.
3. **Scope/exclusions:** additive explicit per-file ledger budget, one amended
   R4activation and remaining existing inventory. No new dates/symbols, A1quota
   borrowing, image build/pull, raw deletion, publication or user-env change.
4. **Inputs:** exact R3terminal/checkpoint/failure/progress hashes and task159
   in A1section12; original registration/inventory/policy/manifest unchanged.
   R3exit1/noOOM/restarts0; noR4authority/namespace has been created yet.
5. **Guide:** this R4card, A1sections4/11/12, precision-recovery card and unified
   guide28.13/44. Failure-specific amendment must be explicit,not a generic retry.
6. **Artifacts/reuse:** reuse existing encoder/transport/prefix verification;
   add explicit bounded512MiB ledger cap ONLY in amended recovery, leaving
   legacy defaults unchanged. Preserve old source/evidence/failed partial.
   Freeze/test new source and one new exclusive R4-Sauthority before execution.
7. **Order:** source/fixtures → normal matching regression → exact settled
   evidence/locks/health/volume review → hash/reuse158complete files once →
   reconvert ONLY incomplete159th from pinned captured raw into new namespace
   → continue remaining inventory if that file passes. No GET for completed
   or already-CAPTURED raw; no adoption of partial shards as complete success.
8. **Tests:** explicit512MiB versus default cap; combined ledger+journal/parts
   output bounds; exact duplicate/revision/schema/amounts; matching prior-prefix
   hashes; permit ONLY this pinned SQLite failure, reject unrelated failures.
   Actual matching regression/failed-file validation: NOT_RUN at preparation.
9. **Approved resources:** unchanged R4total20000captureCPU-s, debit4298s
   (ceil4296.305797+1reserve), leaving15702s; ONE5h FROM activation,2CPU/2GiB/
   noSwap/128PIDs. Keep600GET/24REST/2GiBresponse/12GiBALLoutput including
   old partials; prefix read≤16GiB. Per-file output stays≤1536MiB,ledger≤512MiB
   with journal reserve inside that per-file cap; disk/locks/monitor unchanged.
   No clock/cost reset: R4has never activated; R3costs remain fully charged.
10. **Exit:**248clean private outcomes OR explicit retained stop. The larger
    ledger is a maximum,not a promise that every dense file fits it. A1still
    waits for full clean capture and keeps its separate approved envelope.
11. **Stop/recovery:** any cap/CRC/schema/pin/health/factor/source failure stops;
    retain all evidence and no automatic second amended attempt or cap growth.
12. **Handoff:** implement/test and execute this already-approved amendment;
    do not re-request R4-S or A1. No acceptance until all248clean outcomes.

Source mechanics: additive `ledger_cap_bytes` in encoder; default formula
unchanged. Recovery propagates512MiB only with exact durable amendment.
`--sqlite-repair` requires separate `PRIMUS_HMD_T1_R4_SQLITE_20261112_APPROVED`
alongside the existing R4approval, refuses wait mode and binds final three
receipt hashes/task159/158count/4296.305797CPU/finished-time/network totals.
Old CPU/time grant alone still refuses SQLite failure. Original R3ZIP unchanged.

Actual read-only preflightPASS21:05VN:905467metadata bytes/0runtime writes,
all exact final pins match; original transport ledgerSHA
`9854831f6d29297b18330df60a514e2a6a94d989c765f2f9ffaa8f719e7f842c`;
167chargedGET/163310309response bytes/8REST/159captured,158numeric complete.
No R4authority/clock yet. First normal focused regression admission75,busy;
queued normal retry is not a PASS and does not authorize a bypass/other-job stop.

R4-Ssource committed `74eb6f4`; six source/test ASTs and unchanged original
R3pins/ALL27frozen ZIP members verified. Focused normal180second queue expired
124 WITHOUT running tests; not a regression failure or PASS. Slot holder at
21:06VN was shell1300374,~54minutes/0%CPU,with waiting descendants; left intact.
No stale-lock deletion,process stop or exceptional test unit is authorized.

Prepared finite normal-queue controller (activation recorded separately):
`primus-hmd-okx-t1-r4-sqlite-20261112.service`,Bobby UID/GID,Restart=no,
0.5CPU/256MiB/noSwap/128tasks/15minute runtime. It runs the existing launcher
with `--run-approved --sqlite-repair` and both exact approval flags. Launcher
first queues matching full331fixtures via NORMAL primus-build/600second
timeout,checking source/test hashes before/after. Test child uses unchanged
shared3CPU/8GiB envelope/slot,not a test exception. Busy/timeout/failure means
NO R4registration and no capture-clock start. Only PASS plus fresh guards
may consume ONE R4and launch detached2CPU/2GiB worker. Controller does not
restart itself or another job,and no source locks are held while queued.

**ACTUAL controller activation21:08:56VN12Nov2026:** unit above active/running,
PID1579711,UID/GID1000,Restart=no,0.5CPU/256MiB/noSwap/128tasks/15min verified
from systemd. Entry HEAD07f19f5/source74eb6f4. At21:09:47VN normal test waiter
PID1579848 queued behind shell1300374's WRITE slot; no test started/PASS.
Host controller memory20664320bytes/CPU0.431124s. All36verified source files
clean; **noR4registration/clock**, no fetch/new payload. Shared slot not bypassed.
Its normal regression timeout is600s from queue entry (~21:18:57VN); failure
stops this controller before activation rather than restarting or asking for
the already-granted R4-S/A1 approval again. Follow bounded controller log:

```bash
sudo journalctl -u primus-hmd-okx-t1-r4-sqlite-20261112.service -f
```

### Acceptance checklist — still not executed

- Require both complete ordered248inventory and actual clean terminal result;
  verify all8pilot source/units/native-overlap evidence. Count!=source-proof.
- Reuse `prepare_release`, `project_snapshot`, fixed revisions and retained
  snapshot catalogue; no second durable market-data lake or private-state SDK.
- Audit hashes/schema/units/native precision and raw lexical provenance;
  reconcile equal duplicates, fail conflicting revisions. Preserve unknown
  historical rule/factor vintages; do not infer them from today's metadata.
- Expected1m continuity only for explicitly valid intervals. Trades have no
  assumed minute cadence; dated listings/expiry and disjoint index intervals
  stay explicit. Do not fill source gaps or borrow a Binance substitute.
- Acceptance must pin the amount24V2 output profile and revalidate legacy
  amounts for14integer/24fractional digit limits. No rounding/float fallback.
- Measure private reconciliation DB/temp size and two-page-LRU read
  amplification on interleaved option rows BEFORE assigning real full-period
  caps. The helper defaults8GiBreads/8GiBsort are not measured guarantees and
  must not be blindly used for tens of millions of rows.
- Benchmark actual instrument/time-pruned DuckDB queries and byte-bounded
  page/cursor reads: wall/CPU, real peak RSS, compressed bytes visited, spill,
  output-owned bytes, exact values and resume equivalence. Synthetic test
  success is not the real benchmark; no live-store heavy scan while R3writes.
- Only after PASS: bind exact prior/proposed manifest, descriptor/index/payload
  and reviewed reader artifact hashes; validate actual Bobby/Thanhvuong read
  and write-denial, then existing catalogue+manifest CAS. Preserve all existing
  accepted datasets/build identities. No auto-install in either user's venv.
- H10must cover actual incremental source quotas, overlap/revision/gap repair,
  durable capture-before-cursor, heartbeat/alerts and process resource limits.
  A finite pilot or source-only helper is not a permanent service acceptance.
- H09Arequires six-group physical-volume capacity and exact7-day2025catalog/
  qualification packet. Enough free disk for one batch does not prove that
  all2025history fits. BTC/pre2025remain deferred; raw pruning is not assumed.

## Verification log

### Current R4-S actual activation and A1 handoff —12Nov2026

- Controller `primus-hmd-okx-t1-r4-sqlite-20261112.service` obtained the NORMAL
  shared slot:331testsPASS/zero skips22.883s. Detached R4started21:11:57VN,
  CID88087f553fae9a059764115fa239ef0ebe457d09debaa42c7691996c5d0c38e4,
  frozen sourceZIP865aef6d.../31members. Controller result=success/inactive
  means launch completed,not that capture exited. Do not restart it.
- Latest exact Docker state running/noOOM/restart0,2CPU/2GiB/noSwap. R4deadline
  02:11:57VN13Nov;20kTOTALCPU-s/12GiBALLoutput unchanged. No new capture batch.
- The metadata-only A1gate now uses the exact R4identity and pinned158-prefix,
  not the old R3-only planner. 14tiny fixturesPASS; actual165/248 waits for
  full clean completion. No A1runtime/payload audit/publication/prune performed.
- Full source regression for this additive gate was NOT_RUN: normal refusal75,
  finite60snormal queue124 with no tests started. Existing331PASS is the actual
  R4launch evidence,not a fabricated fresh A1whole-period acceptance result.
- Source/readiness and still-required finite A1worker are documented in
  [the A1card current evidence](OKX_S1_T1_ACCEPTANCE_BENCHMARK_PACKET_20261112.md#a1-current-r4-handoff).

- **ACTUAL finite waiter activated19:23:48VN12Nov2026:**
  `primus-hmd-okx-t1-r4-wait-20261112.service`,PID1106658,UID/GID1000,
  Restart=no,75minutes/0.5CPU/256MiB/noSwap/128tasks verified from systemd.
  It reran the matching320tests via NORMAL primus-build: **320PASS,zero skips,
  20.089s**,then at19:24:10VN entered `WAIT_R3_NO_STOP_NO_R4_ACTIVATION`.
  HEAD84917d5 on entry; all36verified source files remain unchanged/clean.
  The waiter holds no capture lease/test slot during WAIT and persists across
  this chat turn. Observed memory15,503,360bytes/CPU0.607s for the host waiter.
- Latest19:25:23VN: exact R3stillrunning/noOOM/restart0,**151/248complete,
  14,549,553rows/7,583parts**,3440.949491TOTALCPU-s,2,796,167,219all-output
  bytes. No failure; **R4registration does not exist yet**. No5hdeadline was
  started early,no source payload audited while writing,and no new batch run.
- Next authorized action is conditional,not a new approval request: wait for
  R3clean CPU/time stop,bind the settled receipts/costs,check every completed
  payload hash and reuse them,then one R4for the missing tail. Other stop
  reasons terminate the waiter with evidence,not a generic automatic retry.
  Actual R4registration/review/launch/progress/result are written privately
  under the original T1root with `recovery-r4-` names only after their gates.
- Disk observation: volume1,260,774,764,544bytes available (~1174.2GiB),local
  vda1252,251,762,688bytes (~234.9GiB),both above existing guards. No image
  created,no raw/partial removed; the small source/docs changes are local
  commits only. B0remains `pass_with_accepted_waivers`.
- Follow waiter without exposing secrets:

  ```bash
  sudo journalctl -u primus-hmd-okx-t1-r4-wait-20261112.service -f
  ```

- R4source regression: **320PASS,zero skips,19.331s**, NORMAL
  `/usr/local/bin/primus-build --wait -- ... unittest` admission. This includes
  the prior288,the11completion fixtures and21new R4fixtures. Captured runtime
  fixtures are synthetic; this is not a full-period market-data acceptance.
- R4read-only real preflight: `WAIT_R3_RUNNING_R4_NOT_ACTIVATED`,zero runtime
  writes. Verified original/R3registration,amendment,ZIP and ALL27frozen source
  members unchanged before moving HEAD. Current checkout is not R3's input.
- At19:20:42VN,R3stillRUNNING,142/248complete,3213.094883TOTALCPU-s and
  2608922126all-output bytes. No failure at this observation. R4not yet
  registered; final terminal hashes and new absolute deadline are not guessed.
- Initial fresh test admission75 and later successful normal queued run are
  both retained as observations. No other-session stop or slot bypass.
- New completion fixtures11PASS0.285s. Real pinned metadata checkPASS, no
  payload read or runtime mutation; exact R3configuration sanitized/no env.
- Normal focused Arrow/reader/snapshot suite admission75: no test started.
  Bounded180second NORMAL queue expired124 before a result. **Not claimed
  PASS.** No bypass, consumed test exception or other-session intervention.
  Existing acceptance/Arrow implementation was not changed by this work;
  its288matching R3suite remains historical evidence, not a fresh rerun.
- Before moving HEAD: frozen R3ZIP/registration/amendment/prior receipts and
  EVERY captured source-file hash still match exactly. New planner is not a
  runtime input; worker has no mutable checkout/HEAD dependency.
- Focused local source commit `08b19e3` (inert gate/11fixtures/consumer amount
  scale correction). This work has not been pushed, installed or published.
- B0remains `pass_with_accepted_waivers`. No cleanup: active raw/partials,
  frozen sources and failure receipts remain required and are not authorized
  disposal targets. No extra image/cache/data copy was created by this work.
