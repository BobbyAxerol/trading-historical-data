# S1/T1 A1 — offline acceptance + benchmark

## 1. Status, approval and permitted action

Owner APPROVED the acceptance/benchmark scope on 12 November 2026, ONLY after
**248/248 committed files AND actual clean writer exit**. Owner subsequently
explicitly APPROVED the exact numerical A1 caps in section 9 ("Duyệt nhé").
This is separate authority, not borrowed from R4 capture.

**Current action: prepare/test R4-specific readiness; no data audit run.**
The numerical envelope in section 9 is **OWNER_APPROVED, NOT ACTIVATED**. No A1
registration, worker, measurement, full acceptance or benchmark exists yet.
R3 stopped at158/248 on a SQLite capacity guard; the old R4 waiter refused that
non-CPU/time failure. The separately approved R4-S is now running,not complete.
A1's data prerequisite is therefore NOT satisfied.
Do not describe fixture success or complete conversion as acceptance PASS.

## 2. Observable goal

Produce one evidence-bound PASS/FAIL report for the completed S1/T1 private
candidates: exact native values and provenance, cross-file reconciliation,
explicit coverage and measured bounded-query costs. Keep publication separate.

## 3. Scope and exclusions

- T1's exact 248-file ETH inventory: trades for the six approved groups and
  module-2 FUTURES/OPTION records, as identified by the source profiles.
- S1's six fixed-revision 1m series and lifecycle/catalogue evidence. Reuse the
  accepted QR reference only within its two declared intervals; preserve its
  existing descriptor/coverage. No attempt to fill the interval between them.
- All captured option contracts remain on disk once; research selection does
  not become a second ATM lake. No new book, RFQ/Nitro or BTC capture here.
- No GET, image build/pull, manifest/CAS/publication, endpoint change, installed
  environment change, raw/partial deletion, permanent service or H09A fetch.
- Native contract quantities are not retroactively converted using today's
  factors. No inferred historical factor vintages or publication latency.

## 4. Prerequisites and exact inputs

Reuse the [completion/R4 card](OKX_S1_T1_COMPLETION_PACKET_20261112.md),
the existing immutable registrations and frozen source, not mutable HEAD.

Known immutable inputs:

| Input | SHA256 |
|---|---|
| Original T1 registration | `763c2d620c92a4d99f7bea7b630d71d99d327b3726d7803d0a401f35ffed8baf` |
| Exact 248-file inventory | `adfbe58ac7f50c94573436778e9d89d453ab533663cec8f1c33eed7d7159fdeb` |
| S1 terminal result | `8cc9e9a142d66944ab80d3289a285991a8ade162d0ff12b4dc50cded00a3aec6` |
| Canonical manifest baseline | `185e9d173ff7c6d411f142ef39bcb108595dcdeef281bcf609d12e362c96064a` |
| Volume policy | `40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9` |

At clean completion, record the actual successful attempt, exact container ID,
registration/source ZIP/amendment/final checkpoint/result/qualification hashes,
Docker terminal state and eight pilot overlap proofs. Do not invent R4 pins
before activation or silently use whichever checkpoint has the newest name.

Both conditions are mandatory even if one already holds:

1. Ordered unique inventory 248/248, exact pinned receipt references, matching
   terminal result and no unresolved failure/conflicting revision.
2. Exact writer exited 0, no OOM/restart/kill/error; result within its approved
   cumulative budget/deadline. No remaining R4 waiter capable of starting a
   writer. Acquire existing source/maintenance leases without stealing them.

Verify active physical volume/identity/policy, fresh monitoring and unchanged
manifest. Preserve free-space floors 305 GiB on volume / 105 GiB on vda1 and
100,000 free inodes. Pin path + device/inode/size/mtime/ctime with each source
hash; revalidate before reuse. Count all retained partials when reserving disk.

## 5. Governing guide and conformance

- [Unified guide](QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md)
  §§18,20,22,26,28.7–28.13,44.1–44.2.
- [S1/T1 acceptance/reader/operations source card](OKX_S1_T1_ACCEPTANCE_READER_OPERATIONS_20261112.md).
- [H06–H10 continuation](OKX_H06_H10_CONTINUATION_20261112.md),
  [main tracker](implementation_plan.md) and
  [consumer contract](docs/OKX_NONBOOK_CONSUMER_CONTRACT_V1.md).

This is an acceptance sub-gate, not a claim that H06/H07/H09/H10 are complete.

## 6. Deliverables and reuse

Reuse `project_snapshot`, `prepare_release`, exact normalizers/schema profiles,
the existing coverage/revision logic, and bounded reader query primitives.
Do not introduce a new durable market-data lake or private-journal consumer API.

Planned NEW, private, same-volume namespace:
`state/okx_historical/phase_h06_acceptance/20261112-A1-v1` under the existing
runtime; bind to the verified physical volume for hardlink/rename operations.
The namespace is not created by this documentation change.

Artifacts: exclusive registration with source/input/cap pins; before/after
manifest SHA; metered input inventory; measurement-only pilot evidence;
private acceptance shadow/reconciliation/public-shard-index candidate;
per-series quality/coverage; DuckDB/page benchmark and final PASS/FAIL report.
Any partial attempt is retained and charged, never renamed to accepted output.

## 7. Ordered execution

1. **Before completion:** metadata-only diagnostics/source preparation. Keep
   R3 and the approved finite R4 waiter unchanged. In particular, don't edit
   any of the 36 verified source files while the waiter is awaiting activation.
2. **After completion:** bind the final inputs in section 4. Read bounded
   JSON receipts and stat only their explicitly referenced files to record
   actual rows, parts, compressed Parquet, raw ZIP, private ledgers and metadata
   bytes. These sizes are not full payload hash/precision acceptance.
3. Register A1 only after its numerical approval, normal build-slot admission,
   matching regression and fresh source/volume/resource guards. One attempt;
   its clock starts on activation, not while waiting for T1 or the build slot.
4. Within A1, first measure at most 16 complete, deterministically selected
   parts / 65,536 rows spanning the eight groups, including interleaved option
   records. Keep this labelled **MEASUREMENT_ONLY_NOT_ACCEPTANCE**. Never forge
   a complete-file receipt for a partial selection. Record exact selection,
   CPU/wall/RSS, read amplification and temporary DB/index/payload sizes.
5. Compute a conservative full-work cost from actual final input counts and
   measured group costs. These are planning estimates, not guarantees. If the
   read-amplification/CPU/temp/output estimate plus finalization reserve does
   not fit the approved total envelope, STOP and report the limiting phase;
   don't blindly expand the helper's default 8 GiB read/sort caps. Any necessary
   compaction optimization gets source regression before runtime use.
6. If it fits: verify raw/ledger/part hashes and EOF/source evidence; reuse
   fixed-revision S1 snapshots; normalize/reconcile ALL selected source rows
   once. Compact bounded exact shards/index, then validate canonical readback.
7. Benchmark explicit instrument/time-pruned queries and chunk/cursor reads.
   Keep accepted reader authorization intact: do not manufacture an accepted
   manifest or set source-proof flags just to open a private candidate. Any
   pre-publication page benchmark must use a clearly private harness over the
   same bounded primitives; installed endpoint smoke remains publication work.
8. Close all writers; persist counters, hashes, failures/quality and report.
   PASS needs BOTH full acceptance and benchmarks. Stop before publication.

## 8. Tests, assertions and actual results

Expected regression reuses the existing Decimal/schema, archive, snapshot,
acceptance, reader/cursor, recovery, revision and operations fixtures. Include
fail-closed coverage for stale pin, partial/running writer, OOM/nonzero exit,
budget exhaustion, conflicting revision, oversized page and cursor mismatch.
Tests use the normal `primus-build` slot; no consumed exception is reused.

Full-data assertions:

- SHA, exact lossless native schema/profile, row counts, no silent float or
  precision truncation; amount24 V2 additive, legacy compatibility revalidated.
- Source/profile/native units, `raw_json` lexical values and known-time rules.
  Cross-file equal duplicates counted; conflicting revisions block PASS.
- Listing/expiry intervals and source-empty/sparse liquidity explicit. Certify
  1m continuity only for declared bar/mark/index intervals, never trade silence.
- Same-timestamp large trade IDs ordered exactly; no lost/duplicate records
  when resuming a cursor. Pages honor BOTH row and owned-byte limits.
- DuckDB queries explicit/pruned, threads ≤2, memory limit initially 1 GiB;
  process/cgroup limit still governs combined Arrow/Python/SQL usage. No eager
  whole-history DataFrame. Record 5m/1h/24h windows on dense and sparse series,
  warm-cache effects explicitly, exact sample agreement and resumability.
- Report measured wall/CPU, process peak RSS and cgroup memory peak, logical
  charged reads separately from actual device IO, spill/temp high-water mark,
  output-owned bytes, row/part pruning. Do not call a warm run cold-cache; do
  not drop host caches. No real-trade cadence or latency SLA invented.

**Actual for A1:** NOT_RUN. This change is a documentation-only approval card;
no new code test result, live numeric audit, payload hash scan or benchmark is
claimed. Earlier matching R4 regression 320 PASS / zero skips is historical
source evidence, not full-period acceptance or fresh A1 regression.

## 9. Separate numerical envelope — OWNER_APPROVED, NOT_ACTIVATED

Owner explicitly approved these exact caps after the c4b8bf3 proposal. They
are conservative **maximum safety caps**, NOT measured full-data cost,
an ETA or a completion promise. Final resource sizing still requires section
7's completed input inventory and bounded measurement. No cap is transferred
from R4; capture costs/receipts remain unchanged.

| Resource | Approved A1 total, including pilot/failures/finalization |
|---|---:|
| CPU concurrency | 2 CPU |
| Memory hard cap / swap / PIDs | 4 GiB / 0 / 128 |
| Wall time from one activation | 10,800 s (3 h) |
| Cumulative process-tree CPU | 15,000 CPU-s |
| Charged source + metadata + benchmark reads, including rereads | 256 GiB |
| Peak private sort/spill/temp, including journal sidecars | 64 GiB |
| New canonical payload/index/report/log output | 24 GiB |
| Public candidate index within output | 256 MiB |
| Aggregate unique new allocation: temp + output | 88 GiB |
| Network / publication / raw deletion | 0 / forbidden / forbidden |

Measurement subcaps are INCLUDED, not extra: 600 wall seconds / 600 CPU-s /
4 GiB charged reads / 512 MiB temp / 256 MiB output. Keep at least 60 wall
seconds / 60 CPU-s / 8 MiB report output for terminal evidence. Charge actual
attempt costs even on failure; no automatic second attempt or budget reset.

Use normal `/usr/local/bin/primus-build -- ...` admission as Bobby within the
unchanged shared 3 CPU / 8 GiB envelope. A per-worker cap cannot multiply that
aggregate. Heavy phase must independently enforce the stricter A1 2 CPU/4 GiB
cap, process-tree cumulative CPU and wall watchdog; a busy slot is not bypassed.
No network namespace access. All `/tmp`/DuckDB/SQLite spill belongs on the same
verified volume inside the 64 GiB cap, not the root filesystem. Keep existing
305/105 GiB reserves AFTER allowance for the full 88 GiB peak allocation.

No executable A1 launcher command is published yet: the immutable final inputs,
normal regression and exact metering/guards must be bound first. Do not paste
an existing capture launcher or run a fabricated command. Numerical approval
alone cannot skip the data gates or repair/restart a failed capture worker.

## 10. Exit criteria

PASS only if all input identities and whole-period quality checks pass, all
supported coverage assertions are satisfied or explicitly scoped as unknown,
canonical readback/page continuation matches, actual costs stay within every
cap and final manifest SHA equals baseline. Performance observations are
reported honestly, including any paging bottleneck; a timeout/guard exhaustion
is FAIL/INCOMPLETE, not a successful acceptance of a subset.

No setting `consumer_released=true`, manifest update or user environment change.
Publication gets exact descriptor/index/reader/input pins after this report.

## 11. Stop conditions and safe recovery

Stop on pin/source/manifest/device/boot/monitor drift, unavailable lease,
unclean writer, unresolved conflict, cap/floor violation or failed regression.
Retain source data, accepted datasets, partial shadows and every error/cost.
Do not reset counters, retry into a failed destination, re-fetch/re-convert
completed captures, prune raw or stop another project's process to make space.
Any continuation needing new time/resources/source must state its consumed
costs and exact amendment; no blanket second-run authority is implied here.

## 12. Evidence and handoff

Read-only observation **12Nov2026 12:40:55 UTC / 19:40:55 Vietnam**:

- R3 still RUNNING, **158/248**, 15,673,962 rows / 8,167 parts; no failure.
  Last progress 4115.00882 cumulative capture CPU-s and 3,233,640,519 output
  bytes. These are intermediate capture metrics, NOT final input sizes.
- Independent exact Docker observation at 12:39 UTC: running, OOM=false,
  restarts=0. Existing finite R4 waiter active; R4 not yet activated.
- S1 terminal result SHA matches section 4; six series total 259,206 rows,
  1,446 parts plus 2,003 lifecycle events. Its existing audit reports no
  missing minutes in those specific windows, not all possible source history.
- Physical volume free 1,260,333,289,472 bytes (~1173.77 GiB), root free
  252,249,690,112 bytes (~234.93 GiB). Space for a proposed envelope does not
  prove CPU/read/temp fit; no market payload was scanned to make this card.

### Subsequent approval and blocker —20:22 Vietnam12Nov2026

- Numerical A1 caps are now OWNER_APPROVED. **A1 NOT_ACTIVATED; charged A1
  execution CPU/read/temp/output remains0; its3-hour clock has NOT started.**
  Read-only diagnostics and this documentation are not a market-data audit.
- Exact R3 exited1 at19:45:36.578332VN,OOM=false/restarts0,158/248. Reason:
  `NONBOOK_LEDGER_SQLITE_FULL; preserve partials`. Final cumulative capture
  CPU4296.305797s. This is NOT the CPU/time guard authorized for R4.
- Finite R4waiter exited1 at19:45:42VN with `T1_R4_ONLY_CPU_TIME_STOP`.
  No `recovery-r4-*` registration/source/activation files exist. R4 never ran.
- Task159: `ETH-USDT-SWAP-trades-2026-10-05.zip`, logical key
  `b39017902dfaee02c1bc5792e3cc54ff8e141e8e8bf8e7b0d35eb8e0c7490ac4`.
  Incomplete ledger201261056bytes, configured cap201326592bytes (192MiB),
  retained partial total348818004bytes/1246files; no completed candidate receipt.
  Code derives that cap from1536MiB per-file output /8. Physical volume has
  1260195250176bytes free: evidence strongly indicates the internal per-file
  SQLite cap, NOT host disk exhaustion. No row-level scan was used here.
- Final R3checkpoint `3d0cec63ea7e246ea7f4971fcf4fb4fef9fc761bb436917711e6ef02e202780f`;
  failure `f7778a8bc379ce71236b7405cf7c63fae05192f6ffd31ae56a87a64c37b845c7`;
  progress `1176e3be5a509946607176c1ebbe09789dab0dc7ab8915460a4378669ef8a506`.
- Manifest baseline unchanged. Completed158files/15673962rows/8167parts and
  all raw/partials remain retained; their full acceptance is NOT claimed.

**Subsequent owner decision:** the narrowly scoped capture repair/amendment in
the [completion card](OKX_S1_T1_COMPLETION_PACKET_20261112.md#r4-s-sqlite-capacity-repair)
is now separately APPROVED; implement/test/resume under that capture grant.
Do not repeat approval of R4-S or the already-approved A1 budget. Once capture reaches
248clean, bind final measurements and activate A1 within its approved caps.
After A1 PASS: exact publication packet → H10 actual incremental acceptance →
finite H09A ETH-from-2025 capacity/capture packet. BTC/pre-2025 books remain
deferred. B0 stays `pass_with_accepted_waivers`.

<a id="a1-current-r4-handoff"></a>

### Current R4→A1 source preparation —23:41 Vietnam12Nov2026

- Exact detached R4started21:11:57VN,deadline02:11:57VN13Nov; controller
  exited successfully AFTER launch. Actual Docker running/OOM=false/restarts0,
  2CPU/2GiB/noSwap;331matching testsPASS22.883s via NORMAL shared slot.
- Original R4registration SHA
  `f7f60b07be353a36536fc53a720c10794dccb53c48307b8dbe14a74cf559df9c`;
  launch SHA `3dade56544e6d63aca61b097c45b17d96dd65b277ecb0c336fe1727b2c964686`;
  frozen ZIP `865aef6d0b4e17e66f770e40a27f7eb95b0d4cf0d178e8876f888475a04acbaf`.
  All31bundled member hashes verified unchanged; mutable HEAD is not runtime
  source. No container/image/source/authority mutation performed here.
- Added `collectors/okx/nonbook_a1_gate.py`, tiny synthetic fixtures and the
  read-only command, from this checkout:

  ```bash
  /home/bobby/pool_alpha/.venv/bin/python -B -m tools.check_okx_s1_t1_a1_20261112
  ```

  This command only reads sanitized Docker state, pinned bounded JSON and
  current manifest/policy hashes. No run/force/retry mode, payload scan,
  private SQLite, runtime output or A1clock is started. READY would mean
  readiness to bind final inputs,NOT acceptance PASS or execution authority.
- The gate preserves pinned158-prefix and eight overlap proofs; requires exact
  ordered248/248 plus matching success/result/clean0/noOOM/restarts, actual
  lifetime and cumulative20kCPU/600GET/2GiB-response bounds. Running, failure,
  drift, conflict and partial success fail closed; prior attempts stay intact.
- Actual **14stdlib fixturesPASS0.272s**,zero skips. Full source regression
  through primus-build was refused75; finite60snormal queue timed out124,
  no heavy tests started. No consumed exception reused or other job touched.
- Latest actual gate:165/248,WAITING_FOR_248_AND_CLEAN_R4_EXIT,
  281031charged metadata bytes/0payload/0GET/0runtime writes. This is not
  full-row/schema/hash/coverage acceptance or a DuckDB benchmark.
- Last progress sample23:41:01VN:164/248,10287.157864TOTALcaptureCPU-s and
  6493624732all-output bytes. Caps remain20kCPU/12GiB/old deadline; no promise
  that the remaining inventory fits. On a guard stop retain/check exact
  evidence,do not auto-resume,reset costs or activate A1 with partial input.
- Remaining A1 implementation/runtime work: bind settled full input sizes and
  hashes; prepare/freeze the metered finite worker and included full-pipeline
  measurement,then regression/guards before ONEactivation. No A1launcher or
  automatic post-R4acceptance is installed by this source change.

Focused combined stdlib regression subsequently **25PASS/zero skips0.462s**:
`python -B -m unittest tests.test_okx_nonbook_completion tests.test_okx_nonbook_a1_gate`.
These tests use tiny synthetic metadata only,not the heavy slot exception or
Arrow/DuckDB full regression. Source/docs committed `4b2348f`; unrelated dirty
backlog preserved. At23:45:16VN actual R4stillrunning165/248,noOOM/restart0,
6613302029all-output bytes. No A1activation,source acceptance,raw deletion,
environment/endpoint change or new image. Fixture temp directories cleaned by
their test lifecycle; protected capture raw/partials/evidence remain intact.
