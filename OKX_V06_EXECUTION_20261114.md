# V06 — independent native OKX history capture, 14Nov2026

## Current parallel status —09:13UTC14Nov2026

V06-R actual capture3 remains RUNNING/noOOM/restart0; exact snapshot:
8882new pages/2661720new rows,0revisions/0quarantine;96boundaries,
20empty unresolved and14unavailable windows, source unavailable IDs remain
ETH-USD-260814/ETH-USD-260821. No EOF/acceptance/publication claim.
A1 is STOPPED08:57UTC after controller512MiB read cap, not OOM; no rerun or
V06 mutation. [Coordination design/verification and retained checkpoint facts](OKX_A1_CONTROLLER_COORDINATION_20261114.md).
Older slot-wait/RUNNING snapshots below are historical.

## Authority and finite execution card

1. **Status/action:** OWNER APPROVED. Exact owner reply: "Tôi duyệt để bạn
   tiếp tục ... Bạn duyệt V06 trong các giới hạn này ... làm các luồng song
   song". Original twelve-field proposal is immutable commit3020329,
   `OKX_OHLCV_METRICS_UNIVERSE_V1_20261113.md` §V06. This changes its proposed
   execution/quota/private-IO status only; historical receipts remain intact.
2. **Objective:** longest actually retrievable native1m, preserving native
   OHLC/base/quote quantities, plus recent native5m metrics. Independent of
   the retained248-file S1/T1 trades/candles acceptance A1.
3. **Scope/non-goals:** BTC/ETH/SOL/BNB/DOGE-USDT-SWAP, BTC/ETH-USDTspot;
   at most32 explicit BTC/ETH-USD dated IDs only when archived identity and
   expiry evidence qualify them. No invented contract IDs, continuous series,
   options/trades/book expansion, paid/private endpoints or synthetic metrics.
4. **Prerequisites:** committed immutable source ZIP and exact input hashes;
   active volume/UUID/policy/identity/boot, passing fresh monitor, retained
   qualified public coverage and own exclusive writer lease. A1 is untouched.
5. **Guide/reuse:** unified OKX guide §§8/9/22/26, venue supplement V06,
   `NativeMinuteJournal`, `VenueJournal`, `MinuteRequest`, existing pinned
   maintenance image. No image build/pull or environment installation.
6. **Deliverables:** durable transport reservations/raw/pending responses,
   exact typed Zstd Parquet, FULL-sync SQLite cursors/revisions, immutable
   task plan, per-ID source disposition and progress/heartbeat/resource report.
7. **Order:** focused finite fixtures → freeze → bounded one-page synthetic
   codec startup → recent native metrics/tail catch-up → historical UTC-month
   windows newest-first. Reuse accepted38days without re-fetch. Every real
   page exact-source normalized/read back before cursor commit. A source
   empty response is unresolved availability, never certified historical EOF.
8. **Tests:** focused stdlib fixtures plus bounded synthetic Arrow diagnostic
   within the capture container before first GET. These are not a heavy full
   regression, full-store acceptance or A1. Any heavy regression/benchmark
   remains under ordinary Bobby `primus-build`; busy75 is not permission to
   bypass it. Record exact tests/count/duration/skips rather than imply more.
9. **Approved envelope:** 0.5CPU/1GiB, swap0/128PIDs/restart=no;72h INCLUDING
   preparation/tests/waits/finalization;50000CPU-s,150000TOTALGET,
   16GiBresponses,512GiBread/decode,64GiBALLoutput,8GiBtemp. Candle requests
   <=4/s, metrics<=2/s with route limits and bounded429/5xx backoff. One new
   generation, max2capture starts including one allowlisted corrective retry,
   never reset the clock or charges. The launcher's fixed preparation start
   is conservatively06:20UTC14Nov, hard deadline06:20UTC17Nov2026. Reserve
   >=600CPU-s/256MiBread for preparation; debit larger measured costs.
   Packet-only private lightweight IO exception permits capture alongside A1
   without its heavy maintenance lease; parent3CPU/8GiB stays unchanged.
   Root free>=105GiB, volume>=305+72GiB, each>=100000inodes, healthy monitor.
10. **Exit:** report per-ID requested/observed coverage, unresolved gaps,
    revisions and cap/health outcomes. Requested2017 floor is NOT a listing
    or availability claim. Capture completion is NOT consumer publication.
11. **Stop/recovery:** stop own forward IO on quota/floor/health/identity/
    schema/precision drift, retain raw/pending/evidence/cursors. Unknown
    reservations remain charged. No stop/kill of another session or implicit
    new runtime authority. No publication, timers, raw deletion or venv edit.
12. **Handoff:** exact frozen hashes/IDs/window, actual tests, start/profile,
    GET/response/CPU/read/output/temp, coverage and before/after disk. State
    NOT_STARTED until an actual admitted capture is proven; waiting is not
    capture and no full-history certificate is inferred from exit0.

## Parallel lanes checked this round

- A1: existing `primus-hmd-okx-a1-full-20261114.service` remains active but
  waiting for the shared build slot as of06:42UTC; no new worker started.
  Preserve its frozen source, original36h clock and cumulative allowance.
- RFQ/Nitro: public immutable snapshot,5457parts/1361637rows; RFQ from
  10Jun2022, Nitro1m from23Jun2024, daily from25Apr2024 through Nov2026.
  ObservedL5 is only11Nov09:14–13:51UTC, not multiyear depth history. Public
  `HistoricalRfqExecutions`/`HistoricalNitroHistory` provide coverage/page/
  iter_batches. No active OKX/liquidity updater timers; publication does not
  mean H10 permanent incremental commissioning is complete. User venvs were
  not automatically upgraded. See the public consumer guide for exact ranges.
- Native venue: existing rc12 endpoints remain public and unchanged.70daily
  series remain quarantined; V06 does not certify or silently repair them.

## Actual execution

**CAPTURE_ADMITTED_PRIVATE_BACKGROUND,14Nov2026 06:57:50UTC.** This is an
actual new capture, not a queued promise. Source commit `a6cff2a`; immutable
ZIP SHA256 `649b7d944771556439c1c610ad2dc8966c0b24da6a5c31c34d046bbd8c901e4c`.
Canonical manifest remains
`dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8`.

- Container: `primus-hmd-okx-venue-v06-20261114-capture-1`, ID
  `cc20fbfbad8c4339565038a0535db8f0cd87b6e7aa380335419234904cdef938`.
  Real Docker and in-container kernel gates PASS:0.5CPU/1GiB/swap0/128PIDs,
  parent `primus-build.slice`, read-only root/capdropALL/no-new-privileges,
  only private generation writable, restart=no. OOM=false/restarts0.
- Frozen plan:13 explicit instruments,1533 missing month windows and20
  recent-metric tasks. Seven core IDs plus six proved expired ETH delivery
  IDs; not an invented complete historical delivery universe. Accepted273600
  public minutes are excluded. At most150000GET and all other fences still
  apply; this does not assert the whole requested range fits the quota.
- Matching focused fixtures:43PASS/0skips,0.747s in final pre-commit run;
  repeated successfully at activation. One actual synthetic native/Arrow
  page roundtrip PASS in0.618CPU-s before any GET, preserving native/base/
  quote quantities exactly. Three broader Arrow integration tests and legacy
  heavy regression remain NOT_RUN: normal primus-build refused busy75. No
  equivalent heavy command was run outside its slot.
- At06:58:47UTC:107GET,523995response bytes; last progress104committed pages/
  9434native metric feature rows,0revisions/0quarantines. Six task windows
  had source-empty unresolved tails; these are NOT certified historical EOF
  or proof of gapless coverage. Recent metrics run first; minute capture
  follows independently. Counts are provisional, not joined published rows.
- Runtime sample:72.89MiB RAM,10.96%CPU,2PIDs. Hard maximum remains1GiB/
  0.5CPU. Before/early-after free disk: volume1137.53GiB, local194.18GiB;
  current capture is only MiB-scale. A1 remains active with no child worker,
  waiting its ordinary shared slot; its source/budget/data are unchanged.

Private operator receipts are under
`/srv/primus/historical-market-data/state/okx_historical/phase_venue_compat/20261114-v06-v1/`:
`registration.json`, `host-profile.json`, `startup-diagnostic.json`,
`progress.json`, `heartbeat.json`, `transport/budget.json`, and finally
`result.json` on stop. Atomic JSON updates are on host disk; do not mistake
quiet Docker stdout for no progress. Neither researchers nor public readers
should query this private generation.

Do not re-run the launcher or start a second job to check progress. The
detached capture continues under the original absolute deadline17Nov06:20UTC
(13:20Vietnam). A later stop preserves all checkpoint/raw/cost evidence.
Acceptance and publication remain separate gates; endpoints, user venvs,
raw retention, images, timers and other projects were not changed this round.

### Corrective retry2, same approved packet

First worker stopped clean at07:00:43UTC after353GET/2337517response bytes,
noOOM/restart0, because the rate limiter read the clock twice around its
deadline and supplied a negative sleep. This is a scheduling bug, not a
schema/precision/quota exception. Original `result.json`/source/registration/
Parquet/journals/budget are retained, not overwritten or relabelled success.

The fix calculates remaining time once after the guard and exits when<=0;
a deterministic advancing-clock regression covers this exact race. The sole
approved corrective retry uses control receipts in `attempt-2/` and the SAME
capture/transport/plan/authority. It may not start unless actual container1
is exited1/noOOM/restart0, exact clean failure/plan/source pins and unchanged
saved353GET budget agree. It does not redownload completed windows.

Charge prior CPU rounded UP to17s and prior actual75059881read bytes in
addition to original prep; reserve another60CPU-s/64MiBread for correction.
Persistent decoded/output/GET counters remain cumulative, not reset or
double-counted. The same06:20UTC17Nov deadline and all original caps remain.
51matching tiny fixtures PASS/0skip0.650s before the corrective source freeze;
actual second startup/admission must still pass before further GET. No third
start, full regression claim, publication or permanent updater is allowed.

**Retry2 admitted and RUNNING at07:09:13UTC**, actual container
`primus-hmd-okx-venue-v06-20261114-capture-2`, ID
`2808f8a241ab06ec3f4efbc03712fc218cc1156ede776a188bbd1cb733fee376`.
Frozen source commit `906ed81`, ZIP
`69d472c89013874bc23426a70dcc152d2fa49340d61d8f94dd77f3022f1099e2`.
Final matching52tiny tests PASS/0skip0.787s; startup real one-page codec
PASS0.564CPU-s. Bounded stopped-checkpoint probe verified353pages/38669
written rows and all referenced raw/Parquet SHA256, upper read32,394,269B;
this is a small reuse-integrity check, NOT S1/T1 A1 or full-history acceptance.

At07:09:59UTC, retry progress143new pages/42831new rows, six minute windows
at their request boundary,0revisions/0quarantines; recent metric windows were
reused rather than fetched again. Total retained rows at that point81500
(native metric feature rows +1m candles, NOT a joined metrics row count).
Actual Docker running/noOOM/restart0 and fresh progress confirmed activity;
no retry final result existed at this check.
Current free volume1138.49GiB/local194.16GiB reflects shared-host activity,
not a claim that V06 deleted or reclaimed files.

**Current operator files are `attempt-2/progress.json`,
`attempt-2/heartbeat.json`, and later `attempt-2/result.json`.** The first
root-level result deliberately remains the stopped-attempt1 evidence; do not
interpret that retained old receipt as current retry status. Both attempts
share the original `transport/budget.json` cumulative GET ledger. Never start
a third container or renew the packet by re-running either launcher.

<a id="parallel-source-preparation"></a>

## Three-agent parallel source preparation —owner approved14Nov2026

1. **Status/authority:** SOURCE_PREPARATION_COMPLETE. Owner explicitly requested
   subagents for the three workstreams below. This admits source/fixture/docs
   preparation, not a new runtime grant or renewal of N2/N204/V06/A1 caps.
2. **Objective:** remove avoidable source/test delays before V06 acceptance,
   future incremental commissioning and evidence-bound daily remediation.
3. **Scope:** A=minute acceptance/reader spot-delivery readiness;
   B=OKX/RFQ/Nitro execution-profile/overlap/checkpoint/heartbeat preparation;
   C=66spot+4delivery quarantine evidence requirements/regression. No GET,
   public promotion, timer, raw pruning, environment or other-project work.
4. **Prerequisites:** current frozen V06/A1 source/inputs remain byte-identical;
   retained proof metadata only. Do not audit payload currently being written.
   Old N204 data checks do not qualify its native execution profile.
5. **Guide:** unified OKX guide §§8/9/22/24.8/26/28.7/28.8/28.11/28.13;
   V06 original packet, N2 completion audit §N204 and venue source recovery §6.
6. **Deliverables/reuse:** three additive module/test pairs only:
   `venue_acceptance_preparation`, `commissioning_readiness`,
   `venue_quarantine_resolution`. Reuse existing normalizers/journals/readers/
   profile requirements; shared docs/commits remain main-agent owned.
7. **Order:** independent context/source review → bounded implementation →
   tiny synthetic fixtures → main-agent cross-review → focused functional
   commits. No worker was changed or restarted; V06 itself later stopped as
   recorded below, while A1 remains in its original ordinary-slot queue.
8. **Tests:** 48 new synthetic fixtures;117 combined stdlib regressions PASS,
   zero skips,0.777s. Commands/counts and the separate Arrow import failure
   are recorded below. No source-only fixture is real-store acceptance, actual
   Docker/kernel commissioning, reader publication or proof for all70series.
9. **Resources/write scope:** no new background jobs or runtime quotas. Tiny
   stdlib fixtures only outside the heavy slot; any heavy regression needs
   normal Bobby primus-build admission. Busy75 is not permission to bypass.
   No competing heavy audit, build/image/pull/install or user-venv mutation.
10. **Exit:** reviewed additive primitives, focused fixture results, concrete
    retained-evidence dispositions and explicit remaining production gates.
    This does not complete H06/H07/H10/N2 or make withheld series public.
11. **Stop/recovery:** preserve unrelated dirty files, frozen source and every
    raw/checkpoint/cost receipt. Fail closed for missing or inconsistent proof;
    do not repair by deleting contradictory rows or inventing listing times.
12. **Evidence/handoff:** source commits/tests and bounded metadata summary
    below. Actual full V06 acceptance waits for clean writer stop; incremental
    execution/publication require their own valid runtime gates. B0 recorded
    historical status remains pass_with_accepted_waivers, not a fresh rerun.

### Reviewed deliverables and actual verification

| Stream | Completed preparation | Commit |
| --- | --- | --- |
| V06 acceptance | Streaming ordered-minute reconciliation, bounded gap/revision witnesses, native/base/quote quantities and exact Decimal digest, expiry-exclusive scope, spot/swap/delivery separation, terminal writer gate and exact-ID50047 regression | `8de165a` |
| Incremental | Explicit pinned-container and independently collected kernel evidence checks, private namespace/resource/mount gates, reuse of overlap/gap/RFQ cursor/MonitorGate/heartbeat checks; every result remains `commissioned=False` | `0a40d76` |
| Daily quarantine | Reuse existing pending-page classifier, pin two retained reports, require independent native identity/lifecycle and versioned source-correction evidence; all70 exclusion masks preserved | `0b90826` |

Only three additive module/test pairs were implemented. Existing normalization,
journals, outage monitor, reader and snapshot/CAS mechanisms were reused; no
new scheduler, heartbeat registry, transport or cursor owner was introduced.
Cross-review fixed an expiry overclaim: a lifecycle-clipped successful window
is `effective_window_complete`, NOT `requested_window_complete` beyond expiry.

Per-stream tiny commands and agent results:

```bash
python3 -B -m unittest tests.test_okx_venue_acceptance_preparation tests.test_okx_venue_full_history_plan
# 28 PASS /0skip (19 new), final agent run0.014s
python3 -B -m unittest tests.test_okx_commissioning_readiness tests.test_okx_n204_offline_profile tests.liquidity_pilot.test_operations
# 25 PASS /0skip (16 new),0.029s
python3 -B -m unittest tests.test_okx_venue_quarantine_resolution tests.test_okx_venue_source_audit
# 21 PASS /0skip (13 new),0.041s
```

Main-agent combined verification reused those modules plus
`tests.test_okx_v06_contract`, `tests.test_okx_v06_worker`,
`tests.test_okx_v06_retry` and
`tests.test_okx_venue_full_capture.FullCaptureTests`:
**117 tests PASS,0skip,0.777s**. Whitespace check PASS. An initial broader
120-test selection had117 pass and3 `ModuleNotFoundError: pyarrow` errors in
`FullCaptureCodecTests`; those Arrow tests did not execute a codec workload.
They remain NOT_RUN in this round, not hidden skips or a full-suite PASS.
No package install, extra container or heavy-slot bypass was used to remedy
the diagnostic Python's missing dependency. Installed-reader/real-store tests,
full data audit, actual incremental canary/alerts and commissioning remain
NOT_RUN. Source fixtures cannot substitute for those production gates.

Bounded retained metadata review read two exact small reports,88,835B total,
not raw/Parquet payload or the live lake:

| Whole-series quarantine | Series | Rows in retained source pages | Conflicting rows | Prior committed pages |
| --- | ---: | ---: | ---: | ---: |
| SPOT | 66 | 15,643 | 14,712 | 462 |
| Dated FUTURES | 4 | 1,200 | 528 | 0 |
| Total | 70 | 16,843 | 15,240 | 462 |

These are per-page evidence counts, NOT total whole-series rows. All70
integrity reports pass only their raw/pending/cursor checks, not acceptance.
The earlier probe reproduces18 pre-listing bars across6IDs; replication of
a contradiction is not its resolution.65SPOT IDs share one current listing
timestamp and1 another; this does not prove a historical migration. Delivery
requires actual dated-contract/expiry proof, never substitution with a
continuous alias or another contract. Recovery evidence must preserve old
vintages and reconcile the whole series, not delete contradictory rows to PASS.

### Runtime stop observed during source preparation

**V06_STOPPED_RETAIN_ALL_NOT_RELEASED at14Nov2026 07:26:42UTC
(14:26:42Vietnam).** Exact container2 above exited1,OOM=false,restarts0.
No agent stopped, hotpatched or restarted it. The last retained transport
receipt is `transport/responses/003950.json`:

```text
GET /api/v5/market/history-candles
instId=ETH-USD-260821, bar=1m, limit=300
after=1787299200000, before=1785542399999
HTTP200, body code50047: this exact dated contract has already settled.
```

The provider message suggests `ETH-USD-260904`, a DIFFERENT contract. It was
not followed or merged.50047 is a source rejection for the exact identity,
NOT successful empty data, proof of EOF or permission to advance its cursor.
The final generic `V06_SOURCE_ERROR_RETRIES_EXHAUSTED` label is misleading:
the retained receipt proves this nonretryable business error, not an observed
429/5xx exhaustion. New classifier/fixtures make that distinction explicit
without changing the frozen transport or granting another run.

Final cumulative receipts:3950GET/101,202,338responseB;960.933373 charged
CPU-seconds;2,284,187,551 read/decodedB;760,895,906B all-output upper bound.
No pending transport/delivery reservation remains. Last progress before stop
reported1,112,296 retained rows across both starts (native metric feature rows
plus1m candles, not joined metrics or freshly reaggregated final rows),
0revision/0quarantine,35request-boundary tasks and20source-empty unresolved
tasks. This is incomplete private capture, not complete historical coverage.

Main rechecked all37 frozen V06 source members: unchanged. Canonical manifest
SHA256 remains `dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8`.
A1 service3955964 remains active with no child worker: ordinary shared-slot
wait, not an acceptance audit in progress. Free disk at the final host check:
volume1,219,601,666,048B; local207,732,961,280B. No disk reclamation is claimed;
no payload, raw, image, venv or unrelated work was deleted or modified.

**Next runtime gate is separate from these completed source preparations:**
the V06 packet's two capture starts are consumed, even though numerical GET/
CPU/time remain. Do not start a third container or replay the retry launcher.
Prepare an evidence-bound recovery for the exact settled-ID source failure,
preserve its unresolved coverage and every other checkpoint, then obtain a
valid additional start allowance before runtime. Do not silently follow a
replacement ID or call partial-window success full history. Full V06 payload
acceptance still waits for valid stopped-writer/input/budget gates. A1 retains
its original slot/clock/allowance; no takeover or duplicate run was launched.

<a id="settled-source-recovery"></a>

## V06 settled-source recovery — source preparation,14Nov2026

1. **Status/authority:** SOURCE_PREPARATION_COMPLETE. Owner requested recovery after
   the exact50047 stop; no third capture start or new execution quota granted.
2. **Objective:** retain every committed checkpoint/cost while making one
   exact unavailable dated ID nonblocking for other approved instruments.
3. **Scope:** exact HTTP200/code50047 from the native1m route for a proved
   FUTURES ID already in the original plan. No replacement ID, new universe,
   empty/EOF conversion, lifecycle weakening, publication or new downloader.
4. **Inputs:** stopped capture2,original authority/plan/source/receipt pins,
   settled3950GET ledger and exact last error receipt/body/checkpoint. Unknown
   reservations, unacknowledged deliveries or contradictory evidence block.
5. **Guide:** unified §§24.8/28.7/28.8/28.11/28.13, original V06 card above;
   [official OKX error50047](https://www.okx.com/docs-v5/en/#error-code).
6. **Deliverables/reuse:** opt-in capture-loop recovery hook plus additive
   evidence-bound source-unavailable ledger and tiny offline fixtures. Reuse
   existing HTTP transport/accounting, journal, normalization and atomic writes.
7. **Order:** pin terminal metadata → implement source-only policy → regress
   retained-error/no-repeat/other-ID progress and hard-stop paths → commit →
   report remaining runtime gate. Do not replay old retry/worker launcher.
8. **Tests:** explicit actual tiny-fixture results below; real-store hash/
   Arrow and live resumed capture remain NOT_RUN until separately admitted.
9. **Resources/write scope:** repository source/tests/docs only; bounded
   read-only terminal metadata, no payload scan or private-runtime writes.
   Heavy tests require ordinary primus-build. All old numerical caps and
   original17Nov06:20UTC deadline unchanged; no new start allowance here.
10. **Exit:** deterministic exact-ID disposition with no failed-request GET
    replay, no cursor movement/data loss, other-ID continuation and no fake
    full-history certificate; reviewed tests/commits and explicit runtime block.
11. **Stop/recovery:** original ZIPs/receipts/checkpoints untouched. Proposed
    checkout source changes do not hotpatch those frozen workers. Only the
    newly frozen source could use this opt-in policy after valid approval.
12. **Evidence/handoff:** retained pins, test scope/results and focused source
    commits below. B0 historical pass_with_accepted_waivers unchanged; actual
    third worker and full acceptance/publication remain blocked/not run.

### Source result and read-only checkpoint proof

Commit **`7f3704a`** adds `venue_source_recovery.py`,14 offline fixtures and
an opt-in `run_capture(..., recover_settled_sources=True)` hook. The default
remainsFalse; old launchers/worker start limits are unchanged. This keyword
is a source policy, NOT permission to run a worker. No production launcher
has activated it. Prospective checkout changes affect exactly one member of
the old37-file closure (`venue_full_capture.py`); both old source ZIPs remain
immutable. Old frozen worker/source evidence was not hotpatched.

The policy reuses the durable HTTP receipt/body, native request, original
plan and SQLite checkpoint. A known50047 is written only into a bounded128KiB
private source-availability sidecar; failed market cursor/pages remain as-is.
Other windows for the SAME dated ID remain unresolved, not marked complete.
Completed pages for that ID and all other instruments are preserved. The
provider's suggested replacement is never parsed/followed. Other source
errors, precision/schema faults, pending raw, unknown reservations, changed
evidence and lifecycle conflicts keep their existing hard-stop/quarantine
semantics. There is no new downloader, accepted data sink or scheduler.

Actual verification:

- New14 synthetic fixtures plus existing23 capture stdlib fixtures:
  **37PASS**, final focused run3.914s. Initial run found one malformed-5xx
  fixture error and one invalid cursor assertion; both corrected before PASS.
- Combined previously documented117 stdlib regressions plus new14:
  **131PASS,0skip,1.596s** in final run. `git diff --check` PASS.
- Normal Bobby `primus-build -- /home/bobby/pool_alpha/.venv/bin/python -B
  -m unittest tests.test_okx_venue_source_recovery
  tests.test_okx_venue_full_capture.FullCaptureCodecTests` refused **busy75**:
  **no job started**. Three actual Arrow integration tests remain NOT_RUN
  this round. No alternative heavy execution, install, image or venv change.
- Exact live retained-error witness checked read-only: **PASS**. Seven small
  metadata files total1,004,461B plus ONE `windows` row queried by primary key
  using SQLite `mode=ro&immutable=1`; no pages/raw/Parquet payload audit.
  Each file inode/size/mtime/ctime/hash and SQLite metadata were unchanged
  before/after. No private sidecar was created on the server.
- At08:03:04UTC14Nov2026 the original source ZIP,3950GET ledger and all other
 36 old source members remain unchanged. Capture2 still exited1/noOOM/
  restart0; A1 remains active ordinary-slot wait with no child worker.
  Manifest SHA remains `dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8`.

Retained bindings used by the pure witness:

| Evidence | SHA256 |
| --- | --- |
| Attempt2 registration | `582619169d8bf30e32eacf2ad26d2f2b2d4d6654317e505045ea96ecd62e4e49` |
| Attempt2 terminal result | `802e92f9ffdee60f3d4bbe3374c6a740774178d1811e291377b610a359144ef3` |
| Original outer plan | `53e67223fd5cd6b4747a247f9d5943b3b42449d6073c06151d03f6c2e98787b9` |
| Original capture plan | `5490a91372ebdd7b6a9c34f0554825c869891d622eb8730bdaadcba033d9c2a1` |
| Cumulative transport budget | `3368b0df6a11241dd4dbfa179127b89c9caf1ad2f2ea59cdf07ac656cea78638` |
| Receipt003950 | `223a199c4758c0dbeab8f649491c1d1a11e3bd1ba0d579c016511aa40e5800f1` |
| Exact137B error body | `77bf95f69abbf953b3665823c34442e8b8d3a20c2124258c81fa7ef0d3653876` |

The exact binding is
`9c8455c09014631c0a50d25145fd6a416e6cde17165bc5494451109afa11543b`,
symbolETH-USD-260821, page0/cursorNULL, interval01–21Aug2026 half-open.
This proves why the checkpoint is reusable without repeating the failed GET;
it does not prove unavailable bars, full retained payload integrity or a
consumer release. Zero GET/new containers/runtime writes/publications/timers/
raw deletions this round. Host free disk at the read-only check: volume
1,191,998,742,528B, local207,690,543,104B. Shared-host disk movement is not
attributed to this source-only work.

<a id="v06-r-one-start-proposal"></a>

### V06-R — proposed one additional recovery start, NOT APPROVED

1. **Status/authority:** PROPOSED_ONLY. Source-recovery request does NOT extend
   the consumed2-start grant. Need explicit approval for exactlyONE additional
   capture start (number3),0retry. Old launchers remain consumed/unchanged.
2. **Objective:** resume existing V06 journals without re-fetching committed
   windows or the retained50047 request; progress other original instruments.
3. **Scope/exclusions:** SAME frozen13IDs/1533minute+20metric tasks, same
   originally accepted38-day exclusions and unresolved availability. No new
   instrument/range/book/trades, provider replacement, publication or timer.
4. **Inputs/gates:** exact terminal container2 exit1/noOOM/restart0; all pins
   above and original source ZIPs, settled HTTP accounting, active volume/
   UUID/policy/identity/boot and fresh monitor/resource/disk/inode checks.
5. **Guide/reuse:** original V06 card and recovery source7f3704a above. Reuse
   transport, native journal/normalizer/codec and existing pinned image only.
6. **Deliverables:** one new immutable recovery registration/source ZIP/control
   namespace, SAME transport/capture/checkpoints; source-unavailable sidecar,
   progress/heartbeat and final cumulative resource/coverage receipt. The
   new3rd-start orchestration is NOT_IMPLEMENTED/NOT_LAUNCHED yet; do not
   present the old retry CLI as a runnable command for this proposed packet.
7. **Order:** approved orchestration/matching tiny fixtures → bounded stopped
   checkpoint/hash reuse check → freeze new source/registration → exactlyONE
   capture3 with original one-page synthetic codec startup before first GET →
   seed error3950 without IO → resume original eligible tasks in background.
8. **Tests:** preserve131PASS evidence; rerun matching changed-source fixtures.
   Startup codec must PASS before GET. Real full acceptance/benchmark stays a
   separate ordinary-slot gate; no expired test exception or A1 slot takeover.
9. **Numerical amendment:** ONLY max capture starts2→3 (one additional start).
   Keep0.5CPU/1GiB/swap0/128PIDs/restart=no, SAME original deadline
   **17Nov2026 06:20UTC/13:20Vietnam**, original prep-inclusive72h. Keep
   cumulative50000CPU-s/150000GET/16GiBresponse/512GiBread+decode/
   64GiBALLoutput/8GiBtemp. Existing3950GET/101202338responseB remain charged;
   at most146050 further GET, not a fresh150000. Existing960.933373CPU-s
   remain charged; reserve >=180additional prep/test CPU-s, rounding prior
   runtime up gives a minimum1141CPU-s at future start. Reserve >=2GiB
   additional preparation/read/hash charges WITHIN512GiB; actual greater
   costs charged. Retain inherited decoded/output counters, no refund/reset.
   Reuse/hash check itself bounded by that2GiB allowance; if it cannot fit,
   STOP rather than silently skip integrity or raise the cap. Original
   shared3CPU/8GiB parent and V06 lightweight private-IO exception unchanged.
10. **Exit:** exact per-ID progress and unresolved source dispositions,
    accounted finite clean stop or preserved hard failure; exit0 is NOT full
    historical acceptance. No new public dataset or environment install.
11. **Stop/recovery:** no automatic fourth start/retry, deadline renewal,
    source/policy/manifest drift adoption, counter reset, payload deletion or
    other-job interruption. Unknown reservations and missing evidence block.
12. **Handoff:** actual source/registration/CID/kernel/monitor/disk evidence,
    cumulative costs/reused pages/new rows and pending gates. Keep A1 queued
    on its own grant; capture3 authority never permits full A1 or publication.

<a id="v06-r-approved-execution"></a>

### V06-R approved execution —14Nov2026

Owner replied **"Duyệt nhé"** to the exact above proposal preserved at
`2653db788d7eca7ae300e0795090cc0f8872c626`, whole-document SHA256
`4395f5aa54ea0ecf0bfa51938cacf9cf521e13ffaf0e2d9098cd33e9086ece1d`.
This supersedes ONLY historical PROPOSED_ONLY/NOT_IMPLEMENTED status; all
original costs/checkpoints/deadline remain. ExactlyONE additional start3,
0retry/no fourth start. Old registration/source ZIPs remain immutable.

Implementation: `tools/recover_okx_v06_20261114.py` plus pure recovery grant,
strict opt-in worker/actual-profile validation and separate `attempt-3/`.
Read-only `--check` PASS at08:18UTC: predecessor actually exited1/noOOM/
restart0, exact3950 witness, settled budget, healthy monitor/active volume;
no GET or new runtime control yet. Expected minimum start CPU1141seconds,
prep read2483027968B plus prior process read1543834685B; transport decoding/
output counters remain cumulative. Hash reuse limited to2GiB, not a lake audit.

137 matching tiny stdlib fixtures PASS/0skip in1.671s. Normal
`primus-build -- ... FullCaptureCodecTests` refused busy slot (exit75), no
test/container started and no bypass. Only the original bounded one-page
actual codec startup is admitted inside capture3; full acceptance stays
separate after writer clean stop. Runtime launch/status will be appended
after actual registration/profile/diagnostic evidence, not inferred here.

#### Actual background admission and early progress —08:22:35UTC14Nov2026

- Committed source: `6fe7c97`; immutable ZIP SHA256
  `b5285c84bc436a130ac9ef14e284774cb89b8703f23222f82da18120d8109b98`
  (43members; no predecessor members removed, only3 allowlisted changes).
  Registration SHA256
  `4d26ea1da35f57e378fc1a98ed9a554ace002658973b98ce7cd9b246a7098650`.
- EXACT third/last capture started08:21:28UTC/15:21:28VN, container
  `primus-hmd-okx-venue-v06-20261114-capture-3`, CID
  `796b13d9c13c54e97d0b7d34295f42d41ed9a18e2dec9533561363ff474a4bff`.
  Launcher admitted background after matching host+kernel profile and actual
  one-page exact native/base/quote Parquet readback PASS (0.5853CPU-s).
  Its72matching tiny fixtures PASS/0skip, in addition to137host regressions.
- Stopped committed prefix: **3949pages/1115056written rows**, every retained
  raw/part hash verified ONCE, SQLite quick checks PASS. Read upper bound
  **841696164B (~802.7MiB)** <=2GiB. No prefix download or conversion repeated.
- At08:22:35UTC: **RUNNING**, noOOM/restart0, heartbeat6.1seconds old, monitor
  PASS;206new pages/**61740new rows**,0revisions/0quarantine. ActiveBTC-USDT;
 37tasks reached request boundary,20source-empty unresolved,2unavailable
  exact dated IDs out of1553tasks. Counts are private capture, not acceptance.
- Existing3950 witness seeded without another GET. New3951 returned50047
  for `ETH-USD-260814`; it and `ETH-USD-260821` recorded separately under
  `capture/source-unavailable-v1.json`, cursor unchanged/no replacement ID,
  source_eof=false. Other original instruments continued immediately.
- Actual sample:30.92% of oneCPU,97.88MiB/1GiB RAM,2PIDs. Kernel caps exactly
 50000/100000cpu.max,1GiB memory.max,swap0,pids128; read-only root/cap0/
  no-new-privileges. Shared3CPU/8GiB parent unchanged; no new image/pull/build.
- Heartbeat cumulative chargedCPU1157.283852s (includes1141start debit),
  read+decode4545761048B; all-output upper803768585B including old data and
 16MiBmetadata reserve. All original3950GET/response/decoding/output remain
  charged; moving HTTP reservation observed during running is normal, not
  permission to reset or start another worker.
- Host volume free1190070185984B (~1.08TiB), root207412998144B (~193.2GiB),
  guards PASS. Other writers share these disks: free-space delta is NOT solely
  V06 growth. Original attempt2 registration/result hashes unchanged; public
  manifest remains `dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8`.
- A1 service stillactive/MainPID3955964, no childworker; normal build-slot wait
  continues independently. No A1 stop/hotpatch/duplicate or slot bypass.

Evidence lives in original V06 generation, separate `attempt-3/` registration,
source/host-profile/kernel/startup-diagnostic/retained-checkpoint-check and
rotating heartbeat/progress; original sources/results/failed receipts retained.
Do NOT rerun recovery CLI. This start is consumed, no fourth start/retry.
Hard deadline stays17Nov06:20UTC/13:20VN; full historical coverage is still
unverified. B0 remains historical `pass_with_accepted_waivers`. Next allowed
gate: observe this finite capture, then separately budgeted full acceptance/
coverage/gap/precision/reader audit after writer clean stop; no publication or
updater activation is granted by this recovery.

### Continuation and A1 status correction —08:52UTC14Nov2026

V06-R same capture3 stillrunning/noOOM/restart0; latest08:52:10UTC
5224new pages/**1565880new rows**,0revisions/quarantine, activeBTC-USDT-SWAP.
71task boundaries reached,20source-empty unresolved,8windows isolated by
the same2exact unavailable ETH IDs; none is historical EOF/acceptance.
All original limits/deadline retained; no fourth start or publication.

A1 is actually running concurrently, not queued: fixture108testsPASS/0skip,
full container `a2d2f372...` started06:50:52UTC. The earlier08:22report inferred
wait from no child process; that was incorrect because primus-build execs its
controller in place, and Docker workers are independent processes. Original
report is retained as history; this correction is based on exact launch/
container/profile/progress receipts, not service Up. See latest
[A1 progress/controller-read warning](OKX_A1_FULL_EXECUTION_PACKET_20261114.md).

Added a read-only two-lane checker with exact-CID/profile/source verification,
freshness/exit/final-report distinction and controller-read headroom. It never
scans live Parquet/SQLite or mutates runtime.9new fixtures/48matching tests
PASS/0skip; real probe35908B metadata, both running/monitorPASS, manifest
unchanged. This is observation, not acceptance/publication or quota authority.
No heavy test bypass, new GET/start, timer/image/venv change or raw deletion.
