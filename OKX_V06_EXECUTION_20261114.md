# V06 — independent native OKX history capture, 14Nov2026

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
