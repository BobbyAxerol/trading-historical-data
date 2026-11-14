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

1. **Status/authority:** SOURCE_IN_PROGRESS. Owner explicitly requested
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
   commits. Capture and queued A1 remain untouched throughout.
8. **Tests:** exact per-group commands/counts/PASS/FAIL/NOT_RUN will be recorded
   after execution. No source-only fixture is real-store acceptance, actual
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
