# H06/H07 → H10 → H09A continuation — 12 November 2026

Times below are Asia/Saigon unless explicitly UTC. This is a continuation of
the full owner objective, not a declaration that S1 finishes the whole guide.

Latest T1 status: owner explicitly APPROVED deadline-only18:00VN12Nov2026
 for the still-unconsumed ONE r2; separate exact amendment§18. Previous
 source regression132PASS/zero skips8.640s at16:01VN; matching amendment
 regression135PASS/zero skips9.267s and fresh preflightPASS at16:14VN. No reset
 of413CPU-s/14GET/22,808,391Bcharges; all original raw/checkpoints retained.

Prior T1 status14:50:19VN: approved deadline-only16:00VN amendment applied,
 102matching testsPASS; ONE frozen r1 actually started14:45:20VN, then
 STOPPED/noOOM at monitor gate. Monitor was fresh, but active VN30VNDIRECT1m
 no_data error blocked expected_heartbeats/collector_exit_alert. No repeat
 GET: still14total/8rawfiles;5complete candidates plus retained file6partial.
 No automatic second retry; exact execution/evidence below§16. Later read-only
 observation confirmed VN/monitor recovered; owner APPROVED narrower R2§17
 15:01VN. Source/preflight prepared; current activation gate is recorded above.
Historical RUNNING measurements below describe their stated times.

## 1. Phase packet S1 — 12-field execution card

1. **Status/approval:** owner explicitly APPROVED the new S1 quota12Nov2026.
   Preflight PASS; source regression46PASS/zero skips1.652s through normal
   primus-build. COMPLETED11:38:48VN/04:38:48UTC, exit0/noOOM. Final result
   and independent quality evidence are recorded in§6 below, not inferred.
2. **Objective:** fill missing native mark/OHLCV/lifecycle for the existing
   UTC2026-10-05..2026-11-03 replay window; discover scalable non-book archives.
3. **Scope/non-goals:** two ETH swap marks1m; BETH-ETH, ETH-USDT and both
   ETH swaps OHLCV1m; ETH coin exercise/delivery; non-book catalog metadata.
   No archive/orderbook download, publication, deletion, permanent updater,
   other project, consumer venv/kernel edit or inherited old packet budget.
4. **Inputs:** canonical185e9d173ff7c6d411f142ef39bcb108595dcdeef281bcf609d12e362c96064a,
   policy40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9,
   volumeUUIDd6f27697-65af-4e65-8b24-78f735ccd84e, existing image3ebae593….
   QR/R/L and592reference/60derivative parts remain untouched.
5. **Guide:** unified OKX guide§§5,8,18,20,26,28.7–28.11,29,44;
   implementation_plan.md H06/H07/H09/H10. Official sources in§5 below.
6. **Deliverables:** private frozen source/registration, raw response envelopes,
   SQLite request reservations, raw+typed Decimal128/Zstd6 immutable pages,
   exact readback, gap/range/known-time audits and non-book file inventory.
7. **Ordered work:** source tests → exact health/mount/lock preflight → freeze
   once → reserve each HTTP attempt before IO → raw/Parquet fsync/readback →
   SQLite cursor commit → independent DuckDB1thread/128MB audit → report/stop.
8. **Tests/results:** crash before/after raw/part/cursor, orphan/hash mutation,
   second-writer rejection, overlap/revision, same-ms trades, precision,
   no-progress/newer-seed rejection, aggregate transport reservation/limits,
   UTC+8 boundary files, causal closed-minute windows, mocked whole packet.
   Synthetic tests do not certify absent market history.
9. **Resources:** ONE background container,1CPU/1GiB/noSwap/128PIDs,
   2100wall seconds from registration,1200processCPU-s,1600GET including retries,
   ≥1.01s between actual sends,256MiB charged responses,1GiB ALL output,
   32MiB finalization reserve,305GiB volume/105GiB local/100k inode floors.
   Existing single-heavy/four OKX locks; fresh passing monitor throughout.
10. **Exit:** finite requested capture with truthful per-series coverage and
    all preserved source errors/caps. Acquisition boundary is not minute
    continuity, full source history, factor vintage or executable-fill proof.
11. **Stop/recovery:** registration consumes the one-use authority even on
    failure. No automatic restart/retry/repin/quota reset. Durable pending
    responses and Parquet can be explicitly verified/recovered without GET;
    partials/corrupt source are retained, not silently replaced or discarded.
12. **Handoff:** exact runner below. Release must be a separate evidence-bound
    packet; H10 permanent capture and H09 batches need their own reviewed
    envelope. B0 remains pass_with_accepted_waivers, not a fresh B0 PASS.

## 2. Avoid unnecessary re-downloads

The published QR bundle contains two disjoint ETH-USD1m index intervals.
The October replay window is already covered, including one prior minute.
Both funding series span90days; ETH/USDT borrow each has1600hourly records
and covers the requested30days even though all-history acquisition is page
capped. Exact requested-window continuity is audited separately before reuse.
Do not call this all borrow history; do not spend S1 pulling those rows again.

Actual read-only public rc10 audit on12Nov2026 PASS: index43,200minutes,
funding90settlements for EACH swap (all8h apart over this specific window),
borrow720hourly observations for EACH ofETH/USDT. All five series have the
exact requested endpoints, no duplicate/gap or invalid causal-time row.
Wall5.150s, peakRSS471,812KiB; manifest unchanged. This verifies modeled
availability only, not observed publication latency or account credit.
Reproduce without writing or GET:

```bash
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 /usr/local/bin/primus-build -- \
  /home/bobby/pool_alpha/.venv/bin/python -I -B tools/okx_supplement_reuse_audit.py
```

Only the six new candle series are fetched, at most1452successful pages.
Exercise/delivery is at most8pages, ten expiry groups per page.37non-book
catalog requests bring the successful ceiling to1497, leaving103HTTP retry
headroom within1600. Only the actual fixed source response can prove coverage.

Module1/2/3/11 files use UTC+8 buckets. Covering the30UTC days therefore needs
31file-date buckets,2026-10-05..2026-11-04. Funding family-specific files are
MONTHLY. Books retain UTC file buckets; these calendars must not be mixed.
Trade archives are discovered instead of attempting millions of100-row REST
pages. Catalog listings/estimates are NOT downloaded or decoded files.

## 3. Operators and immutable boundaries

```bash
cd /srv/primus/src/historical-market-data
/usr/bin/python3 -I -B tools/run_okx_supplement_s1_20261112.py --plan
/usr/bin/python3 -I -B tools/run_okx_supplement_s1_20261112.py --check
PRIMUS_HMD_OKX_S1_20261112_APPROVED=approved \
  /usr/bin/python3 -I -B tools/run_okx_supplement_s1_20261112.py --run-approved
```

The last command is ONE-USE, not a future rerun recommendation. Output:
`/srv/primus/historical-market-data/state/okx_historical/phase_h06_supplement/20261112-S1-v1/`.

```bash
sudo -n docker inspect --format '{{json .State}}' primus-hmd-okx-supplement-s1-20261112-v1
sudo -n docker logs --tail 12 primus-hmd-okx-supplement-s1-20261112-v1
/usr/bin/python3 -I -B tools/okx_supplement_s1_status.py
```

The accepted public readers remain unchanged. The private writer journal is
not a research endpoint; publication must project a fixed revision watermark,
create a new immutable index and CAS only the affected dataset descriptor.
No researcher is granted access to SQLite, private state or future append files.

## 4. Remaining end-to-end objective — not silently deferred by S1

- **H06/H07:** verify the already published rates/index over the exact window;
  finish S1; qualify module1 trade archives with raw/schema/units/overlap;
  then acquire/validate the actual30day trades under a size-bound packet.
  Delivery/options historical factor vintages require actual historical
  evidence. Never backdate today's ctVal/tick/lot or fill missing marks using
  Binance. Report explicitly unavailable historical FX/forecast/rule vintages.
- **H10:** settle the stopped finite liquidity pilot217pending rows using
  retained checkpoint/accounting, not an automatic restart. Implement and
  accept incremental capture, overlap/revision/gap/heartbeat alarms, daily
  request/output limits and snapshot publication. No permanent service is
  enabled by S1. A zero-error finite run alone cannot qualify a daemon.
- **H09A:** measure all six groups on the physical volume; validate the first
  seven-day2025inventory42files against current catalog/reference/qualification.
  Present exact date/file/CPU/disk/deadline packet before executing each batch.
  BTC and pre2025books stay deferred. Raw pruning is NOT assumed.
- **Consumers:** rc10 remains available as an immutable code-only wheel, not
  automatically installed into Bobby/Thanhvuong venvs or notebook kernels.

Observed12Nov10:52VN: liquidity-r5 exited1 at08:12:19VN, OOMKilled=false,
fresh-monitor guard failure,217pending rows retained. PublicL snapshot is
unchanged; private totals1626273Parquet rows/6237parts are NOT its public bounds.
Volume available1256.781GB;305GiB reserve leaves929.289GB usable. Six-group
30day raw31.063855GB + Parquet38.295054GB. Linear extrapolation650missing days
is1502.776GB keep-raw, larger than usable space. A seven-day batch is still
possible (~16.18GB mean/~32.37GB2x sensitivity), not proof that full history fits.
These are timestamped observations/estimates, not reserved future capacity.

## 5. Official source semantics rechecked12Nov2026

- [OKX historical mark candles](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-get-mark-price-candlesticks-history):
  max100/page, confirmed state retained, close is known only after the minute.
- [OKX historical market data catalog](https://www.okx.com/docs-v5/en/#order-book-trading-public-data-get-historical-market-data):
  modules1/2/3/11, calendar/bucket limits, variable availability and legacy
  bilingual trade headers. A catalog is not an exact-source decoder certificate.
- [OKX delivery/exercise history](https://www.okx.com/docs-v5/en/#order-book-trading-public-data-get-delivery-exercise-history):
  last three months, ts pagination, details.insId/native outcome/price.
- [OKX public borrow history](https://www.okx.com/docs-v5/en/#financial-product-simple-earn-flexible-get-public-borrow-history-public):
  annual borrowing/lending rates, not observed account credit/capacity.

## 6. Execution log

NOT_STARTED at initial source commit. No claim of completed market capture,
fullH06/H07/H10/H09 acceptance, new consumer cutover or automatic continuation.

### S1 started once — 12Nov2026 11:12:53VN /04:12:53UTC

- Source commitae02947, page-journal commit01a36a0; source ZIP
  `6124a2757a76c5790e6bb8ae619969057891d3ab63f0383f15d22d045e55bcfe`.
  RegistrationSHA256
  `6eaf34686e7cfe0c42d466f2ea78104d9c3aaccab0f7c06c26d33ab9b0d61bd4`.
  Matching frozen-source46tests PASS/zero skips1.457s; command/output and
  all test/source hashes retained in the registration, not merely this guide.
- Container `primus-hmd-okx-supplement-s1-20261112-v1`, ID
  `9f219dd57f18f09caf5f13a681881c1226cf4bfdd9167fc7f1714ef28099086d`.
  Inspect confirmed RUNNING, OOMKilled=false, NanoCPUs1e9, Memory1GiB,
  MemorySwap1GiB (no extra swap), restart=no, read-only root, no published ports.
- Absolute stop11:47:53VN/04:47:53UTC. Expected~25minutes if source responds
  normally; this is an estimate, not promised acceptance. No auto continuation.
- At11:15:49VN:174HTTP RECEIVED,0failed attempts,17,400durable mark rows,
  174page commits,0revisions,~16.6MB logical output. This is acquisition in
  progress, not a continuity PASS. Early sample3.92%CPU/69.61MiBRAM.
- Actual free volume1,256,260,661,248bytes, local259,696,709,632bytes at this
  observation; canonical185e9d17... unchanged. No archive/book GET or raw
  deletion performed. Do NOT rerun the one-use launcher to inspect progress.
- The read-only status helper joins independent container inspect, durable
  network reservations, page journal and final result. It neither resumes nor
  fetches. Live invocation PASS; not a test fixture or a claim of final coverage.
- Next checkpoint: inspect terminal state and exact six-series/lifecycle/
  catalog outcomes, then prepare a separate evidence-bound release/trade packet.
  H10 permanent service and H09A backfill remain NOT_STARTED by S1.

### S1 terminal acceptance — 12Nov2026 11:38:48VN /04:38:48UTC

The initial RUNNING observations above are retained as history. The container
has now exited0, OOMKilled=false, Running=false, Pid0. No restart was performed.
Final status is `FINITE_S1_CAPTURE_FINISHED_WITH_EXPLICIT_COVERAGE`, errors[].
ResultSHA256:
`8cc9e9a142d66944ab80d3289a285991a8ade162d0ff12b4dc50cded00a3aec6`.

All six series span UTC2026-10-04 23:59 through2026-11-03 23:59 inclusive:
30requested UTC days plus one causal pre-roll minute. Each has43,201unique
minutes, no missing/duplicate minute, maximum gap60,000ms and zero invalid
known-time rows. Raw/Parquet hashes and exact source readback PASS. These
are requested-window results, not full source history or consumer publication.

| Native series | Rows | Parquet pages | Native quantity | Zero-volume minutes | Flat-OHLC minutes |
| --- | ---: | ---: | --- | ---: | ---: |
| mark ETH-USD-SWAP | 43,201 | 433 | not applicable | not applicable | 1 |
| mark ETH-USDT-SWAP | 43,201 | 433 | not applicable | not applicable | 2 |
| OHLCV BETH-ETH | 43,201 | 145 | BETH | 33,377 | 42,701 |
| OHLCV ETH-USDT | 43,201 | 145 | ETH | 1 | 22 |
| OHLCV ETH-USD-SWAP | 43,201 | 145 | CONTRACTS | 512 | 1,582 |
| OHLCV ETH-USDT-SWAP | 43,201 | 145 | CONTRACTS | 0 | 0 |

Total259,206minute rows/1,446pages. All six have zero null OHLC and zero
close jumps over20%/minute under this heuristic. BETH-ETH closes range
0.9998..1.0001; its zero-volume/flat minutes are native sparse liquidity,
NOT missing timestamps and NOT authority to synthesize trades, fills or bars.
The jump threshold is not an exhaustive market-anomaly certificate.

Lifecycle capture also completed the requested boundary:2,002OPTION
exercise/expiry events in3parts and1FUTURESdelivery event in1part. Native
fixing is USD, settlement is ETH, identities are dated source insId values.
`economic_conversion=false`, `contract_factors_known=false`, payoff null.
This does not invent historical contract-factor/tick/lot vintages or account
cashflows; current metadata is never backdated into those gaps.

Actual resource accounting:1,488GET including all attempts, zero request
failures/retries;21,423,266charged response bytes (~20.43MiB),1,554.3604wall-s,
148.526803processCPU-s, peak processRSS186,984KiB (~182.6MiB). Final allocated
directory205,705,216bytes (~196.18MiB), including raw/pages/journals/evidence.
Unused112GET/time do NOT renew the one-use authority. No archive/book GET,
raw deletion, image build, manifest write, permanent updater or user install.

Independent read-only audit completed2.543327s, peakRSS471,812KiB:
rehashed all1,446parts and checked counts/units/OHLC/heuristic jumps with
DuckDB1thread/128MB/no spill. Manifest stayed exact185e9d17... before/after.
It writes no runtime data and makes no GET. Reproduce with the normal slot:

```bash
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 /usr/local/bin/primus-build -- \
  /home/bobby/pool_alpha/.venv/bin/python -I -B tools/audit_okx_s1_20261112.py
```

The37catalog responses contain an exact31UTC+8file-date inventory for the
30UTCdays, not downloaded archive payloads. Module1trades has186files across
six ETH groups, estimated713.13MB compressed. Module2datedFUTURES/OPTION bars
adds62files/79.38MB; the four core candle series already captured are reused.
Module11lists31borrow files/0.31MB; module3lists two funding-family files
with rounded size0MB, which is NOT proof of empty data. Existing QR rates
already pass the requested-window audit, so neither is redundantly fetched.

Physical free-space observation during closeout: volume1,255,781,158,912bytes,
local259,693,883,392bytes. This is observed availability, not a reservation.
All S1 outputs remain PRIVATE; public QR/R/L, rc10 and16dataset manifest
are unchanged. H06/H07 is not complete until actual trades/dated bars and
truthful lifecycle/reference release are qualified. H10/H09 remain separate.

## 7. H10 source-only fixed-watermark snapshot — implementation card

1. **Status/authority:** source implementation under the approved H06/H10
   continuation. NOT a runtime/publish/daemon approval; tests use temporary
   fixture directories only. S1's frozen ZIP is never modified.
2. **Goal:** make journal overlap/revision safe for the next immutable reader
   snapshot; a later capture must not change an already pinned snapshot.
3. **Scope:** one explicit history series/window, exact source-row audit,
   disk-sorted locators, bounded Arrow/Parquet output and owned reader batches
   without per-row allocation fallback. Public API/schema unchanged. No provider IO, manifest,
   ACL, user environment, raw cleanup or perpetual service.
   A stable capture ID resumes its exact checkpoint; a distinct approved cycle
   can reconcile the same dates without mutating old checkpoints/counters.
4. **Inputs:** HistoryJournal's immutable raw/Parquet and transactional current
   event locators; exact HistoryRequest, unique destination, caller guard/caps.
5. **Guide:** unified§§22.2/22.7/22.8/26.2/28.11, this guide§3, H10 phase card.
6. **Deliverables:** collectors/okx/history_snapshot.py, bounded batch packing
   in loaders/okx_history.py and focused regressions;
   new candidate shards and a relative-path index only when separately called.
7. **Order:** pin source read transaction → audit each selected source page →
   freeze latest-revision locators on disk → release source transaction →
   stream globally sorted rows → exact Parquet readback → immutable report.
8. **Tests:** pending/corruption rejects; overlap and interleaved revisions;
   same-ms trades; capture advancing after frozen transaction; gap truthfulness;
   byte/row/part caps, no destination overwrite and reader-compatible schema.
   Actual test results are appended after execution, never assumed here.
9. **Resources:** normal primus-build slot for fixtures; source pages≤400rows/
   8MiB Arrow, bounded page cache and output groups, disk-backed sorting.
   Runtime caller must supply its own finite read/write/CPU/wall envelope.
10. **Exit:** snapshot remains PRIVATE_CANDIDATE; numeric/source/schema proof
    does not assert release, complete rate schedules, fill or factor vintages.
11. **Stop/recovery:** keep all partial candidate/source files on error; never
    overwrite a candidate or alter old journal/checkpoints. New snapshot only.
12. **Handoff:** later release must bind actual snapshot hashes, preserve QR
    profiles and CAS only the approved descriptor. No schedule is enabled.

### Actual offline results

- Normal-slot88source tests PASS/zero skips2.298s: snapshot10, batch packing4,
  journal/capture scope, S1 and core history, rates, reference release/reader,
  lifecycle and storage-manifest regressions. All snapshot writes are fixtures.
- Fixed snapshot holds the old revision even when a collector commits a new
  one after the source transaction ends; a newer snapshot sees the new value.
  Same-ms trades are globally ordered by numeric ID; no timestamp dedupe loss.
- Group fixture4096rows:14owned batches instead of4096one-row batches,
  maximum65,512backing bytes under65,536cap; values/order exact. Variable-width
  rows and oversize-single-row failure also pass. NOT a production benchmark.
- Existing default request bindings unchanged. Named reconciliation captures
  keep old terminal checkpoints immutable, reuse equal market values and
  retain changed values as source revisions. No quota counters are reset.
- This implementation has NOT processed S1 market payload or published a new
  wheel, manifest, ACL, user environment or permanent service. S1 still uses
  its original frozen sourceZIP; no hot replacement was performed.

## 8. Proposed packet T1 — non-book archive qualification and capture

1. **Status/approval:** OWNER APPROVED on12Nov2026: "Duyệt hết nhé" for this
   exact NEW finite T1 packet. S1 remains terminal with no quota reset. Pilot
   implementation/preflight now permitted; schema/units/bulk gates not waived.
2. **Goal:** finish native30day trades and dated-contract candles efficiently
   from the official non-book archives instead of millions of100row REST pages.
3. **Scope/non-goals:** module1trades for BETH-ETH/ETH-USDT, ETH-USD/ETH-USDT
   swaps, ETH-USD delivery/options; module2candles ONLY ETH-USDdelivery/options.
   UTC05Oct..03Nov2026, exact31UTC+8file dates05Oct..04Nov,248files total.
   No book/archive-date expansion, BTC, publication, raw pruning, user install,
   long-lived updater, economic factor invention or old quota reset.
4. **Inputs:** terminalS1result8cc9e9a1...; frozen37catalog documents; exact
   logical file inventorySHA256
   `adfbe58ac7f50c94573436778e9d89d453ab533663cec8f1c33eed7d7159fdeb`.
   Preserve canonical185e9d17..., QR/R/L and all S1raw/pages/checkpoints.
   At execution require the same exact active volume/locks/fresh monitor.
5. **Guide:** unified§§18/20/26/28.7–28.11/44; this guide§§2/5/6;
   [official historical-market-data catalog](https://www.okx.com/docs-v5/en/#order-book-trading-public-data-get-historical-market-data).
   Catalog listing/rounded MB is not payload/schema/source-continuity proof.
6. **Deliverables:** durable charged-response/file ledger, retained raw ZIP,
   bounded streaming numeric Decimal128/Zstd Parquet, hashes/exact readback,
   source units/native identity/event-time and observed coverage report;
   private candidate only. Reuse S1 four core OHLCV and QRrates/index.
7. **Order:** reviewed source/fixtures and one-use preflight/freeze → qualify
   ONE file per8groups dated01NovUTC+8 → inspect exact headers/units/EOF,
   same-ms identities/source overlaps and bounded REST crosschecks → ONLY
   after ALL8pass process remaining240sequentially. No full ZIP extraction
   directory or all-history DataFrame. Clamp emitted event time to UTCwindow.
8. **Tests/acceptance:** source schema changes, bilingual headers, zip safety/
   corrupt CRC/EOF, decimal precision/contract quantity, same-ms trades,
   duplicate/revision/overlap and crash-before-cursor gates must pass before
   executing. Initial91source tests included3inventory fixtures. Follow-up
   110source tests PASS/zero skips4.155s included19ZIP/CSVfixtures (§9).
   Latest226source PASS/zero skips includes20new download-journal fixtures
   (§11), NOT actual T1archive schema/unit qualification or production audit.
9. **APPROVED resources:** one2CPU/2GiB/noSwap worker,5,400wall-s/5,000total
   processCPU-s; ≤600GET incl retries/catalog refresh/crosschecks,≥1.01s
   spacing,≤2attempts/file and≤24REST crosscheck attempts WITHIN600.
   ≤2GiBcharged responses,≤256MiB/file,≤12GiBALLnewoutput including raw/
   numeric/partials/reports;305GiB volume/105GiB local/100k inode floors and
   existing single-heavy locks. No increase/reset on stop or staged review.
10. **Exit:** exact248file outcomes or explicit bounded partial stop, all
    source/decoder/coverage flags retained. Archive rows need not be uniform
    in time; absence of trades is not automatically a gap or a fabricated bar.
    Trades are not book/quote/firm-fill proof; dated native bars are not a
    reconstructed continuous series or historical factor-vintage certificate.
11. **Stop/recovery:** any pilot/schema/CRC/unit/guard/ceiling failure stops
    before expansion. Retain raw, partials, ledgers and cumulative cost; no
    automatic new attempt/restart/repin, cleanup or silent source substitution.
12. **Handoff:** execute the approved eight-file pilot through the one-use
    frozen launcher. Clean pilot review may amend source profiles only while
    retaining original deadline/ledger/cumulative CPU and output costs. Only
    after actual acceptance propose an exact OFFLINE S1/T1
    reference/lifecycle publication that preserves every QRinterval/profile.
    PermanentH10 and first7dayH09A remain separately bounded gates.

Inventory (provider estimate, **not measured download/Parquet disk**):

| Module | Native group | Files | Estimated compressed MB |
| --- | --- | ---: | ---: |
| 1 trades | BETH-ETH spot | 31 | 0.47 |
| 1 trades | ETH-USDT spot | 31 | 76.81 |
| 1 trades | ETH-USD swap | 31 | 30.25 |
| 1 trades | ETH-USDT swap | 31 | 599.00 |
| 1 trades | ETH-USD delivery | 31 | 3.69 |
| 1 trades | ETH-USD options | 31 | 2.91 |
| 2 candles | ETH-USD delivery | 31 | 1.62 |
| 2 candles | ETH-USD options | 31 | 77.76 |
| **Total** | **8groups, no orderbook** | **248** | **792.51** |

Read-only plan (no GET/runtime write/run mode; emits hashes, not signed URLs):

```bash
/usr/bin/python3 -I -B tools/plan_okx_nonbook_t1.py
```

Local source commits:01a36a0journal,ae02947S1,27f32fbrun evidence,
de5505dfixed-revision snapshot/bounded reader. No push/merge was performed.

## 9. T1 offline transport preparation — source-only implementation card

Historical source-only status below is superseded ONLY for the exact approved
T1 execution in §12; no publication/permanent-updater authority was added.

1. **Status/authority:** IMPLEMENTED_SOURCE_ONLY under the approved overall
   H06/H07 continuation; T1 download/publication is still NOT APPROVED.
   S1 remains accepted and terminal; this source card launches no runtime
   job and does not extend the consumed S1 authority.
2. **Goal:** allow the forthcoming qualified non-book archives to be encoded
   incrementally without RAM-sized histories, unsafe extraction or false
   complete-file checkpoints. This is preparation for the full eight groups.
3. **Scope/non-goals:** private module1/module2 ZIP/CSV transport and exact
   native Decimal rows; spot/swaps/delivery/options all covered by synthetic
   fixtures. No HTTP/downloader/runner, canonical manifest, user environment,
   image, permanent service, raw cleanup or source-qualified profile added.
4. **Inputs:** immutable file SHA/logical identity, exact file UTC+8bucket,
   explicit event-time window, caller resource guard and ordered CsvProfile.
   NO production header is guessed. Unknown labels/field widths fail closed.
   If actual archives lack an implemented field/representation (e.g. explicit
   candle confirm or per-row instrument), qualify a new explicit adapter;
   do not synthesize those fields or silently pick a fuzzy header mapping.
5. **Guide:** unified§§18.3–18.4/24.3/26.2–26.4/28.7–28.11 and this guide§8.
   Official catalog rechecked12Nov: module1legacy bilingual headers, module2
   1minute candles. Those descriptions do NOT certify actual CSV fingerprints.
6. **Deliverables:** collectors/okx/nonbook_archive.py and19fixture tests;
   exact-header CsvProfile, encode_zip and verify_completed source APIs.
   Original CSV values plus archive/member/row lineage are kept in raw_json;
   public history Arrow fields are unchanged. No market payload was processed.
7. **Order:** validate profile/scope/rawSHA/limits/new destination → inspect
   safe ZIP members → bounded CSV parse/validate EACH source row → typed
   Decimal row groups/exact readback → full-member EOF/CRC → raw rehash →
   hash-bind private duplicate/revision ledger and all parts → final receipt.
   A completed-file cursor may only reference that final, pinned receipt.
8. **Tests/results:** normal-slot110tests PASS/zero skips4.155s including19new
   archive tests. Covers BOM/quoting/explicit bilingual labels, ZIP traversal/
   symlink/duplicate members/CRC/truncation, units/precision/half-open UTC
   windows/causal closed bars, same-ms large trade IDs, duplicates/revisions,
   byte/line/member/row/part limits, crash before EOF/final receipt and raw/
   part/ledger/receipt tamper.9,000row fixture spans multiple bounded groups,
   each≤4,096rows/8MiB decoded; regular guard callbacks verified. This is NOT
   a production throughput/RSS measurement or source-schema certification.
9. **Resources:** normal aggregate primus-build slot ONLY, temporary fixture
   directories auto-cleaned. API source exposes caller-owned per-file caps,
   ≤64KiB line/record, bounded Parquet sink, SQLite page budget and finite
   expansion/rows/parts. Future runner must enforce T1 aggregate budgets and
   approved wall/CPU/memory/mount/locks/health, not treat API defaults as grants.
10. **Exit:** physical candidate only; ALL duplicate/revision rows retained,
    on-disk comparison ledger; no silent chosen canonical winner. Global
    order/reconciliation, actual archive units/REST overlap and publication
    remain separate gates. No CLOB/fill, contract-factor or entire-market proof.
11. **Stop/recovery:** any guard/schema/CRC/precision/cap error leaves raw and
    partial shards/ledger, no final success receipt. A new call cannot overwrite
    an incomplete destination. Verify a trusted-ledger completed receipt/hash
    before skipping a file; do not adopt guessed orphans or reset accounting.
12. **Handoff:** S1result8cc9e9a1... and public manifest185e9d17... rechecked
    unchanged05:03UTC. No new runtime data, GET, publication, raw deletion or
    user install this turn. NEXT external action still needs T1 owner approval
    and actual first-eight schema/unit evidence; H10 operations/H09A unfinished.

The API is deliberately not wired to a network launcher. It ships NO provider
header aliases as qualified reality: all English/Chinese layouts in tests are
marked SYNTHETIC_ONLY. Candidate receipts bind raw/Parquet/ledger hashes and
source ordinals; none is a public endpoint or permanent updater authorization.

## 10. H10 retained snapshot identities — source-only implementation card

1. **Status/authority:** IMPLEMENTED_SOURCE_ONLY under the requested H10
   continuation. No actual manifest, market payload, reader wheel/environment,
   service or packet pin was changed. This is not H10 operational completion.
2. **Goal:** a future incremental publication must not silently move a pinned
   research/backtest reader onto newer data, or make a retained identity
   unresolvable merely because the accepted current pointer advances.
3. **Scope/non-goals:** optional immutable public snapshot catalogue, private
   metadata staging and pure candidate-manifest projection; source reader
   lookup for core history, core/native books and RFQ/Nitro. No network, real
   snapshot projection/publication/CAS, prune, runtime or consumer installation.
4. **Inputs:** ONE accepted manifest/exact SHA, dataset/loader contract,
   expected old pointer, new root-relative path/SHA and caller-owned guard.
   Previously authorized identities/paths must remain immutable. A catalogue
   is authorization metadata, NOT source/data acceptance or a private fallback.
5. **Guide:** unified§§22.7/26.2/26.4/28.11, H10 in implementation_plan.md;
   this guide§7 fixed-revision projections and §8 pending T1 gate.
6. **Deliverables:** collectors/okx/snapshot_catalog.py (private stage + pure
   projection), loaders/okx_snapshot_catalog.py (bounded full-hash lookup),
   four reader integrations and tests/test_okx_snapshot_catalog.py. Optional
   dataset field snapshot_catalog_reference has EXACT path/sha256/bytes/
   entries/format keys. JSONL header binds dataset+contract; following records
   are exact path/SHA references. Hash sorting is identity lookup, NOT chronology.
7. **Order:** pin manifest → stream-verify prior catalogue into bounded disk
   SQLite → reject reactivation/path reuse → add new identity → fsync/hash
   new metadata → recheck original manifest → return private evidence.
   project_advance binds the entire previous manifest semantically and preserves
   unrelated datasets/git/build/schema/contracts/reader artifact. It performs
   NO canonical write and does not prove acceptance of the new market data.
8. **Tests/results:** normal primus-build206source tests PASS/zero skips7.577s;
   includes20new fixtures. Covers two successive advances/all old identities,
   wrong manifest/contract/path, duplicate keys/order, corruption/EOF/limits,
   symlinks/missing files/change during read, interrupted staging, full-tail
   verification,4,096entry streaming and old book cursor resume across an
   advance. Native profile rejection still holds. Numeric values/row schemas
   remain unchanged; RFQ exact Decimal/quality/index checks retain regressions.
9. **Resources:** normal shared build slot only, no market job. Catalogue
   ≤16MiB/65,536identities/4,096bytes per line; staging SQLite≤32MiB with2MiB
   cache, guard every≤256entries and at phase boundaries. Readers retain only
   the requested match/current-seen flag, not a history-sized JSON dictionary.
   This is bounded-fixture evidence, NOT production throughput/RSS certification.
10. **Exit/compatibility:** default/current reads work without a catalogue;
    old pins require a fully verified catalogue from the accepted manifest.
    Unknown/pruned/private guesses fail closed; normal bundle/source-proof/
    schema/unit checks still apply. No historical factor/fill capability added.
    Book/history snapshot_id remains the bundle SHA. Liquidity snapshot_id
    remains its existing human release label; optional constructor argument
    release_snapshot_sha256 and same-named property identify the descriptor.
11. **Stop/migration:** partial metadata is retained; no overwrite/rollback/
    auto-retry or budget reset. New liquidity cursors are opaque v2 and bind
    descriptor SHA + label + immutable index + exact query + physical keyset.
    Old v1 tokens are explicitly rejected, not reinterpreted. Existing public
    rc10/wheels/venvs are UNCHANGED; do not swap an artifact inside an active
    pagination session. Finish using its pinned old artifact or restart that
    query under a separately approved upgraded artifact.
12. **Handoff:** any future actual publication must independently qualify new
    data, migration-test the new installed reader for both actual users and
    explicitly arrange its rollout before advancing a pointer for consumers
    needing retained-pin reopen. Do NOT reuse consumed QR/R/L runners/grants.
    Exact lock/CAS/ACL/resource acceptance and rollback handling still belong
    to the approved publisher, not this source metadata API. T1 GET, permanent
    H10 and H09A remain separately gated; S1 is terminal and still private.

Source-only usage for a FUTURE approved reader artifact (not installed now):

```python
reader = HistoricalRfqExecutions(storage_root=canonical_storage)
descriptor_sha = reader.release_snapshot_sha256
# Keep descriptor_sha, the exact query/cursor and the reader artifact together.
pinned_reader = HistoricalRfqExecutions(
    storage_root=canonical_storage, release_snapshot_sha256=descriptor_sha,
)
```

At05:25UTC12Nov, rechecked: canonical185e9d17..., S1result8cc9e9a1...,
registration6eaf3468... and frozenZIP6124a275... unchanged. S1 exited0/noOOM,
restart=no; no primus-hmd container active. Real volume free1,255,910,748,160B
and vda1free259,678,298,112B. No real payload was duplicated or deleted by this
source work. Temporary fixtures are cleaned by unittest TemporaryDirectory.

## 11. T1 durable download transport — source-only implementation card

Historical source-only status below predates the owner-approved T1 execution
in §12. Its crash/response accounting requirements remain unchanged.

1. **Status/authority:** IMPLEMENTED_SOURCE_ONLY for the requested H06/H07
   continuation. T1 remains NOT APPROVED/NOT STARTED. No provider opener was
   used, no market GET, canonical/runtime write or user install performed.
2. **Goal:** capture non-book ZIPs without buffering a whole archive, losing
   finished-file checkpoints, logging signed queries or resetting aggregate
   quota after a crash/reopen. Existing raw30 downloader is gzip-specific;
   it was not modified or repurposed under its consumed authority.
3. **Scope/non-goals:** private ArchiveDownloads API and explicit no-proxy/
   no-redirect opener factory; no CLI, background worker, default opener,
   auto retry, Range append, publication, scheduler or raw removal. No actual
   provider header/CSV/units qualified. HTTP transport is NOT source acceptance.
4. **Inputs:** exact packet/inventory identities, bounded planned task set,
   signed-URL SHA pins (URLs stay in RAM), explicit limits/absolute deadline/
   monotonic clock domain, private destination and caller-owned resource guard.
   Fixed T1 ETH groups/31UTC+8buckets only; no BTC/book/date expansion.
5. **Guide:** this guide§§8–9; unified§§18.3–18.4/24.3/26.2–26.4/28.7–28.11.
   The approved future runner must still enforce actual boot/namespace/mount/
   monitor/five-lock/CPU/RAM/disk/output gates and freeze matching source.
6. **Deliverables:** collectors/okx/nonbook_transport.py and20new offline
   fixture tests. Shared durable request reservations include archive + catalog
   + REST crosschecks; ≤24crosschecks and all retries count within≤600GET.
   External metadata adapters receive the EFFECTIVE remaining body cap and
   retain their full reservation, not a refunded/invented measured byte count.
7. **Order:** bind packet/task/config/deadline → one writer lock → persist rate
   slot and whole-body byte reservation BEFORE IO → bounded identity-encoded
   GET/Content-Length/HTTP EOF → fsync raw → persist expected SHA/size → same
   directory-tree rename/fsync → immutable receipt → completed checkpoint.
   Numeric handoff requires separate encode_zip schema/CRC/readback acceptance.
8. **Tests/results:**226source regression PASS/zero skips, including20new
   download fixtures; no HTTP provider used. Covers durable pre-IO charges,
   shared caps, rate spacing/reopen, signed URL drift/redaction, HTTP status/
   MIME/encoding/range/length/magic/truncation/extra bytes, Retry-After/reopen,
   stale authority/deadline/clock domain, concurrent writer/symlink/guards,
   blob/receipt tamper and three crash points recovering WITHOUT another GET.
   600KiB fixture reads in≤256KiB chunks. A transport-valid deliberately fake
   ZIP is rejected by numeric parsing: capture cannot bypass source quality.
9. **Resources:** tests run through normal primus-build/60s timeout. Network
   API ceilings are proposal limits, NOT grants:≤600GET/2per file/24crosschecks,
   ≥1.01s spacing,≤256MiB file/2GiB charged bodies/absolute≤90minute window.
   SQLite≤8MiB/2MiBcache, source chunks≤256KiB; caller must additionally bound
   ALL raw/numeric/partials/reports to12GiB and enforce2CPU/2GiB/5,000total
   CPU-seconds and reserves.
10. **Exit:** private TRANSPORT_CAPTURED_NOT_SOURCE_QUALIFIED with HTTP EOF/
    SHA; full_member_crc_checked/schema_units_qualified/consumer_released are
    FALSE. Known received bytes and unknown conservative reservations are
    separate metrics. A receipt alone cannot pass eight-file qualification,
    source-units/REST overlap, canonical reconciliation or consumer publication.
11. **Stop/recovery:** no automatic second attempt. Failed/unknown responses
    keep full charge and partials. One explicit caller-controlled later attempt
    may fit remaining authority; unclean IN_FLIGHT has no trusted SHA and
    requires review, never orphan adoption. Sealed raw/receipts can be recovered
    without network IO/reset; future recovery still needs live caller guards. Backoff
    persists across reopen; >60s/nonfinite Retry-After requires review.
12. **Handoff:** actual T1 needs NEW owner approval plus reviewed runner/pilot
    profile qualification before any GET/bulk expansion. No old S1/QR/R/L
    budgets/deadlines/source/manifest pins changed. PermanentH10/H09A still
    unfinished. At05:40UTC12Nov canonical185e9d17..., S1result8cc9e9a1... and
    frozenZIP6124a275... were rechecked unchanged. No push/merge performed.

Development note: an early fake-clock fixture was stopped via its verified own
PID after a floating-point wait loop. Absolute nextafter monotonic wakeups and
a finite clock-stall guard now cover that failure; subsequent full tests PASS.
This was an offline test harness incident, not a market collector/OOM event.

## 12. T1 approved execution — actual eight-file pilot and same-packet continuation

1. **Status/approval:** owner approved ALL of §8. Pilot executed after matching
   73testsPASS and read-only preflight; source commit e46cdf1. Actual pilot
   exit0/noOOM/restart=no,8GET/8captured; bulk NOT YET source-qualified.
2. **Goal:** source-qualify all eight groups, then capture/encode remaining240
   without repeating pilot downloads or resetting its charges/deadline.
3. **Scope/non-goals:** exactly §8 inventory/date/ETH groups; no orderbook,
   publish, user install, raw deletion, extra history or permanent updater.
4. **Inputs:** original registrationSHA763c2d62..., pilot-resultSHAf624b5ea...,
   original frozen ZIP/report/raw hashes retained; canonical185e9d17... unchanged.
   Private runtime: state/okx_historical/phase_h06_nonbook/20261112-T1-v1.
5. **Guide/source:** §8/§11 and unified§§18/20/26/28/44. Official
   [trades history](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-get-trades-history)
   and [candles history](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-get-candlesticks-history)
   define native units/time/closed state. Mapping is tested against real
   archive samples, not inferred from current ctVal or a stock-price proxy.
6. **Artifacts:** inspect-eight reports, original downloadSQLite/receipts/raw,
   capture-source ZIP and new capture-registration (original registration is
   NEVER rewritten), overlap raw/responses/proofs, exact numeric Parquet,
   per-file duplicate/revision ledger and SHA-bound checkpoints. PRIVATE only.
7. **Order:** clean pilot review → exact source/fixture freeze → same-packet
   --continue-qualified → rehash/reuse8raw → for EACH pilot: exact header,
   bounded one-row selection, native REST overlap and full numeric/EOF/readback
   → require8proofs/zero conflicting revisions → ONLY then remaining240.
   Samples prefer longest-dated traded native contracts; no metadata backdate.
8. **Tests/actual pilot:** follow-up77fixturePASS2.690s. Real pilot8ZIP ALL
   full member CRC/EOF pass,2,048,542physical rows,10,225,473download bytes,
   131,165,765expanded bytes,14.657wall-s/8.7175processCPU-s,peak33,792KiB RSS.
   These numbers alone are NOT source-units/REST or consumer acceptance.
9. **Resources:** SAME5400wall/5000totalCPU-s/2CPU/2GiB/noSwap,600GET/2GiB
   charged responses/12GiBALLoutput. Original deadline14:27:59VN12Nov retained.
   Continuation debits ceil(8.7175)+2=11CPU-s for pilot/bootstrap/finalization;
   no rate/request/file-attempt ledger recreation. REST crosschecks reserve
   <=2MiB each WITHIN600/2GiB and <=24attempts; conservative charges retained.
   Same five locks,health/pin/mount/disk/inode guards, no build/pull/new image.
10. **Exit:**248 exact PRIVATE numeric file candidates, OR explicit retained
    bounded partial stop. Capture success is not global canonical reconciliation,
    full-market completeness, execution mechanism, economic vintage or release.
11. **Stop/recovery:** error/ceiling/health/schema/CRC/REST mismatch stops;
    retain raw/partials/failed receipts, no automatic error retry or new budget.
    Clean pilot staging only is admitted by current T1 authority, not a general
    crashed-worker adoption mechanism. Original S1 and pilot quotas stay closed.
12. **Handoff:** report actual capture progress and disk. Only after actual
    candidate acceptance prepare separate OFFLINE S1/T1 release. PermanentH10
    and7dayH09A remain uncompleted gates; QR/R/L readers/venvs stay unchanged.

Observed01NovUTC+8 headers (no bilingual stripping/fuzzy aliases):

- Trades: instrument_name,trade_id,side,price,size,created_time,source.
- Bars: instrument_name,open,high,low,close,vol,vol_ccy,vol_quote,open_time,confirm.

Archive `source` is retained losslessly; no claim that it identifies CLOB-only
executions. Native quantities stay CONTRACTS for swaps/delivery/options and
base currency for spot. Full chain on disk is not full chain loaded into RAM.

Execution update13:10VN12Nov2026:

- Continuation frozen from clean source08da3a3, sourceZIP233fc9e7...,
  capture-registration4a0f4a39...; original registration/pilot receipts intact.
  Actual container46b3e755... running,2CPU/2GiB/noSwap/restart=no, noOOM.
  No HEAD/source bind dependency; later documentation commits do not hotpatch it.
- Five pilot groups fully numeric/REST accepted,168,821rows/90parts,
  duplicate/conflicting revision counts0. ETH-USDTswap pilot in progress;
  both dated-bar pilots remain. No remaining240download started yet.
-14GET total includes6REST overlap reservations conservatively charged at
  <=2MiB each;10,225,473known received ZIP bytes,22,808,391charged bytes.
  Do not label the conservative reservation as actual downloaded bytes.
- Last bounded guard sampled274,385,771new logical output bytes while file6
  was still growing; actual earlier du sampled203MiB allocated at13:09VN.
  These are timestamped partial measurements, not total248file forecasts.
- Read-only DuckDB smoke over5committed delivery parts: instrument
  ETH-USD-261127,1699rows,UTC31Oct16:09:51.143..01Nov15:54:57.116,
  price2249.19..2278.88;0.472s,1thread/64MB DuckDB limit,139272KiB whole
  Python RSS (includes imports). Exact part SHA pins checked before query.
  This tests private Parquet queryability, NOT a released consumer endpoint.
- No image built/pulled, raw/partials removed or consumer environment changed.
  Required inputs/checkpoints retained; unrelated/user-owned dirty files stay
  unstaged. B0 remains pass_with_accepted_waivers, not re-certified by T1.

Read-only progress command (never resumes; Docker inspect remains the live
process authority):

```bash
python3 -I -B /home/bobby/historical_market_data/tools/okx_nonbook_t1_status.py
```

Finite background logs, no command here starts another batch:

```bash
sudo -n docker logs --tail 20 primus-hmd-okx-nonbook-t1-20261112-v1-capture
```

## 13. T1 ledger-cap stop — source fix and proposed recovery

Historical stop/proposal below; subsequent explicit owner approval is §15.

1. **Status/approval:** original capture exited1/noOOM13:11:15VN. T1's
   fail-stop/no-automatic-error-retry rule applies. Offline fix implemented;
   a runtime retry is NOT yet approved or started, no launcher bypass enabled.
2. **Goal:** keep all successful work, reduce private comparison-index overhead
   and complete source qualification before any remaining240GET.
3. **Scope/non-goals:** same8pilot/248inventory/original UTCwindow only.
   No raising CPU/RAM/disk/network totals, raw deletion, endpoint or updater.
4. **Inputs:** original registration763c2d62..., pilot-resultf624b5ea...,
   failed-capturefd0989ed..., successful-file checkpointec4b0452... . Retain
   capture-registration4a0f4a39.../frozenZIP233fc9e7... and failed partials.
5. **Guide:** §8/§12 source/EOF/unit/recovery requirements unchanged. This is
   an implementation capacity defect, not evidence that ZIPs are corrupt or
   permission to waive dataset gates. Original code merged CRC/SQLite causes
   into one error; the source fix distinguishes safe SQLite error codes.
6. **Artifacts/facts:** file6 events.sqlite201,228,288B/49,128pages*4096,
   versus connection hard cap49,152pages=192MiB. Read-only quick_check=ok;
   874,704ledger events/452partial Parquet files, NO candidate.json/EOF cursor.
   It was near the fixed cap with abundant free volume. All eight ZIP CRCs
   had already passed independent inspection; no download/source-loss found.
7. **Order proposed:** owner approves ONE retry → freeze exact fixed source/
   tests/remaining-cost receipt → verify failed container/pins/checkpoint →
   rehash/reuse five complete candidates → re-encode file6 into NEW private
   destination, keep old partial → qualify files7/8 from retained raw → only
   ALL8gates pass permits remaining240 within unchanged original limits.
   Preserve six REST overlap receipts; do not spend requests to repeat them.
8. **Tests:**79PASS/zero skips4.236s. Regression12,000unique rows fits the
   SAME1.5MiB fixture-ledger cap with SHA256BLOB32/WITHOUTROWID; exact same
   256hash bits, native IDs, duplicate/revision and readback checks preserved.
   SQLite-full fixture now reports NONBOOK_LEDGER_SQLITE_FULL, not CRC.
   Actual FIVE old-format candidates reverified read-only against trusted
   checkpoint/raw/ledger/all90partSHAs:168,821rows,0.161s,0GET/0writes.
9. **Resources/spend:** failed capture reports212.039319TOTALcharged CPU-s,
   including prior11CPU debit. Proposed conservative settled debit220CPU-s
   includes finalization/read-only diagnosis overhead → <=4780CPU-s remain,
   never reset5000. Same absolute14:27:59VN12Nov deadline,2CPU/2GiB/noSwap,
   14GET used/586remain,22,808,391charged responseB/2GiB total,6of24REST
   crosschecks consumed; network ledger unchanged. No resource increase.
10. **Exit/quality:** five trusted files/168,821rows/90parts remain good,
    duplicate/conflict0 in those files. Partial file6 is NOT source accepted;
    zero remaining240downloads. T1 is NOT complete/released. At13:15VN du
    measured317,689,985logical directory bytes including raw/partials/source/
    metadata (302.97MiB), not an all248 forecast. B0 unchanged/waivers retained.
11. **Stop/recovery:** all failed inputs/partial outputs/costs retained.
    No current worker, no auto error retry, no hotpatch of the frozen failed
    source and no deletion/overwrite. Numeric ledger limits remain unchanged;
    only new ledger representation is smaller. New recovery must verify old
    successful receipts with their original schema/profile, not re-encode them.
12. **Handoff:** request ONE finite reviewed retry within original remaining
    quota/deadline, with five-file reuse/new file6 destination as above. If
    original deadline expires before activation, stop and present a separate
    exact time-envelope amendment, never silently extend it. Offline source
    correction alone is not a runtime grant. QR/R/L/S1 remain unchanged.

## 14. T1 recovery preflight — source-only, no execution authority

Historical13:40 review below; the read-only tool never grants execution.
Subsequent owner approval is recorded separately in §15, not backdated here.

1. **Status/approval:** offline preparation only. Failed capture remains
   terminal exit1/noOOM/restart=no; the separately requested error retry is
   still pending. This preflight does not consume or grant a retry.
2. **Goal:** identify exactly reusable completed work and conservative costs
   before any separately approved recovery; avoid redundant GET/re-encoding.
3. **Scope/non-goals:** read only the original T1 receipts, journal, eight ZIPs,
   five completed candidates and six retained REST proofs. No launcher, locks
   created, network, runtime writes, publication, deletion or venv change.
4. **Inputs:** all five exact receipt pins from §13, both frozen sourceZIPs,
   original boot/transport binding, exact failed container46b3e755... with
   frozen argv/resources and unchanged185e9d17.../40da865d... authority hashes.
5. **Guide:** §8/§12–13; existing fail-stop/source/CRC/units/overlap conditions
   remain mandatory. Read-only review is not fresh worker/mount/health authority.
6. **Artifacts:** collectors/okx/nonbook_recovery.py,
   tools/plan_okx_nonbook_recovery.py, tests/test_okx_nonbook_recovery.py.
   Only --check exists; --run-approved/--resume-approved are argparse errors.
   No runtime registration, artifact or budget ledger was written.
7. **Order:** verify pins/terminal container → read-only journal transaction →
   all eight original raw/inspection hashes → five candidate/raw/ledger/90part
   hashes → six exact REST comparisons and original CSV-row membership →
   conservative remaining-cost calculation, display only.
8. **Tests/results:**89PASS/zero skips4.353s through normal primus-build.
   Actual --check --summary PASS13:40:58VN,0.412s,64,294,144charged artifact
   read bytes (excludes interpreter/guard metadata IO),0GET/0runtime writes.
   Five reusable candidates:168,821rows/90parts. Six retained REST proofs now
   independently reviewed; these were NOT previously sealed by the terminal
   checkpoint. Four use pinned inspection samples; the two dated samples
   were found by bounded exact-row lookup in their already CRC-inspected ZIPs.
9. **Resources/costs:** same original14:27:59VN deadline, no extension.
   Pure calculation uses conservative220CPU-s debit (failure reports212.039319),
   leaving4780CPU-s/586GET/18RESTchecks/2,124,675,257charged-response bytes.
   Six unknown-actual REST reservations remain charged in full; no refunds.
   Review read ceiling128MiB, sample-expanded ceiling8MiB, no runtime job.
10. **Exit/quality:** OFFLINE_RECOVERY_REVIEW_NOT_EXECUTION_AUTHORITY;
    approved_to_retry=false/ready_for_runtime=false. Observed journal SHA
    f96ab5ace80bcac61c73add944f83eb1fe1fb8c3bc95a4daa241b5475733ad09,
    container observation SHA
    b8e43e52d95205bdb97d7194eab16411a42ef45078b0ccc42727d341b4391045.
    Display plan SHA includes observation time/remaining wall, not a new grant.
11. **Stop/recovery:** partial file6 stays unaccepted and untouched; any future
    encoder must use NEW numeric-recovery-v1, not overwrite old partials.
    All8qualification gates still precede remaining240; no auto retry/reset.
12. **Handoff:** previous one-retry request remains pending. If approved,
    separately implement/freeze/verify the exact recovery worker with original
    costs/deadline and current guards. If deadline expires, request an exact
    time-envelope amendment instead of silently renewing it. B0 remains
    pass_with_accepted_waivers; QR/R/L/S1/public endpoints unchanged.

Reproduce read-only evidence (never a resume command):

```bash
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 \
  /usr/local/bin/primus-build -- timeout --signal=TERM 30s \
  /usr/bin/python3 -I -B tools/plan_okx_nonbook_recovery.py --check --summary
```

## 15. ONE owner-approved T1-r1 — original remaining quota/deadline

1. **Status/approval:** owner explicitly approved §13 recovery13:49VN12Nov.
   Preflight passed initially; original deadline EXPIRED14:27:59 while normal
   test slot remained busy. Source98testsPASS14:32VN after slot freed; R1
   still NOT REGISTERED/NOT STARTED, no slot bypass or automatic extension.
2. **Goal:** finish exact T1 source capture after compact-ledger fix, preserving
   successful files, original costs and evidence rather than starting over.
3. **Scope/non-goals:** original248files/UTC05Oct–03Nov only. No extra books,
   BTC/new dates, publication, consumer install, raw deletion or permanent job.
4. **Inputs:** §13 five receipt pins, review evidence2403cd43...,
   canonical185e9d17.../policy40da865d.../exact active identity; old failed
   container46b3e755... terminal/noOOM/frozen argv. Do not overwrite its source.
5. **Guide:** §§8/12–14; all unit/header/CRC/EOF/native-overlap and cumulative
   resource gates preserved. Existing S1/QR/R/L and their quotas stay intact.
6. **Artifacts:** nonbook_resume.py, new one-use launcher and recovery worker,
   recovery-r1 frozen source/registration/argv/launch/progress/checkpoint/
   qualification/result-or-failure; old receipts remain immutable. Status
   helper distinguishes r1 from original failure, never claims metadata is live.
7. **Order:** normal-slot matching tests → fresh read-only gates → new immutable
   registration/source → existing pinned image → five locks + full review again
   → reuse5/six REST → encode file6 in NEW numeric-recovery-v1 → qualify7/8 →
   all8/no-conflict gate → remaining240 sequential capture/encode/checkpoint.
8. **Tests:**98PASS/zero skips6.300s through normal primus-build14:32VN.
   New offline fixtures cover five-file/six-proof reuse, all8-before-
   bulk, encoder/REST fault, conflicting pilot, no overwrite, deadline/cost/
   evidence drift and r1 status precedence. Nine new fixtures plus matching
   prior89tests; synthetic orchestration is not actual248source acceptance.
9. **Resources:** unchanged2CPU/2GiB/noSwap/128PIDs,5000TOTALCPU-s with220
   prior conservative debit, ORIGINAL absolute14:27:59VN12Nov deadline;
   14of600GET/22,808,391of2GiBcharged responses consumed,6of24RESTchecks;
   12GiBALLoutput incl old partials. Same305GiBvolume/105GiBlocal/100k inode
   floors, fresh passing monitor, locks; no image build/pull/dependency install.
10. **Exit:** exact248private outcomes OR honest bounded stop. Eight pilot
    qualification is not full history, factor-vintage or consumer release.
11. **Stop/recovery:** ONE retry registration consumes authority even on failure;
    no second retry/repin/reset/extension. Keep new and old partials/receipts.
    If original deadline expires, stop and request exact time-envelope change.
12. **Handoff:** exact --check then --run-approved below; approved flag is narrow
    one-use r1 authority only. After success, audit and propose separate release/
    H10/H09A gates. B0 stays pass_with_accepted_waivers; not goal completion.

```bash
cd /home/bobby/historical_market_data
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 \
  /usr/bin/python3 -I -B tools/resume_okx_nonbook_t1_20261112.py --check
# Only once, while original deadline and every gate remain valid:
PRIMUS_HMD_T1_R1_20261112_APPROVED=approved \
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 \
  /usr/bin/python3 -I -B tools/resume_okx_nonbook_t1_20261112.py --run-approved
```

### Actual bounded wait outcome — 14:28:34VN

- Normal-slot attempts refused exit75 (no job started). Bounded --wait commands
  exited124 at their55s/600s/120s ceilings without ever reaching the test
  command. Holder3715951 remained live under primus-build.slice; no signal,
  job cancellation, lock unlink or alternate test path was used.
- New recovery/status fixtures have NOT RUN. Prior89PASS belongs to13c4a5d,
  not to these new files. Implementation/test changes remain uncommitted
  pending actual matching-source tests; this is not runtime-ready evidence.
- Read-only --check now refuses before registration/test/worker/GET because
  the original time window is closed. Neither recovery-r1-registration.json
  nor recovery-r1-source.zip exists. ONE retry authority has not been consumed;
  a time-envelope amendment is now required in addition to passing matching
  source tests and every original guard, even if the build slot frees.
- Original failurefd0989ed..., checkpointec4b0452..., journalf96ab5ac...,
  canonical185e9d17... and policy40da865d... rehashed unchanged. Still14GET/
  22,808,391charged responseB; five full candidates168,821rows/90parts retained.
  No raw/partial deletion, image build, environment install or publication.
- Proposed, NOT APPROVED: extend only absolute deadline to16:00VN12Nov2026
  through a separately pinned amendment, preserving old registration/deadline,
  original start, conservative220CPU-s prior debit and ALL network/output/
  resource/scope gates. No new quota or second retry. Matching regression
  still requires the normal build slot before any later frozen-source launch.

### Post-deadline offline verification — 14:32VN

- Normal slot became available. Matching98tests PASS/zero skips6.300s,
  including8new recovery tests and1new status test. All six changed source/
  test SHA256 pins still match the earlier syntax-only observation. This
  supersedes the NOT RUN statement only for the later source verification;
  it does not rewrite the14:28bounded-wait outcome or authorize runtime IO.
- Source/status fixtures and matching documentation are now committed as a
  focused implementation. No source ZIP, retry registration, worker or GET
  was created. Original deadline stays expired; proposed16:00 amendment is
  still unapproved. No H06/H07/H10/H09 completion claim or consumer release.

## 16. Owner-approved deadline-only amendment — T1-r1

1. **Status/approval:** owner explicitly APPROVED the separately proposed
  16:00Asia/Saigon12Nov2026 deadline extension. The expired14:27:59 window
   and failed test-slot wait above remain historical facts, not rewritten.
2. **Goal:** use the still-unconsumed ONE error retry to finish exact T1
   capture from retained raw/checkpoints, not restart the packet.
3. **Scope/non-goals:** same248files/eight groups/UTC05Oct–03Nov. No extra
   book/BTC/dates, new image, raw deletion, publication or permanent updater.
4. **Inputs/pins:** original registration763c2d62.../inventoryadfbe58a...,
   stable review2403cd43.../ledgerf96ab5ac...; canonical185e9d17...,
   policy40da865d.../active volume. Old five receipts remain immutable.
5. **Guide:** §§12–15 and existing exact-unit/EOF/CRC/native-REST gates.
   Only effective runtime deadline changes; original ledger binding does not.
6. **Artifacts:** nonbook_deadline.py exact approved literal grant; separately
   immutable recovery-r1-deadline-amendment.json SHA-pinned into the new
   registration/frozen worker. Status exposes ORIGINAL and EFFECTIVE times.
7. **Order:** matching normal-slot regression → commit focused changes →
   fresh read-only review/guards → fsync amendment before source/registration
   → start existing pinned image ONCE → reuse5/six proofs → qualify8 → bulk.
8. **Tests:** exact grant/pins/old deadline; reject expired/broadened/refunded
   grant; reopening keeps original journal binding and ALL charges; no repeat
   GET for captured files. Matching prior98tests must remain passing.
9. **Resources:** effective absolute16:00VN=09:00UTC=epoch1794474000;
   ORIGINAL1794468479.2531164 remains stored and hashed. Prior220CPU-s,
  14GET/22,808,391responseB/6RESTchecks remain charged; remaining4780CPU-s/
  586GET/18RESTchecks. Same2CPU/2GiB/noSwap/128PIDs/5000TOTALCPU/2GiBresponse/
  12GiBALLoutput incl old partials/floors/locks/fresh monitor. No quota reset.
10. **Exit:** exact248private accepted candidates OR honest bounded stop;
    all8pilot gates precede bulk. Not full-market/factor-vintage acceptance.
11. **Stop/recovery:** amendment/source/registration presence consumes this
    one-use activation even after partial failure; no automatic next retry,
    extension, repin, restart, source overwrite or partial deletion.
12. **Handoff:** launch below only while every gate and amended time valid.
    Later audit/publication/H10/H09A remain separate gated work. B0 unchanged
    pass_with_accepted_waivers; this does not complete the overall goal.

```bash
cd /home/bobby/historical_market_data
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 \
  /usr/bin/python3 -I -B tools/resume_okx_nonbook_t1_20261112.py --check
PRIMUS_HMD_T1_R1_20261112_APPROVED=approved \
PRIMUS_HMD_T1_R1_DEADLINE_1600_APPROVED=approved \
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 \
  /usr/bin/python3 -I -B tools/resume_okx_nonbook_t1_20261112.py --run-approved
```

### Amendment verification — 14:44VN

- Matching102tests PASS/zero skips6.158s through normal primus-build. First
  run exposed a status fixture missing its new deadline field; fixed fixture
  and reran the complete matching suite. No worker ran during either test.
- Actual read-only preflight PASS:5reusable candidates/6RESTproofs,
 4780CPU-s/586GETremaining; stable review2403cd43... and separately approved
  amendment SHA0baae3829dd7157beba69feba7b8beaf2513b77d3816d041f73782920195b86f.
  No runtime writes in --check, no old receipt or journal change.

### Actual ONE r1 execution and terminal stop — 14:50:19VN

- Matching normal-slot source tests ran AGAIN inside the exact launcher:
  102PASS/zero skips7.779s. Frozen source from clean focused commitf4cb877,
  ZIP138f946e792d8638fdac3e11ebb75f9c119fc01174b092d45fe2da78f4282aca.
  New registration27320e161bfeebff72acf1edc5ed278ee3eebd9b30497bb43cd745f628136e2b;
  amendment0baae382... durably recorded separately BEFORE any worker IO.
- Actual container9e6bd235fa490f4ee43365adc838008210de1597d8f3e125014aa7a390a80385,
  nameprimus-hmd-okx-nonbook-t1-20261112-v1-r1 started14:45:20VN and exited1
  14:50:19VN/noOOM. Existing image3ebae593...,2CPU/2GiB/noSwap/128PIDs,
  restart=no/read-only root/Bobby UID1000 verified by actual Docker inspect.
- Failure receipt d4609aafd9fa711672bfa7a28b4bbe53a129ba299c82fca7cd949925c57bc787:
  QualificationError:T1_FRESH_MONITOR;412.503566TOTALCPU-s INCLUDING prior220,
  298.471wall seconds this attempt/139,948KiB peak process RSS (~136.7MiB).
  Conservative NEXT prior debit would be413CPU-s, leaving4587of5000, NOT5000.
- Exact cause clarified after stop: monitor timestamp fresh (age9.616s),
  Discord state status=pass; blocked_controls=[expected_heartbeats,
  collector_exit_alert]. Active vn30f1m_vndirect_1m heartbeat/error and actual
  service log report "VNDIRECT returned no current 1m data for
  2026-11-12 14:19:00 -> 2026-11-12 14:45:00". This is NOT evidence of stale
  Discord delivery, OKX transport corruption, SQLite exhaustion or OOM.
  Whether genuine source unavailability or a source-query/handling issue
  needs a separate bounded VN investigation; do not mark it healthy by fiat.
-14GET/22,808,391charged responseB/10,225,473known ZIP bytes/6REST checks
  unchanged. No raw downloaded twice and no remaining240GET started.
  Five accepted private candidates168,821rows/90parts retained. R1 checkpoint
  22f88a931a0ad51e5fb768f8c254b21063013afffc4de4a8f99e052ea75527df.
- File6NEW partial retains1,014,044ledger events/max source ordinal1,014,044,
  0revision entries,84,832,256B comparison DB, below SAME192MiB cap. Old
  failed partialDB201,228,288B/874,704events remains untouched. This proves
  compact index savings on actual data, NOT archive EOF/candidate acceptance;
  NO candidate.json exists for either partial. Never count these as complete.
- After stop actual du -s -B1 =468,357,120B (~446.66MiB), approximately
  +149,405,696B (~142.48MiB) from preflight318,951,424B. Logical files total
  465,935,750B. Files/partials retained, no storage cleanup authorized.
- Independent post-launch checks: ALL five original receipt hashes, original
  SQLite packet binding and canonical185e9d17... unchanged. No manifest,
  environment, shared endpoint, image, raw deletion or permanent updater change.

### Next gate — proposed only, NOT an automatic T1 retry

The ONE r1 approval is CONSUMED. First investigate/fix the VN30no_data health
blocker without weakening monitor policy, faking heartbeat success or erasing
source errors. Then seek a separate exact T1-r2 grant with verified retained
work, cumulative prior debit at least413CPU-s, same remaining network/output
quota/resources and the already-approved16:00VN deadline. Source should reuse
the existing bounded monitor-pause primitive, checking hard resource/deadline
guards while doing NO data writes/GET until real monitor recovery. Persistent
health failure must stop honestly. Any partial adoption needs independent
CSV/Parquet/ledger proof; otherwise only raw may be reused, never inferred EOF.
No VN public probe, service patch/restart or T1-r2 execution was performed.

### Later recovery evidence — observed 14:58VN, no intervention

- Actual VN30 service logs show status=ok/rows_written=11 from14:53:11 onward,
  including14:57:14/14:58:15, for the SAME14:19–14:45window. These are the
  collector's reported append/upsert counts, NOT11new unique bars each minute
  or an independent full-coverage audit. Earlier no_data errors stay recorded.
- Actual monitor observation: updated14:57:19VN,age54.471s/status=pass,
  blocked_checks=[],healthy=true/operational pass_with_accepted_waivers.
  VN heartbeat14:57:14VN status=ok/error=null. Container still started
  11Nov09:48:08UTC/restart_count0/running=true. No service patch, extra GET,
  image, fake heartbeat or monitor-policy relaxation was performed by us.
- This supersedes the proposed need to repair VN FIRST; a transient upstream
  failure is consistent with the logs, but the underlying provider cause is
  not proven. R1 remains actually EXITED1 and consumed. Healthy monitoring
  does not authorize restarting it or creating another attempt.

## 17. T1-r2 — same remaining packet, no VN service change

1. **Status/approval:** owner explicitly APPROVED ALL§17 at15:01VN12Nov2026
   ("Duyệt hết nhé"). ONE r2 only; previous goal/old r1 grant did not provide
   it. Source prepared; actual matching tests and activation recorded below.
2. **Goal:** finish the exact finite T1 qualification/capture from retained
   evidence; tolerate bounded transient monitor interruptions without hiding
   unhealthy state or wasting a live in-memory file unnecessarily.
3. **Scope/non-goals:** original248files/eight groups/UTC05Oct–03Nov only.
   No VN source/API/service change, new books/BTC/dates, publication, install,
   raw/partial deletion, permanent updater, image build/pull or quota increase.
4. **Inputs/pins:** original five receipts§13 and r1 registration27320e16.../
   failure d4609aaf.../checkpoint22f88a93.../sourceZIP138f946e...; exact old
   journal counters/binding,inventoryadfbe58a...,canonical185e9d17.../policy
   40da865d.../active identity. Fresh healthy monitor and same five free locks.
5. **Guide:** §§8/12–16, unified source/Decimal128/native units/EOF/CRC/
   provenance/known-time requirements; no current metadata as historical rules.
6. **Artifacts:** newly frozen r2 code/tests/review/registration/argv/launch/
   progress/checkpoint/qualification/result-or-failure; numeric-recovery-v2
   NEW private output. Never overwrite either old partial directory/receipt.
7. **Order:** source tests in normal slot → verify all prior pins/charges →
   explicit one-use freeze → existing image/locks → reuse five complete files/
   six reviewed REST proofs → file6 from retained raw → qualify7/8 with only
   their native REST checks → all8pass/no pilot conflicts → remaining240.
   Existing MonitorGate may wait at most300seconds per outage; NO forward
   data writes/GET while unhealthy; hard deadline/CPU/disk/authority guards
   continue during waits. Telemetry alone may record the pause/recovery.
8. **Tests:** prior matching suite plus r2 cumulative-charge/pin/terminal-state
   rejection, all8-before-bulk, captured raw no repeat GET, transient monitor
   recovery/persistent timeout/hard guard interrupt, no partial-as-EOF. Partial
   reuse requires independent exact CSV/Parquet/ledger verification; otherwise
   re-encode ONLY from existing raw into NEW output, not overwrite/adopt it.
9. **Resources:** unchanged2CPU/2GiB/noSwap/128PIDs;5000TOTALworkerCPU-s with
   conservative prior413 →4587remaining. Same600TOTALGET with14used →586left,
   6of24RESTchecks used;2GiBTOTALresponses with22,808,391Bcharged;256MiB/file,
   12GiBALLoutput including BOTH old partials/new metadata/new output. Same
   absolute16:00VN12Nov2026 deadline,305GiBvolume/105GiBlocal/100k inode floors,
   4GiBhostMemAvailable at admission, locks and fresh monitor. No quota reset.
10. **Exit:** exact248private accepted candidates OR truthful bounded stop;
    do not promise248fits remainingCPU/time before measurement. No consumer
    publication, full-market completeness, historical factor or fill claim.
11. **Stop/recovery:** one new activation only; no automatic next retry,
    restart, extension or repin. Keep ALL receipts/raw/partials/costs. Stop on
    hard guard, persistent monitor failure, source mismatch or qualification
    failure. Expired16:00deadline requires a separate explicit time amendment.
12. **Handoff:** implement/test/commit the exact approved source, freeze
    once and report actual checkpoint/GET/CPU/RAM/disk/quality. S1/T1release,
    permanentH10 and H09A remain separate evidence-bound gates; no engine
    integration or user venv change. B0 remains pass_with_accepted_waivers.

### R2 source/preflight — 15:07VN

- Shared pipeline now admits ONLY r1/r2, separate checkpoints/output/status.
  R1 registration/source/failure/checkpoint and exact terminal Docker command
  are checked before R2. NEW output is numeric-recovery-v2; no prior partial
  adoption is implemented, so file6 safely re-encodes from retained raw only.
- Existing MonitorGate is reused with300s outage cap; hard guards continue,
  only allowlisted pause/recovery/timeout telemetry is written during waits.
  No new consumer schema, endpoint, metadata-vintage or unit conversion.
- Actual --attempt r2 --check PASS0.523s/0GET/0runtime writes:
  4587CPU-s/586GETremaining; new review signature
  91605691f36b832c3b07a56695dbef5b3b781b759f523f94e68b014e60e76950.
  This remains evidence, NOT proof that the worker is running or248complete.
- Normal test slot initially refused75; no test ran or bypass was used.
  First bounded180s normal-slot wait ended124 without starting the test.
  Shared lock holder4050351/python3 confirmed; no inspection of its private
  project files or interference. The further bounded600s normal-slot wait
  also ended124 without starting tests, confirmed15:23:26VN. At15:19, holder
  4050351/python3 was still live (0.0%CPU,28116KiB RSS); host MemAvailable
  20,617,628KiB. This is slot serialization, not an observed RAM shortage.
  No R2 registration/source ZIP/numeric-recovery-v2/worker was created;
  source remains UNTESTED and uncommitted, not a verified implementation.
  Existing5accepted files/8captured ZIPs/6REST proofs and both old partials
  are retained. No new GET, consumer publication, raw deletion or quota reset.
  Need the current slot-owning session to release its lock before matching
  tests and one-use activation. No owner grant to bypass the normal slot;
  no other session was stopped or inspected beyond resource metadata.
  SAME16:00VN absolute deadline remains; approval is not a time extension.

### R2 regression after slot release — 16:01VN

- Read-only host check at16:01:05VN: prior slot holder4050351 no longer
  exists. R2 registration/source ZIP/numeric-recovery-v2 still absent.
- Normal primus-build admission succeeded, with its existing aggregate
  3CPU/memory.high6GiB/memory.max8GiB envelope. No slot bypass/exception,
  other-session stop or resource-policy change was used.
- Actual132tests PASS/zero skips8.640s: nonbook_r2/deadline/resume/status/
  recovery/t1/transport/archive/archive_plan/history_ingest/core_history/
  core30. This covers prior regressions plus cumulative R2 costs/prior pins,
  separate output/checkpoints, qualify-eight-before-bulk, monitor recovery/
  timeout/hard-guard interruption. Fixtures do NOT prove248market files.
- Current read-only status still5accepted private candidates/168821rows/
  90parts,8captured ZIPs,14GET/22,808,391charged response bytes; no R2 or
  network IO was started. No consumer release or partial-as-EOF acceptance.
- Worker admission is BLOCKED_EXPIRED_TIME, not the old test-slot condition.
  Original5000TOTALCPU-s with413charged/4587remaining,586GETleft, all disk/
  response/output/REST caps, old receipts and both partials remain unchanged.
  Any time-only extension must be separately approved and durably pinned;
  never rewrite old16:00 amendment or silently renew a duration. Proposed
  next absolute deadline18:00VN12Nov2026 is NOT_APPROVED by this check.

```bash
cd /home/bobby/historical_market_data
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 \
  /usr/bin/python3 -I -B tools/resume_okx_nonbook_t1_20261112.py --attempt r2 --check
PRIMUS_HMD_T1_R2_20261112_APPROVED=approved \
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 \
  /usr/bin/python3 -I -B tools/resume_okx_nonbook_t1_20261112.py --attempt r2 --run-approved
```

The last command consumes this ONE r2 even after a partial activation failure.
Never rerun it as an automatic recovery or treat approval as an open loop.

## 18. Owner-approved deadline-only amendment — T1-r2

1. **Status/approval:** owner explicitly APPROVED ONLY the proposed18:00VN
   12Nov2026 deadline, retaining one r2/2CPU/2GiB and every prior cap.
   Earlier readiness check did not grant time; this later explicit reply did.
2. **Goal:** execute the already-approved, still-unconsumed r2 after the
   shared test-slot delay, without losing retained evidence or refunding costs.
3. **Scope/non-goals:** exact§17 packet248files/eight groups/UTC05Oct–03Nov;
   no new retry beyond that r2, symbols/dates/books/BTC, image build/pull,
   raw/partial deletion, publication, user install, VN service change or daemon.
4. **Inputs/pins:** original registration763c2d62...,inventoryadfbe58a...,
   canonical185e9d17.../policy40da865d.../active identity; r1 terminal pins§17,
   old amendment0baae382... unchanged. Review91605691... and413priorCPU/
   14GET/22,808,391responseB/6RESTcharged. No R2 marker may already exist.
5. **Guide:** §§8,12–17 and unified guide source/Decimal/native-unit/EOF/
   provenance/known-time rules. Preserve historical metadata limitations.
6. **Artifacts:** NEW recovery-r2-deadline-amendment.json plus frozen r2
   source/registration/argv/launch/checkpoint/progress/qualification/result or
   failure. Original r1 amendment and journal binding remain byte-identical.
7. **Order:** matching source tests through normal primus-build → read-only
   review/health/mount/lock/resource checks → exclusive new amendment/source/
   registration fsync → existing image/no restart → reuse5complete/6REST/
   8rawZIP → redo file6 only in NEWnumeric-recovery-v2 → qualify all8 → bulk.
8. **Tests:** prior132 suite plus exact18:00/expiry/parent-pin/tamper/quota
   rejection and original journal binding/captured-raw reuse after16:00.
   R1 can never use this grant to execute again. Fixture PASS !=248actualfiles.
9. **Resources:** absolute18:00VN12Nov2026=11:00UTC=epoch1794481200;
   SAME5000TOTALworkerCPU-s/413charged/4587left,600TOTALGET/14used/586left,
   24REST/6used,2GiBTOTALresponse/22,808,391Bcharged,256MiB/file,12GiBALL
   output incl BOTH partials,2CPU/2GiB/noSwap/128PIDs. SAME locks/floors/
   monitor≤300s waits/4GiBhost admission/no forward writes or GET in outage.
10. **Exit:** truthful exact248private-candidate success OR bounded stop;
    no automatic claim that all248fit remainingCPU/time/output. No release.
11. **Stop/recovery:** exclusive R2 markers consume authority even if launch
    partially fails. No automatic next retry, reset, repin or time extension.
    Stop at hard guards/expiry/qualification/persistent monitor failure;
    preserve ALL raw/partials/receipts and cumulative costs.
12. **Handoff:** report actual source/test/amendment pins, CID/state/limits,
    checkpoint/counters/quality/RAM/disk. S1/T1 release, permanentH10 and H09A
    remain separate evidence-bound gates; no QR/R/L reconversion or install.

```bash
cd /home/bobby/historical_market_data
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 \
  /usr/bin/python3 -I -B tools/resume_okx_nonbook_t1_20261112.py --attempt r2 --check
PRIMUS_HMD_T1_R2_20261112_APPROVED=approved \
PRIMUS_HMD_T1_R2_DEADLINE_1800_APPROVED=approved \
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1 \
  /usr/bin/python3 -I -B tools/resume_okx_nonbook_t1_20261112.py --attempt r2 --run-approved
```

Execute the last command ONCE only, after matching tests/preflight pass.
No r2 runtime artifacts or activation are claimed by this source-only card.

### R2 18:00 amendment verification — 16:14VN

- All135matching tests PASS/zero skips9.267s through normal primus-build;
  queue waited for its real build owner, no slot bypass or job interference.
- Actual fresh --attempt r2 --check PASS0.498s,0runtime writes/0GET;
  4587CPU-s/586GETremaining, original deadline1794468479.2531164 retained,
  active deadline1794481200. Review91605691... unchanged. New amendment SHA
  3da93e712a4595c474ed24eb9a1dd06cb01f99684fc70fd902a443833ef2736c.
  R1 amendment0baae382... and all prior pins remain unchanged.
- Source/test/authority commit precedes exclusive one-use activation. No
  worker or full248capture is inferred from this offline/preflight result.

### Actual R2 launcher admission stop — 16:25–16:27VN

- Source/time authority committed433baa4; ONE --run-approved invocation
  waited for the normal test slot, then exited1 at16:25:48VN with a600s
  subprocess TimeoutExpired BEFORE test execution/freeze/registration.
  Previous matching135PASS9.267s/preflightPASS remain valid source evidence,
  not a claim that the launcher's final test ran or the worker started.
- At16:27:12VN owner220996/python3 still live,0.1%CPU/24504KiBRSS;
  its waiting primus-build240424 was gone. No other session was stopped.
- Independent exact marker check: no R2 amendment/source ZIP/registration/
  launch/numeric-recovery-v2; exact docker ps --all name filter empty.
  ONE r2 remains unconsumed.0newGET, same original costs/raw/partials and
 18:00deadline. No automatic worker retry or budget/time reset occurred.

## 19. ONE bounded final-test exception — OWNER_APPROVED

1. **Status/approval:** OWNER_APPROVED by explicit latest user grant12Nov2026.
   Exactly ONE bounded exception, followed by existing r2 only if tests pass.
2. **Goal:** finish the launcher's final matching-source regression under
   real shared resource limits instead of waiting behind an idle long lease.
3. **Scope/non-goals:** ONE135fixture suite for exact R2source/test hashes;
   no other session kill/cap/permission/code change, API, image build/pull,
   raw deletion, publication, user install or permanent updater.
4. **Inputs/pins:**433baa4source baseline plus reviewed exception code/tests;
   exact§18amendment3da93e71.../review91605691.../original scope/pins/costs.
   Refuse consumed exception marker or any existing R2activation marker.
5. **Guide:** §§17–18; shared host resource policy. This is a narrow temporary
   exception to slot serialization, never an aggregate CPU/RAM exemption.
6. **Artifacts:** one exclusive final-test authority/argv/result receipt under
   T1root; immutable source/test digests and exit0/full unittest output.
   Separate final-test failure is retained; never silently reuse a failed run.
7. **Order:** explicit grant → normal source review → one transient test unit
   with source hashes before/after →135pass/no skip → exact fresh preflight
   → consume existing ONEr2 as§18. If any gate fails, no worker activation.
8. **Tests:** exact suite already135PASS; retain new refusal/consumed/limit/
   source-drift checks. No forged receipt or skipped tests; timeout/failure
   cannot return a synthetic pass or start a worker.
9. **Resources:** ONEtransient unit in primus-build.slice aggregate3CPU/8GiB;
   at most1CPU/1GiB/noSwap/128PIDs/no-network/120s, read-only repo/venv and
   private temporary files; captured output≤8MiB. No normal-lock takeover.
   Same18:00VNdeadline and all worker quotas/limits remain UNCHANGED.
10. **Exit:** matching-source final-test pass, then only originally approved
    activation; not248file completion or a new market-data release.
11. **Stop/recovery:** no automatic second exceptional unit, release-slot
    hack, other-job stop, quota reset or time extension. Keep all evidence;
    ordinary slot admission remains the default for all future work.
12. **Handoff:** exact unit properties/command/digests/output/result and
    actual worker status if admitted. Execution evidence appended below.

### Implementation admission

- Eight stdlib-only guard fixtures PASS/zero skips0.015s; no full-suite or
  network action in those fixtures. Actual135-suite still requires the unit.
- Helper tools/nonbook_t1_final_test.py verifies exact cgroup parent/child
  CPU/memory/swap/PID limits and own isolated network namespace/loopback-only.
  Immutable authority is created exclusively before systemd-run; output is
  streamed with8MiB cap. Failed/timeout unit is retained, never retried.
- Approved activation (all three separate authorities required):

```sh
PRIMUS_HMD_T1_R2_20261112_APPROVED=approved \
PRIMUS_HMD_T1_R2_DEADLINE_1800_APPROVED=approved \
PRIMUS_HMD_T1_R2_FINAL_TEST_20261112_APPROVED=approved \
/home/bobby/pool_alpha/.venv/bin/python -B \
  tools/resume_okx_nonbook_t1_20261112.py --attempt r2 --run-approved --final-test-exception
```

### Actual execution — 17:04:49VN12Nov2026

- Implementation committed fe76e64. First admission stopped at an ordinary
  HMD maintenance lock BEFORE any exceptional-test marker/unit. No takeover.
  Read-only logs showed VN daily398/398 followed by raw audit398/398 and five
  matrix writes. No maintenance service/session was stopped or reconfigured.
- After that lock cleared, ONE exceptional unit actually started. CPU/memory/
  swap/PID/parent-slice checks passed, then TEST_NETWORK_ISOLATION stopped it
  BEFORE unittest loading. Exit1; actual unit runtime0.173s/CPU0.168s. This is
  NOT135PASS and not a market-data failure. The original diagnostic did not
  record which network predicate failed; do not assert proven isolation or
  proven network access from this generic guard failure.
- Retain authority d36c0edcb77f799b17af5023575d18e5561dd4412c0908a0a64e6c7dc0a55398,
  output0d5ed48e81cd3ce3f37d425c1c3cad7e417e18ae1dbf6f86ee2f5bf67b582c97,
  result92c97853f07c05460ca7a6c2ffcd5a081bd03c282f5f2a5a36c1569b38f99691
  under T1root/final-test-exception-v1*. No marker was deleted/overwritten.
- Source correction queries /proc/self/net/dev instead of a possibly inherited
  sysfs view, records both namespace identities/interfaces BEFORE verifying,
  and still requires distinct namespace plus loopback only. Nine stdlib-only
  guard fixtures PASS/zero skips0.014s; revised real unit NOT_RUN.
- Normal primus-build nonwaiting admission also returned75 (no test started).
  Existing slot holder220996 and waiter266420 untouched. No second exception.
- Independent17:07VN check: all five R2activation markers absent and exact
  docker ps-all R2name empty. Manifest185e9d17 unchanged;0GET/0raw deletion/
 0publication. ONEr2 remains unconsumed, deadline18:00VN and all costs intact.

### Replacement test unit — OWNER_APPROVED

1. **Status/approval:** owner explicitly APPROVED ONE replacement test unit
   in the latest user reply. Preserve consumed v1grant/evidence, no reset.
2. **Goal:** run actual135 matching-source fixtures then existing ONEr2.
3. **Scope:** final test only; no other session/lock intervention or data scope.
4. **Inputs:** corrected reviewed helper, same R2amendment3da93e71/review91605691.
5. **Guide:** section19 above; all original worker/host restrictions remain.
6. **Artifacts:** new v2authority/output/result; preserve all three v1receipts.
7. **Order:** guards → ONEv2test →135PASS/zero skips → fresh preflight → r2.
8. **Tests:** same135fixtures; separate namespace and loopback-only proof required.
9. **Resources:**1CPU/1GiB/noSwap/no-network/128PIDs; v2RuntimeMaxSec119, leaving
   total actual unit wall under original120s after charging v1's0.173s.
   Shared3CPU/8GiB,8MiB aggregate test-output cap, absolute18:00VN unchanged.
10. **Exit:** actual test success plus admission; not248file completion.
11. **Stop:** no further exception/retry/reset/extension, build/pull/prune/publish.
12. **Handoff:** actual unit proof/result and R2state recorded below.

Replacement activation requires the separate new grant; the old exception
flag alone cannot authorize v2. Both v1receipt digests and costs are pinned:

```sh
PRIMUS_HMD_T1_R2_20261112_APPROVED=approved \
PRIMUS_HMD_T1_R2_DEADLINE_1800_APPROVED=approved \
PRIMUS_HMD_T1_R2_FINAL_TEST_REPLACEMENT_20261112_APPROVED=approved \
/home/bobby/pool_alpha/.venv/bin/python -B \
  tools/resume_okx_nonbook_t1_20261112.py --attempt r2 --run-approved --final-test-exception
```

### Actual v2 PASS and R2 background activation — 17:14:55VN12Nov2026

- Source commit11d336b, all frozen modules clean against that HEAD. Eleven
  stdlib guard fixtures PASS/zero skips0.017s before activation. No unrelated
  worktree changes staged or deployed; runtime uses immutable source ZIP,
  not this checkout or later documentation HEAD.
- ONEv2unit verified actual primus-build.slice parent3CPU/8GiB, child1CPU/
  1GiB/swap0/128PIDs and distinct network namespace with ONLYlo. Actual135
  fixtures PASS/zero skips8.718s; unit exit0, runtime9.282s, CPU7.773s.
  Including retained v1:9.455wall-s/7.941CPU-s/16,961evidence bytes. No test
  budget reset, extra exceptional unit, other-session stop or lock takeover.
- v2authority271a2a64b23c424fb11c261ced6b42fe56bcb0aa7e824ae2b3a3fa64991b4600;
  output6a7b80aa222f9cb293290a031489a360988ccfe42cf8bdfb30b3566d80b0ea93;
  result690f4c9de2e28d9c17b089a4b2362c7fb010e1d24b97b3a17ae9c52c5ef23bbc.
  All three v1receipts rehashed against their old pins and preserved exactly.
- Fresh post-test monitor/mount/policy/manifest/disk/locks/review PASS, then
  launcher consumed the existing ONEr2. Container
  d7f3903c93f8d9a4e1230e67e0103b97425e9014ad9fa412326c50b7b811e5e6,
  name primus-hmd-okx-nonbook-t1-20261112-v1-r2; actual2CPU/2GiB/swap0/
  128PIDs/read-only-rootfs/restart=no, SAME existing image3ebae593... .
  No image build/pull, new scope, manifest publication or user installation.
- Durable r2registration35aa32b08887570b95de57a0598f8956681152437e3584f335d24489a98578f0;
  frozen ZIP841e740268b14148d565e87694a55ddd322727c6f1b33c27bc143d56bf7e99d0;
  exact18:00amendment3da93e712a4595c474ed24eb9a1dd06cb01f99684fc70fd902a443833ef2736c.
  No old deadline/registration/partial was rewritten or adopted as EOF.
- At17:16:16VN: RUNNING_FINITE_T1_R2,5/248accepted files reused exactly,
  168,821rows/90parts; original network ledger still14GET/8captured files/
  22,808,391charged bytes. File6new numeric-recovery-v2 has163partial Parquet
  parts/19,622,044bytes and26,402,816byte compact ledger; NOcandidate.json,
  so partial is NOT accepted/released. Both old partials remain untouched.
- Actual sampled CPU68.07%, RAM128.5MiB/2GiB,2PIDs; no failure receipt,
  running/noOOM/noRestart. Cumulative worker CPU471.518711of5000seconds,
  including original413debit;4587was admission remainder, not a new grant.
- Absolute deadline remains18:00VN12Nov. Worker preserves10sfinalization
  reserve and bounded monitor wait; reaching a resource/health/deadline gate
  stops and retains evidence, with NOautomatic next attempt.248completion
  and consumer publication are NOT claimed by successful activation.
- Manifest185e9d17 unchanged,0raw deletion. Volume/local free sampled at
  admission about1176.3GiB/237.2GiB, above305GiB/105GiBfloors. Old/new
  runtime output still counts together under12GiB; no unowned disk cleanup.

Read-only status from any directory (does not resume or fetch):

```sh
python3 -B /srv/primus/src/historical-market-data/tools/okx_nonbook_t1_status.py
```

Worker continues independently in Docker background. Inspect its checkpoint,
terminal receipt, OOM/restart state and exact accounting before any next packet;
do not invoke the one-use launcher or either test exception again.
