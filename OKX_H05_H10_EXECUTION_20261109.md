# OKX H05–H10 execution — 09/11/2026 UTC

**Data-side continuation implemented; not full-guide completion or a new shared
consumer release.** QuantBT is a separately upgraded counterpart. This work
does not edit/certify its deployed engine, delete raw, download more books,
install another user's environment or commit/push Git.

## 1. Authority and phase disposition

Owner approved H05 through H10 work, then explicitly approved this finite
source packet: public GET only, BTC/ETH non-book + ETH option/delivery metadata,
<=240requests,1/s,600s,128MiB responses,256MiB output; **no shared manifest
publication**, new books, raw deletion or persistent permission-rule changes.
No broad authorization was added to AGENTS.md.

| Phase | Delivered | Still required before full completion |
|---|---|---|
| H05 | Native multi-leg adapter, deterministic causal merge, freshness/skew, immutable byte-accounted frames, consumed ACK and bound engine/output checkpoint | Actual QuantBT integration, orders/fills/PnL equality and financial-stream integration |
| H06 | Bounded checkpointed public acquisition, exact Decimal Parquet, DuckDB/reader checks, additive rates/trades/price roles | Finish history under a new finite source packet; only accepted acquired scope can be published |
| H07 | Bitemporal rules, inclusive causal +/-20% selection, held-coverage checks, observed-only option interfaces, current metadata and historical expiry fixing facts | Historical option/delivery quote/book qualification, dated economic factors and broader-provider requirements |
| H08 | Actual BETH-ETH + ETH-USDT joint native views and chunk/ACK-resume equality | Longer/tighter-freshness strategy acceptance; no economic or queue certification |
| H09 | Existing progress preserved; finite continuation/capacity planner, explicit retirement dry-run | Full2025 capacity, exact next batch; BTC/pre2025 deferred by owner scope |
| H10 | Candidate wheel, installed-package regression, shadow SDK, protocol/docs/conformance ledger | New exact R activation and consumer smoke; current packet explicitly excludes publication |

These are not six fully completed phases. The accepted rc7 CORE30 release
continues to serve the existing four-product30-day native scope unchanged.

## 2. Source capture and actual coverage

Runtime base:
`/srv/primus/historical-market-data/state/okx_historical/phase_h05_h10`.
Completed capture: **20261109T064647Z**, `capture-result.json` and hash-pinned
per-series `checkpoint.json`, source response pages and request ledger.

- 184 public requests,183.292seconds,4072710response bytes (~4.07MB).
- 27 attempted history series;27351selected rows across21nonempty series.
- No HTTP/business/parser errors recorded. No full-history assertion.
- Seven CORE instruments: BETH-ETH, BTC-USDT, ETH-USDT, BTC-USD-SWAP,
  BTC-USDT-SWAP, ETH-USD-SWAP, ETH-USDT-SWAP.

| Data | Actual selected coverage UTC | Rows | Acquisition limit/status |
|---|---|---:|---|
| Funding, four BTC/ETH swaps | 2026-08-11 08:00 →2026-11-09 00:00 | 1080 (270each) | Requested90-day boundary reached, not all-time history |
| Public annual borrowing BTC/ETH/USDT | 2026-09-03 15:00 →2026-11-09 06:00 | 4800 (1600each) |16pages/currency; max observed gap1hour |
| BETH-ETH daily bars | 2020-12-24 →2026-11-08 |2146|8-page cap; empty/absent days not filled |
| Other six CORE daily bars | 2020-04-15 →2026-11-08 |14394 (2399each)|8-page cap, not earliest-source proof |
| BTC-USD/ETH-USD index daily bars | 2024-09-01 →2026-11-08 |1598 (799each)|8-page cap |
| Four swap mark daily bars | 2024-09-01 →2026-11-08 |3196 (799each)|8-page cap |
| BETH-ETH observed trades | 2026-11-09 06:35:24.218 →06:45:56.292 |137|2-page cap, not a full day |
| Other six CORE trade requests | No selected rows in requested fixed interval |0|PAGE_BUDGET_REACHED, **not** source-empty/no trades |

Daily index/mark is not sufficient to drive intraday option corridor selection
at book cadence. No1m history is implied by these daily pilot observations.
Full history and every missing-day/retention reason remain separate tasks.

The trade pilot initially paged latest IDs; at high volume those two pages
were newer than the fixed request end. Fixed in code: seed once using
`type=2,after=end_ms`, then continue using trade IDs (`type=1`). This preserves
same-millisecond records without spending the page budget entirely above the
requested interval. Regression PASS; **not re-fetched** under a reset budget.

Actual current registry:741instruments (7CORE +6ETH-USD futures +728ETH-USD
options),741shadow as-of reader smokes. Valid/known start is observation time,
not listTime. Historical metadata/factors are not reconstructed from this.

Expiry/exercise responses contained7futures fixing facts and6116option facts,
distinct from the API's7/94group row counts. They are normalized/validated
against dated native identity, exact fixing price and source outcome; fixing
currency USD, settlement ETH, no invented payoff/contract factors. Historical
observed fixing facts do not release an option quote/trading surface.

## 3. Storage, numeric/query behavior and replay

H06 candidate:5184457Parquet bytes (~5.18MB),21nonempty series, exact numeric
readback and DuckDB distinct event keys/counts/min/max checked. Rates use
Decimal128(38,24); prices/quantities Decimal128(38,18), overflow/inexactness
rejected. Immutable API-page parts use Zstd6, statistics, small row groups and
hash provenance. Source/raw JSON retained; therefore this tiny mixed pilot's
Parquet need not be smaller than its4.07MB raw responses. Do not extrapolate
this ratio to orderbooks or claim another disk-saving factor from it.

Numeric reader requests prune explicit pinned parts by min/max, decode one
bounded group and return copied bounded Arrow output. DuckDB128MB/1thread
queries are distinct from sequential stateful book replay. No SQL OFFSET,
whole-book-range pandas concat or whole-month rewrite.

Real-source H05/H08: BETH-ETH + ETH-USDT,
`[2026-10-20T00:00:01Z,2026-10-20T00:00:05Z)`,246events. A schema fixture
engine is explicitly named `SCHEMA_FIXTURE_NOT_QUANTBT`.

- 246 eligible native joint views,0invalid under explicit300s age/skew policy.
- 8MiB versus256KiB frame budgets produce identical ordered event/view digest.
- First4events ACKed,4more deliberately fetched without ACK; restart from the
  durable boundary replays remaining242events and matches the complete digest.
- Digest:`d7c0d16cca43b4907e9b4ade776e671e3db242b7d06a58ec1b2358f948613dec`.
- Sparse BETH context bug fixed: even no in-range event can still supply its
  valid past state. No fake event/cursor is emitted for that context.

The300s tolerance is a **test policy, not recommended arb execution latency**.
Archive push-time knowledge assumption and cross-stream tie convention remain
explicit; no observed receive time, sequence, queue, PnL conversion or global
exchange order is invented. Real financial streams into deployed QuantBT and
month-long strategy acceptance were NOT_RUN.

Existing Nov1 derivative numeric pilot is retained/inventoried, not re-downloaded:
6delivery members/4550867rows;760option members/9163774rows. It remains exact numeric
transport evidence, **not qualified historical native option replay**.

## 4. Execution/artifacts and fixes

Capture command (already completed; **do not rerun as an automatic next batch**):

```bash
PRIMUS_HMD_OKX_H05_H10_APPROVED=approved \
  /usr/bin/python3 -B tools/run_okx_completion.py --capture
```

Offline acceptance reuses the exact capture and never makes provider calls:

```bash
PRIMUS_HMD_OKX_H05_H10_APPROVED=approved \
  /usr/bin/python3 -B tools/run_okx_completion.py \
  --check --capture-run 20261109T064647Z
```

Uses existing maintenance image
`sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45`,
cached hash-locked wheels, clean Python3.12 installed-package test environment,
networknone/read-only root/2CPU/4GiB/128PIDs/1536MiBtmpfs, shared one-heavy
locks,105GiB disk reserve. No Docker image built/pulled, source bind mount,
dependency-index download or system Python modification.

Pinned runtime: Python3.12.13, pandas2.3.3, PyArrow24.0.0, DuckDB1.5.5.
Wheel version0.1.0rc8 is a **candidate**, not consumer-installed or shared-released.
Actual final run/hashes/resources are recorded in the completion block below.

Retained attempts:

- 20261109T064545Z:159tests passed; real report exposed sparse leg context issue.
- 20261109T065258Z:165tests + actual capture numeric/shadow SDK pass after fix.
- 20261109T070544Z:177tests passed, expiry numeric readback failed because
  dataset-discovery read synthesized `version=v1` as an extra source column.
  Fixed exact-file `ParquetFile` readback, preserving strict comparison rather
  than dropping a failing check; added regression. No shared data was affected.

### Final completion evidence — 20261109T070646Z

Final offline job **PASS**, exit0.178/178installed-wheel tests,0skips/failures/
errors; real native replay and all acquired nonempty shadow SDK series PASS,
741current-rule smokes PASS,6123expiry facts exact numeric/DuckDB checks PASS.
Test suite3.564s; test+acceptance34.537s; whole ephemeral build/check55.221s.
Peak acceptance-process RSS217196KiB =212.105MiB; this includes Python reader
tests/DuckDB, **not a deployed QuantBT process or long-horizon plateau proof**.
Arrow allocated bytes after `gc.collect()`/pool release:0.

| Immutable evidence | SHA256 / value |
|---|---|
| Reviewed source ZIP | `df4757083115a4cf72ced920177618ddba2cdc3263e32b2f56a0a1de5daef330` |
| Completed capture result | `65af8d97e60186cb66f85b03cfecb383a1b06d00b15ec3a434b58e8af2e44e47` |
| Candidate rc8 wheel | `ad8a274345d5f40e3ecf45a97d4ab153f1c43d79695efaab37a21e590a1febbe` |
| Isolated shadow bundle, not shared authority | `64f4f4ac7ac7f6a830775f3e28389dbce60af815c20d8578565bdce35f8beb4c` |
| Shared canonical manifest, unchanged | `7e5564278c5df24a115c5c4d3887a5eaf0f96bd4084e5d81d84949e1c311be63` |
| Shared dataset entries |12, unchanged; no `okx_core_history_v1` published |

Job evidence: `packet.json`, `tests.json`, `core-candidate-result.json`,
`real-incremental.json`, `result.json`, `host-result.json`, `worker.log` and
`primus_historical_market_data-0.1.0rc8-py3-none-any.whl` under the exact final
runtime job directory. Code identity is HEAD1e1c297 + recorded dirty-source
hashes, not a clean commit/tag claim. Documentation was finalized after that
code snapshot; do not confuse working-tree docs with artifact identity.

Actual retained **H05–H10 runtime allocation67301376bytes (~64.18MiB)**,
including capture, earlier checks/failed attempt/source ZIPs/candidate artifacts
and shadow outputs. Final job allocated8609792bytes (~8.21MiB).
Final candidate payload5218059bytes across158H06parts
+one33602-byte lifecycle file. Shared canonical payload increase0bytes.
Filesystem sample07:10UTC:177689149440bytes free (~177.69GB), about64.95GB
above105GiB reserve. Global free space also changes with other VPS workloads;
the exact runtime subtree allocation is the attributable retained footprint,
not a subtraction of two shared-filesystem `df` samples.

Monitor sample remained `status=pass`, blocked_checks=[], manifest hash and
12entries unchanged. No new background writer/container left by this check,
raw removed0, new orderbook fetch0, new image0, consumer installs0.
`git diff --check` passed. Frozen pre-existing rebuild/Deribit plan tail SHA
`1079944409c72e2414feb523fa3f04a34cecfc20fbd9ae7b3cb30750ba58101d`
unchanged. No Git commit/push/merge was performed.

## 5. Capacity and continuation

Measured canonical CORE30:18918285584bytes for30days/4products. Extending
same product mix to672days (2025-01-01 through2026-11-03) extrapolates:

| Additional requirement | Decimal GB |
|---|---:|
| Canonical alone, remaining642days |404.851|
| Retained raw for remaining642days |384.408|
| Temporary allowance4GiB |4.295|
| Combined new growth under current retention |793.554|

This is **same-CORE measured linear extrapolation**, not a claim that the full
mandate/options/delivery has been sized. Even deleting future raw cannot make
the canonical estimate fit current free disk. At the measured snapshot only
~64.7GB remain above105GiBreserve. A planning40GiB growth ceiling yields about
31more CORE days, but that is not approval to fetch them or a dedicated quota.

Continuation retains exact per-task/source hashes and checkpoints; no reset
of completed work, automatic universe expansion or silently reduced fidelity.
Raw retirement helper is dry-run only and checks source-complete acceptance,
readback and shared pins; **zero raw deleted in this packet**. BTC/pre2025
remain owner-request-only. New resource/scope decision precedes full H09A.

## 6. HDT-01–96 disposition

PASS below is limited to the described accepted/native or candidate data-side
scope. NOT_RUN means the complete stated requirement lacks evidence, even if
a fixture/partial check passed. It is not hidden by the overall data-side
acceptance result. This ledger is not a release waiver.

Evidence suites: `test_okx_incremental`, `test_okx_core_history`,
`test_okx_history_storage`, `test_okx_option_contracts`, `test_okx_lifecycle`,
`test_okx_continuation`, existing native/core30/public replay/qualification/
manifest/namespace/legacy loader tests. Prior rc7 acceptance remains in
[CORE30 report](OKX_CORE30_FIRST_EXECUTION_20261108.md).

| ID | Disposition | Evidence or outstanding scope |
|---|---|---|
| HDT-01 | PASS | Explicit OKX entity/instrument identity, no ticker-only merge |
| HDT-02 | NOT_RUN | Current observation revisions tested; dated historical rule transitions unavailable |
| HDT-03 | NOT_RUN | Native units retained; historical economic conversion deliberately unavailable |
| HDT-04 | PASS | Exact fractional Decimal/scale9 and overflow/readback tests |
| HDT-05 | NOT_RUN | UTC tests exist; full mixed-source ms/us/ns/UTC+8 acceptance not rerun here |
| HDT-06 | PASS | Closed bar known at end; unconfirmed bars excluded |
| HDT-07 | PASS | Accepted native bootstrap; missing venue sequence explicitly unverifiable |
| HDT-08 | PASS | No sequence/no-gap certification; malformed native transitions reject |
| HDT-09 | NOT_RUN | No archive checksum claim; WS profile independent |
| HDT-10 | NOT_APPLICABLE | CORE30 archive has no source sequence; no cross-instrument sequence invented |
| HDT-11 | PASS | Accepted profile snapshot replace/absolute/delete-zero tests and real audit |
| HDT-12 | PASS | Real level counts, thin-depth/full-depth rejection; no padding |
| HDT-13 | NOT_RUN | Engine fill/depth capacity not certified |
| HDT-14 | NOT_RUN | ID dedupe tested; no raw/aggregate multi-feed overlap qualification |
| HDT-15 | NOT_RUN | Mechanism preserved; RFQ/CLOB engine consumption not tested |
| HDT-16 | PASS | Past-only merge, stale/skew/missing checks and real native window |
| HDT-17 | PASS | Settlement distinct from retrospective forecast; no pre-settlement vintage claim |
| HDT-18 | NOT_RUN | Daily references preserved; integrated financial schedule not run |
| HDT-19 | PASS | Missing settlement rejects, explicit zero remains exact |
| HDT-20 | PASS | Annual public reference explicitly typed, no magnitude-based inference |
| HDT-21 | PASS | capacity_observed=false; no private quota assertion |
| HDT-22 | NOT_APPLICABLE | Staking/redemption not requested for this two-leg scope |
| HDT-23 | PASS | BETH native market preserved; no conversion-ratio adjustment |
| HDT-24 | NOT_RUN | No FX=1 substitution; complete multi-currency funding/PnL bundle absent |
| HDT-25 | NOT_RUN | Native dated inventory retained; executable delivery acceptance pending |
| HDT-26 | NOT_RUN | Past-asof code exists; expired historical universe source proof incomplete |
| HDT-27 | PASS | Observed-only route rejects proxy; no IV quote substitution |
| HDT-28 | PASS | No inferred native combo/spread capability |
| HDT-29 | PASS | Observation/source timestamps and historical knowledge assumptions explicit |
| HDT-30 | NOT_RUN | Immutable source pins retained; real source-revision supersession not exercised |
| HDT-31 | NOT_APPLICABLE | No current risk/haircut history published |
| HDT-32 | PASS | Business-error/empty/budget states distinct; no empty=complete shortcut |
| HDT-33 | PASS | Durable page/checkpoint resume and distinct event-key checks |
| HDT-34 | PASS | Existing archive/path/size/public route rejection tests |
| HDT-35 | NOT_RUN | Bounded real short-window RSS measured; full slow-consumer/cancel horizon incomplete |
| HDT-36 | PASS | Installed legacy loader/namespace/manifest regression |
| HDT-37 | NOT_RUN | Raw retained; no strategy-PnL selection scenarios executed |
| HDT-38 | PASS | Native versus economic/sequence/queue/engine capability separation |
| HDT-39 | NOT_APPLICABLE | No private account source authorized or used |
| HDT-40 | NOT_RUN | Installed fixture/real digest pass; independent notebook/deployed worker parity pending |
| HDT-41 | NOT_RUN | Prior catalog policy retained; not newly exercised in final installed suite |
| HDT-42 | NOT_RUN | No new catalog range job in this packet |
| HDT-43 | NOT_RUN | Module3 archive acquisition outside packet |
| HDT-44 | NOT_RUN | Module6 options non-book source completeness pending |
| HDT-45 | NOT_RUN | Mixed catalog UTC0/UTC+8 acquisition not rerun |
| HDT-46 | NOT_RUN | Catalog alias/URL refresh acceptance outside this packet |
| HDT-47 | PASS | Older pagination, timestamp seed then trade IDs, finite progress checks |
| HDT-48 | PASS | Currencies requested independently; no multi-currency boundary truncation |
| HDT-49 | PASS | Exact annual rate versus lendingRate roles in real numeric rows |
| HDT-50 | NOT_RUN | Current summaries retained raw; full role/effective-time reader not released |
| HDT-51 | PASS | realizedRate settlement, forecast vintages explicitly unavailable |
| HDT-52 | NOT_RUN | No assumed 3/day schedule; schedule-change real integration pending |
| HDT-53 | PASS | Deeper-level promotion preserved and tested by native replay |
| HDT-54 | PASS | Full source state before projection; no eviction-as-trade assertion |
| HDT-55 | PASS | Deep updates retained; no fabricated sequence claim |
| HDT-56 | NOT_APPLICABLE | Live WS sequence/reset profile not this archive profile |
| HDT-57 | NOT_RUN | Native empty-side test exists; WS heartbeat semantics independent |
| HDT-58 | NOT_APPLICABLE | No live WS reconnect writer started |
| HDT-59 | NOT_RUN | Live checksum/effective-version qualification not done |
| HDT-60 | PASS | Actual strict half-open seek/past context and same-ms cursor |
| HDT-61 | NOT_RUN | No observed archive sequence-gap proof; do not claim healed history |
| HDT-62 | NOT_RUN | Archive/live overlap source reconciliation not run |
| HDT-63 | PASS | Typed business errors/empty/budget preserved, no fake availability |
| HDT-64 | PASS | Exact ETH-USD OPTION/FUTURES registry; no fictitious family |
| HDT-65 | PASS | Strike/fixing USD, premium/settlement ETH, quantities contracts kept separate |
| HDT-66 | DEFERRED | New Deribit family discovery outside finite OKX packet; frozen V1 unchanged |
| HDT-67 | DEFERRED | New Deribit observed depth route outside packet |
| HDT-68 | DEFERRED | New Deribit pagination not changed/executed |
| HDT-69 | DEFERRED | No Deribit book adapter scope expansion |
| HDT-70 | PASS | No old proxy/frozen Deribit dataset changed or relabelled |
| HDT-71 | NOT_RUN | Corridor/held fail-closed tests pass; real historical holding extension pending |
| HDT-72 | PASS | No null-to-zero/liquidity invention; absent observed surface rejects |
| HDT-73 | NOT_RUN | Current metadata only; historical tick-band/economic revisions unavailable |
| HDT-74 | PASS | Accepted manifest/hash/contract mandatory; no DATA_ROOT bypass |
| HDT-75 | NOT_RUN | Bounded real DuckDB projections run; detailed scanned-byte benchmark pending |
| HDT-76 | NOT_RUN | Short-window reader measured; concurrent whole-job resource qualification pending |
| HDT-77 | NOT_RUN | Existing atomic manifest tests pass; no new R crash exercise performed |
| HDT-78 | PASS | Exact Decimal Parquet/overflow and int64 native-source tests |
| HDT-79 | PASS | No private route/catalog/export; validators deny account/trading APIs |
| HDT-80 | NOT_RUN | Measured planning present; complete same-output encoding performance proof pending |
| HDT-81 | PASS | Prior native reference159244events/39parts; not all393M independently replayed |
| HDT-82 | NOT_RUN | 256KiB/8MiB equality passed; complete specified 2/8/32MiB boundary matrix absent |
| HDT-83 | PASS | Same-time cursor and exact ranges/context tests; sparse-context regression |
| HDT-84 | PASS | Complete immutable source state frames, no partial-side mutation |
| HDT-85 | NOT_RUN | Retained schema-fixture state tested, not deployed QuantBT |
| HDT-86 | NOT_RUN | Actual-engine decisions/orders/fills/PnL equality counterpart-owned |
| HDT-87 | NOT_RUN | Real-source data-side ACK/replay pass; actual durable engine/output transaction pending |
| HDT-88 | PASS | Causal merge + explicit tie/stale/skew policy and actual two-leg window |
| HDT-89 | NOT_RUN | Synthetic financial boundary tested; real financial/lifecycle engine integration pending |
| HDT-90 | NOT_RUN | Zero prefetch/one ACK pending; full slow-consumer/cancel plateau experiment pending |
| HDT-91 | NOT_RUN | Measured short-window RSS, not long-horizon engine memory plateau |
| HDT-92 | NOT_RUN | Per-process admission only; host-wide concurrent-reader budget not implemented |
| HDT-93 | PASS | Full native source checkpoint/deeper promotion and mid-interval seek |
| HDT-94 | NOT_RUN | Immutable daily chronology exists; live/monthly authoritative overlap pending |
| HDT-95 | PASS | Pinned native source/release cursors and prior storage-only reader ACL acceptance |
| HDT-96 | NOT_RUN | Complete two-physical-encoding real same-output benchmark not finished |

## 7. Next boundary

Do not run more book downloads or repeat a240-request packet automatically.
Use the unchanged rc7 native source while QuantBT implements the documented
consumer protocol. Next technical work is historical option/delivery source
qualification and real intraday reference/financial integration; next operator
decisions are finite continuation budget/capacity and exact additive R for any
accepted new subset. A global “H05–H10 all done” claim is not supported.

Consumer contract/examples: [OKX_INCREMENTAL_CONSUMER_CONTRACT.md](OKX_INCREMENTAL_CONSUMER_CONTRACT.md).
Primary API field/paging definitions: [official OKX API documentation](https://www.okx.com/docs-v5/en/).

## 8. Owner clarification and subsequent H07 work

After this report's original execution, Bobby explicitly clarified that
Historical Data and QuantBT are parallel workstreams following the same
published contract. **Deployed QuantBT integration is not a producer gate.**
No QuantBT source/environment/runtime is edited or called. The original test
ledger above remains a factual record: NOT_RUN engine orders/fills/PnL and
portfolio state tests are consumer-owned, not missing Historical Data work.
In particular HDT-85/86/87/89 engine-side portions transfer to the consumer's
acceptance; data-side input/ACK/causal event obligations remain here. Other
source, coverage, resource and manifest-release gates are not waived.

Current authoritative API/unit/time/cursor responsibilities:
[JSON contract](configs/okx_consumer_contract_v1.json),
[handoff and option examples](OKX_INCREMENTAL_CONSUMER_CONTRACT.md),
[guide §35](<QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md#okx-contract-ownership-native-qualification>).
Subsequent H07 existing-chain qualification is recorded separately rather
than rewriting these earlier178-test/runtime results retroactively.
[H07 actual source/reader/quality and188-test evidence](OKX_H07_NATIVE_QUALIFICATION_20261109.md).
