# ETH RFQ / Nitro — approved finite acquisition pilot

Owner11Nov2026: take the maximum history the public sources actually return,
ETH before BTC. This is the approved concrete packet, not a reset/expansion of
the existing full-chain converter or packet R. The original30-day job continues.

## Latest continuation — approved monitor-r5 recovery,11Nov2026

Owner explicitly approved completing L then recovering the stopped pilot from
checkpoint. L published23:28:51VN; this separate one-use recovery retains the
ORIGINAL start1794388074.7068925,26000GET/1s/2GiB responses/4GiB output,
1CPU/1GiB/noSwap/128PIDs, history deadline12Nov00:07:54VN and live deadline
12Nov16:07:54VN. No reset/extension, image, canonical promotion or raw deletion.
Exact settled r4 ID2e0d3cc5..., result2b4acdbb..., source436194e1...:
13933requests/1407540records/5470parts/4519pending,112907896bytes charged.
The source change only admits the new registration and records the actual
monitor-stop-to-resume WS observation gap; no boundary-response re-adoption.
Two stdlib recovery fixtures PASS; read-only preflight PASS. Before launch,
rehash all5470accepted parts and exclusively register a frozen r5 ZIP.

Exact one-use command (do NOT repeat after registration):
`PRIMUS_HMD_LIQUIDITY_MONITOR_R5_APPROVED=approved /usr/bin/python3 -B tools/liquidity_pilot/resume_monitor_20261111.py --run-approved`.
New public read pin506121fc... is the L receipt, not a mutable latest pin;
the private worker does not change or read/write canonical release authority.
Old r4 result/progress are copied into retained/monitor-r4 before resume.

Executed23:33:26VN: container32527277... RUNNING/noOOM, original quotas and
deadlines unchanged. All5470prior part hashes PASS; frozen worker matches
reviewed source. Original4519pending rows fully drained23:33:32VN
(BACKLOG_WATERMARK_DRAINED); subsequent pending rows are NEW live/history
capture, not lost backlog. At23:36:59VN:5497parts/1420513Parquet rows,
primary1m still older-paginating, ws44channels/22spreads subscribed.
Public L snapshot remains immutable; resumed private candidates are not
automatically added to its coverage. Tardis sample remains blocked, not ignored.

Update23:49VN: primary Nitro1m SOURCE_EOF_OBSERVED, oldest
2024-04-25T10:10:00UTC/13392pages, checkpoint observed_missing_buckets0.
This is observed pagination EOF, not an independent continuity certificate.
New pending2157rows/private output3055460352bytes; r5 RUNNING/noOOM and
monitor PASS. Other histories/live continue to original bounds, not forever.
Public L remains at its accepted June2024 primary1m materialization watermark
until separately qualified immutable incremental publication.

## Scope and source semantics

| Stream | Acquisition | Meaning / boundary |
| --- | --- | --- |
| RFQ | Adopt30verified pages; paginate older with endId; separate60s live overlap | Executions with any ETH leg, all package legs retained. Not firm quotes or account eligibility. Group observations without unique venue IDs remain explicitly ambiguous. |
| Nitro candles | Primary ETH-USDT_ETH-USDT-SWAP daily then1m, then discovered ETH IDs | Native signed OHLCV; confirmed bars only. Source EOF/51001/cap distinct; expired metadata does not guarantee retrievable candles. |
| Nitro metadata | Public live+expired catalogue, hourly observations | Legs/side/tick/lot/native quantity currency/listing/expiry preserved. Current observation is NOT a vintage historical rule. |
| Native Nitro book/trades | Public WS sprd-books5 + sprd-public-trades, live ETH universe | L5 snapshots on change100ms, trades native cadence; from actual capture start only. Not L100, queue/fill proof, or retroactive historical book. |
| Existing free sample | ONLY22Nov1 files already acquired;17nonempty/5empty | Provider-separated Tardis L5; exact sourceµs retained; no fabricated order counts, historical unit certification or continuous-month claim. |

RFQ official publication is15minutes after execution. Store execution time,
received time, nullable observed publication and separately MODELED event+15m
availability. Never substitute observed ingestion for historical knowledge or
claim that a print supplied an executable quote to the strategy.

Official source: [OKX API](https://www.okx.com/docs-v5/en/), RFQ public multi-leg
transactions; Nitro catalogue, historical candles, books and public trades WS.
Prior actual-source evidence: [free-source probe](OKX_NITRO_FREE_PROBE_20261111.md).
Schema/architecture authority: unified OKX guide§8.5/§9/§44 and
[implementation card](implementation_plan.md#eth-liquidity-pilot-20261111).

## Exact finite gate

```bash
cd /home/bobby/historical_market_data
python3 -I -B tools/run_okx_liquidity_20261111.py --check
PRIMUS_HMD_ETH_LIQUIDITY_20261111_APPROVED=approved \
  python3 -I -B tools/run_okx_liquidity_20261111.py --start-approved
```

One-use launch only; do not repeat it to start another quota. The source ZIP,
registration, image and tests are recorded before launch. Existing image ID
3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45;
no image build/pull/package install or mutable checkout bind.

ALREADY RUNNING after the separately approved recovery: frozen worker name is
`primus-hmd-eth-liquidity-20261111-v1-r4`. Do not repeat initial start OR the
one-use recovery command. Original start/quota/deadlines remain; source
amendments/failed outputs retained. Latest ranges/capabilities/reader state:
[11Nov10:49UTC actual report](HMD_CHECKPOINT50_AND_LIQUIDITY_STATUS_20261111.md).

- One container: primus-hmd-eth-liquidity-20261111-v1, restart=no,
 1CPU/1GiB/no swap/128PIDs aggregate for all groups.
-26000GET including retries and WS upgrades: RFQ2000, candles20000,
 live+metadata4000. Shared1GET/s durable reservation; unknown partial response
 remains fully charged after interruption. Payload quota2GiB includes WS frames.
-4GiB total new output including raw, SQLite/WAL, source, evidence, Parquet,
 partials, bounded logs and temp headroom. Backfill8h; capture/live24h. Deadline
 and consumed budgets persist, never reset by restarting.
- Active exact volume UUID/binds at launch; continuously verify bound output
 device/identity, monitor freshness,305GiB volume/105GiB local/100k inode floors.
- This packet's progress.json is its registered finite operator heartbeat.
 No production monitor registry, permanent schedule, manifest or consumer venv
 modification is part of this packet. Stop on a new monitor failure.

## Storage and bounded query

Private runtime root:

```text
/srv/primus/historical-market-data/state/okx_historical/phase_eth_liquidity/20261111-v1/
  registration.json, source.zip, argv.json, startup.json
  ledger.sqlite (+ WAL/SHM)
  raw/<sha256>                     # immutable REST pages or bounded WS journals
  parquet/dataset=.../date=.../part-<firstid>-<lastid>.parquet
  *.receipt.json                  # immutable part SHA/count/exact readback
  progress.json, result.json
/srv/primus/historical-market-data/logs/okx_liquidity/20261111-v1/progress.jsonl
```

The private state bind resides physically on the attached market-data volume;
nothing goes into Git or another project. Raw fsync precedes SQLite cursor
commit. Live and history cursors remain separate. WS journals coalesce messages
by bounded bytes/time, not one filesystem file per tick. Parquet coalesces
multiple pages/messages, typed Decimal128(38,18), nested numeric bid/ask lists,
nullable order count, Zstd6, statistics/page index, at most4096rows/4MiB source
payload per batch and16MiB Arrow table. Never cast financial values to float.
Full original payload and source order/offset retained for revisions/provenance.

Each part must fsync and exact-readback before its DB part receipt is committed.
Unadopted partials/parts fail closed; no automatic overwrite. Conflicting source
revisions remain separate instead of silently choosing a survivor. Private
iter_private uses dataset+instrument+[start,end), monotonic row-ID keyset,
bounded512rows/1MiB default; it is NOT a published data_loader endpoint.

Book reconnects have connection IDs and explicit missing-interval receipts.
Every new L5 frame is a snapshot; do not invent depth outside observed levels
or claim a fresh snapshot repaired disconnected history. Thin/empty sides are
valid observations, not forward-filled liquidity.

## Monitoring / handoff

```bash
sudo -n docker logs --tail 30 primus-hmd-eth-liquidity-20261111-v1-r4
tail -f /srv/primus/historical-market-data/logs/okx_liquidity/20261111-v1/progress.jsonl
python3 -m json.tool /srv/primus/historical-market-data/state/okx_historical/phase_eth_liquidity/20261111-v1/progress.json
```

Never print environment/secrets. This public packet needs none. To request an
operator stop, review the exact container and use its cooperative signal path;
do not kill other services or reset the checkpoint. No permanent scheduler,
raw pruning, Tardis account/purchase, BTC launch, shared release or consumer
installation is implied by the pilot.

## Evidence

- Before launch:23stdlib tests PASS in0.231s; exact active mount/capacity and
 fresh monitor pass; syntax/diff checks pass. Shared build slot was busy, no
 heavy test bypassed. Startup checks installed Arrow/Zstd on3signed sample
 values before any provider request. Every actual Parquet part has its own
 exact typed readback; this is distinct from a full pilot acceptance report.
- Actual later acceptance:25stdlib tests PASS in0.296s with all3000public
 seed packages/1010ETH packages, including native ETH-USD_UM option IDs.
 No heavy build/test bypassed. Installed Arrow20.0.0/DuckDB1.5.5; compliant
 nested `element` fields required, including exact1e-18 quantities, nullable
 order count and sourceµs in startup roundtrip.
-11Nov09:24:51UTC observed-r3RUNNING: RFQ6251ETH packages/8573legs,
 01Mar2026T17:14:14.607Z..11Nov2026T08:06:16.810Z, still paginating older.
 Primary daily EOF at25Apr2024, observed_missing_buckets=0 over returned
 pages; only confirmed completed bars retained (current daily excluded).
 Primary1m181older pages, still in progress; combined candles19035rows.
- Native WS22live ETH spreads/44subscriptions ACKed.602native snapshot
 observations at that sample; capture/reconnect gap explicit, NOT a historical
 full-book claim. Absence of a new trade during a sample is not fabricated.
-33Parquet parts/57658rows exact typed readback; pending rows remain durable
 in SQLite/raw. DuckDB actual1042-row part count=footer; nonempty1h query
 returned60rows in4fetchmany(16) chunks,0.003862s after setup,1thread/64MB.
 This is ONE small-part query measurement, not an entire-history benchmark.
 Evidence duckdb-smoke-r3.json and duckdb-smoke-r3-nonempty.json in run root.
- Allocated pilot state+logs179531776bytes=171.2MiB at that sample; CPU2.33%
 (100%=one core), RAM99.54MiB.1CPU/1GiB/no swap actually inspected; noOOM.
 Existing original converter47/60RUNNING, unchanged; monitorPASS with B0
 pass_with_accepted_waivers. Exact active volume guardPASS. No image created.
- Finite persisted backfill deadline11Nov17:07:54UTC; live12Nov09:07:54UTC.
 Stop earlier on quota/health/resource/schema failure, never silently reset.
- Three stopped bootstrap containers removed after retaining their logs in
 retained/container-0.log..2.log; initial sources/registrations/counters and
 failed235259-byte part retained. No raw/SQLite/accepted part was removed.
- Shared endpoint/publication remains a separate R gate after actual candidate
 qualification; existing full-chain R is unchanged. No old input/partial/raw
 was deleted or images created during preparation. B0 remains
 pass_with_accepted_waivers.

## Isolated source blocker: optional Tardis free sample

The CSV lacks a proven unique message boundary when BOTH timestamps collide.
Actual witness ETH-USD-SWAP_ETH-USD-261127 at eventµs1793529470503000 /
localµs1793529470506903, first source row10166: bid prices5.8,5.7,5.8,5.7.
Do not merge/sort those duplicates into an invented snapshot or certify replay.
41,384preceding private numeric sample observations are NOT a released dataset.
Raw remains intact; free_sample_blocker in the ledger records this witness.
Only this optional archive qualification is blocked; native JSON WS preserves
real message boundaries and independent RFQ/candles continue.

## Owner-approved source-layout isolation — completed

Historical: safety review initially rejected moving SIX new pilot files while
packetR was active. No move was applied then and no workaround used. Bobby
subsequently explicitly approved this exact relocation, limited to launcher/
test/docs paths, without changing R pins, running workers or quotas.

Completed11Nov2026 at09:41UTC (16:41VN), using source moves only:

| Previous repository path | Current repository path |
| --- | --- |
| collectors/okx/liquidity.py | collectors/okx/liquidity_pilot/liquidity.py |
| collectors/okx/liquidity_ws.py | collectors/okx/liquidity_pilot/liquidity_ws.py |
| collectors/okx/liquidity_parquet.py | collectors/okx/liquidity_pilot/liquidity_parquet.py |
| collectors/okx/liquidity_samples.py | collectors/okx/liquidity_pilot/liquidity_samples.py |
| configs/okx_eth_liquidity_20261111.packet.json | configs/liquidity_pilot/eth_20261111.packet.json |
| tests/test_okx_liquidity.py | tests/liquidity_pilot/test_liquidity.py |

The four collector modules and packet config are byte-identical to their old
paths. The test changes ONLY ROOT depth, collector search path and packet path;
reversing those three replacements recovers its exact prior SHA-256. The pilot
launcher now resolves the new paths, hashes the new test path and invokes
tests.liquidity_pilot.test_liquidity. Flat filenames INSIDE the frozen worker
bundle stay unchanged; tools/okx_liquidity_worker.py was not edited.

Verification:

-25tiny stdlib tests PASS in2.962s, zero skips, including all3000existing
 public seed packages/1010ETH-containing packages. Command below uses saved
 fixtures and local socketpairs only, no provider request/new capture.
- Syntax parsing and git diff --check PASS; launcher source paths all exist.
- Active queue20261111-r-optimization-v3: all108repository pins exact before
 and after; queue config SHA-256 unchanged at
 8474aad4bba5a33292f45a27beb08236844495c683ec37c5df47e4f18dbf3051.
 Old-v1 queue remains historical; no authority/pin refresh was performed.
- R sources() inventory96->90, zero liquidity pilot files included. Its only
 extra unpinned files remain the TWO earlier selection helpers:
 collectors/okx/option_prefilter.py and tests/test_okx_option_prefilter.py.
 These are not part of this approval; no claim of zero total extras or R
 acceptance/publication follows from this source-layout check.
- Frozen source-sample-isolation-r3.zip SHA-256 stays
 02d4313262b08dbe53aba748c989209421ef95b54d86cf6b714ef0b8a037656a;
 registration unchanged. All five bundled modules match current source bytes.
 Historical registrations retain the paths that were true at freeze time.
- Same running container ad9698b0a199..., same PID/start09:18:44.696UTC,
 noOOM,1CPU/1GiB/no swap/128PIDs/restart=no. Existing converter controller
 and R waiter both active; no stop/restart/redeployment was invoked.
- No runtime files, checkpoint/ledger/quota, manifest, R/controller/reader
 source, image, consumer environment or other project changed by this step.
 No scratch output or duplicate data was created; no raw/evidence was deleted.

Repeat only the offline test, NOT the one-use acquisition launcher:

```bash
cd /home/bobby/historical_market_data
HMD_LIQUIDITY_FIXTURE_ROOT=/srv/primus/historical-market-data/state/okx_historical/phase_rfq_nitro_probe/20261111T075532Z \
  python3 -B -m unittest tests.liquidity_pilot.test_liquidity
```

This layout approval does not authorize another launch/resume or any packetR
change. B0 remains pass_with_accepted_waivers; pilot data stays private pending
its own source/coverage/reader acceptance and separately approved release.

## Current incident — RFQ cursor boundary, checked 11Nov09:51UTC

Pilot-r3 STOPPED_RETAINED at09:43:02UTC, container exited1 at09:43:03UTC,
noOOM. This is later than the successful source-layout verification above;
the relocation did not restart or change its frozen source. The separate
original options/delivery converter remains RUNNING49/60, currently processing
Oct29options; controller and conditional R waiter are active. Its sampled
CPU164.19% (one core=100%), RAM624.6MiB/4GiB, unchanged2CPU envelope.

Actual retained private data (UTC; observations, not released endpoints):

| Dataset | Retained rows | Observed range / status |
| --- | ---: | --- |
| ETH-containing RFQ packages | 31,143 | 2023-04-14T14:22:41.809Z..2026-11-11T09:24:36.199Z; source boundary blocked, NOT EOF |
| RFQ legs, complete mixed packages | 44,662 | Same event range; mixed-underlying legs preserved |
| Primary Nitro UTC daily | 930 | 2024-04-25..2026-11-10; empty-response EOF observed,930/930 buckets in range |
| Primary Nitro 1m | 60,623 | 2026-09-30T07:19Z..2026-11-11T09:41Z;60623/60623 buckets in range, older backfill interrupted |
| Native Nitro L5 | 1,724 | 2026-11-11T09:14:23.601Z..09:42:54.606Z; live observations only, two gap records |
| Optional free-sample L5 candidate | 41,384 | Nov1 preceding the already-recorded ambiguous boundary; replay remains SOURCE_QUALIFICATION_BLOCKED |

Exact failure witness: request1415, public RFQ endId567101343236902912,
HTTP200/code0,100rows:99strictly older and ONE newer ID567101343371124736.
The minimum returned ID566907913227493376 DOES advance, but the current
all-IDs-exclusive guard correctly refuses the page. Official
[OKX public RFQ contract](https://www.okx.com/docs-v5/en/#block-trading-rest-api-get-public-multi-leg-transactions-of-block-trades)
describes endId as exclusive; this is observed source behavior contrary to
that boundary, not proof of EOF or corrupt local Parquet. Do not silently
relax this source-quality condition or discard the offending observation.

The full failed response is retained at raw/f097808abff5d0d7dc344c70cbcb1288dfa3673df00b95648a59bfa80c83e78b.
Its SHA-256 and the three preceding response hashes match. Reproducing
history_rfq against ONLY that saved response in a temporary store produces
the exact exception; cursor/pages remain unchanged and no unqualified rows
commit. Temporary proof files removed; no provider request or runtime write.

Additional checks:

- All86registered parts: full SHA-256, file size and Parquet header/footer
 magic match;5413035bytes hashed. Exact typed readback is recorded in their
 existing writer receipts; this check did NOT repeat a full Arrow row scan.
-98,109rows already materialized;82,541pending validated rows remain durable
 in SQLite/raw, including ALL31,143RFQ package rows and43,887leg rows.
 Do not claim that RFQ is fully converted or reader-ready. Historical sparse
 per-day groups still need a bounded materialization drain after recovery.
- No additional RFQ financial revisions observed. Metadata retains80keys
 with multiple observation revisions; these are not silently deduplicated.
- Requests consumed1415: RFQ739/candles617/live59. Two RESERVED requests
 remain charged; never refund/reset them just because the process stopped.
 Received/reserved application bytes29146869; original deadlines remain
 11Nov17:07:54UTC history and12Nov09:07:54UTC live.
- Pilot state+logs399589376allocated bytes=381.08MiB. Registered Parquet
 alone5.16MiB is NOT a full raw-to-Parquet compression estimate while82,541
 rows are pending. No raw/partial/evidence deletion is eligible here.
- Real bound volume free1183.54GiB; local vda1free232.07GiB; active exact
 volume guardPASS. Discord monitorPASS09:51:08UTC, B0 remains
 pass_with_accepted_waivers. All108active-v3 R repository pins exact;
 queue SHA unchanged8474aad4... . No restart, R invocation or new image.

### Owner-approved one-use r4 recovery

Owner explicitly accepted this finite recovery after reviewing the incident.
Its approval supersedes ONLY the earlier lack of r4 authority, not another
source failure, quota, deadline, source qualification or publication gate.
Use a separately frozen r4: retain ALL source rows/offsets, label each overlap with
old/new cursor and exact raw hash, deduplicate only identical financial
revisions, advance ONLY when minimum venue ID is strictly older. Repeated/
non-advancing/missing-ID boundaries still stop RFQ history without inventing
EOF. Source-overlap coverage stays explicit, not a full-history certificate.
Isolate a known RFQ qualification block from independent candle/live groups;
global health/mount/quota/schema failure still stops the entire packet.

Matching synthetic+retained-page regression must pass before ONE reviewed
resume; prove exact exited-r3/source/ledger/86part identities, retain result/
logs/frozen sources and every charged reservation, resume existing cursors
and bounded-drain pending rows to exact-readback Parquet. Same original
1CPU/1GiB/4GiB output/26000requests/2GiB bytes/start/deadlines; no reset,
new dates beyond the existing scope, R pin/source/manifest edit, image build,
raw deletion, consumer install or shared endpoint publication. If original
deadline/guards no longer permit it, stop rather than create another budget.
This is a one-use owner-approved recovery, NOT a generic retry. No source
boundary exception certifies complete history or changes executable capability.

Preparation evidence:37tiny stdlib tests PASS in0.449s, all3000seed packages
and actual request1415 checked, zero skips; malformed/nonprogress boundaries,
anomaly+cursor commit, no-reset accounting, changed resources/mounts/OOM and
expired deadline refusal tested. AST/git diff --check PASS. Read-only r4
preflightPASS with exact container ad9698b0.../source02d43132.../ledger
f8de3b9199abab57f88414df0b734d27378b587920fb0dc3a65772ec6b7f281b,
86parts and108R repository pins; no provider call or runtime write by preflight.

```bash
cd /home/bobby/historical_market_data
python3 -I -B tools/run_okx_liquidity_20261111.py --check-rfq-overlap
# ONE-USE already owner-approved recovery; never repeat after registration:
PRIMUS_HMD_ETH_LIQUIDITY_20261111_APPROVED=approved \
PRIMUS_HMD_RFQ_OVERLAP_R4_20261111_APPROVED=approved \
  python3 -I -B tools/run_okx_liquidity_20261111.py --resume-rfq-overlap-approved
```

Launcher proves exact exited-r3/resources/mounts/source/ledger/result and all
86part hashes, retains result/progress/container log under retained/rfq-r3,
then exclusively registers new source-rfq-overlap-r4.zip and matching launch
receipt. The worker uses installed numeric-codec plus actual tiny watermark
writer acceptance BEFORE network, replays saved response1415 once, and records
recovery-rfq-overlap-r4.json. No budget/start/reservation rewrite or redownload.
Fixed sparse-day drain is bounded8parts/loop,≤4096rows/4MiB source/16MiB Arrow
per part, same1CPU/1GiB; new live rows are not each forced into tiny files.
Runtime outcome is distinct from preflight and must be observed after launch.

### Executed r4 — launched 11Nov10:06:16UTC

- Container2e0d3cc582073ee41de928f626c237836f39646d53df0fe30c1f4965d3e03114,
  name primus-hmd-eth-liquidity-20261111-v1-r4. Frozen ZIP SHA-256
  436194e13af808a220d3be6ff5b60d21235ec0ed2183c7d7d9297db1e50d9581,
  matches its new exclusive registration; old source02d43132... untouched.
- Exact original1CPU/1GiB/swap0/128PIDs/read-only root/cap-dropALL/profile
  inspected. Existing image3ebae593... reused, no build/pull/dependency install.
  Sample CPU38.39%, RAM108.8MiB; noOOM. Small audit processes share this
  same container cgroup, not additional multiplied resource envelopes.
- Installed Arrow20.0.0/DuckDB1.5.5 signed/nested codec and actual temporary
  watermark writer acceptancePASS before network; smoke temporary tree removed.
- recovery-rfq-overlap-r4.json proves saved request1415 adopted with anomaly:
  cursor567101343236902912->566907913227493376, pages766->767,
  requests still1415 and charged bytes29146869 at replay. No redownload/reset.
  Original started1794388074.7068925 and both absolute deadlines retained.
  The saved-page receipt labels filesystem-mtime reception basis explicitly,
  never treats replay time as historical public availability.
- Retained r3 result/progress SHA-256 remains12a89a87571febc5c7244d191f8b8cd6f26cbe3cd2bce06d0691f2e3483f99fa
  under retained/rfq-r3; bounded container log131078bytes preserved there.
  Original ledger hash is the BEFORE identity only; authorized new commits
  legitimately change the active DB, never rewrite its historical hash.
- At10:11:56UTC RFQ retained36537ETH packages/54031complete legs, earliest
  2022-06-10T02:16:29.196Z, latest2026-11-11T09:24:36.199Z. History group
  FINISHED after exact public request1622/endId455314300182487040 returned
  HTTP200/code0/empty data. State SOURCE_EOF_OBSERVED with raw hash65e82d16...;
  coverage_quality still SOURCE_CURSOR_OVERLAP_OBSERVED_NOT_CERTIFIED_COMPLETE.
  EOF is actual API exhaustion at this observation, NOT a venue-wide coverage
  certificate or firm quote history. One source overlap anomaly remains.
- Native WS connection3 has22ETH spreads/44channels ACKed. The interruption
  between old durable snapshot09:42:54.606UTC and r4 reconnect after10:06UTC
  is missing capture, not repaired historical book. Optional Tardis replay
  blocker unchanged; no rows were sorted/merged into a fake snapshot.
- Sparse-day drain uses a fixed initial watermark180814 (old180650 rows +
  adopted page/anomaly); new captures do not each force a tiny file. At
  10:11:56UTC old pending2263, initial watermark pending2264; drain still
  running at that observation. New captured pending rows are separate from
  the original82541-row backlog; do not confuse them or claim completion yet.
- Bounded actual read check10:09:06UTC: selected RFQ package232rows,
  RFQ leg405rows, candle1122rows and native L5 536rows each match exact
  registered schema/SHA/size and SQLite->typed Arrow equality. Anomaly part
  not materialized yet at that sample. One explicit-leg/day DuckDB query
  returned2rows via fetchmany16 with Decimal values,1thread/64MB,0.048335s.
  This is a small-part query, NOT a full-history performance benchmark.
- R active-v3 queue SHA8474aad4.../all108repository pins exact; controller/
  waiter remain active. No R invocation, shared manifest/endpoint/ACL/venv
  change, raw/partial deletion, new image or Git operation by this recovery.

Operator commands now refer to r4, not the exited retained r3:

```bash
sudo -n docker logs --tail 30 primus-hmd-eth-liquidity-20261111-v1-r4
tail -f /srv/primus/historical-market-data/logs/okx_liquidity/20261111-v1/progress.jsonl
```

Do not repeat either start/resume command: r4 registration is one-use. The
above observations record launch/partial drain; subsequent acceptance follows.

### Backlog acceptance — 11Nov10:17UTC

The approved one-use overlap recovery and old backlog materialization are
COMPLETE. This does not terminate the already-approved finite candle/live
worker, certify venue-wide history, qualify the optional sample, or publish a
shared endpoint.

- Original82541pending rows ->0; fixed initial replay watermark180814 also
  has0pending rows. At the audit transaction snapshot ALL RFQ package/leg/
  anomaly rows are materialized. The separate2239new candle/156new L5 rows
  pending then are ordinary incremental capture, not lost old backlog.
- Read-only audit completed2026-11-11T10:17:39.532388Z in6.834s inside the
  SAME1CPU/1GiB container cgroup, no network/runtime writes. Bounds were
  6000parts/256MiB/90s. Actual3751registered parts,87064624bytes (83.03MiB)
  fully rehashed; size/exact registered Arrow schema/footer row countPASS.
  Footer243704rows equals SQLite materialized243704rows in the snapshot;
  failures=[] and original86part receipts/bytes unchanged.
- Exact SQLite-payload ->typed Arrow ->Parquet equality samplesPASS:
  RFQ packages232rows, complete legs405, overlap anomaly1, candles1440,
  native L5 714. This is a full-part identity/schema/footer audit plus exact
  selected-part row checks, NOT a new all-row scan or perfect coverage claim.
- Actual DuckDB explicit-instrument/day half-open range:108rows in7chunks,
  fetchmany maximum16, Decimal values retained,1thread/64MB,0.003713s.
  This is a small-part query smoke, NOT a full-history performance benchmark.
- RFQ remains36537ETH-containing packages/54031complete legs, observed
  2022-06-10T02:16:29.196Z..2026-11-11T09:24:36.199Z. HTTP200/code0/empty
  request1622 proves observed public source EOF;878pages/1overlap page.
  EOF raw SHA-256:
  65e82d16a0d4bf82a71bf3dc0e533a117944d81a51ed80be42f25a7791131793.
  SOURCE_CURSOR_OVERLAP_OBSERVED_NOT_CERTIFIED_COMPLETE remains explicit;
  these are execution prints, not historical firm RFQ quotes.
- At10:17:33UTC confirmed candles111388rows:930UTCdaily bars from
  25Apr2024..10Nov2026 plus110458one-minute bars. The1m history cursor
  reached2026-08-26T17:19:00Z and was still older-backfilling; no missing
  buckets observed within returned segments, not an all-history audit.
  Native L5 2594observations span09:14:23.601..10:17:30.606UTC on11Nov;
  reconnect/missing-capture intervals remain explicit, not repaired history.
  Optional free Tardis replay remains SOURCE_QUALIFICATION_BLOCKED.
- Actual latest inspected workerRUNNING/noOOM; sampled CPU2.39%,
  RAM402.9MiB/1GiB. Packet elapsed start unchanged1794388074.7068925;
  history deadline2026-11-11T17:07:54.706Z and live deadline
  2026-11-12T09:07:54.706Z unchanged. At10:17:33UTC charged response bytes
  35872256; allocated private state+logs668925952bytes (637.94MiB).
  Physical filesystem free: volume1269977849856bytes (1182.76GiB),
  local vda1248879337472bytes (231.79GiB). These are snapshots on a shared
  host, not cleanup savings or a final raw-to-Parquet compression ratio.
- Fresh monitor10:17:08UTC PASS, B0pass_with_accepted_waivers unchanged.
  Separate FULL30 attempt28 is50/60at a clean CHECKPOINT_LEASE_YIELD
  (10:08:49UTC); controller and R waiter active, no recovery mutation here.
  All108active-v3 repository pins/queue hash unchanged; conditional R still
  requires60/60plus its acceptance gates. No R/manifest/ACL/venv change,
  image build/pull, raw/partial deletion, Git operation or future retry.

Continue observing the EXISTING r4 worker only; no second launch is needed
or authorized. New financial observations retain their original provenance
and cursor accounting, then become private numeric Parquet through the same
bounded writer. Any later stop must be diagnosed against its retained evidence.

## Earlier handoff sample — 11Nov2026 09:35:11UTC (16:35VN)

- Worker-r3RUNNING/noOOM;968new packet attempts consumed (RFQ505,
 candles420, live43), all prior charges/deadlines retained.
- RFQ22454ETH packages now reaches13May2025T14:01:17.990Z; still older
 paginating, NOT sourceEOF. Latest retained execution11Nov08:06:16.810Z.
- Combined confirmed candles41845rows; daily floor25Apr2024,1m currently
 reaches13Oct2026T23:39Z and still backfills; observed missing buckets0 so
 far, not a full-history continuity certificate.
- Native1240snapshot observations,22spreads/44WS channels still subscribed.
 The earlier reconnect gap and optional Tardis blocker remain explicit.
-65verified numeric parts/80943rows materialized across private datasets;
 total private state+logs293.91MiB allocated. No image build/new BTC or shared
 endpoint publication. Three failed bootstrap containers removed, evidence kept.
- Original converterRUNNING48/60; fresh Discord monitorPASS09:34:29UTC.
108active-v3 repository source pins exact; frozen pilot ZIP/modules unchanged.
 Source-inventory isolation was still pending at THIS historical sample;
 the subsequent approved completion is recorded above.
