# OKX venue — native-volume proof và audit70 daily,13Nov2026

## 1. Authority / current state

Bobby approved completing source volume and audit70 BEFORE acceptance,
reader/matrix publication and incremental. This approves that order, not a
reset of the spent one-use R2/V03 grants. Source changes below are additive;
frozen N/B2/A1, original receipts, manifest and consumer environments stay put.

Separate explicit reply: **Duyệt probe nguồn mới trong giới hạn trên**.
ONE source proof:24publicGET/120s,1CPU/512MiB,8MiB response/16MiB ALL output.
No V03 backfill restart, manifest/endpoint mutation, raw deletion or old quota.

## 2. Twelve-field source-proof card — OWNER_APPROVED

1. **Status/action:** explicit separate approval above; ONE new private namespace
   `phase_venue_compat/20261113-source-proof-v1`; no consumed launcher reuse.
2. **Objective:** prove whether native REST has base/quote volumes missing from
   the retained archive, and reproduce selected daily lifecycle conflicts.
3. **Scope:**5coreUSDTswap, BTC/ETHspot and4already-quarantined delivery IDs.
   Only public instruments/history-candles; no archive download/orderbook.
4. **Inputs:** exact retained R2coverage70 and V03cache/ZIP hash;3CSV sample
   rows only, not a new CRC/full-file acceptance claim; evidence remains intact.
5. **Guide:** [venue guide V03–V05](OKX_OHLCV_METRICS_UNIVERSE_V1_20261113.md#v03),
   [consumer contract](OKX_VENUE_CONSUMER_CONTRACT_20261113.md), unified§§8/9/22/26.
6. **Deliverables:** `venue_source_audit`, offline inspector, new finite source
   probe, exact source comparisons and resource/coverage evidence; no release.
7. **Order:** stdlib fixtures→offline70audit→exact24plan/preflight→ONEprobe→
   report native availability/differences→derive an explicit recovery packet.
8. **Tests:** request/raw/source/pending/cursor/count pins, every-row OHLC/
   expiry/precision, missing volume, float-export artefacts, exact joins only,
   no acceptance from quarantine integrity or optimistic REST request counts.
9. **Resources:** approved1CPU/512MiB/120s/24GET<=1rps/8MiBresponse/16MiBoutput;
   voluntarily lower CPU30s; per-request2MiB including unknown failed cost.
   No automatic retry/redirect/auth/proxy; affinity1CPU/RLIMIT_AS/CPU/alarm.
   Offline metadata audit separately <=30CPU-s/60s,16MiB logical/64MiB actual
   reads; no full165MBdatabase hash, Parquet scan or write/recovery of journal.
10. **Exit:** explicit sample-only availability/identity/time/units/source
    hashes; empty≠EOF. Any reproduction of listing conflict remains unaccepted.
11. **Stop:** cap/time/network/identity/schema/precision/source failure retains
    raw/reservations. No second probe, guessed volumes/lifecycle overrides,
    loosened listing guard or silent float-price tolerance/hybrid candle join.
12. **Next:** source-qualified recovery with measured caps; writer clean stop
    then full acceptance/benchmark; only PASS permits separately budgeted V04
    publication, then V05 commissioning/day/growth/schedule gates.

## 3. Offline facts —21:07VN13Nov2026

- R2 actually finished18:10:57VN, exit0/noOOM/restart0, private, not published.
  669,237captured rows/3,267pages:639,052daily,28,760metrics,1,425funding.
  Current registry is not historical complete-universe proof.
- `tools.inspect_okx_venue_quarantine`: all70 evidence/source/pending/cursor
  integrity PASS.66SPOT and4FUTURES;16,843raw rows inspected,15,240pre-listing
  conflicts.65spot share `listTime=1611907686000`, one has1611285056000.
  This clustering suggests metadata needs investigation; it does NOT prove
  a migration or authorize treating listTime as wrong for every instrument.
- Actual initial audit:2,682,798logical input bytes,2,929,753process rchar,
  1.458CPU-s,25,544KiB peakRSS. Source-only diagnostic, not full Parquet audit.
  No new GET/cursor/source write. Four delivery conflicts remain a distinct
  lifecycle/identity concern, never silently relabelled continuous futures.
- V03 actually stopped18:11:20VN, exit1/noOOM/restart0,0converted files;
  16GET/3,036,747responses charged,710,333B retained ZIP. First CSV July2023
  `BTC-USDT-SWAP` has literal `None` for both `vol_ccy` and `vol_quote`.
  Some archive prices include long binary-export decimals, e.g.
  `30066.400000000001455192`; never round canonical source to mask a mismatch.
- Missing fields cannot be replaced by zero/currentctVal/close×volume.
  New helper compares WHOLE native REST bars and records exact CSV differences;
  it does not splice volumes into a different-price archive candle.
- One31day minute series needs at least149REST pages at300rows/page; three
  years for5IDs needs tens of thousands, not the remaining584GET of spent V03.
  These are optimistic request lower bounds, not continuity/retention proofs.

## 4. Official source policy

[OKX native API specification](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-get-candlesticks-history)
defines native contract/base/quote fields, confirmed candles, pagination and
recent-years history. REST availability must still be tested at the actual
target timestamps, not inferred from documentation or a current sample.

[OKX instrument metadata](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-instruments)
defines listTime/continuous-trading timing. Current metadata and historical
candles that disagree need versioned evidence, not a global listing bypass.
[2017 USDT support announcement](https://www.okx.com/help/okx-announces-support-for-tether-usdt)
establishes venue-level USDT support before2021, but does NOT establish the
exact listing date of each of the66pairs. It is not a per-ID PIT certificate.

## 5. Not yet complete

V03 native-volume recovery/full1m, daily lifecycle resolution, full mixed-profile
acceptance/benchmark, installed reader/wheel/public matrix and updater are NOT
claimed complete. Old manifests/consumer environments and allraw remain.
This document records source qualification, not new numerical authority for
capture, public CAS or a permanent scheduler.

## 6. Actual source proof and implementation —21:27VN13Nov2026

ONE approved probe is now **CONSUMED/PASS**,21:14:56–21:15:20VN.
24GET,23.499s,0.480CPU-s,35,672KiB peakRSS,2,243,220response bytes;
no unknown reservations, retry, backfill restart, manifest write or deletion.
Private root `phase_venue_compat/20261113-source-proof-v1`.
Result SHA `21adc016d0a6e97031c720bbf4695b36cee3fe49c0660f35f8e27e2217830ade`.
Offline70 audit artifact SHA
`be6561cc85fbcd1bb3132015db5518f770e973cb9dbc217c698c17be01656d36`.
Raw probe+metadata2,294,593B;70audit68,769B. These are retained, not pruned.

| Observation | Exact evidence / limitation |
| --- | --- |
| Core5 native1m,30Jun2023 16:00UTC |3bars/ID; all5 have native contract/base/quote quantities |
| Core5 native1m,10Nov2026 00:00UTC |3bars/ID; all5 native quantities present |
| BTC native1m,01Jan2020 00:00UTC |3bars with native quantities; not earliest/continuity proof |
| BTC/ETHspot pre-listTime daily |6bars reproduce the metadata/history contradiction |
| Four delivery IDs before listTime |12bars reproduce the contradiction; remain quarantined |
| Same4delivery after listTime |12bars pass structural/native-unit checks; NOT whole-series release |

BTC first native bar:contracts22959,base229.59BTC,quote6,897,061.685USDT.
Native open30066.4 differs exactly from CSV30066.400000000001455192.
Preserve WHOLE native bars; the comparison is NOT a tolerance-based CSV repair.

Added `NativeMinuteJournal/MinuteRequest` reusing existing VenueJournal's raw
fsync→exactParquet/readback→SQLite FULL cursor/dedupe/revision flow. Only request
factory is extensible; old daily/metrics/funding default remains `Request`.
No provider fallback in consumer reader, new capture authority or auto launcher.
Fixtures cover exact units, crash adoption without GET, empty≠EOF, missing
volume/listing refusal, overlap dedupe/revision and profile isolation.

Full normal-slot venue regression: **189PASS/0skip/3.122s**. Actual retained
source audit:24response hashes and33native1m barsPASS; in-memory Arrow23,357B
→Zstd6Parquet18,289B→exact readbackPASS. No runtime candidate/publication
written by that codec measurement; tiny sample is not a full-history forecast.
All171N02 waiter source pins remain byte-identical; no B2/controller hotpatch.

Captured R2 rows outside whole-series quarantine:500,452daily+28,760metrics+
1,425funding. Another138,600committeddaily rows belong to the66blocked spot
series and are NOT counted as accepted. The4blockeddelivery have no committed
rows. Never report all639,052daily rows as releasable just because they exist.

## 7. V03-R next execution card — PROPOSED, NOT OWNER APPROVED

The general completion request and consumed source probe do not authorize a
second V03 worker. This card explicitly changes source transport and GET count;
no execution or acceptance clock starts until a separate reply approves it.

1. **Status/action:** proposal for ONE new frozen native-REST worker/generation;
   normal-slot matching host/existing-image tests and immutable registration.
2. **Objective:** first measurable, queryable core5 candidate before scheduling
   many-year REST history; keep the full historical backlog, not declare it done.
3. **Scope:** BTC/ETH/SOL/BNB/DOGE USDTswap1m, half-open UTC05Oct2026–12Nov2026
   (38days,273,600expected slots). No spot/delivery/orderbook expansion in this
   first replacement slice. Original357archive tasks/raw remain unchanged.
4. **Inputs:** spent V03result SHA
   `b1343f82fcaa3d9bed04d8a41e48c4543ffbd4b542e50ebcffb086e6e70562a6`,
   approved source-proof result§6, native metadata/units and exact new windows.
5. **Guide:** §§2–6; venueV03→V04; reuse native journal, manifest/snapshot/ACL
   patterns. Old archive fields are not converted, rounded or patched in place.
6. **Deliverables:** native source envelopes, private exact Parquet, per-ID
   coverage/gaps/duplicates/revisions/source hashes and durable resume cursors.
7. **Order:** FIRST let B2→N02 coordinator/worker settle (including terminal
   waiter); do not race A1 for writer leases. Then matching tests, fresh health/
   mount/floors/pins, five exclusive leases and ONE finite capture. Stop on any
   hard failure; no consumed launcher restart, retry or invented checkpoint.
8. **Tests:** full venue regressions+frozen image; reuse complete/pending raw
   before GET, strict older cursor/native volumes, every-row-group readback,
   gap/revision/expiry/provenance. Clean writer exit required for acceptance.
9. **Resources proposed:**2CPU/2GiB/noSwap/128PIDs/restart=no;ONE45min from
   activation, hard08:00VN14Nov (latest admission07:15). Increase cumulative
   V03GET600→1000<=1rps; retain16oldGET/3,036,747old responseB, max984newGET.
   SAME cumulative7200CPU-s/4GiBresponse/12GiB ALLoutput/16GiBread+decode.
   Debit at least241oldCPU+120newprepCPU=361,6839runtimeCPU remaining;
   retain1,091,232,983oldreadB plus64MiBnewprep debit,4,579,328oldoutputB,
   charge greater actual. New independent probe costs stay in its own ledger,
   never reset/borrow N/R2. Fresh305GiBvolume/105GiBlocal/100kinode and RAM
   floors. No image build/pull, prune or consumer environment change.
10. **Exit:** exact observed coverage, quality and actual terminal receipt;
    at least915pages of up to300rows are needed optimistically (about15min request
    start spacing alone), not an ETA or a promise of full venue history.
11. **Stop:** unknown failed reservations, cap/health/lock/source/precision/
    lifecycle/conflicting revision failure; keep all raw/pending/failed output.
    No auto retry, source-qualified-empty-as-EOF, schedule or publication.
12. **Next:** full bounded offline V04acceptance/benchmark with its OWN numerical
    card after final sizes/clean exit. Audit70 remains evidence, not permission
    to release contradicted series. PASS then exact reader/matrix publication;
    permanent incremental remains a separate commissioning/day/growth gate.

Long-history implication: evenJuly2023–Nov2026core5 is roughly30,000REST pages
at300bars/page, before earlier-than-archive years/spot/delivery. At1GET/s the
start spacing alone is about8hours. Measure the first slice's actual rows,
CPU/SQLite read amplification/disk before promising that longer run fits.
