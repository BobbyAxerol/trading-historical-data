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
