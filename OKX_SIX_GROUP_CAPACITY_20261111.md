# H09 capacity — actual six-group 30-day measurement

## Latest actual stat —14November2026 12:50:44UTC

[Machine-readable measurement](OKX_H09_CAPACITY_INVENTORY_20261114.json)
reuses the existing six-group measurement script below. One read-only stdlib
process,30s wall/20CPU-s/256MiB address-space limits; command exit0 in0.470s.
It stats180raw and180Parquet candidate files, checks declared lengths and
unique device/inode identities. No raw/Parquet payload hash, codec/query test,
new API request, database open, runtime write, raw deletion or fetch authority.
The original11November measurement is retained below, not overwritten.

- The30-day physical file totals remain31,063,854,968raw bytes plus
  38,295,054,125Parquet bytes across ALL SIX full-chain groups.
- Current volume available1,163,766,743,040bytes(1083.84GiB); unchanged
  305GiB reserve leaves836,275,486,720bytes(778.84GiB) for planning. Active
  DR1 temporary allocations and V06 capture make this a time-specific reading,
  not a promise of the same free space at the next batch admission.
-2025-01-01 through2026-11-13 leaves652days outside the accepted30-day sample.
  Same-mean remaining raw+Parquet projection1,507,400,290,955bytes(1403.88GiB)
  DOES NOT fit. Available planning space corresponds to about361such days.
- A hypothetical Parquet-only projection is832,279,176,317bytes(775.12GiB),
  leaving just3.72GiB above the already reserved floor. That is NOT a safe
  full-history fit: source activity/universe can change and ingestion still
  needs raw, partials, conversion/temp, metadata and accepted revision costs.
  Raw retirement is not approved or assumed by this measurement.
- A finite7-day/six-group pilot has a2x observed combined-mean planning
  allowance of30.15GiB; it fits the CURRENT space envelope only. It remains
  conditional on completed acceptance/publication/operations, actual dated
  source/reference qualification and a frozen finite batch/counter packet.
  Do not turn this estimate into42download starts or an unbounded loop.

Full-chain existing30days remain preserved; no ATM duplicate lake or silent
downsampling. Before larger backfill, compare early causal ATM selection and
eligible rolling raw retirement on a bounded sample with reader equivalence;
until those gates pass, retain full-chain/raw costs in the forecast. BTC and
pre2025 books remain deferred. Payload/query/RAM acceptance is still separate
from this stat-only capacity evidence; no consumer capability was promoted.

## Original measurement —11November2026

Measured19:47:43Asia/Saigon11November2026, using inventory + accepted part
receipts + actual file stat.180raw inputs and180canonical candidate Parquet
parts; unique device/inode checks prevent counting public hardlinks twice.
No new market requests, payload scans, pruning or runtime writes.

| ETH scope | Raw compressed GB | Parquet GB | Days |
| --- | ---: | ---: | ---: |
| BETH-ETH |0.001164|0.000961|30|
| ETH-USDT spot |3.281372|3.199122|30|
| ETH-USD-SWAP |2.826557|2.993209|30|
| ETH-USDT-SWAP |11.853885|12.724993|30|
| ETH-USD delivery chain |2.041418|2.607879|30|
| ETH-USD option chain |11.059459|16.768890|30|
| **All six** |**31.063855**|**38.295054**|**30**|

GB are decimal, GiB are binary. Observed Parquet/raw-gzip ratio1.232785;
do not assume typed random-access full native replay must be smaller than
the already compressed archive. Public hardlinks add no second payload copy.

## Existing volume and 2025 horizon

- Actual available1,262,831,996,928bytes (~1176.1GiB), not just symlink size.
- Reserve327,491,256,320bytes (305GiB:200GiB CI allowance+105GiB safety).
- HMD usable935,340,740,608bytes (~871.1GiB); CI allowance is not a hard quota.
-2025-01-01..2026-11-10 has649days outside the accepted30day sample.
- At the observed mean, those649days need **1,500,464,400,045bytes** if
  keeping both raw and Parquet, or **828,449,670,904bytes** for Parquet only.
- Current usable capacity is about404additional full-six days at this mean,
  not all649. Growth, expiry universe and market activity can differ materially.
- A30day batch budget at **2x observed combined mean** is138,717,818,186bytes
  (~129.2GiB). This is a conservative planning allowance, not a guaranteed cap.

## Execution decision

Owner approved H09 after R/L/reference/operations work. Keep that dependency
order. Start only finite, date/product-count/request/output/accounting-pinned
ETH batches; recompute capacity and reserve before each batch. No unlimited
2025 backfill loop, BTC or pre2025 expansion. Selectivity/retention decisions
must use actual measured qualification and reader equivalence, not assumptions.

Full-chain current30days remains preserved. Raw retirement is NOT assumed in
these estimates: only a separately eligible exact allowlist after source/reader/
release/reference/receipt gates can reclaim it. Source samples and raw needed
by unresolved qualification stay intact. Never delete raw merely to make an
estimate fit or silently downsample replay to candles.

Read-only reproducible measurement:

```bash
cd /home/bobby/historical_market_data
python3 -B tools/liquidity_pilot/okx_capacity_six_groups.py
```

This report covers H09 capacity only, not completion of R/L/H06/H07/H10 or
permission to claim missing capabilities. B0 remains pass_with_accepted_waivers.
