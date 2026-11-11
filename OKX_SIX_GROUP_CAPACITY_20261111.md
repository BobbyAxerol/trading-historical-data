# H09 capacity — actual six-group 30-day measurement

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
