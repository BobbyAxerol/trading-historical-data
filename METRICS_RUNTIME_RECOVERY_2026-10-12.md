# BTC/ETH metrics: native REST recovery and runtime prevention

Scope: BTCUSDT and ETHUSDT USD-M metrics 5m only. No Spot, orderbook, VN,
Deribit, adjusted/proxy metrics, old-VPS import, dependency update or Git push.
Consumer import/schema/manifest contract remain unchanged.

## Historical recovery limit

The remaining 634 BTC / 140 ETH internal missing buckets all predate REST
retention. The latest hole in either symbol is August 29, 2025, 06:20–06:30
UTC. The previous native archive repair checked affected days and their
boundary archives, with retained URL/status/checksum proofs at
`state/maintenance/native_gap_binance_progress.json`.
Read-only S3 listing additionally checked
`data/futures/um/monthly/metrics/BTCUSDT/` and the corresponding ETHUSDT
prefix on October 12: both returned HTTP 200, `KeyCount=0` and
`IsTruncated=false`. There is no monthly metrics archive in either prefix
to use as an alternative to the checked daily archives.

| UTC year | BTC missing 5m buckets | ETH missing 5m buckets |
| --- | ---: | ---: |
| 2020 | 33 | 0 |
| 2021 | 468 | 7 |
| 2023 | 3 | 3 |
| 2024 | 127 | 127 |
| 2025 | 3 | 3 |

[Official Binance documentation](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data#open-interest-statistics)
limits OI statistics to the latest month and ratios to the latest 30 days.
The approved recovery is conservatively capped at 29 days. A re-request
cannot produce unavailable 2020–2025 source records. Exact historical repair
requires another independently verified native metrics source; price candles
cannot reconstruct historical OI or participant ratios. Do not forward-fill,
interpolate, insert zeros, or claim that these gaps have been filled.

## Code changes

- Save a new native row when both OI/OI-value exist, even if an optional ratio
  is still pending. Later native responses fill same-timestamp null cells.
  Preserve every previously valid cell. Monthly reads/merge/atomic Zstd
  Parquet writes use the existing exact dataset/symbol flock; unchanged
  partitions are not rewritten.
- Bound both REST pagination endpoints to 500 5m buckets. Continue across an
  empty page; reject malformed schemas, foreign symbols and out-of-window
  observations. Taker selection bounds are moved forward one period because
  the API selects by period end and labels its returned values by period
  start. Returned timestamps/values are never shifted. Boundary responses
  are clipped to the overall native request, not copied to adjacent buckets.
- Empty OI/REST responses are failures, not confirmed source absence. Keep
  error heartbeats observable. Optional endpoint failures/availability and
  normalized response checksums are retained in per-symbol manifest evidence.
- Run each existing tail every **300 seconds**, with **24-hour overlap** and
  a **29-day recovery horizon**. Every six hours, project recent partitions
  and restart from the earliest unresolved recent timestamp, even if later
  timestamps have already been saved. This catches internal holes that a
  latest-timestamp-only cursor would skip. Requests stay inside retention.
- Live REST-only cycles no longer read/normalize every historical partition
  or discover unrelated quarterly contracts. Only recent month projections
  and affected monthly writes are needed. Limits remain 0.5 CPU/512 MiB per
  tail, and one CPU/1536 MiB for the recovery one-shot.
- BTC and ETH have separate heartbeat/symbol-state files. A healthy BTC tail
  must not mask an ETH failure (or vice versa). The monitor registry cutover
  requires successful first cycles and preserves all unrelated active jobs.

## Exact runtime procedure

Reuse the existing verified maintenance image/dependency layer; do not make a
new tag per command, reinstall packages, or run a bare Compose `up`.

```bash
cd /home/bobby/historical_market_data
tools/run_data_health_maintenance.sh maintenance-native-gap-metrics-rest
# Wait for exit zero, then inspect native_gap_metrics_rest.json.
tools/run_data_health_maintenance.sh b0-discord-monitor
tools/run_data_health_maintenance.sh binance-futures-metrics-5m
tools/run_data_health_maintenance.sh binance-futures-metrics-5m-ethusdt
# Only after both first-cycle heartbeats are healthy:
tools/run_data_health_maintenance.sh metrics-symbol-monitoring
# After the next 60-second monitor cycle, repeat to record checked evidence:
tools/run_data_health_maintenance.sh metrics-symbol-monitoring
```

The monitor uses the updated reviewed policy. Registry cutover removes only
the superseded shared `crypto_binance_futures_metrics_5m` name and adds
`crypto_binance_futures_metrics_5m_BTCUSDT` and
`crypto_binance_futures_metrics_5m_ETHUSDT`. The old shared heartbeat file is
retained as historical evidence, not used as a current per-service signal.
The first registry change leaves bootstrap monitoring draft intentionally.
The second, idempotent call requires a monitor observation after cutover and
records monitoring evidence only after real operational checks pass.

Host evidence:

- `state/maintenance/native_gap_metrics_rest.json`: measured before/after,
  recent-window audit and explicit counts outside REST retention.
- `state/audits/crypto_binance_futures_metrics_5m_SYMBOL_recent.json`:
  recent internal gaps, pending tail, nullable values and latest timestamp.
- `state/manifests/crypto_binance_futures_metrics_5m.json`: per-symbol
  reconciliation cursor, last native endpoint request/checksum proofs.
- `state/heartbeats/crypto_binance_futures_metrics_5m_SYMBOL.json`:
  independent health/RSS/freshness.
- `logs/crypto_binance_futures_metrics_5m.log`: interleaved log lines identify
  the symbol. `logs/native_gap_metrics_rest.log` covers the one-shot.

## Acceptance

Final implementation passes 48 focused tests on the host (2.569 s) and in
the isolated runtime image (2.234 s). Tests cover same-timestamp coalescing,
partial optional ratios, OI guard, duplicates/infinities, bounded/empty-page
pagination, taker query/label semantics, adaptive older-gap recovery,
HTTP/schema/empty-response handling, and B0 monitoring.
Four additional offline registry tests pass (0.010 s): preserve unrelated
services, idempotent evidence promotion, refuse a pre-cutover monitor cycle,
and refuse an unhealthy symbol. The host-only helper was finalized after
collector deployment; it is executed from the checkout by the approved
runner, not as collector code inside the image.
The final combined host suite passes **52 tests in 2.459 s**; `bash -n` and
`git diff --check` also pass.

The first real recovery attempt stopped **before writing any partition** on
the taker boundary validator. Read-only probes established its period-label
semantics, the request bounds were corrected and regression-tested, and the
approved recovery was rerun successfully, exiting zero without OOM.
Historical 634/140 holes did not vanish: a new native history source is
required for exact repair.

## Applied runtime results — October 12, 2026

The native recovery ended at 18:08 Asia/Saigon (11:08 UTC), adding **34 BTC
and 65 ETH rows**. These are recent-tail updates, **not recovery of the old
634/140 missing buckets**. Both 29-day windows had 8,353 rows, zero internal
missing buckets and zero nullable values across all six metrics at the
recovery cutoff, October 12 11:00 UTC.

| Symbol | Historical first timestamp, UTC | Rows after recovery | Historical missing buckets |
| --- | --- | ---: | ---: |
| BTCUSDT | 2020-09-01 00:00 | 642,315 | 634 |
| ETHUSDT | 2021-12-01 00:00 | 511,481 | 140 |

The existing BTC/ETH tails and Discord monitor were then recreated with the
same verified image, `primus-historical-market-data:maintenance-20261012`,
ID `sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45`.
No other collector was restarted. Both first cycles passed with empty
failure lists, each added one more native row to **11:05 UTC**, and peak RSS
was 140.26 MiB (BTC) / 140.34 MiB (ETH), below their 512 MiB limits.
Independent heartbeats are active; the old shared entry is inactive, with
all other registry entries preserved.

Installed-wheel smoke through Bobby's existing `data_loader` endpoint
returned 134 rows per symbol for October 12 through 11:05 UTC, with no
duplicate keys and no null OI/ratio cells. Schema/import/wheel are unchanged.
All 11 reader contracts pass, all four Deribit manifest entries are unchanged,
and strict B0 plus operational monitoring are `pass_with_accepted_waivers`,
with no blocked check. Historical ratio nulls remain documented native-source
availability; recent completeness must not be mistaken for full-history
completeness.

Both automatically scheduled second cycles also passed (18:18:18 BTC /
18:18:50 ETH, Asia/Saigon). Each added one native row through **11:10 UTC**,
without failures, internal recent gaps or recent null metrics. The full
storage snapshot now has **642,317 BTC rows / 511,483 ETH rows**, while the
historical missing counts remain **634 / 140**. The one-shot plus two live
cycles added 36/67 recent rows relative to the pre-recovery snapshot; none
of these additions is presented as repair of the old historical holes.
