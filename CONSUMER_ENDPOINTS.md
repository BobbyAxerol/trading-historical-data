# Canonical Consumer Endpoints

## Deribit Options Full Upgrade & Live Chain — SDK `0.1.0rc14`, 19Dec2026, published

`primus-historical-market-data==0.1.0rc14` keeps all **19/19** existing
`release_manifest.json` datasets and `0.1.0rc13` loaders 100% intact and adds
**11 read-only Deribit classes** (also exported from `primus.historical_market_data`
and routed via `load_data(...)`):

- **ETH Cấp 1:** `DeribitEthOptionTrades`, `DeribitEthOptionSnapshots5m`
  (with `.instruments()` reading isolated `instruments_ETH.parquet`; BTC
  `instruments.parquet` remains pure BTC).
- **Cấp 2 live full option chain (5m forward-only from `2026-12-19T05:20:00Z`):**
  `DeribitOptionChain5m` (`currency="BTC"|"ETH"`, bid/ask/mid/mark/OI/mark_iv + Black-76 Greeks).
- **Upgrades 1–4 (BTC & ETH):**
  - `DeribitDvol1h` (`2021-03-24 .. latest`, 1h OHLC)
  - `DeribitDeliveryPrices` (official daily `08:00 UTC` settlement price; BTC `2016-03-18+`, ETH `2019-03-29+`)
  - `DeribitPerpFunding1h` (`2019-05-01 .. latest`, `interest_1h` & `interest_8h`)
  - `DeribitPerpOhlcv5m` (BTC `2018-08-14+`, ETH `2019-03-14+`)
  - `DeribitFuturesOhlcv1h` (dated inverse USD futures + `.instruments(currency)` for real forward curve `F(t, T)`)
  - `DeribitOptionGreeks5m` (1:1 parity with `snapshot_5m`, marks `forward_source='dated_future_1h'` vs `'index_proxy'`)
  - `DeribitIvSurface5m` (`atm_iv_{7,14,30,60,90}d`, `rr25_{7,30}d`, `bf25_{7,30}d`, term slope, `dvol_close`, `perp_funding_8h`, `forward_basis_ann_30d_pct`)
- **Honest audit & pipeline metadata:** `DeribitAuditStatus`
  (`.audit_report()`, `.live_status()`, `.enrichment_status()`, `.chain_5m_latest()`).

Honest retention notes:
- Deribit's free public `history.deribit.com` API retains a ~2-year rolling window
  (`>= 2024-11-21T00:00:00Z`; `<= 2024-11-20` returns 0 trades). ETH Cấp 1 starts
  `2024-11-21T00:01:57Z`; BTC preserves its archived `2016-12-01 .. 2026-09-01`
  history seamlessly to present.
- `primus-hmd-deribit-trades-daily.timer` (`01:15 UTC`) chains
  `trades_sync --daily` → `enrich_sync --daily` → `audit` (fail-closed exit 2).
- `primus-hmd-deribit-chain-5m.timer` (`*:00/5:00`) captures live Cấp 2 snapshots.

```python
from primus.historical_market_data import (
    DeribitAuditStatus,
    DeribitIvSurface5m,
    DeribitOptionChain5m,
    DeribitEthOptionSnapshots5m,
)

audit = DeribitAuditStatus().audit_report()
assert audit["status"] == "PASS"
surf = DeribitIvSurface5m().load(currency="BTC", start_date="2026-12-01", end_date="2026-12-19")
chain = DeribitOptionChain5m().load(currency="ETH", start_date="2026-12-19", end_date="2026-12-19")
eth_snap = DeribitEthOptionSnapshots5m().load(start_date="2026-12-15", end_date="2026-12-19", entry_eligible_only=True)
```

## F3 reader rc13 — installed qualification PASS, 17Nov2026

The already-published `okx_core_history_v1` and
`okx_eth_coin_derivatives_v1` reader is rc13. F3Y now PASSes both real-user
offline locks and default installed queries in Bobby `.venv`, Bobby
`.venv-hmd-reader` and Thanhvuong's OWN `.venv`. No reinstall or manifest
change in F3Y. Existing imports remain stable; restart kernels that had
already imported an older version. Native-ID causal ATM +/-20%, held-leg
preflight and bounded replay/cursor are qualified within the accepted scopes;
not historical-factor vintages, continuous executable quotes or all history.
The 70 daily quarantines remain blocked. Older release notes below preserve
their historical pre-install status; they do not override this narrow update.
[Exact artifact, own-user paths, example, intervals, measured RAM and proofs](OKX_F3Y_EXECUTION_20261117.md#consumer-handoff--existing-environments-no-reinstall).

## N2 native OKX venue release —14Nov2026, published

rc12 publishes `CryptoOKX1m` core5 native SWAP1m (38days/273,600rows),
`OKXFuturesMetrics5m` (5native IDs/7,190joined5m rows) and `OKXDailyMatrix`
(531accepted series/500,452daily rows). Native quote/base amounts, exact Arrow
pages, bounded pandas/resample/cursor and six causal daily presets; strict PIT
refuses unproved membership. Both real Linux users and Thanhvuong denied-write/
private-state checks PASS. No environment auto-upgrade, SPOT/delivery1m release
or full-history claim. [Official artifact, units, ranges and own-user examples](OKX_N2_VENUE_CONSUMER_GUIDE_20261114.md).

This is the source of truth for a strategy or service that **reads** market
data from Historical Market Data. It covers public loader semantics,
availability, schemas, and the boundary between released and planned sources.
It does not authorize a writer, collector, backfill, or direct Parquet write.

## Q reference/native selection — 12Nov2026, published

QR-r2 PUBLISHED10:30:44VN: adds ONLY okx_core_history_v1, retaining all15old
datasets. Installed94tests, full prior59,422row audit/592part hash+inode reuse,
both real users' reference/native/quote checks and Thanhvuong read-only/private
denial PASS. rc10 adds disjoint reference intervals,
past-completed-minute index lookup and native-ID ATM metadata/held inventory
preflight. It does not certify historical economic factors or relax the
strict default observed-chain gate. No venv/kernel is auto-upgraded.
Manifest185e9d17..., referencefa3b8ad3..., exact public rc10wheel879e5fb3....
Native ATM test selected428entries; outside-band held ID retained, NOT an
execution guarantee. Non-executable quotes remain flagged, not synth-filled.
Post-acceptance worker exit1 due optional missing memory.peak is retained;
receipt-only acceptance closeout PASS, no worker/manifest rerun.95source
regressions PASS after optional-telemetry fix. Full H06/H07 remains separate.
[Exact artifact/checksum, both-user API examples, intervals and proofs](OKX_Q_REFERENCE_RELEASE_AND_NATIVE_ATM_GUIDE_20261112.md).

## Current RFQ/Nitro release — 11Nov2026,23:28VN

Packet L is PUBLISHED with reader rc9: `HistoricalRfqExecutions` and
`HistoricalNitroHistory`, bounded Arrow page/iter_batches and immutable public
SQLite locator.5457parts/1361637rows; Bobby/Thanhvuong actual-user read,
pagination/Decimal and Thanhvuong write/private-state denial PASS.
[Import, exact wheel, schema, ranges and examples](OKX_RFQ_NITRO_PUBLIC_CONSUMER_GUIDE_20261111.md).
No environment was auto-upgraded; use the published pinned artifact explicitly.
RFQ prints are not quotes; Nitro observed L5 is not full historical depth.
Resumed private capture does not silently update this immutable snapshot.

Native options/delivery R below is also published. H06 core/rate interfaces
are now released ONLY for the exact QR intervals/roles above, not all history;
native-ID ATM metadata is not a historical factor/executable-chain release.
[Prior continuation/gates/capacity](OKX_CONTINUATION_STATUS_AND_NEXT_PACKET_20261111.md).

## Current OKX native release — 11Nov2026,20:26VN

**Packet R is PUBLISHED:** rc8 adds accepted native ETH coin options/delivery
over UTC2026-10-05..2026-11-03 via the SAME `HistoricalOrderBook`/
`HistoricalDataCoverage` ABI and explicit-ID observed option BBO/as-of routes.
All60parts, installed-reader acceptance and actual Bobby/Thanhvuong checks PASS.
Only `okx_eth_coin_derivatives_v1` was added; CORE30/legacy releases stay intact.
No user venv was automatically upgraded. Use the exact PUBLIC rc8 wheel and
instructions in [the current release guide](OKX_NATIVE_ETH_CONSUMER_RELEASE_20261111.md).
Earlier native-R candidate/WAIT_BATCH snapshots below are historical, not
current status. QR above now publishes two native-index intervals and native-ID
ATM metadata; economic factors/executable auto-chain remain separate gates.
RFQ/Nitro are separately published above, not release of every rc8 interface.

## Consumer contract

Install the approved reader package for this repository, then import only from
`data_loader`:

```python
from data_loader import CryptoBinance1m

data = (
    CryptoBinance1m()
    .load_resampled("DOGEUSDT", timeframe="15min", check_val=True)
    .sort_values("time")
    .rename(columns={"time": "datetime"})
    .set_index("datetime")
)
```

- Keep `check_val=True` in services and research by default.
- Pass `symbols` explicitly in reproducible work. Discovery is convenient,
  but a new symbol or quarterly contract can otherwise change a result set.
- Do not set `DATA_ROOT` to bypass the release manifest and do not read
  `storage/` paths directly from a consumer. The loader intentionally fails
  closed when a dataset is not declared by the accepted release manifest.
- Crypto timestamps are UTC-naive. Vietnam timestamps are
  `Asia/Ho_Chi_Minh`-naive. Convert explicitly before joining two markets.
- The default OHLCV projection is
  `time, symbol, open, high, low, close, volume`. Use `columns="full"` only
  when provenance or vendor fields are needed.

The accepted shared-reader contract is `hmd-loader-v1`. A reader with a
different contract must be upgraded rather than bypassing compatibility checks.

<a id="okx-core30-replay-sdk--implemented-not-consumer-released"></a>

## OKX CORE30 — released native L100 replay

Released on2026-11-09 after pinned installed-reader and real-data acceptance:
BETH-ETH, ETH-USDT, ETH-USD-SWAP and ETH-USDT-SWAP, UTC dates2026-10-05 through
2026-11-03:120parts/393826385native messages. Actual valid-state coverage starts
at00:00:00.006UTC onOct5 (inverse swap00:00:00.005), not rounded midnight;
the exclusive end is2026-11-04T00:00:00Z. This supports one-month native-book
research, not evidence of complete
multi-leg arbitrage inputs, validated PnL or regime-robust strategy results.
Delivery/options and the H05 engine-side causal merge are not released here.
The separate rc8 candidate implements data-side grouped replay/ACK plus
non-book/option interfaces; this is **not** a consumer upgrade or additional
dataset publication. Exact protocol, native units, engine obligations and
future examples are in [OKX_INCREMENTAL_CONSUMER_CONTRACT.md](OKX_INCREMENTAL_CONSUMER_CONTRACT.md).
The [machine-readable producer contract](configs/okx_consumer_contract_v1.json)
is published independently of QuantBT implementation: no cross-repo integration
is required for Historical Data acceptance. Native ETH dated delivery/option
book and observed BBO routes are candidate-only, not part of shared rc7.
An explicit-ID as-of view is not an automatically selected +/-20% chain;
that selection additionally requires accepted causal intraday index/rule data.
[H07 actual scope/tests/quality](OKX_H07_NATIVE_QUALIFICATION_20261109.md)
records the Nov1 qualification; no full30day derivative release implied.
Current finite coverage and release limitations:
[H05–H10 evidence](OKX_H05_H10_EXECUTION_20261109.md).

H10-A10Nov2026 prepares additive native delivery/options release metadata
and tests only. Actual month batch must settle60/60 and pass its acceptance;
new shared R and exact-wheel consumer install remain NOT_APPROVED. No legacy
endpoint, CORE30 entry, schema or consumer environment changed in H10-A.
See [release readiness/report](OKX_H10A_RELEASE_PREPARATION_20261110.md) and
[consumer steps/limits](OKX_INCREMENTAL_CONSUMER_CONTRACT.md#7-h10-a-release-readiness-and-consumer-handoff).

11Nov2026,08:09VN: native ETH option/delivery packetR remains **not released**.
Separate approved controller recovery passed12stdlib tests and actual proof;
attempt11 is streaming from20/60 rehashed checkpoints. SAME112-pin R waiter
is active WAIT_BATCH; earlier fail-closed event invoked no publisher.
79R regressions remain source-pinned. rc7 CORE/legacy consumers stay unchanged;
do not use private candidates. See [R status and gates](OKX_H10R_NATIVE_RELEASE_20261111.md).

Latest owner decision11Nov2026: keep the current FULL30 chain and one canonical
store, with bounded strategy-specific readers and a future causal ATM±20%
preset. Read-only check12:21VN:25/60,attempt16/controller/R waiter active,
noOOM, all124queue pins exact; native R not invoked/released yet. The earlier
early-filter transition is withdrawn for this batch. Explicit-ID rc8 routes
await R; automatic ATM still requires accepted intraday index/rules/reader
evidence. Neither mode means loading the whole chain/month into RAM. No new
reader signature or RFQ endpoint was enabled. See
[current consumer decision/status](OKX_INCREMENTAL_CONSUMER_CONTRACT.md#owner-decision-full-chain-and-reader-selection--11nov2026).

The canonical manifest now declares `okx_orderbook_v1` with contract
`hmd-okx-books-v1`. Profile `okx_archive_l400_absolute_v1` is accepted for
native replay based on documented rules plus empirical archive mapping;
`producer_certified=false`. Missing sequence is a disclosed limitation,
not a claim of corruption or proof of no missing venue message.

The new code-only wheel is rc7, SHA256
`ee0252e07519d018c2095c1f20cf5aceb872ae1ca70837f0412e55fd13e0f13f`.
Existing rc6 environments were NOT modified. Bobby/Thanhvuong install into
their own Python3.12 virtual environment (no sudo/global pip); the artifact
below is readable through the storage reader group. This installs the package's
pinned reader dependencies, not a collector or a second copy of market data:

```bash
python -m pip install /srv/primus/historical-market-data/storage/crypto/okx/orderbook_l400/version=v1/snapshot=20261109T060223Z/primus_historical_market_data-0.1.0rc7-py3-none-any.whl
export HISTORICAL_MARKET_DATA_ROOT=/srv/primus/historical-market-data/storage
```

For a container, install/copy this wheel into its own image/environment and
mount only storage read-only; use a UID/GID or supplemental reader-group GID
that has host read permission. No source or private-state mount is required.
Restart an existing notebook kernel after upgrading a wheel it already imported.

```python
# Install rc7 first; rc6 does not export these new names.
from data_loader import HistoricalDataCoverage, HistoricalOrderBook
# Same objects: from primus.historical_market_data import ...

request = dict(
    venue="OKX", instruments=["ETH-USDT"],
    start_date="2026-10-20T00:00:01Z", end_date="2026-10-20T00:01:00Z",
    end_exclusive=True, depth=100, check_val=True, missing_policy="raise",
    required_representation="validated_incremental",
    time_policy="archive_push_time",
    # snapshot_id="<accepted immutable release-bundle SHA256>",
)
coverage = HistoricalDataCoverage().check(request)
print(coverage.as_dict())
coverage.require("book_replay").require("native_quantity")
rows = 0
with HistoricalOrderBook().open_replay(**request, target_bytes=8*1024**2) as replay:
    prior_context = replay.initial_checkpoint  # Past source state, NOT engine checkpoint.
    for batch in replay.iter_batches(max_rows=65536):
        rows += batch.num_rows  # Process this batch here; do not accumulate history.
        delivered_input_cursor = replay.continuation  # NOT a durable engine ACK.
print(rows)
```

For the full captured month, first check a valid request, then use
`coverage.as_dict()["start_inclusive"]` as the exact first timestamp and
`"2026-11-04T00:00:00Z"` as the exclusive end. Process one batch at a time.
`coverage.require("economic_conversion")`, `require("venue_sequence_continuity")`,
`require("queue_observability")` and `require("multi_leg_merge")` deliberately
raise: none is implied by native book replay. BETH can legitimately emit no
event in a short interval; its past book is available as `initial_checkpoint`.

| Instrument | Native quantity unit | Conversion applied |
|---|---|---|
| BETH-ETH | BETH | None |
| ETH-USDT | ETH | None |
| ETH-USD-SWAP / ETH-USDT-SWAP | Contracts | None; needs dated instrument factors |

`historical_orderbook` and `historical_data_coverage` are lowercase **Python
constructor aliases**, not new entries in the legacy DataFrame `load_data`
router. `open_stateful_archive(representation="archive_snapshot_update_stateful",
**request)` is the equivalent replay method. There is no HTTP server/database
or network fallback, no `.load()` of a month of book states into pandas.

Implemented constraints:

- One explicit supported instrument per stream; multi-leg/as-of/latency merge
  is H05, not hidden in this reader. No resampling or candle fallback.
- Timezone-aware ISO8601/datetime inputs; strict half-open range, no truncation.
  Source `event_ts_ms` retains its physical column name but means **archive
  push time**, not matching-engine or receive-time. Neither unavailable time
  is invented. No inferred100ms cadence, sequence, queue position or latency.
- Each emitted record is a complete post-message state up to100 real levels
  per side, with actual `bid_count`/`ask_count`; never pad thin liquidity.
  `action` retains the original source action, NOT an instruction to apply the
  emitted full state as a delta. `require_full_depth=True` raises if sparse.
- Prices/quantities remain exact int64 scale9 (divide by10**9 for display),
  order counts integer; qualified profile declares native quantity unit.
  No automatic contracts-to-ETH/USD/notional conversion.
- Read one pinned daily file/group at a time; seek from past snapshot and
  preserve deeper source levels for L101 promotion into top100. Output target
  1KiB–8MiB, including backing buffers; input group hard cap32MiB. A single
  state that cannot fit raises instead of splitting/dropping levels.
- Pull/backpressure, zero prefetch, immutable independent Arrow batches;
  close/cancel closes files and releases admission. One active replay per
  process; this is NOT a host-wide RSS/concurrency quota. Consumer retention
  of batches is outside the reader budget; use separate container limits.
- Continuation binds release/profile, instrument, interval, depth and physical
  source position; `after=delivered_input_cursor` reconstructs prior state and
  handles equal-ms messages. Changing batch size is allowed, changing the
  bound request is not. Consumer must separately durably checkpoint engine
  state/ACK to claim exactly-once simulation restart.
  A new release bundle rejects an old cursor even if that instrument manifest
  remains byte-identical. Batch metadata exposes bundle `snapshot_id` and
  `instrument_manifest_sha256` separately; do not confuse those identities.
- Accessing `initial_checkpoint` prepares at most one bounded output batch.
  It is past-only context and exposes no delivered cursor until a batch is
  yielded. If changing `max_rows`, start the iterator before asking for that
  context; otherwise keep its default65536. A snapshot first observed at T0
  is not falsely exposed as pre-T0 state.

Canonical authority must declare contract `hmd-okx-books-v1`, a SHA-pinned
release bundle, root-relative instrument manifests, ordered daily receipts,
and accepted source-profile evidence. Paths escaping the read-only storage
mount, symlinks, altered hashes, unknown profile/unit, missing bootstrap or
coverage fail closed. Consumers never need access to private `state/`.

Acceptance:96/96installed-wheel tests, zero skips, Python3.12.13 /
pandas2.3.3 / Arrow24.0.0 / DuckDB1.5.5. All120parts were fully rehashed and
footer/schema checked. Production replay matched an independent reference
on159244events: whole30BETH days plus first4096messages of each dense product
onOct5/Oct20/Nov3. Cross-day cursor/resume checks passed for all four products;
real DuckDB scalar projections and actual canonical public-reader smokes passed.
This is not independent replay of all393Mmessages or venue/engine certification.
Thanhvuong read all120part headers and the wheel, with no storage write or
private state/log access. No consumer environment was silently upgraded.

Bundle snapshot ID: `d2c8a324c697ea5747675194466f335f548059bf1b55734958e9864d70cb9f2f`.
Consumer-readable provenance and acceptance live beside that immutable bundle
under the storage path above, including `policy.json`, `profile-*.json`,
`reader-artifact.json`, and `reader-acceptance.json`. Source/audit authority:
[CORE30 handoff](OKX_CORE30_FIRST_EXECUTION_20261108.md#native-profile-release--2026-11-09);
[profile decision](OKX_H02_SOURCE_QUALIFICATION.md#16-owner-accepted-native-archive-mapping--2026-11-09).

## Released endpoints

| Dataset and scope | Public endpoint | Router aliases | Notes |
| --- | --- | --- | --- |
| Binance USD-M perpetual 1m | `CryptoBinance1m` | `crypto_1m` | Default discovery returns **perpetuals only**. Current live scope includes BTCUSDT, ETHUSDT, SOLUSDT, BNBUSDT, and DOGEUSDT. |
| Binance USD-M quarterly 1m | `CryptoBinanceQuarterly1m` | `crypto_binance_quarterly_1m`, `binance_usdm_quarterly_1m` | Shares the physical lake with perpetuals, but default discovery returns concrete `PAIR_YYMMDD` contracts only. |
| Binance Spot 1m | `CryptoBinanceSpot1m` | `crypto_binance_spot_1m`, `binance_spot_1m`, `crypto_spot_1m` | Published scope is BTCUSDT. |
| Binance futures metrics 5m | `BinanceFuturesMetrics5m` | `crypto_binance_futures_metrics_5m`, `binance_futures_metrics_5m`, `futures_metrics_5m` | Published BTCUSDT and ETHUSDT. Nullable direct-source fields and documented source gaps remain null; they are never forward-filled. |
| Binance order-book features 1h | `BinanceOrderBookSnapshot1h` | `crypto_binance_orderbook_snapshot_1h`, `binance_orderbook_snapshot_1h`, `orderbook_snapshot_1h` | BTCUSDT perpetual and scoped active BTC quarterlies. |
| Binance daily matrix | `CryptoDailyMatrix` | `binance_daily_matrix` | Five-feature daily matrix; approved incremental maintenance is described in the October 12 maintenance guide. |
| VN equity daily | `VnStockDaily` | `vn_stock_daily`, `vn_equity_1d`, `vn_stock_1d` | Configured historical universe; VCI remains the primary source. A symbol may use native KBS inserts only after recorded overlap/price-scale acceptance; existing VCI bars are preserved. |
| VN daily matrix | `VNDailyMatrix` | `vn_daily_matrix` | Five-feature matrix with auxiliary `VN30F1M` column; rebuilt after configured-equity refresh. |
| VN30F1M continuous alias 1m | `VnDerivativesContinuous1m` | `vn_derivatives_continuous_1m`, `vn30_continuous_1m`, `vn30f1m_continuous_1m` | Reader rc6 exposes verified raw archive from 2018 through 2026-08-18 14:45, then native VNDIRECT tail. It is an alias bridge, not adjusted or roll-built contract history. |
| VN30F1M continuous alias daily | `VnDerivativesContinuousDaily` | `vn_derivatives_continuous_1d`, `vn30_continuous_1d`, `vn30f1m_continuous_1d` | Direct VNDIRECT alias; long daily history starts in 2017. |
| VN30F1M raw historical archive 1m | `VnFutures1m` | `vn_futures_1m` | Owner-provided, verified **raw** CSV bridge, 2018 through 2026-08-18. It is a historical archive with no live tail; it is not interchangeable with the VNDIRECT continuous alias. |
| Deribit BTC option raw trades V1 | `DeribitOptionTrades` | `deribit_option_trades`, `deribit_btc_option_trades`, `deribit_options_trades_v1` | Released frozen canonical compact-liquid trade events only. Explicit bounded date range, `currency="BTC"`, and `version="v1"` are required; no live tail. |

### Perpetual versus quarterly discovery

Perpetual and quarterly contracts share `crypto/binance_futures/1m`. The
loaders filter discovery by semantic type:

```python
from data_loader import CryptoBinance1m, CryptoBinanceQuarterly1m

perpetuals = CryptoBinance1m().load()                 # symbols without _YYMMDD
quarterlies = CryptoBinanceQuarterly1m().load()       # concrete contract symbols only

# Preferred for a backtest: make the selection explicit.
contract = CryptoBinanceQuarterly1m().load("BTCUSDT_260925")
```

The filter does not change a call with explicit `symbols=`.

## Schemas and examples

### Native repair and provenance

The [October 12 native-gap repair report](NATIVE_GAP_REPAIR_2026-10-12.md)
records the bounded repair scope and measured outcomes. It does not change
imports, endpoint arguments, schemas, or the accepted rc6 reader wheel.
Metrics are filled only from valid native values at the same timestamp;
bookDepth repair inserts only absent hours, preserving existing REST BBO.
Nullable vendor fields and verified source gaps remain visible to consumers.
VN equity fallback approvals are per symbol and do not imply all missing or
suspended symbols have recoverable history.

Accepted native VN30 gap fills are separate retained materializer inputs.
Original raw/provider values take precedence. A sparse continuous-minute grid
is not proof of lost trades, while a whole absent day with a positive-volume
daily source bar is a coverage hole. See the repair report before assuming
strict 1m continuity in a strategy.

### OHLCV 1m and daily

```python
from data_loader import (
    CryptoBinanceSpot1m,
    VnDerivativesContinuous1m,
    VnFutures1m,
)

spot = CryptoBinanceSpot1m().load_resampled(
    "BTCUSDT", timeframe="1h", start_date="2026-09-01", check_val=True
)

# Accepted materialized bridge from 2018 through the current provider tail.
vn_alias = VnDerivativesContinuous1m().load_resampled(
    "VN30F1M", timeframe="5min", check_val=True
)

# Separate immutable raw archive, already included in vn_alias through cutoff.
# Do not concatenate it with vn_alias (duplicate bars/volume).
vn_raw = VnFutures1m().load(
    "VN30F1M", start_date="2018-01-02", end_date="2026-08-18", check_val=True
)
```

All OHLCV loaders return the seven default columns listed above. A full
Binance row additionally includes `close_time`, `quote_volume`,
`number_of_trades`, `taker_buy_base_volume`, `taker_buy_quote_volume`,
`source`, and `ingested_at`. VN continuous rows include source provenance and
`quality_flags` when `columns="full"` is requested.

The rc6 continuous loader reads **only** the accepted materialized monthly
partitions when present, never those partitions plus their preserved provider
inputs. Earlier reader wheels still select the provider-only path. Upgrade the
wheel and uv lock, then restart the notebook kernel. `VnFutures1m` remains raw
archive-only. See [October maintenance](DATA_HEALTH_MAINTENANCE_2026-10-12.md)
for exact source policy, schedules, evidence and validation.

`load_resampled()` aggregates canonical 1m data on read: open=first,
high=max, low=min, close=last, volume=sum. It does not manufacture bars for
provider/session gaps.

### Metrics and order book

```python
from data_loader import BinanceFuturesMetrics5m, BinanceOrderBookSnapshot1h

metrics = BinanceFuturesMetrics5m().load_open_interest(
    symbols="ETHUSDT", start_date="2026-09-01", check_val=True
)
ratios = BinanceFuturesMetrics5m().load_long_short_ratios(
    symbols="BTCUSDT", check_val=True
)
depth = BinanceOrderBookSnapshot1h().load_features(
    symbols="BTCUSDT", start_date="2026-09-01", check_val=True
)
```

Metrics columns are `time, market, symbol, contract_type`, open interest,
four long/short-ratio fields, `source`, and `ingested_at`. Order-book rows
contain `time`, `sample_time`, market identity, bid/ask, spread, depth and
imbalance features for the configured bands. Nullable metrics fields mean the
direct Binance source did not provide a value; they are not zero.

### Daily matrices

```python
from data_loader import CryptoDailyMatrix, VNDailyMatrix, load_data

crypto_close = CryptoDailyMatrix().load(
    "close", symbols=["BTCUSDT", "ETHUSDT"], start_date="2024-01-01"
)
vn_ohlcv = VNDailyMatrix().load_ohlcv(symbols=["FPT", "VN30F1M"])
same_crypto_close = load_data(
    "binance_daily_matrix", feature="close", symbols="BTCUSDT"
)
```

Matrices are wide DataFrames: index is `time`, columns are symbols, and the
value is one requested feature. `load_ohlcv()` returns
`dict[symbol, DataFrame]`; `load_ohlcv_frame()` returns a long OHLCV frame.

### Deribit BTC canonical raw trade events V1

This is a sparse, immutable **event tape**, not candles or a dense option
surface. The Phase 6.5 physical audit verified 22,720,096 rows in 3,539
canonical Parquet files, exact `trade_schema_v1` column types, zero duplicate
`(instrument_id, trade_seq)` keys, and zero timestamp/day-partition mismatches.
Observed event timestamps are `2016-12-01T19:32:25.684Z` through
`2026-09-01T04:35:00.689Z`. The coverage end is frozen; it does not advance
until a separately approved future release.

Always use an explicit, small window. The reader requires both bounds, defaults
to a 31-day maximum window (hard ceiling 366 days), lists only matching
Hive-style `year/month/day` files before DuckDB opens them, projects only the
requested Parquet columns, and orders rows by
`timestamp_ms, instrument_id, trade_seq`. On this eight-vCPU host the reader
uses at most eight DuckDB threads and a 2 GiB in-memory DuckDB limit; callers
should still batch long research ranges by month rather than materialising the
full tape into Pandas.

```python
from data_loader import DeribitOptionTrades, load_data

trades = DeribitOptionTrades().load(
    start_date="2024-01-01",
    end_date="2024-01-07 23:59:59",
    currency="BTC",
    version="v1",
    columns=["timestamp_ms", "instrument_id", "trade_seq", "price_btc", "amount_base", "direction"],
    check_val=True,
)

# Numeric Deribit instrument IDs are the only published filter at this phase.
one_instrument = load_data(
    "deribit_option_trades",
    start_date="2024-01-01",
    end_date="2024-01-01 23:59:59",
    instruments=123456,
    check_val=True,
)
```

Default columns are:
`timestamp_ms, instrument_id, trade_seq, trade_id_hash, price_btc,
mark_price_btc, iv_pct, index_price_usd, amount_base, contracts, direction,
tick_direction, flags, dataset_version_id`. `columns="full"` returns this
same canonical schema; a list performs a strict projection. `check_val=True`
validates selected mandatory numeric values, optional values when present,
direction/tick enums, and duplicate keys when both key columns are projected.

Do not pass generic `symbols=` to this router: it is rejected so a symbol name
cannot be silently ignored. `option_type`, `dte_min`, and `dte_max` raise
`NotImplementedError` because their required versioned instrument dimension is
not part of this release. There is no source-supported resample endpoint for
raw events.

## Availability boundaries

### Deribit BTC options V1 — released Phase 8 surface

The accepted manifest publishes the frozen raw event tape plus three bounded
Phase 8 reader contracts: the 5m candidate tape, an on-demand held-position
overlay, and an on-load execution proxy. All accept only `currency="BTC"` and
`version="v1"`; snapshot/proxy/overlay reads require explicit inclusive
`start_date` and `end_date` (31 days by default, 366 days hard cap).

```python
from data_loader import (
    DeribitOptionExecutionProxy,
    DeribitOptionOverlay,
    DeribitOptionSnapshots5m,
)

# Candidate/entry discovery: long/ragged 5m rows, date-pruned before DuckDB.
candidate = DeribitOptionSnapshots5m().load(
    start_date="2026-08-31 00:00:00",
    end_date="2026-08-31 23:55:00",
    option_type="call",
    dte_min=7,
    dte_max=30,
    entry_eligible_only=True,
    columns="full",
)
held_id = int(candidate.iloc[0]["instrument_id"])  # only after strategy entry

# Valuation only for legs that the strategy has already opened; numeric IDs,
# maximum 32. It does not create a broader entry universe.
held = DeribitOptionOverlay().load(
    instrument_ids=[held_id],
    start_date="2026-08-31 00:00:00",
    end_date="2026-08-31 23:55:00",
    columns="full",
)

# Synthetic bids/asks from regular observations strictly earlier than the
# simulated timestamp. They are explicitly non-observed quotes.
executable = DeribitOptionExecutionProxy().load(
    start_date="2026-08-31 00:00:00",
    end_date="2026-08-31 23:55:00",
    instruments=[held_id],
    entry_eligible_only=True,
    columns="full",
)
```

For QuantBT, `DeribitOptionSnapshots5m().load_quantbt(...)` adds the proxy and
optional `held_instrument_ids` overlay, then returns a long/ragged chain.
`DeribitOptionSnapshots5m.prepare_quantbt_tape(chain)` compiles it only when
`quantbt-engine` is installed by the consuming environment. `bid_price`,
`ask_price`, `bid_size`, and `ask_size` are proxy values, never historical
exchange quotes; raw trades remain a separate sparse-event endpoint and never
silently serve as an execution-price fallback.

The following remain intentionally **not** shared-consumer endpoints:

| Family | State | Consumer action |
| --- | --- | --- |
| Deribit experimental 1m cache | Phase 9 implementation/acceptance is complete, but is operator-only under `storage/_cache` and omitted from the manifest. | Do not import it through `data_loader` or infer 1m coverage/freshness from it. |
| Deribit live tail | Phase 10 supplies a read-only storage/evidence report only; no Deribit writer or live tail is released. | Do not infer live freshness from the frozen Phase 8 surface. |
| Binance options 5m | Class exists, but this family is excluded from the accepted release manifest. | Treat as fail-closed. |
| VN stock 1m and concrete VN futures contracts | No accepted canonical reader release. | Treat as fail-closed. |

Deribit Phase 8 release evidence is
`state/deribit_options/version=v1/phase_8_quantbt_adapter_release.json`. Its
reader wheel is `primus-historical-market-data==0.1.0rc5`; the exact manifest
and wheel checksums are recorded in that evidence. Phase 9 has a separately
approved internal cache implementation, but it did not change this reader
manifest or wheel and is not a consumer contract. Phase 10 adds an
operator-only footer/inventory report at
`state/deribit_options/version=v1/phase_10_operations.json`; it changes no
reader schema, endpoint, manifest dataset, frozen coverage boundary, or live
tail availability.

## Coverage snapshot — 2026-09-09

This is an audit snapshot, not a promise of future freshness:

| Dataset | Observed coverage / operational scope |
| --- | --- |
| USD-M perpetual 1m | BTC/ETH `2020-01-01` onward; BNB `2020-02-10`, DOGE `2020-07-10`, SOL `2020-09-14`; live tails active. |
| Spot BTCUSDT 1m | `2018-01-01` onward; live tail active. |
| USD-M quarterly 1m | 24 historical BTC contracts plus scoped current/next contract tails. |
| Futures metrics 5m | BTC `2020-09-01` onward; ETH `2021-12-01` onward; scheduled tails active. |
| Order-book features 1h | BTC perpetual `2023-01-01` onward plus scoped current/next BTC quarterlies. |
| Binance daily matrix | `2020-01-01` through `2026-08-13`; five feature files. |
| VN equity daily / matrix | Broad historical raw and matrix through `2026-08-13`; FPT live tail reached `2026-09-08`. |
| VN30F1M raw archive 1m | `2018-01-02` through `2026-08-18`, raw owner-provided bridge. |
| VN30F1M VNDIRECT continuous 1m | `2026-02-23` onward; session-aware live tail. |
| VN30F1M VNDIRECT continuous daily | `2017-08-10` onward; daily tail active. |
| Deribit BTC options V1 | Frozen raw events `2016-12-01T19:32:25.684Z` through `2026-09-01T04:35:00.689Z`; released 5m candidate/proxy/overlay surface covers `2016-12-02T00:00:00Z` through `2026-09-01T04:40:00Z`; no live tail. |

## Health versus reader compatibility

Release compatibility says a reader is allowed to open a dataset. It does not
prove a tail is alive at this moment. Operators audit the live services with
the read-only status command against the dedicated runtime root:

```bash
HISTORICAL_MARKET_DATA_RUNTIME_ROOT=/srv/primus/historical-market-data \
  python -m collectors.b0_operational_status --strict
```

The status command checks expected heartbeats, alert routing, recent error
conditions, RSS limits, and disk/inode headroom. A historical one-shot probe
heartbeat is not treated as a live collector failure.

## SDK `0.1.0rc15` Additive Loaders (2026-12-20)

All 18 new read-only loaders below are exported from both `data_loader` and
`primus.historical_market_data`. They never write to storage, respect
`HISTORICAL_MARKET_DATA_ROOT` / `storage_root`, omit Hive partition keys from
Parquet schemas, and support causal `as_of` filtering on `known_from_ms` where
applicable. Existing `release_manifest.json` (`19/19`, `status="pass"`) stays
100% backward-compatible with `0.1.0rc13` and `0.1.0rc14`.

| Class | Physical path under `storage/` | Scope / Notes |
| --- | --- | --- |
| `BinanceVisionMetrics5m` | `crypto/binance_vision/um_metrics_5m` | Top-30 USDT-M 5m (`2020-09 → T-1`), includes `sum_taker_long_short_vol_ratio`. |
| `BinanceVisionBasis1m` | `crypto/binance_vision/um_basis_1m` | Top-20 USDT-M 1m `mark_price_1m`, `index_price_1m`, `premium_index_1m`. |
| `BinanceVisionFunding` | `crypto/binance_vision/funding_rates` | Full-universe UM (`1,025` syms) & CM (`49` syms, REST-bridged past `2026-06`). |
| `BinanceVisionCoinM` | `crypto/binance_vision/cm_futures` | `8` COIN-M PERPs + `52` quarterly delivery (`klines_1m`, `metrics_5m`). |
| `BinanceVisionOrderflow1m` | `crypto/binance_vision/um_orderflow_1m` | Core-9 `aggTrades` → 1m bars (`CVD`, buy/sell, large trades, `VWAP`). |
| `CboeVolatilityDaily` | `macro/cross_asset/cboe_vol_daily.parquet` | `VIX`, `VVIX`, `SKEW`, `VIX3M`, `VIX9D`, `VIX6M` (`1990 → T-1`). |
| `CboeVxTermStructure` | `macro/cross_asset/cboe_vx_*.parquet` | VX futures curve (`2013-05-20 → T-1`), `contango_pct`, `constant_30d_vx`. |
| `YahooCrossAssetDaily` | `macro/cross_asset/yahoo_cross_asset_daily.parquet` | True daily `SPX, NDX, DXY, GOLD, US10Y, COIN, MSTR, IBIT, FBTC, ETHA`. |
| `DefiLlamaOnchain` | `onchain/defillama_*.parquet` | Stablecoins (`19` flagship coins), chain TVL, fees/revenue/DEX, yields (`2022+`). |
| `CoinMetricsOnchain` | `onchain/coinmetrics_community_1d.parquet` | `10` coins (`2009+`), `include_derived=True` exposes `CapRealUSD_derived`. |
| `BtcEthNetwork1d` | `onchain/{btc,eth}_network_1d.parquet` | Mempool.space + Blockchain.com (`BTC`) & Ultrasound.money (`ETH`). |
| `HyperliquidPerps` | `crypto/hyperliquid` | Top-30 `funding_1h` (`2023-05+`), `ohlcv_1d/1h`, live 5m `context_5m` & `predicted_funding_5m`. |
| `BybitPerps` | `crypto/bybit_perps` | Top-20 `funding`, `klines_1h`, `premium_index_1h`, `open_interest_5m`, live 5m `tickers_5m`. |
| `CrossExchangeLiquidations` | `crypto/liquidations/{okx,binance,bybit}` | Forward forced liquidations (OKX REST 5m + Binance/Bybit WS daemon). |
| `LiveOptionChains5m` | `options/live_chains` | Forward 5m full option chains: OKX (`BTC-USD`, `ETH-USD`) & Bybit (`BTC`, `ETH`, `SOL`). |
| `DeribitUsdcOptions` | `options/deribit/*USDC*` | Linear USDC options (`2024-11-21+`): instruments, trades, `snapshot_5m`, `chain_snapshot_5m`. |
| `DeribitHv1h` | `options/deribit/hv_1h` | Forward-accumulated Deribit 1h historical volatility (`BTC`, `ETH`). |
| `DeribitFuturesFlow` | `options/deribit/futures_{block_trades,flow_1m}` | Deribit BTC/ETH futures block trades & 1m orderflow bars. |

## SDK `0.1.0rc16` Additive Loaders (2026-12-26)

Three new read-only OKX Extended History loaders are exported from both
`data_loader` and `primus.historical_market_data`, stored strictly under
`storage/crypto/okx_extended/` without touching `release_manifest.json`
(`19/19`, `status="pass"`) or live OKX F4/F5 pipelines. Every Parquet schema
omits Hive partition keys and supports causal `as_of` filtering on
`known_from_ms`.

| Class | Physical path under `storage/` | Scope / Notes |
| --- | --- | --- |
| `OkxDeliveryFutures1m` | `crypto/okx_extended/delivery_1m` | Dated delivery futures 1m OHLCV strictly partitioned by `margin_regime` (`USDT` archive `2023-09..2026-06`, `USD_UM` unified linear live `2026-05/06+` incl. `SOL-USD_UM`, `COIN` inverse live `2023-09+`). `USDC` and pre-`2023-09` OKX recycled-slot months excluded; `vol_contracts` preserves native contract units (no `ctVal` backdating). |
| `OkxRubikMetricsHistory` | `crypto/okx_extended/rubik_metrics` | OKX Rubik OI, top/global L/S, and `taker_sell_vol` / `taker_buy_vol` / `taker_buy_sell_ratio` across `1D` (`2023-01/12+`), `1H` (`2026-10-27+` + daily), and `5m` (rolling 5d accumulated daily) for 12 instruments (`9` `*-USDT-SWAP` + `BTC/ETH/SOL-USD-SWAP`). |
| `OkxBorrowRatesFull1h` | `crypto/okx_extended/borrow_rates_1h` | Public savings/borrow 1h annual rates (`borrow_rate_annual`, `lending_rate_annual`) for 23 supported currencies (`USDT, USDC, BTC, ETH, SOL, BNB, DOGE, XRP, ADA, AVAX, LINK, SUI, LTC, BCH, DOT, UNI, AAVE, ARB, OP, NEAR, APT, HYPE, OKB`; `TON` unsupported by OKX `code=51000`) from `2021`/`2022` (or listing) to present. |

## SDK `0.1.0rc17` Additive Loaders (2026-12-26)

Seven new read-only OKX Arbops Extended loaders are exported from both
`data_loader` and `primus.historical_market_data`, stored strictly under
`storage/crypto/okx_arbops_v1/` without touching `release_manifest.json`
(`19/19`, `status="pass"`) or live OKX F4/F5 pipelines. Every Parquet schema
omits Hive partition keys and supports causal `as_of` filtering on
`known_from_ms`.

| Class | Physical path under `storage/` | Scope / Notes |
| --- | --- | --- |
| `OkxArbopsOhlcv1m` | `crypto/okx_arbops_v1/ohlcv` | Spot (`BETH-ETH`, `BETH-USDT`, `USDC-USDT`, `STETH-ETH`), COIN-M SWAP (`BTC/ETH/SOL-USD-SWAP`), and +5 Alt USDT-SWAP (`SUI, APT, NEAR, OP, ARB-USDT-SWAP`). CDN `module=2` + REST fallback (`1H` full + `1m` resumable). |
| `OkxFundingRatesFull` | `crypto/okx_arbops_v1/funding_full` | Settled funding rates (`2022-01+`, CDN `module=3` + REST tail) across 3 COIN-M + Top-60 USDT-SWAP (all 12 `altscalp`), with exact `funding_interval_hours` derived from consecutive timestamps (`None` on gaps > 8h). |
| `OkxStakingApyDaily` | `crypto/okx_arbops_v1/staking_apy` | Native OKX `BETH` & `BNSOL` daily staking APY (365d rolling public endpoint + daily append-only accumulation). |
| `OkxMarkIndex1m` | `crypto/okx_arbops_v1/mark_index` | Mark & Index price candles (`1H` from `2020-01`, `1m` from `2023-01`) for Core `BTC/ETH/SOL` Spot, USDT-SWAP, and COIN-M SWAP. |
| `OkxPitMetadataRisk` | `crypto/okx_arbops_v1/pit_metadata` | Daily append-only PIT snapshots: `instruments`, `discount_tiers` (incl. `BETH` tier 1 = 0–500 at 0.98), `position_tiers`, `loan_quota`. |
| `OkxOptionTradesHistory` | `crypto/okx_arbops_v1/option_trades` | Public OKX option trades (CDN `module=1`) for `BTC-USD` & `ETH-USD`. |
| `OkxSpreadBookHistory` | `crypto/okx_arbops_v1/spread_book` | Nitro Spread Book candles (`1H`/`1m`, negative/zero spread prices preserved) and 5m L5 orderbook snapshots across all live spreads. |
