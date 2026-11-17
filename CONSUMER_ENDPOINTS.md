# Canonical Consumer Endpoints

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
