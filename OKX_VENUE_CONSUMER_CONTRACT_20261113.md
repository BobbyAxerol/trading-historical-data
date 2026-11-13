# OKX venue V04 — consumer contract,13/11/2026

Current status14Nov2026: **three accepted dataset branches PUBLISHED in rc12**.
[Exact artifact, actual intervals, quality and both Linux-user examples](OKX_N2_VENUE_CONSUMER_GUIDE_20261114.md).
Core5 SWAP1m, native5m metrics and the531-series daily subset are public;
this is NOT publication of all V02/V03 private rows or SPOT/delivery1m history.
The module is `loaders/okx_venue.py`; old installed wheels are NOT silently
upgraded. Classes below describe stable interfaces, not coverage of every
product/example ID. Availability is always gated by the accepted descriptor.
Do not install arbitrary source, grant access to `state/`, bypass a draft
manifest or point a researcher at private SQLite to make an example run.

Scope follows [venue supplement §§2–4,V04](OKX_OHLCV_METRICS_UNIVERSE_V1_20261113.md#v04).
This is an additive venue. Binance classes/default discovery are unchanged.
No QuantBT, Portal or other project business code is edited.

## 1. Endpoints and product isolation

| Candidate class | Exact data | Native identifier example |
| --- | --- | --- |
| `CryptoOKX1m` | Perpetual OHLCV1m | `ETH-USDT-SWAP` |
| `CryptoOKXSpot1m` | Spot OHLCV1m | `ETH-USDT` |
| `CryptoOKXDelivery1m` | Concrete dated delivery OHLCV1m | `ETH-USD-261225` |
| `OKXFuturesMetrics5m` | Native per-instrument swap metrics5m | `ETH-USDT-SWAP` |
| `OKXDailyMatrix` | Daily six-feature views, explicit market/universe | `ETH-USDT-SWAP` |

Native IDs are not aliased from Binance `ETHUSDT`. `SWAP`, `SPOT`, `FUTURES`
never share default discovery, even when all three products are present in
one accepted public index. Delivery is not a continuous or adjusted series;
each contract must have an explicit expiry and no bar at/after expiry.
USD and USDT are not collapsed. Discovery is bounded to1,000IDs and the
accepted snapshot; it does not query a current provider registry.

Methods maintain legacy calling style:

```python
# AFTER the accepted V04 reader is published/installed, not currently runnable
# merely because private capture has downloaded rows:
from data_loader import CryptoOKX1m, CryptoOKXSpot1m, CryptoOKXDelivery1m

data = (
    CryptoOKX1m()
    .load_resampled("ETH-USDT-SWAP", timeframe="15min", check_val=True)
    .sort_values("time")
    .rename(columns={"time": "datetime"})
    .set_index("datetime")
)

spot = CryptoOKXSpot1m().load(
    "ETH-USDT", start_date="2026-10-05", end_date="2026-10-06", columns="full"
)
delivery = CryptoOKXDelivery1m().load(
    "ETH-USD-261225", start_date="2026-10-05", end_date="2026-10-06"
)
```

`.load()` date bounds follow existing inclusive timestamp semantics. An end
date at midnight includes that midnight bar, not an implied whole day. Omit
dates only for a small accepted series; a large result will be refused by
materialization limits rather than silently truncate or allocate all history.
`check_val=False` cannot disable checksums, exact schemas, native units,
provenance, product identity or time guards.

## 2. Schema, precision and resampling

Default OHLCV pandas columns:
`time,symbol,open,high,low,close,volume`.
`time` is timezone-naive UTC only in the pandas compatibility view. Typed
Arrow pages retain integer UTC milliseconds and explicit schema metadata.

`columns="full"` includes `quote_volume`, `volume_native`, `volume_ccy`,
native units, base/quote currencies, venue, market, contract type, expiry,
source/SHA256, ingestion/known time and quality flags. `volume` is BASE coin:

- Spot: native `vol` is base quantity, preserved as `volume_native` and `volume`.
- Derivatives: native `vol` is contracts; native `volCcy` supplies `volume`.
- `quote_volume` preserves native quote turnover; no current `ctVal` is used
  to convert historical values. Inverse contract volume is not called coin
  volume. Missing native volume must block a strict compatible release.
- Trade counts/taker buy base/quote fields remain NULL unless a separately
  versioned source is qualified; unknown is not zero.

Canonical/public amount profile is explicit per snapshot: daily
`Decimal128(38,18)`, minute `Decimal128(38,24)` where accepted, prices
`Decimal128(38,18)`. Metrics use amount24. No reader guesses scale, rounds an
overflow, casts mixed daily18/minute24 into a lossy common type, or consumes
private V1/V2 staging as canonical. If another source/instrument needs a
different exact profile it needs versioned acceptance, not a float fallback.

Arrow `.page()` / `.iter_batches()` are lossless Decimal APIs. Pandas
`.load()` / `.load_resampled()` intentionally convert final numerics to
float64 for compatibility with existing strategies; `DataFrame.attrs` marks
that conversion. Use typed chunks for exact accounting/reconciliation.

Resampling accepts unambiguous fixed UTC buckets such as `5m`,`15min`,`1h`,
`1d` (maximum31days); `1M` is rejected. It uses first open,last close,max
high,min low and SUM of both base and quote volumes. No volume means,
forward-fill or synthetic empty bars. Chunk/part boundaries do not reset a
bucket. `columns="full"` includes observed native-bar counts and
`RESAMPLED_PARTIAL_OR_GAPPED_BUCKET` when a bucket is incomplete. A requested
partial day/bucket is not claimed complete merely because all returned rows
are structurally valid.

## 3. Metrics semantics are venue-specific

```python
# AFTER release/installation and only for a released interval:
from data_loader import OKXFuturesMetrics5m
metrics = OKXFuturesMetrics5m().load(
    "ETH-USDT-SWAP", start_date="2026-11-10", end_date="2026-11-11", columns="full"
)
quality = OKXFuturesMetrics5m().coverage("ETH-USDT-SWAP")
```

Compatibility fields:

| Field | Meaning |
| --- | --- |
| `sum_open_interest` | Native OKX `oiCcy`, base coin |
| `sum_open_interest_value` | Native OKX `oiUsd`, USD |
| `open_interest_contracts` | Native `oi`, contracts |
| `count_long_short_ratio` | OKX account long/short population |
| `count_toptrader_long_short_ratio` | OKX top-account population |
| `sum_toptrader_long_short_ratio` | OKX top-position population |
| `sum_taker_long_short_vol_ratio` | NULL until per-instrument source qualification |

Names resemble Binance for consumer migration; they do not certify the same
population, units or timestamp publication latency. Field-level source
availability and gaps remain part of accepted coverage/quality. Missing cells
are NULL/NaN, never forward-filled/zero-filled. A family/currency taker series
cannot populate an instrument metric. Settled funding is an irregular native
event series, not a synthetic5m metric: use the already established funding
endpoint after its accepted instrument/interval coverage is confirmed. This
reader does not repeat funding into every5m bucket or claim the REST retention
window is full historical coverage.

## 4. Daily universes and matrices

One canonical long daily table supports `open,high,low,close,volume,quote_volume`.
The reader pivots only the requested feature/date/symbol set; there are not
six durable copies per universe. No integer truncation of crypto volume.

```python
# AFTER release/installation:
from data_loader import OKXDailyMatrix
daily = OKXDailyMatrix(market="SWAP")
close = daily.load("close", symbols=["ETH-USDT-SWAP", "BTC-USDT-SWAP"])
turnover = daily.load(
    "quote_volume", start_date="2026-10-05", end_date="2026-11-03",
    universe="top25_usdt_swap_previous_close", strict_pit=True,
)
features = daily.load_features(["close", "volume", "quote_volume"], symbols="ETH-USDT-SWAP")
```

Preset names: `core5_usdt_swap`, `all_crypto_usdt_swap`, `all_crypto_usdt_spot`,
`top25_usdt_swap_previous_close`, `top100_usdt_swap_previous_close`,
`top400_usdt_swap_previous_close`. A preset must have accepted membership for
each requested UTC day. Ranking uses the fully closed prior UTC day, never
today's ticker/current market cap. Top400 contains only real eligible IDs,
not padded symbols. Delivery daily requires concrete explicit IDs rather
than a swap universe.

`strict_pit=True` fails when historical membership/listing/delisting proof
or requested-day membership is absent. Causal previous-day ranking and
survivorship-free membership are distinct requirements. `strict_pit=False`
allows a clearly labelled observed-membership view but still rejects
same-day/future ranking; it does not claim point-in-time completeness.
Explicit symbols without a preset are a user-chosen fixed list, not a
historical universe. Wide output is capped at1,000,000cells.

## 5. Bounded research queries and cursors

For long backtests stream pages; do not concatenate all pages into RAM:

```python
# AFTER release; explicit half-open [start_ms,end_ms), UTC milliseconds:
reader = CryptoOKX1m()
cursor = None
while True:
    result = reader.page(
        "ETH-USDT-SWAP", start_ms=1791158400000, end_ms=1793750400000,
        columns=["time", "symbol", "open", "high", "low", "close", "volume", "quote_volume"],
        max_rows=4096, max_bytes=1024*1024, cursor=cursor,
    )
    strategy.consume(result["table"])  # caller-owned bounded Arrow table
    cursor = result["cursor"]
    if cursor is None:
        break
```

`iter_batches(instrument,start_ms=...,end_ms=...,...)` is the iterator form.
It holds one page at a time. A saved cursor binds snapshot/dataset/product,
native instrument,timeframe/range and column projection. It cannot continue
against a different query or newly published snapshot. A retained old
snapshot must be explicitly authorized by the accepted snapshot catalogue.

Per page:10seconds,≤4,096rows,64KiB–8MiB output,≤64MiB touched compressed
payload; each verified shard≤16MiB,≤65,536rows,≤16groups,≤16MiB decoded/group.
Hash and decode use the SAME bounded bytes, not uncharged duplicate disk IO.
The index prunes symbol/product/time before payload reads. Public index cache
is4MiB; cursor is at most4KiB. No network fallback or arbitrary SQL.

Convenience pandas APIs:≤250,000input rows,≤64MiB decoded input,
≤256MiB compressed source reads,30seconds and≤64MiB conservative output cap;
limits may be lowered, not silently raised. Resampling has one DuckDB thread,
128MiB query RAM and zero spill. `engine="pyarrow"` is accepted for direct
load; resampling uses bounded DuckDB only. Long history uses streaming pages
or explicit smaller ranges rather than disabling guards.

## 6. Public snapshot/index producer contract

Reuse existing `assert_loader_compatible`, `select_reference`, public safe-path
helpers and `read_verified_shard`; no new storage authority/framework exists.
All locators are root-relative below canonical storage. Production constructors
first require an accepted manifest dataset/contract, then accepted descriptor
SHA, then immutable index SHA. There is no private SQLite/provider shortcut.

Dataset IDs: `okx_ohlcv_1m_v1`, `okx_futures_metrics_5m_v1`,
`okx_daily_universe_v1`; loader contract `hmd-okx-venue-consumer-v1`.
Descriptor fields: `contract,dataset_id,status,source_proof_verified,
consumer_released,amount_scale,quality,index` with status
`ACCEPTED_PUBLIC_VENUE_SNAPSHOT`; index has `path,sha256,bytes`. These fields
must be the actual acceptance/publication result, never copied from fixtures.
Shards use `expected_schema(kind,amount_scale)` exactly including metadata.
Bars map stage `volume_unit` to canonical `base_currency`; source native units,
expiry and exact values remain. Acquisition `raw_json`/private journal receipts
are not public reader paths. Every bar must have source-qualified base AND
quote volumes; metrics are reconciled into unique per-symbol/time rows before
publication, retaining NULL/feature availability rather than fabricating joins.

Immutable SQLite index tables (producer maintains unique/non-overlap keys):

```sql
series(id,market,instrument,kind,interval,rows,first_ms,last_ms,
       base,quote,expiry_ms,source_complete,source_disposition)
-- UNIQUE(market,instrument,kind,interval)
parts(series_id,path,sha,bytes,rows,first_ms,last_ms)
-- Covering range index(series_id,last_ms,first_ms); strictly disjoint times.
coverage(series_id,start_ms,end_ms,expected,observed,missing)
universe(preset,effective_from_ms,effective_to_ms,instrument,
         ranking_day_ms,proof_verified)
-- UNIQUE(preset,effective_from_ms,instrument); UTC-day membership windows.
```

`kind` is `bars`/`metrics`; interval is `1m`,`1Dutc`/`5m`. Shards live under
`crypto/okx/ohlcv/...` or `crypto/okx/metrics/...`, never `state/`. Canonical
partition proposal remains product/resolution/symbol/year/month. Acceptance
must certify all shard hashes/schema/ordering/duplicates/native units,
coverage/source-disposition and historical membership proof. The reader
rechecks touched shards and immutable index identity; it is not a replacement
for full candidate audit or a claim of full history between disjoint intervals.

## 7. Bobby and Thanhvuong

Both users call the SAME accepted canonical storage and SDK contract. Each
uses their own `pool_alpha/.venv`/kernel and the exact approved code-only wheel
when V04 is published. Thanhvuong does not need Bobby's venv, source checkout,
sudo, private state, collectors or credentials. Existing reader-group access
must allow canonical read/traverse and deny writes; a wheel install alone
does not grant data access. This source-only phase changes neither user's
environment or ACLs. The release packet must publish the real wheel/checksum,
install steps and actual import/read/denied-write evidence for both users.

## 8. What is still required

Tests in `tests/test_okx_venue_reader.py` use synthetic snapshots and do NOT
qualify a provider or dataset. V04 production gates still require: settled
candidate writer, exact all-row/source/profile/coverage audit, canonical
compaction/reconciliation, measured bounded real-query benchmark, reviewed
exports/code-only wheel, installed regression, real Bobby/Thanhvuong ACL/read
tests, additive manifest publication and public smoke. Incremental/updater
activation has its own V05 resource/service gate. Neither this document nor
the reader can claim that V02, full1m backfill, all daily universes or automatic
updating are already complete.
