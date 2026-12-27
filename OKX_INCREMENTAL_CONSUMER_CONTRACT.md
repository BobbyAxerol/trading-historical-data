# OKX incremental consumer contract — H05–H10

## Current operational note — 18 November 2026

The11November status paragraphs below are historical. The current pinned
manifest is `pass` at
`1e1f71b932231335e4942bddb6c95373d3771d9ec2d0f2ce3b4132d57350bec9`;
it includes venue1m/metrics/daily, accepted core reference profiles, RFQ
executions and Nitro history. This does **not** publish held A1/S1/T1 data or
claim full history. The three installed user environments match readerrc13.
Metadata-only preflight is not actual data-query or commissioning evidence.
F4's three updater timers are still not-found/inactive. Current paths, user
environments, readonly checks, gates and distinctions are in the
[18November operator runbook](OKX_F4_OPERATOR_RUNBOOK_20261118.md).
No import/schema/endpoint or manifest changed in this documentation update.

Status11Nov2026,20:26VN: **rc8 native ETH options/delivery R RELEASED**, alongside
accepted CORE30. Explicit-ID native replay/observed BBO/as-of is public; other
candidate financial/index/rules/auto-ATM capabilities remain separately gated.
No user venv was automatically changed. [Actual release, public artifact and
consumer instructions](OKX_NATIVE_ETH_CONSUMER_RELEASE_20261111.md).
This document is the
handoff for the concurrently upgraded QuantBT engine, not a claim that this
repository tested or modified that engine.

<a id="owner-decision-full-chain-and-reader-selection--11nov2026"></a>

## Owner decision: full chain and reader selection — 11Nov2026

Complete the current30-day native ETH full-chain batch unchanged, with ONE
canonical representation. Reader selection is independent of stored scope:
strategy-specified concrete IDs/qualified filters or a future causal ATM±20%
preset, plus held-leg coverage outside the entry band. Seek by member/time/
row-group and stream byte-bounded batches/cursors; do not eagerly load/filter
a whole chain/month or duplicate its full history as an ATM dataset.

**Status matters:** rc8 explicit-ID book/quote/as-of interfaces below were
published by packetR at20:26:40VN. Automatic ATM selection still requires accepted
causal fresh ETH/USD index, identity/rules and reader evidence; it is NOT
enabled or a new runnable parameter merely because full-chain Parquet exists.
The H07-S early-filter/pause/reference runtime proposal was withdrawn for this
batch; its offline helper/tests are future-pilot work only. No endpoint/schema
or current pinned reader code changed in this decision.

After the current work, a separately scoped RFQ/Liquidity Marketplace source
study is requested. This document does not expose an RFQ endpoint or imply
public prints are firm executable quotes. See
[guide§44](<QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md#okx-full-chain-reader-decision-20261111>)
and [current tracker](implementation_plan.md#okx-full-chain-reader-decision-20261111).

Owner clarification2026-11-09: **this is the shared producer contract, not a
request to integrate two repositories**. Historical Data owns source quality,
schema/units/time, coverage, bounded delivery and cursor conformance. QuantBT
owns its implementation, economic state and transactions. Its deployment is
not an acceptance gate here. Older guide statements demanding deployed-engine
acceptance are superseded by [guide §35](<QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md#okx-contract-ownership-native-qualification>).

Machine-readable version: [okx_consumer_contract_v1.json](configs/okx_consumer_contract_v1.json).
Contract publication does not itself promote candidate datasets. Manifest
compatibility and exact source coverage remain mandatory, independently of
which consumer implements this contract. Breaking field/type/unit/time/null
semantics require a new contract version; existing legacy loaders stay intact.

## 1. Available interfaces and authority

| Interface exported by `data_loader` and `primus.historical_market_data` | Contract/status |
|---|---|
| `HistoricalOrderBook`, `HistoricalDataCoverage` | Accepted native CORE30 + ETH coin options/delivery R, `hmd-okx-books-v1` |
| `OkxIncrementalAdapter` | Candidate `hmd-okx-incremental-v1`; 2–4 accepted CORE30 book streams |
| `OkxFundingRates`, `OkxBorrowRates`, `HistoricalTrades`, `OkxMarketHistory` | Candidate `hmd-okx-core-history-v1`; shared dataset is **not released** |
| `HistoricalInstrumentRules` | Candidate bitemporal rules; current observations never backdated |
| `HistoricalOptionChain`, `HistoricalOptionEvents` | R-released explicit native ETH coin option books/derived observed BBO/as-of; auto-ATM/index/events outside native books remain gated |

These are Python interfaces, not HTTP services. Readers perform no provider
requests, trades, raw deletion or canonical writes. Existing loaders and
defaults remain unchanged. Do not point a researcher at private acceptance
`shadow-storage` or disable the manifest gate to make an example run.

## 2. Pull, ownership and ordering

`open_replay` requires timezone-aware, strict `[start_date,end_date)` dates,
`venue="OKX"`, explicit instruments, native depth up to100 and `check_val=True`.
Start with the [rc7 request/profile parameters](CONSUMER_ENDPOINTS.md#okx-core30--released-native-l100-replay).
The adapter adds a run ID, engine version/config SHA256, positive maximum
quote age, nonnegative cross-leg skew and `missing_policy="raise"` or
`"mark_invalid"`. No default relaxation of stale legs is applied.

- Pull only: one outstanding batch, zero background prefetch; next batch
  requires ACK. No historical list/concat or independent backtest per chunk.
- `target_bytes`:256KiB–8MiB **combined** accounted Python-frame budget,
  conservative object allowances; not a whole-process/engine RSS guarantee.
- At most one source Arrow batch per leg, one merge head per stream and one
  staged complete frame. Consumer must release each batch, not retain history.
- Each immutable `CausalFrame` contains the triggering `TapeEvent`, latest
  eligible native books, `valid` and explicit `issues`. Sparse past context
  may exist even when that leg emits no event during the requested interval.
- Ordering is `(known_ms,event_ms,declared stream order)`, preserving physical
  source order inside equal-time streams. Cross-stream tie-break is a
  simulation convention, **not** observed matching-engine global order.
- Archive book time is push time. `known_ms=event_ms` is an explicitly recorded
  historical-availability assumption, not a measured receive/publication time.
- Missing/future/stale/skew/empty executable-side context rejects or marks
  invalid according to policy. Do not treat `valid=False` as executable.
- Prices and quantities are int64 scale9. Spot quantities are BETH/ETH;
  swaps are **contracts**, not ETH/USD. No conversion or queue model is supplied.

Admission is **per process**, not host-wide notebook accounting. Operators
still need a shared heavy-job gate and container limits; engine memory,
rolling arrays, orders, output buffers and retained batches are additional.

## 3. ACK and durable recovery

Fetched source continuation is not consumed progress. For each batch:

1. Advance one retained engine (orders/positions/windows/timers/financial/RNG).
2. Stage idempotent output keyed by run ID and batch sequence.
3. Call `replay.ack(batch.batch_id, engine_checkpoint=..., output_commit=...)`.
4. **Atomically persist the returned checkpoint, engine state and output commit
   in the consumer's own durable transaction.** Only then fetch more input.

Required engine checkpoint keys: `engine_version`, `config_sha256`,
`portfolio`, `orders`, `rolling`, `timers`, `financial`, `rng`; JSON-safe,
up to4MiB. Nested formats belong to the pinned engine version. Pending
latency/queue assumptions must live in its orders/timers/config, not be lost.
`output_commit` is exactly `{run_id, sequence, sha256}` with a lowercase hex
SHA256. This library validates linkage but does **not** write a database or
make the consumer's output durable.

Returned checkpoint pins contract/config, run/engine identity, each immutable
source snapshot and consumed cursor, acknowledged joint book state, sequence,
engine/output documents and previous checkpoint hash. Restart with that exact
configuration and the **last durably committed checkpoint**. UnACKed fetched
input is replayed. Changed snapshot/config/hash fails closed. No claim of
exactly-once recovery follows merely from receiving a JSON checkpoint.

```python
# Protocol sketch for the QuantBT owner: engine/run_store are counterpart
# interfaces, NOT objects implemented or deployed by this repository.
from data_loader import OkxIncrementalAdapter

with OkxIncrementalAdapter().open_replay(
    venue="OKX", instruments=["BETH-ETH", "ETH-USDT"],
    start_date="2026-10-20T00:00:01Z", end_date="2026-10-20T00:00:05Z",
    end_exclusive=True, depth=100, check_val=True,
    run_id=run_id, engine_version=engine.version,
    engine_config_sha256=engine.config_sha256,
    max_age_ms=300000, max_skew_ms=300000, missing_policy="raise",
    target_bytes=256*1024, checkpoint=run_store.last_committed_checkpoint(),
) as replay:
    for batch in replay:
        # engine retains state; never instantiate a new engine per batch.
        staged = engine.consume(batch.frames)
        checkpoint = replay.ack(
            batch.batch_id, engine_checkpoint=engine.checkpoint(),
            output_commit=staged.commit_identity(batch.sequence),
        )
        run_store.atomic_commit(staged, checkpoint)
        del batch
```

The300s freshness values above reproduce the measured sparse-BETH test.
They are **not** a recommended execution tolerance for an arbitrage alpha.
Choose a justified tighter policy; stale source views must then fail/mark.

## 4. Non-book schema and examples after an approved release

All requests require explicit identities, UTC half-open range and `check_val=True`.
Rows include venue/entity, instrument/currency, event time, observation time,
known-time assumption, source endpoint/hash/raw provenance and exact Decimal
values. Rates use Decimal128(38,24); prices/quantities Decimal128(38,18),
inexact scale/overflow rejected. Page Parquet uses Zstd6/statistics and small
row groups; DuckDB supports these numeric types without JSON number parsing.

```python
from data_loader import OkxFundingRates, OkxBorrowRates, OkxMarketHistory

# NOT enabled on the shared manifest yet; examples specify future contracts.
settled = OkxFundingRates().load(
    instruments=["ETH-USDT-SWAP"], series_kind="settlement",
    start_date="2026-10-01T00:00:00Z", end_date="2026-11-01T00:00:00Z",
    end_exclusive=True, check_val=True,
)
borrow = OkxBorrowRates().load(
    currencies=["ETH"], rate_role="public_borrow", native_rate_basis="annual",
    product_scope="public_savings_borrow_reference",
    start_date="2026-10-01T00:00:00Z", end_date="2026-11-01T00:00:00Z",
    end_exclusive=True, check_val=True,
)
```

`load_data("okx_funding_rates",...)`, `"okx_borrow_rates"`,
`"historical_trades"`, `"okx_market_history"` are additive rc8 routes using the
same explicit arguments. `symbols`, implicit timeframe/resample and `limit`
truncation are rejected. Eager load caps at200000rows. Use `.iter_batches`
with explicit `kind`, `identities` and matching role filters for larger ranges;
each identity streams separately, **not** a globally merged financial timeline.

Funding `realizedRate` is settlement; retrospective `fundingRate` is not a
pre-settlement forecast vintage. Public borrow `rate` is annual reference,
distinct from `lendingRate`, account hourly costs and borrowing capacity.
Daily OHLC/index/mark bars become known at bar **end**, not open label.
Current capture is daily; no1m data is implied. Source retention/budget gaps
remain explicit. The pager now seeds trade history by exclusive end timestamp
once, then continues by trade ID, preserving every same-ms record.
See [official OKX API field semantics](https://www.okx.com/docs-v5/en/).

`TapeEvent`/`CausalMerge` support typed financial/reference events, but joining
accepted real financial streams into the public grouped-book adapter and
deployed engine is **not yet validated**. Synthetic financial boundary tests
are not a substitute for that integration.

## 5. Option selection and producer/consumer boundary

Selection is exact inclusive `0.8*S <= strike <= 1.2*S`, causal fresh ETH/USD
index, both rights and all unexpired eligible expiries. No hidden DTE prune,
current-chain survivorship filter, proxy quote or Binance execution fallback.
Held contracts outside band need accepted execution coverage or the run blocks;
never silently drop/force-close them. Missing dated factors are not filled
from today's registry. Observed expiry fixing price is USD index, **not** coin
premium, payoff amount or historical contract factor proof.

QuantBT independently validates its orders/fills/PnL, portfolio/financial
events and atomic engine/input/output commit. These are documented consumer
obligations, **not pending integration work or release gates in this repo**.
Historical Data tests the actual-source schema, input ordering, chunk/cursor
equivalence, ACK protocol and rejection paths; it makes no consumer-PnL claim.

## 6. Native ETH option/delivery book and observed BBO contract

R-released rc8 adds dated `ETH-USD-YYMMDD` delivery and
`ETH-USD-YYMMDD-strike-C/P` options to `HistoricalOrderBook.open_replay` with
the same book schema and bounded physical continuation. It does not extend
`OkxIncrementalAdapter`'s currently CORE-only multi-leg scope. A dated contract
must be listed in the hash-pinned accepted derivative bundle; filenames alone
and successful transport conversion do not authorize reads.

Multi-day availability is per native instrument, not the union of all chain
files. Coverage reports expose `coverage_intervals` (`start_ms`, `end_ms`).
A request must fit wholly in ONE accepted interval. A missing member day
does not block reads inside another accepted interval, but a request spanning
the gap fails; the reader never uses an old pre-gap state as its bootstrap.
Each new interval starts at its own first source snapshot, not midnight.
This is additive reader behavior/metadata; book column types and endpoint
names stay unchanged. PacketR published60family/day files05Oct–03Nov2026;
per-instrument accepted intervals remain authoritative, not family-wide dates.

Native book columns/types are specified in the JSON contract. `price` and
`quantity` are exact scaled int64 (`value / 10**9`), not float. Option price is
ETH premium, delivery price is USD; both quantities are CONTRACTS, settlement
ETH. Current `ctVal`, `ctMult`, tick bands or exchange rates are never backdated.
Economic conversion remains false until qualified dated factors exist.

Source quality is not exchange-feed continuity: the qualified Nov1 pilot
observed44 delivery and32 option snapshot-barrier differences. Snapshots reset
state; absent venue sequences/checksums, these do not establish either
corruption or lossless continuity. Quality reports expose per-instrument
barrier totals/differences and reset policy. See
[H07 source/test/quality evidence](OKX_H07_NATIVE_QUALIFICATION_20261109.md).

`HistoricalOptionEvents.iter_batches(event_kind="book"|"quote")` takes at most
64 explicit ETH coin option IDs and yields separate per-instrument streams,
not a global time merge. Quotes are observed BBO **derived from reconstructed
native books**, not an independently downloaded ticker/trade series. The BBO
schema is `okx.observed_option_bbo.v1`; four price/quantity fields use
Decimal128(38,18), empty sides are null and `executable_bbo=False`. All same-ms
source observations remain distinct through physical `source_cursor`.

`HistoricalOptionChain.load_asof(..., selection_policy="explicit_instruments",
instruments=[...], max_quote_age_ms=...)` returns latest source-order quotes
at or before as-of, rejecting stale/future/missing data. It never silently
applies an ATM filter. Default +/-20% automatic selection still requires an
accepted causal fresh ETH/USD index and dated rules; a daily candle/current
spot proxy is not enough. Requests reaching expiry08:00UTC fail coverage;
the native-ID expiry convention is labelled, not historical-rule certification.

Example with the PUBLIC rc8 derivative release (resolve actual instrument
coverage first; do not redirect consumers to private validation roots):

```python
from data_loader import HistoricalOrderBook, HistoricalOptionEvents, HistoricalOptionChain

with HistoricalOrderBook().open_replay(
    venue="OKX", instruments=["ETH-USD-261127-2000-C"],
    start_date="2026-11-01T00:00:00Z", end_date="2026-11-01T00:01:00Z",
    end_exclusive=True, depth=100, check_val=True, target_bytes=1024*1024,
) as replay:
    for batch in replay.iter_batches(max_rows=1024):
        # Inspect one bounded batch; a consumer can feed its existing state here.
        print(batch.num_rows, batch.schema.metadata)
        delivered_cursor = replay.continuation  # NOT a committed engine ACK

quotes = HistoricalOptionChain().load_asof(
    venue="OKX", underlying="ETH", settlement_scope="coin",
    as_of="2026-11-01T00:00:01Z", quote_source="observed",
    max_quote_age_ms=120000, selection_policy="explicit_instruments",
    instruments=["ETH-USD-261127-2000-C"], check_val=True,
)
```

The instrument above illustrates the request shape, not a promise it belongs
to every release. Resolve accepted coverage first. After processing, release
each batch rather than collecting/concatenating the full historical range.

Error contract: `BookReplayUnavailable` rejects absent/unaccepted/unsupported
coverage; `OkxArchiveError` rejects invalid state/cursor/depth/byte requests;
`ReaderResourceBusy` means the process-local public replay slot is occupied;
`OkxHistoryUnavailable` rejects unsupported quote/filter/history policies.
Do not retry schema/hash/stale-data errors as transient HTTP failures: readers
make no network calls. Choose an adequate byte ceiling if one complete native
state cannot fit, and explicit host-level admission if running many processes.

## 7. H10-A release readiness and consumer handoff

Update11Nov2026,20:26:40VN: R is PUBLISHED after actual60/60/installed-reader
acceptance and both real Linux identities passed native endpoint and ACL checks.
Manifest2f899dd6...,13datasets; exact public rc8 SHA39ea6762... . Old failed
queues/controller/runner artifacts are retained, not reused or silently reset.
No private-state wheel/root or manifest bypass is needed. Exact artifact,
commands and truthful limitations: [current release guide](OKX_NATIVE_ETH_CONSUMER_RELEASE_20261111.md).

Historical H10-A was preparation/fixture-testing, not shared activation. Its read-only
planner prepares `okx_eth_coin_derivatives_v1` root-relative metadata and an
additive proposed manifest. Shared CORE30 rc7 and legacy imports/roots remain
unchanged. No wheel was installed, canonical part rewritten or raw removed.
The [H10-A report](OKX_H10A_RELEASE_PREPARATION_20261110.md) records tests,
operator status and the exact remaining R checks; a metadata plan is NOT R.

After the successful native derivative R publication, Bobby/Thanhvuong/services
install ONLY the exact reviewed public wheel into their own environment if
they need the new routes. R did not change their venv/kernel automatically.
Use logical host root `/srv/primus/historical-market-data/storage`, not the
physical `/mnt` path or private operator state. Container consumers mount
that root read-only, e.g. `/data`, with reader-group access; never mount state
or grant storage write access. A notebook importing an older wheel needs a
kernel restart after its independently approved upgrade.

For each explicit native instrument and half-open UTC request:

1. Call `HistoricalDataCoverage().check(request).require("book_replay")`;
   use reported accepted intervals, not an assumed midnight/full-month range.
2. Open `HistoricalOrderBook().open_replay(**request,target_bytes=1024*1024)`.
   Consume and discard each `iter_batches(max_rows=1024)` batch. Quantity is
   CONTRACTS; options price is ETH premium, delivery price is USD, scale9.
3. Persist `replay.continuation` only together with the consumer's committed
   state/output. Resume the SAME request/release with `after=cursor`; no
   per-chunk engine reinitialization, list/concat or background whole-range fetch.
4. Option observed BBO/as-of routes are shown in§6; empty sides stay null.
   Coverage gaps, before-bootstrap/expiry, stale/future quotes and changed
   source/schema/cursor fail closed. HTTP retries/backoff cannot repair them:
   these readers do no network IO. Expected thin books are not padded to100.

Native derivative replay/derived BBO is NOT automatic ATM±20% selection,
dated ctVal/ctMult economics, verified venue sequence, queue/latency/fill model
or derivative grouped multi-leg support. Those capabilities need their own
actual-source gates; do not relabel current rules/daily candles as historical
causal factors. QuantBT adopts the published contract independently.
