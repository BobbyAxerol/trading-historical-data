# OKX non-book S1/T1 consumer contract v1

## Availability — not published yet

This is the **additive source contract** `OkxNonbookHistory`, proposed dataset
`okx_nonbook_history_v1` / contract `hmd-okx-nonbook-history-v1`. The currently
installed wheels, kernels, accepted manifest, `HistoricalTrades`,
`OkxMarketHistory`, funding/borrow and RFQ/Nitro endpoints are unchanged.
Do not install from checkout or bypass the manifest to use private candidates.

The example below becomes runnable only after approved full acceptance,
publication and installation of a wheel containing this new class. Until then,
an old installed wheel can raise ImportError; a new unaccepted dataset must fail
closed. This document is not a claim that T1's full 30-day inventory is complete.

## Users and services

- Bobby: keep `/home/bobby/pool_alpha` and its existing uv environment/kernel.
- Thanhvuong: keep **his own** `/home/thanhvuong/pool_alpha` and its environment,
  not Bobby's `.venv`; same storage and reader contract, separate Python packages.
- Reader user/service account must have existing `primus-market-data-readers`
  access, traversal and read-only canonical storage. It needs no sudo, Docker,
  secret, journal access or collector permission to query data.
- Stable root: `/srv/primus/historical-market-data/storage`, the guarded binding
  to the data volume. Declare `HISTORICAL_MARKET_DATA_ROOT` explicitly in service
  environment, or pass `storage_root` as below. No CWD-relative private state.
- Future authorized wheel deployment is separate. This source change does not
  run `uv sync`, change kernels, install packages or grant ACLs.

After that deployment, use your existing environment's Python. Both Linux users
run the **same Python code**; Linux ACL controls storage, not the class name:

```python
from data_loader import OkxNonbookHistory

reader = OkxNonbookHistory(
    storage_root="/srv/primus/historical-market-data/storage",
    # snapshot_id="<accepted release descriptor SHA256>"  # optional retained pin
)
quality = reader.coverage(kind="trades", instrument="ETH-USDT-SWAP")
print(quality)

# UTC Unix milliseconds: [2026-10-05T00:00Z, 2026-10-06T00:00Z).
query = dict(kind="trades", instrument="ETH-USDT-SWAP",
             start_ms=1791158400000, end_ms=1791244800000,
             max_rows=512, max_bytes=1024**2)
cursor = None
while True:
    page = reader.page(**query, cursor=cursor)
    table = page["table"]  # owned pyarrow.Table, exact Decimal columns
    # Process this chunk; do not append every chunk into a history-sized list.
    # Release table / strategy buffers before requesting the next page.
    cursor = page["cursor"]
    if cursor is None:
        break
```

For bars/mark/index set `kind` and **native** `bar="1m"`:

```python
for batch in reader.iter_batches(
    kind="bars", instrument="BETH-ETH", bar="1m",
    start_ms=1791158400000, end_ms=1791244800000,
    max_rows=512, max_bytes=1024**2,
):
    frame = batch.to_pandas()  # one chunk only; Decimal stays exact
    # Compute signals / update your bounded strategy state here.
```

Other explicit IDs: `ETH-USDT`, `ETH-USD-SWAP`, `ETH-USDT-SWAP`, a concrete
delivery such as `ETH-USD-261225`, or a concrete option such as
`ETH-USD-261225-2500-C`. Availability comes from `coverage`, not these examples.
No implicit option-chain expansion or synthetic delivery alias is provided.

## Query, memory and cursor semantics

Exact numeric profile is pinned by the immutable release descriptor, not chosen
by the caller. Legacy snapshots retain `(38,18)` price/amount and `(38,24)` rate
columns. The additive non-book profile
`decimal128_rates24_prices18_amounts24_v2` keeps price/OHLC/rates unchanged and
uses **Decimal(38,24)** for quantity/volume/volume_ccy/volume_quote. It preserves
native source values such as `0.0060349999999999996` without float conversion or
lot-size rounding. Amounts requiring >24 fractional or >14 integer digits refuse
acceptance; mixed-profile compaction must be lossless. Column names/units/query
shape are unchanged. Unknown profiles or descriptor/part schema drift refuse
reads. See [precision evidence and recovery gates](../OKX_T1_PRECISION_RECOVERY_20261112.md).
This source capability does not publish/install a new reader or alter a live SDK.

- One explicit instrument + `kind` per query; trades take no `bar`, other kinds
  take `1m`. Query time is `[start_ms,end_ms)` UTC, not local archive filename time.
- Limits: 1–4096 rows AND 64 KiB–8 MiB owned Arrow payload per page; default
  512 rows / 1 MiB. These are **output** limits, not total Python RSS guarantees.
- One input shard ≤4096 rows / 8 MiB decoded, 16 MiB compressed; one page reads
  at most 64 MiB of compressed parts with a 10-second guard. Decoder/temporary
  Python objects and strategy state add overhead; measure RSS in real benchmark.
- Public SQLite contains **shard metadata**, not one row per trade, and is opened
  read-only/immutable with a 4 MiB cache. Private dedupe/revision SQLite is never
  a reader dependency. Sorted shards permit instrument/time/keyset pruning.
- Cursor is opaque and bound to descriptor SHA + instrument/kind/bar/exact range;
  keep the exact query and explicit accepted `snapshot_id` when resuming later.
  Cursor mismatch/corrupt hash/order/unsafe path/size drift stops, never falls back.
- Order: event time, numeric trade ID (length then digits), event key. Closed bars
  have modeled availability at minute end. Event time is not measured publication
  time; backtests must use `known_from_ms` and honor this modeling assumption.
- No eager unbounded `.load()`; no sleeps, retries, network or arbitrary SQL in
  reader. An empty result is not proof that the exchange had no missing history.

## Schema and quality

Same exact Arrow schema as existing history storage, not an OHLCV-only projection:

| Fields | Meaning |
| --- | --- |
| `event_ts_ms`, `observed_at_ms`, `known_from_ms` | UTC milliseconds; source event, capture, modeled availability |
| `instrument`, `series_kind`, `bar` | concrete instrument and native series/resolution |
| `price`, `open/high/low/close` | Decimal128(38,18); no float coercion or precision truncation |
| `quantity`, volume fields | Descriptor-pinned amount scale: legacy(38,18), additive non-book V2(38,24); no rounding |
| `native_quantity_unit` | spot base coin; derivative `CONTRACTS`; mark/index have no quantity |
| `source_endpoint`, `source_sha256`, `raw_json`, `event_key` | exact provenance; raw archive lineage retained without signed URL |
| `trade_id`, `aggressor_side`, `mechanism` | native execution fields; unknown mechanism is not labeled CLOB |
| `capacity_observed` | false; no queue position, fill guarantee or borrow-capacity claim |

Rates retain their existing Decimal128(38,24) schema in the shared schema, but
this additive class does **not** replace the released funding/borrow readers.
Values exceeding exact precision fail closed and require reviewed schema/profile
evolution; never round silently or reinterpret native units to make ingestion pass.

`coverage()` reports row count/min/max, observed largest gap, native unit and exact
expected intervals. `continuity_certified` refers **only** to declared audited
intervals; it does not bridge disjoint intervals or certify all exchange history.
Trades have no expected minute cadence. Zero-volume confirmed source bars are
valid bars; unobserved minutes are not filled. Same-value duplicates are counted
and collapsed; conflicting revisions block a candidate pending an explicit policy.

Full acceptance must retain file-inventory/CRC/REST-overlap source proof in
addition to numeric audit. Reader quality flags and provenance are part of the
consumer contract, not warnings that a backtest may discard automatically.
