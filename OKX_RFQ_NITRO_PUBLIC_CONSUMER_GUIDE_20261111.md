# OKX RFQ/Nitro — canonical reader contract v1

Current acceptance: **full snapshot audit PASS; publication blocked before CAS**.
The final immutable path, wheel checksum, coverage and measured results will
be recorded here from the packet L receipt, never from an assumed live status.

## Imports and bounded reads

The new code-only reader is `primus-historical-market-data==0.1.0rc9`.
Both imports reference the same implementation:

```python
from data_loader import HistoricalRfqExecutions, HistoricalNitroHistory
# Equivalent: from primus.historical_market_data import HistoricalRfqExecutions, HistoricalNitroHistory

root = "/srv/primus/historical-market-data/storage"
rfq = HistoricalRfqExecutions(storage_root=root)
nitro = HistoricalNitroHistory(storage_root=root)

print(nitro.coverage(
    dataset="nitro_candle", instrument="ETH-USDT_ETH-USDT-SWAP", bar="1m"
))

# Source timestamps and query bounds are UTC milliseconds; [start_ms, end_ms).
for batch in nitro.iter_batches(
    dataset="nitro_candle", instrument="ETH-USDT_ETH-USDT-SWAP", bar="1m",
    start_ms=1714003200000, end_ms=1794441600000,
    max_rows=512, max_bytes=1024*1024,
):
    # Process/release each batch; do not list()/concat the entire range.
    pass

page = rfq.page(
    dataset="rfq_leg", instrument="ETH-USDT",
    start_ms=1654819200000, end_ms=1654905600000,
    max_rows=128, max_bytes=1024*1024,
)
table = page["table"]  # Arrow; exact Decimal128(38,18), not float conversion.
# Next page: identical query, cursor=page["cursor"]. None means query exhausted,
# NOT proof that the provider's complete history has been captured.
```

Default root resolves `HISTORICAL_MARKET_DATA_ROOT`, then `DATA_ROOT`, then
package-adjacent storage. Set the canonical root explicitly or export
`HISTORICAL_MARKET_DATA_ROOT=/srv/primus/historical-market-data/storage`.
No raw/private-state path is needed or supported by these public readers.
The Arrow page API is intentionally separate from legacy DataFrame `load_data`.
No existing OHLCV endpoint signature or resampling semantics change.

## Dataset names and identities

| Class | `dataset` | Explicit identity |
| --- | --- | --- |
| HistoricalRfqExecutions | rfq_package | ETH_PACKAGE |
| HistoricalRfqExecutions | rfq_leg | concrete leg instrument, e.g. ETH-USDT |
| HistoricalRfqExecutions | rfq_cursor_anomaly | the source anomaly's instrument from coverage |
| HistoricalNitroHistory | nitro_candle | native spread ID; bar=1m or 1Dutc required |
| HistoricalNitroHistory | nitro_book_l5 | captured native spread ID; no bar |
| HistoricalNitroHistory | nitro_metadata, nitro_gap | native spread/source identity from coverage |
| HistoricalNitroHistory | nitro_trade | only actual observations; empty is valid |

Exact available series/ranges/counts are the immutable public `release.json`
coverage inventory. The descriptor reports materialization watermarks, excluded
pending rows and source EOF/in-progress dispositions. A captured group marked
OLDER_CURSOR_IN_PROGRESS is a frozen checkpoint, not assurance of a running
collector. Current finite pilot stopped safely on a monitor gate; L does not
restart it. Blocked free Tardis samples are excluded, not silently certified.

## Quality and backtest semantics

- RFQ public executions are **prints, not firm quotes or guaranteed fills**.
  Preserve package IDs/ratios and all mixed-underlying legs. Availability is
  modeled execution+15minutes, not an observed publication timestamp.
- Order is event time then ingest row ID, not publication/knowledge-time order.
  Preserve event/received/ingested/modeled availability timestamps separately.
  Strategies must enforce their knowledge-time policy and retain all revisions.
- Nitro signed spread prices and source-native quantities are retained. Do not
  assume a quantity is ETH, or apply current conversion/rules to historical rows.
- Native L5 means observations actually captured, with explicit connection
  gaps. It is NOT free historical L100/depth backfill from2024; candles cannot
  reconstruct a historical book. No gap forward-fill/reconnect repair/fill claim.
- Metadata has observation vintage, not proven historical tick/lot/rule vintage.
- Parquet origin metadata remains PRIVATE_CANDIDATE_NOT_RELEASED. The accepted
  public descriptor+manifest is the release envelope; file history is not erased.

## RAM, pagination and integrity

Default512rows/1MiB; hard maximum4096rows/8MiB output. Typed SQLite index uses
`(series_id,event_ms,row_id)` range seek, not JSON scanning of full history.
The reader validates the immutable index once per instance, then checks its
file identity per page. Reuse a reader instance instead of recreating per row.

Each page reads only selected immutable Parquet parts:32MiB compressed/part,
48MiB decoded footer bound/16MiB Arrow table,128MiB checksum budget/page and
cooperative10s deadline. Full selected-part SHA/schema/footer checks are not
disabled for speed. Cursor binds snapshot/index hash/query and half-open range;
it cannot be reused for another range, timeframe, instrument or future release.

The index contains only public locators/series/counts/digests, not the private
collector ledger/payload DB. Parquet uses existing dataset/day partitions and
exact same-volume hardlinks; no duplicate payload lake and no need to load a
month into RAM. This narrow point-reader uses locator+Arrow rather than forcing
a full-range DuckDB scan; it preserves typed Parquet for downstream analytics.

## Bobby and Thanhvuong

Both use their own `~/pool_alpha/.venv` and the same canonical storage path.
Reader GID996 grants Thanhvuong read/traverse only; no storage/venv write or
private state/logs/secret access is added. Packet L tests the new pinned wheel
using each user's actual Linux identity without modifying their environments.

The existing venv/kernel is NOT automatically upgraded: an older rc8 wheel
cannot import these two classes. Installing/updating the wheel in a user's
own uv project is a separate explicit consumer action. Do not run sudo pip or
change another user's shared venv to make an import succeed.

Publication authority and limits:
[packet L](OKX_RFQ_NITRO_RELEASE_PACKET_20261111.md).
Native ETH options/delivery remain a separate contract:
[packet R consumer guide](OKX_NATIVE_ETH_CONSUMER_RELEASE_20261111.md).
