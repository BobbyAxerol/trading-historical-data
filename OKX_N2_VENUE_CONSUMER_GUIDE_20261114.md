# OKX native venue reader — N2 consumer guide

N204 audit02:33VN: private core5 data checks passed, but its native execution
profile is **not qualified for commissioning**. No new public snapshot or
updater timer; the coverage/artifact below remain unchanged. See [correction,
exact data windows and outstanding gates](OKX_N204_CANARY_STATUS_20261114.md).

## Release gate

**PUBLISHED at01:57VN14Nov2026**, reader `0.1.0rc12`. Actual
`n203-v3/completion.json` status is
`N203_THREE_VENUE_DATASETS_PUBLIC_NATIVE_USERS_PASS`; Bobby and Thanhvuong
both passed public endpoints/cursors/resampling/features and reader isolation.
Manifest SHA256:
`c90db937643c344d084f6cff6f48ab7e0fa1233072f3238385268e3b34727b89`.
Completion SHA256:
`9de6f01e081503678b2c6696804723f3f141ae0c5fef102ad7189cbbc909af1d`.
Existing Binance and released OKX book/RFQ/reference interfaces are unchanged.
No notebook kernel or user environment is upgraded. Non-book248 acceptance
remains FIT_STOP; no `okx_nonbook_history_v1` entry was added.

Reader wheel SHA256:
`fd95ac1de9b0861254d54f0850854f1600bd4e4953b54c928c3fc579dc280c14`.
Its verified public path is:

```text
/srv/primus/historical-market-data/storage/crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=20261114N2v1/primus_historical_market_data-0.1.0rc12-py3-none-any.whl
```

## Bobby and Thanhvuong: separate Linux users, separate environments

Use your OWN `/home/<user>/pool_alpha/.venv/bin/python`, not Bobby's directory
or interpreter when logged in as Thanhvuong. The accepted reader GID996 grants
only public storage read/traverse, not writer/private-state/environment access.
The tested dependencies are Python3.12, pandas2.3.3, pyarrow24.0.0 and
duckdb1.5.5. Agent tests do not install anything into either user's venv.

For a fresh process, load the verified artifact without installing it:

```python
import hashlib
import sys
from pathlib import Path

wheel = Path(
    "/srv/primus/historical-market-data/storage/crypto/okx/ohlcv/"
    "dataset=okx_ohlcv_1m_v1/snapshot=20261114N2v1/"
    "primus_historical_market_data-0.1.0rc12-py3-none-any.whl"
)
assert hashlib.sha256(wheel.read_bytes()).hexdigest() == (
    "fd95ac1de9b0861254d54f0850854f1600bd4e4953b54c928c3fc579dc280c14"
)
sys.path.insert(0, str(wheel))
from data_loader import CryptoOKX1m, OKXFuturesMetrics5m, OKXDailyMatrix
```

Start a fresh Python process/kernel if `data_loader` was already imported;
changing `sys.path` does not replace cached modules. Normal installed-package
imports use the same endpoints, but installing this artifact is a separate
user-controlled environment change, not part of N2. Never bypass the manifest
with an alternative data root or grant researchers private operator state.

## Coverage actually audited, not full-history claims

| Family | Audited captured subset | Limitations |
| --- | --- | --- |
| Native perpetual 1m | BTC/ETH/SOL/BNB/DOGE-USDT-SWAP; UTC05Oct2026 inclusive to12Nov2026 exclusive;54,720 rows each,273,600 total | Zero missing minute within this38-day window; not earliest exchange history |
| Metrics5m | Same5 IDs;08Nov2026 08:50 to13Nov2026 08:35UTC inclusive;1,438 canonical joined rows per ID | Four native feature families,28,760 source rows→7,190 joined rows; no fabricated taker ratio or Binance population equivalence |
| Daily |531 accepted series,500,452 rows; overall01Jan2020 through12Nov2026UTC | Start differs by instrument/product; current-registry selection, not historical PIT membership;66 spot and4 delivery quarantined whole series |
| Funding |1,425 native settlement events audited separately | Not exposed as a new standalone endpoint by these three dataset entries |

Daily BTC/ETH swaps begin01Jan2020; DOGE11Jul2020; SOL23Jan2021;
BNB23Dec2022. Always obtain per-ID coverage and quality instead of assuming
the overall bounds apply to every series. Dates beyond the immutable snapshot
require a separately commissioned accepted incremental snapshot.

Accepted daily breakdown:289SWAP/277,472rows,234SPOT/222,398rows and8dated
FUTURES/582rows. Their public indexed observed spans have0internal missing
daily slots; that does not certify complete requested/earliest source history
or historical universe membership.1,036,421 causal preset membership records
are an index over this one long table, not1M duplicated OHLCV rows.

## Existing-style pandas calls

```python
bars = (
    CryptoOKX1m()
    .load_resampled(
        "ETH-USDT-SWAP", timeframe="15min", check_val=True,
        start_date="2026-11-01", end_date="2026-11-01 23:59:00",
        columns="full",
    )
    .sort_values("time")
    .rename(columns={"time": "datetime"})
    .set_index("datetime")
)

metrics = OKXFuturesMetrics5m().load(
    "ETH-USDT-SWAP", start_date="2026-11-10",
    end_date="2026-11-10 23:59:00", check_val=True, columns="full",
)

daily = OKXDailyMatrix(market="SWAP")
features = daily.load_features(
    ["open", "high", "low", "close", "volume", "quote_volume"],
    symbols=["BTC-USDT-SWAP", "ETH-USDT-SWAP"],
    start_date="2026-01-01", end_date="2026-11-12",
)
print(daily.coverage("ETH-USDT-SWAP"))
```

Prices and native/base/quote volumes remain exact Decimal in canonical Arrow.
Pandas is the explicit float64 compatibility view; `time` is UTC-naive, not
Vietnam local time. `volume` is native base currency; `quote_volume` is quote
currency. Derivative `volume_native` is contract count, not an interchangeable
base volume. Resampling sums base AND quote; OHLC uses first/max/min/last.
Unsupported trade counts/taker amounts stay NULL, never0. Metrics expose native
OI/base/USD/contracts plus account/top-account/top-position definitions.
Their common source SHA addresses pinned per-feature lineage, not a fabricated
single exchange response. See descriptor quality/provenance sidecar.

## Bounded exact pages, no full-range RAM load

```python
reader = CryptoOKX1m()
coverage = reader.coverage("ETH-USDT-SWAP")
query = dict(start_ms=coverage["first_ms"], end_ms=coverage["last_ms"] + 60_000,
             max_rows=512, max_bytes=1_048_576)
cursor = None
while True:
    page = reader.page("ETH-USDT-SWAP", cursor=cursor, **query)
    table = page["table"]  # owned bounded Arrow table; exact Decimal values
    # Process this page, keep only strategy state, then release it.
    cursor = page["cursor"]
    del table
    if cursor is None:
        break
```

`page` ranges are `[start_ms,end_ms)` UTC milliseconds; `.load` date bounds
are inclusive for existing-call compatibility. Cursors bind dataset/query/
snapshot and cannot be reused after changing those inputs. Maximum page4096
rows/8MiB; default512rows/1MiB. Pandas materialization is capped250k input rows/
64MiB and daily pivots1M cells: narrow the time/ID range or stream pages, not
`max_rows` escalation or concatenating the entire archive. Source/checksum/
unit validation remains mandatory even with `check_val=False`.

## Universe and product isolation

Six daily presets share ONE canonical long table: `core5_usdt_swap`,
`all_crypto_usdt_swap`, `all_crypto_usdt_spot`,
`top25_usdt_swap_previous_close`, `top100_usdt_swap_previous_close`,
`top400_usdt_swap_previous_close`. Ranking uses the previous closed UTC day's
quote volume, not the future/current ticker. Missing IDs/bars are not padded.
Historical listing/delisting proof is absent: the default `strict_pit=True`
with a universe deliberately refuses. Explicit fixed IDs do not claim PIT.

For explicitly acknowledged research-only survivor-biased membership:

```python
close = daily.load(
    "close", start_date="2026-11-01", end_date="2026-11-12",
    universe="core5_usdt_swap", strict_pit=False,
)
```

`CryptoOKX1m` discovers SWAP only. `CryptoOKXSpot1m` and
`CryptoOKXDelivery1m` are isolated interfaces, NOT a promise of released1m
coverage: this candidate contains only core5 SWAP1m. Delivery requires explicit
dated IDs and expiry; continuous futures are not silently synthesized.
`OKXDailyMatrix(market="SPOT"/"FUTURES")` likewise only exposes qualified
series in the descriptor. A quarantined/unavailable requested ID must fail.

Detailed stable contract: [venue schema and semantics](OKX_VENUE_CONSUMER_CONTRACT_20261113.md).
Authority/evidence: [N203 execution](OKX_N203_VENUE_RELEASE_20261114.md) and
[N2 progress](OKX_N2_EXECUTION_20261114.md).
