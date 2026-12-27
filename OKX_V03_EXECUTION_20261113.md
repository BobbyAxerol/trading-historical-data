# V03 — Owner-approved independent OKX minute backfill

## Authority and scope

Bobby approved: **Duyệt gói backfill mới trong các giới hạn trên**.
This is independent of N and V02/R2. It neither resumes N nor borrows an old
quota. Source-only reader/views may be prepared concurrently. Exactly one new
minute worker starts only after the actual R2 container stops without OOM,
its terminal receipt exists and all five historical-writer leases are free.
No container is interrupted to obtain a lease.

Priority: native BTC/ETH/SOL/BNB/DOGE USDT perpetual 1m, then BTC/ETH spot
and explicitly observed concrete BTC/ETH delivery identities. No broad 1m
universe, BETH/inverse-swap expansion or orderbook under this grant.
Requested archive calendar: July 2023 through 11 November 2026, subject to
actual catalogue availability, per-instrument listing/expiry and finite caps.
This requested floor is NOT proof of earliest history. Missing catalogue,
empty REST and unknown expired identities remain unresolved, never fake EOF.
Earlier-than-archive REST and longer/more symbols require a further bounded
continuation; this job must not claim full venue history.

## Hard numerical envelope

| Resource | Absolute limit |
|---|---:|
| CPU / RAM / swap / PIDs | 2 CPU / 2 GiB / zero / 128 |
| Wall | 4 hours from first worker activation, never renewed |
| Total CPU incl preparation, tests and controller | 7,200 seconds |
| Preparation debit | conservative 240 seconds, deducted before worker |
| Preparation read debit | conservative 1 GiB, deducted from read+decode cap |
| GET incl metadata, archive and REST proof/failures | 600, at most 1/s |
| All responses | 4 GiB |
| All output including raw, failures, ledger and source | 12 GiB |
| Read plus decoded bytes | 16 GiB |
| One archive compressed / expanded / output | 512 MiB / 2 GiB / 2 GiB |

Keep volume 305 GiB, local filesystem 105 GiB and 100,000 inodes free.
Require 8 GiB host available RAM at admission and 4 GiB during work, fresh
passing monitor, exact active volume/identity/boot/policy/manifest pins.
Per-request reservation is durable BEFORE GET. Unknown failed cost remains
charged. No automatic retries. Hitting a cap preserves checkpoint and raw.

## Data and publication contract

Official native module 2 archive, its exact observed CSV header, UTC+8 archive
bucket boundaries versus UTC event milliseconds. Native base and quote volumes
are preserved, not derived using today's contract factor or close times volume.
Price18/amount24 exact decimals; an overflow is a quality stop, never rounding.
One bounded multi-row-group Parquet per archive, streaming ZIP with no expanded
CSV on disk, exact duplicate/revision checks and full CRC/EOF/readback before
receipt. A bounded REST overlap qualifies each source file separately.
Raw and failed artifacts are retained under this grant; no deletion.

Candidate output is private project runtime state, NOT a consumer endpoint.
New public-reader source uses accepted immutable canonical snapshots only.
Five source APIs: `CryptoOKX1m`, `CryptoOKXSpot1m`, `CryptoOKXDelivery1m`,
`OKXFuturesMetrics5m`, `OKXDailyMatrix`; native OKX symbols, no Binance discovery
change. See [consumer contract](OKX_VENUE_CONSUMER_CONTRACT_20261113.md).
Acceptance/mapping, wheel release and manifest publication are later gates.

## Execution

`tools.run_okx_venue_v03_20261113 --run-approved --wait-for-r2` requires the
packet-specific approval environment variable. It freezes local dependency
closure plus matching tests, uses normal `primus-build --wait` host and image
fixtures, records a one-use namespace, waits without holding writer leases,
then launches the existing pinned image without mutable checkout mounts.
One queued activation only; failures do not authorize another run.

No image build/pull/prune, manifest write, consumer environment install,
permanent updater, raw deletion, push/merge or unrelated project change.
Preparation/queue records are not claims of data capture or acceptance.
