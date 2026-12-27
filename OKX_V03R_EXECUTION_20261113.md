# V03-R — native core5 minute replacement, 13 November 2026

Latest21:48VN: **metadata queue STOPPED before any test/capture/GET**, after
detecting a missing frozen public namespace. Old bundle/receipts retained;
local source repair is ready but NOT DEPLOYED. See the
[separate source-pin amendment](OKX_V03R_NAMESPACE_AMENDMENT_20261113.md).
Installation facts below are historical, not a currently running queue.

## Authority and immutable proposal

Bobby explicitly replied **“Duyệt nhé”** to the exact twelve-field
[V03-R proposal](OKX_VENUE_SOURCE_RECOVERY_20261113.md#7-v03-r-next-execution-card--proposed-not-owner-approved)
preserved at commit `bb9a2fc`. The historical proposal is not rewritten.
This additive record supersedes only its NOT OWNER APPROVED status.
Follow the venue V03→V04→V05 guide and existing partition/Decimal/provenance,
mount/ACL/manifest rules; no alternate consumer root or loader bypass.

## Approved execution, not a new grant

1. ONE new immutable queue/source/worker generation, not restarting old V03.
2. Goal: measurable private 1m candidate; not “full venue history complete”.
3. EXACT BTC/ETH/SOL/BNB/DOGE `-USDT-SWAP`; half-open UTC
   `2026-10-05T00:00:00Z`–`2026-11-12T00:00:00Z`: 54,720 slots per symbol,
   273,600 total. No spot/delivery/orderbook expansion.
4. Pin original spent V03 result, probe result and native SWAP registry;
   retain original 357 archive tasks and all failed source evidence.
5. Reuse durable reservation transport, raw→exact Parquet→SQLite FULL cursor,
   source closure/frozen ZIP and five leases. Whole native candles only.
6. Output: native envelopes, private Zstd6 Decimal Parquet pages, current-event
   index, revisions, durable cursor and exact slot/gap coverage per symbol.
   These are acquisition shards, not canonical public consumer partitions.
7. FIRST actual B2 terminal plus N02 waiter/controller/actual writer terminal.
   THEN fresh ordinary `primus-build` host/image matching regression, mount/
   monitor/resource pins, five leases, ONE capture. Busy slot waits admission
   only; a test or worker failure stops without automatic retry.
8. Validate native contract/base/quote quantities, strict older pagination,
   pending-raw recovery, duplicate/revision semantics, every-row-group exact
   readback and explicit missing slots. Empty is unresolved, not archive EOF.
9. 2 CPU/2 GiB/no swap/128 PIDs/restart=no. ONE 45 minutes from activation,
   hard 08:00 VN 14 November, latest 07:15 admission. CUMULATIVE 1,000 GET
   at ≤1/s (16 spent; ≤984 new); 7,200 CPU-s/4 GiB response/12 GiB ALL output/
   16 GiB read+decode. Debit 241 old CPU plus ≥120 prep CPU; 1,091,232,983 old
   read B plus ≥64 MiB prep; ≥4,579,328 old output B and 3,036,747 response B.
   Charge greater measured preparation, old allocated/logical output and
   retained log reserve. Queue work is included, never free/reset quota.
10. Exit: actual terminal status and observed coverage, no optimistic ETA.
11. STOP cap/health/lock/pin/source/precision/lifecycle/conflicting revision or
    unknown reservation. Retain all evidence; no retry, delete, image build,
    environment change, publication or permanent updater.
12. Next: V04 OFFLINE acceptance/benchmark with its own numerical packet,
    only after actual clean capture exit and final measured sizes; public
    reader/matrix and V05 scheduler remain separate gates.

The metadata waiter uses 0.25 CPU/512 MiB in `primus-build.slice`, a finite
admission deadline and ≤45 process CPU-s within the preparation debit. It
does not hold writer leases or start GET while waiting. Full tests use the
normal shared build slot; no exception or slot bypass is authorized here.

## Source and first checks

- Added separate `venue_v03r_packet`, scoped `NativeTransport`, capture worker
  and finite controller. Original V03 ceilings remain 600; ONLY new profile
  has 1,000 and begins at spent 16/3,036,747, not zero.
- Corrected native journal page cap: 300 for minute profile; existing daily/
  funding/metrics defaults unchanged. This prevents a valid full 300-row
  native response being rejected as if it were a 100-row metrics response.
- 6 lightweight stdlib guard/transport fixtures PASS, 0.024s. Complete
  matching Arrow/Parquet/reader regression is deferred until priority settles.
- All 171 N02 frozen source-member pins still match after these additions.
- B2 last read-only observation: 237/248, actual running/noOOM/restart0;
  N02 waiter still WAIT_B2. No V03-R capture or GET at this observation.

## Entry and evidence

Approved one-use entry (do not rerun if registered):

```bash
cd /srv/primus/src/historical-market-data
PRIMUS_HMD_OKX_V03R_20261113_APPROVED=approved \
  /home/bobby/pool_alpha/.venv/bin/python -B \
  -m tools.run_okx_venue_v03r_20261113 --install-approved
```

Runtime: `/srv/primus/historical-market-data/state/okx_historical/phase_venue_compat/20261113-v03r-v1`.
Finite unit: `primus-hmd-okx-venue-v03r-20261113.service`.
Inspect `queue-progress.json`, `test-host.json`, `test-image.json`,
`registration.json`, `container.json`, `heartbeat.json`, `progress.json`,
`coverage.json`, `result.json`; failures retained separately. A queue receipt
does not certify tests passed, a worker started or endpoints were released.

## Actual installation —21:43 VN, 13 November

- Focused source/approval commit: `ab0ecdc` (11 files/hunks; unrelated dirty
  backlog deliberately excluded). No push/merge.
- ONE queue installed at epoch1794580993.5547838. Frozen ZIP SHA256
  `d712db432a9af942df34896ebd0ad3971a604e3765c44a0cf663ba66a2a5a38f`;
  98 Python members,333,315 compressed B,1,036,354 source B.
- Actual systemd state active/running; CPUQuota250ms per1s (0.25CPU),
  MemoryMax536,870,912B,MemorySwapMax0. Receipt
  `queue-progress.json`: `WAIT_B2_AND_N02_TERMINAL`, `no_get=true`.
- At21:43VN B2 actual progress240/248, N02 waiter WAIT_B2. No V03-R worker,
  capture registration or full matching regression yet; these are deliberately
  deferred until priority terminal, not declared PASS from the6tiny fixtures.
- Manifest still SHA256
  `4210fd8c4291b134a312be7135e0501ee9fbf971c3e3692f687d47b1c2b641a8`.
  No raw deletion, consumer change or permanent updater.
- Queue is self-contained and can continue after this reply. It does not
  extend B2/N02 deadlines; if N02 cannot admit A1 before its own cutoff,
  that remains a distinct stopped gate, not an acceptance PASS. V03-R then
  still requires actual predecessor/coordination/controller/worker terminal
  before admission within its separately approved time window.

## Pre-capture containment —21:48 VN

Read-only ZIP/import resolution found no frozen `primus` package; host would
resolve an older installed namespace. This packaging error was ours, not a
market-data fault. Only the private metadata queue was stopped, after proving
B2 still running and no V03-R registration/container/transport/started tests.
Actual unit inactive/dead; capture activations0/newGET0. Old ZIP and all
receipts remain unchanged. Containment SHA
`fba6d5a9b2708bf86351ed5282fbaa675e0bc4b29ed2f4ab26248b117ff30df0`.

Corrected source explicitly supplies namespace roots and verifies fixture
import origins.9stdlib fixturesPASS/0.028s;100member corrected candidate ZIP
only packed in memory, not installed. A separate source-pin amendment is
needed before any successor queue; no automatic retry or new runtime grant.
At21:53VN B2 progressed243/248, no intervention. N02 still had its original
21:54admission cutoff/22:00hard deadline; this repair does NOT extend them.

At21:54:00VN N02 coordinator actually stopped in WAIT_B2 with
`N02_WAITER_ORIGINAL_N01_DEADLINE`,9.518468process-treeCPU-s/55,106,497readB.
No N02 activation/A1 worker; do not mistake the spent coordinator for an
ongoing acceptance job. B2 remains live243/248/noOOM/restart0 at21:54:52VN.
Measured free space:1,140.57GiBvolume/200.92GiBlocal; no raw reclaimed.
Corrected source proposal remains unactivated; source commit below records
code-only repair, not deployment or regression/acceptance PASS.
