# F3Y — approved installed-environment certification only

Owner approved the exact twelve-field F3Y card in
`OKX_F3X_EXECUTION_20261117.md:127`.

Fixed approval: 17 November 2026 22:15:16 Vietnam / 15:15:16 UTC.
Hard end: 17 November 2026 **23:45:16 Vietnam / 16:45:16 UTC**,
including preparation/queue. No renewal or predecessor budget reopening.

Independent runtime `20261117-F3Y-v1`; authority
`0bd1bb440efda8881086e00894d55515f05ffe6d651c75aded1980e70d30fa7d`;
settled-X snapshot `52bf15484ed7c54376c25e97b5418cd055b27ea620ca8ecdafed6ce6464118b5`.

Total inclusive caps: **1,200 CPU-seconds / 50 GiB read / 128 MiB output**.
Preparation: 150 CPU-seconds / 1 GiB / 32 MiB; certification: 1,050
CPU-seconds / 49 GiB / 96 MiB, including 150 CPU-seconds controller and
900 sequential user-phase. Temp/cache <=128 MiB; controller .25 CPU/256 MiB,
real-user phase 1 CPU/2 GiB, no network/swap, normal shared Bobby build slot.
Only cumulative amendment: F3 reads 2,466 GiB; F3 35,000 CPU-seconds,
23 GiB output and whole-F caps unchanged. Failed X/V/W/older costs retained.

Preparation admits ONE explicitly diagnostic captured lock subprocess per
user (40 CPU-seconds/120 seconds each). Diagnostic nonzero exit is evidence,
not certification or a retry of X. Use its retained stderr to design the
least-writable-cache/interpreter/offline harness, then fresh matching fixtures.

ONE final certification attempt: both actual unchanged-config offline locks,
then three installed-default reference/ATM/held/cursor queries. No retry,
reinstall, manifest/CAS, native acceptance, GET/build/pull, broad sync, raw
deletion, timer, F4/F5, other-project changes, push or merge.

Canonical manifest stays exactly `de00e259266aad585976da006b6cb4220c33f9378b75ed7fc02394d289739c86`.
Wheel rc13 and all four existing consumer config hashes stay unchanged.
Any final failed gate stops retained with captured evidence and full debit.

## Actual diagnostic and source correction

Diagnostic source commit `6b2b7e4`, separate config `a7f5e4c`; exact ZIP
`ec9f982efd33c7e62129ba8c7055926e684c77e7c8beb86e943384aeeb8cebb0`.
Both actual own-user diagnostics completed once under 1 CPU/2 GiB,
no-network/no-swap/read-only HOME; both uv subprocesses returned exit 2:
`Could not acquire lock -> Could not create temporary file -> Read-only
file system (os error 30)` in the user's `.cache/uv/.tmp…`.
This establishes the cache-mount failure; it is not a data or wheel error.
Original four configs stayed unchanged. Diagnostic phase used 0.472 CPU-s;
controller 7.023 CPU-s and 34,704,727 read bytes. No diagnostic rerun.

The certification source does NOT widen shared cache or HOME permissions.
It uses `--no-cache` with a per-unit **64 MiB tmpfs** at `/tmp/f3y_uv`,
an explicit own installed interpreter, `--offline`, `--no-build` and
`--no-python-downloads`. All project/lockfile/venv paths remain read-only.
The check retains the original registry configuration: `--no-index` is
not used for a lock graph that declares PyPI registry sources. Requests
remain forbidden both by `--offline` and the actual private-network kernel
profile. This is a check, never a resolve/write/sync/install authorization.

Fresh matching fixtures include an actual offline uv check against a tiny
synthetic registry-lock metadata fixture, with cache bypass and exact
before/after file equality, under the same bounded isolated profile.
The original cache/dependency payloads are never scanned or copied.
Each actual final gate retains stderr before returning a failure, and checks
the installed inventories against all three successful X installation proofs.

Five new pure certification fixtures passed before source freeze; the full
matching-source/profile suite and real-user final gates are NOT yet run.
All frozen diagnostic/X/W/V source and settled predecessor pins still match.

## Actual final certification — PASS, 17 November 2026 22:31:14 Vietnam

The preparation paragraph immediately above records the pre-run state, not
the final result. Functional source `a2a9c53`, separate final config `b7ee0ce`;
exact certification ZIP
`da318c12c67be77e48367ee9cfb35c74b21bd1730c5e0a706097c8c67e30ffa7`,
239 members. Exactly ONE final controller started through Bobby's normal
`primus-build --wait` slot. No diagnostic or final retry was used.

| Final gate | Actual result |
| --- | --- |
| Fresh isolated matching-source fixtures | 40/40 PASS, zero errors/failures/skips; includes actual offline uv fixture |
| Bobby unchanged-config offline lock | PASS, uv exit 0; both installed inventories unchanged |
| Thanhvuong unchanged-config offline lock | PASS, uv exit 0; installed inventory unchanged |
| Bobby `.venv`, default installed reader | PASS, 9.074 s wall, 227,152 KiB peak RSS |
| Bobby `.venv-hmd-reader`, default installed reader | PASS, 9.089 s wall, 227,180 KiB peak RSS |
| Thanhvuong `.venv`, default installed reader | PASS, 9.015 s wall, 228,132 KiB peak RSS; actual write/private-state denial PASS |
| Four existing consumer configuration hashes | Unchanged, rechecked after controller exit |
| Canonical manifest and original snapshots | Unchanged; no new publication or data writes |
| Actual controller / phase terminal | Exit 0, MainPID 0, inactive; phase populated 0, oom/oom_kill 0 |

All three real queries authenticated all 25 installed wheel code members,
used their own `site-packages` (not a checkout or prepended wheel), and
matched the six reference witnesses, both disjoint grids, selection hashes,
inside/outside held-leg and midnight bootstrap results. Native replay
cancel/resume and changed-query cursor rejection passed. Each query charged
approximately 2.981 GB read/decode, including its conservative 1 GiB decode
reserve; this is not a claim that a whole month was loaded into RAM.

This completes the previously missing installed-environment gates following
the genuine V native qualification and X publication/installations. It does
NOT change the immutable X failure, qualify the 70 quarantined daily series,
prove historical factor vintages/continuous executable quotes/full H07, or
complete A1/F4/F5. Historical qualification documents keep their original
pre-publication flags; current publication is attested by the manifest and
separate actual-user/terminal receipts, not by rewriting those documents.

### Consumer handoff — existing environments, no reinstall

Reader `0.1.0rc13` is now actually installed AND qualified in all three
environments above. Bobby uses `/home/bobby/pool_alpha/.venv/bin/python`
(or `.venv-hmd-reader/bin/python`); Thanhvuong uses
`/home/thanhvuong/pool_alpha/.venv/bin/python` under Thanhvuong's own account.
No researcher needs access to private runtime state. Restart a notebook
kernel that had imported an older reader before X installed rc13.

Public wheel, unchanged:
`/srv/primus/historical-market-data/storage/crypto/okx/reader_qualification/version=v1/snapshot=20261115F3v1/primus_historical_market_data-0.1.0rc13-py3-none-any.whl`,
SHA256 `f72ffa72b836796caf444edbac4e082558fccee9ade22b0c94bf1467edcb8a20`.
Only the existing `okx_core_history_v1` and
`okx_eth_coin_derivatives_v1` reader pointers were promoted by X. F3Y changed
neither those pointers nor any other dataset.

The following is the same bounded native-ID selection exercised by the
installed-user gates (timestamps UTC; hold interval end-exclusive):

```python
from data_loader import HistoricalOptionChain

view = HistoricalOptionChain().select_asof(
    venue="OKX", underlying="ETH", settlement_scope="coin",
    as_of="2026-10-05T12:00:00Z",
    held_instruments=["ETH-USD-261006-2450-C", "ETH-USD-261009-2050-C"],
    hold_end="2026-10-06T02:00:00Z",
    reference_snapshot_id="fa3b8ad3b99de98fbdeddaac7543848f72a504867daf6596875c5f19631aea3e",
    book_snapshot_id="30819a5c6fd804f67a12421fa6d0db2b7750693086d7f24c00351c48069ced84",
    check_val=True,
)
```

This is causal native-ID ATM +/-20% metadata plus held-leg preflight, not
an economic-factor chain or an executable quote guarantee. Held legs outside
the corridor remain pinned, never silently force-closed. Use explicit IDs
with the existing bounded replay/observed-quote APIs; verify quote freshness
and quality flags there. Selection reads one day-index body at a time; its
automatically planned metadata-read cap remains at most 512 MiB. A read cap
is not a RAM allocation and no second durable ATM lake is created.

Accepted index as-of intervals are disjoint and half-open: UTC
`[2025-01-01T00:00:00Z, 2025-01-08T00:01:00Z)` and
`[2026-10-05T00:00:00Z, 2026-11-04T00:01:00Z)`.
Options book remains the accepted 30 UTC days, 5 October–3 November 2026.
No forward-fill or synthetic bridge across unsupported reference history.
Confirmed index close uses `bar_open_ms=as_of_ms-60000`,
`event_ms=as_of_ms-1`, `known_ms=as_of_ms`; availability is the disclosed
lag-zero confirmed-bar MODEL, not observed venue publication latency.

### Accounting, disk and immutable evidence

Settled own debit **193.852 CPU-s / 50 GiB reads / 128 MiB output** within
the approved 1,200 CPU-s/50 GiB/128 MiB. CPU includes the full 150 CPU-s
preparation reserve; reads/output conservatively charge their full approved
reserves, NOT actual payload growth. Final controller measured 12.872 CPU-s;
sequential fixture/lock/query phase 29.981 CPU-s.

Cumulative F3: **28,143.086 CPU-s / 2,466 GiB reads /
24,290,263,040 output bytes**. F3 read headroom is now zero; no later work
may borrow this settled packet's authority. Whole F:
**237,456.661 CPU-s / 5,277,004,857,344 read bytes /
205,649,870,848 output bytes**. All predecessor failed costs remain charged.

Measured own retained metadata before terminal audit: **12,656,640 bytes
(12.07 MiB)**; temporary allocation 0. No market payload was duplicated.
Observed free disk: root **175.00 GiB**, market volume **1,014.67 GiB**.

Private runtime root:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-F3Y-v1`.
Authoritative completion `certification-completion.json` has status
`F3Y_INSTALLED_ENV_CERTIFICATION_PASS`. Post-exit `terminal-audit.json`
SHA256 `5f7d5824d4b79aca593864c3a2f6e7a058e12b7df1930f4bdfde830f8206dfb7`
pins the per-gate receipts, exact four configs, source, predecessor accounting,
settled own SQL, canonical manifest and actual empty/no-OOM phase.

No new GET, native worker, build/pull, reinstall, manifest write, raw deletion,
timer, F4/F5 start, push or merge occurred in F3Y.
