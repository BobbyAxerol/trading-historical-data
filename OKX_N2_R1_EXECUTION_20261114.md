# N2-R1 — approved finite offline measurement

Owner approval: **“Duyệt N2-R1 trong đúng các giới hạn trên”**, exact async
reply to the N2-R1 question. This supersedes ONLY the proposed runtime status
of `OKX_N2_RECOVERY_MEASUREMENT_PROPOSAL_20261114.md` at `b72b19f`.
The historical proposal, N201/N204 failures and all old debits remain intact.

## Activation and hard boundaries

- Conservative preparation start: **10:25:46 VN,14Nov2026**, epoch1794626746.
- Fixed deadline: **11:10:46 VN**, epoch1794629446; no phase-clock renewal.
- At most two container starts: offline fixtures, then eight-group measurement
  only after actual clean fixture exit0/noOOM/restart0 and profile checks.
- Aggregate new1200CPU-s/16GiBread/2GiBtemp/1GiBalloutput; worker at most
  2CPU/4GiB. Non-refundable120CPU/64MiBread/8MiBoutput prep allowance plus
  controller/worker actuals; larger measured costs are never refunded.
- Ordinary Bobby `primus-build` slot remains held for the entire lifecycle;
  no slot exception. Existing pinned image, no pull/build; offline/root-ro/
  cap-dropALL/no-new-privileges/user1000/noSwap/restartno/pids128.
- Same16 selectors and at most65536rows across all8 groups. Whole selected
  source shard hashes stay mandatory. Every selected native row is rechecked.
- Five leases, monitor, active volume/identity/policy/boot, disk/inode/RAM
  floors and watchdog remain mandatory. Preserve all failed artifacts.
- No GET, full acceptance, publication, updater, environment changes, raw
  deletion, push/merge or other-project changes. This does NOT qualify a live
  N204 canary or resume the withdrawn native launchers.

## Implementation and evidence

Controller/worker: `tools/okx_overnight/n2_r1.py`, committed source-only ZIP
with recursive local dependency closure. Actual Docker inspect and kernel
facts are retained; resource-profile validation uses the original actual
document, never an edited/mock inspect result.

Private runtime:
`/srv/primus/historical-market-data/state/okx_historical/phase_n2_recovery/20261114-R1-v1`.
Activation binds proposal/source/input inventory and old measurement/failure
hashes. Manifest read pin `dfdf36ca…` is admitted only after exact comparison
to accepted predecessor `c90db937…`: delegated Binance audit/updated_at only;
neither manifest is modified.

Each stage retains registration/start/launch, actual terminal, bounded log,
result and qualification. Final completion reports old/new accounting and fit
without changing the old A1 cap or pretending sample PASS is full acceptance.

Status at preparation commit: source/stdlib guard fixtures prepared; actual
container fixtures and measurement **NOT RUN**. Append actual results below.
