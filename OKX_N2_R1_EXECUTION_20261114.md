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

## Actual attempt —10:36:06 VN14Nov2026

- Source commit `e68ebc4`; frozen ZIP
  `b625f3a14d115be86a1487e35e9250668df64cd38e82cc8d7f86692a78085ac6`.
- First/fixture CID
  `50114e0b42b5193e0da52c7eff35728da30db06d065c86278206beb31b94bc3b`.
- Actual start03:36:06.550024348UTC; finish03:36:06.973772833UTC:
  **exit1, noOOM, restart0**, no-network/root-ro/pinned image.
- Root cause: new harness directly read optional `/sys/fs/cgroup/memory.peak`,
  absent on this host kernel. First guard failed before codec suite or data
  measurement. Final accounting repeated that read and masked the original
  guard exception instead of sealing a result. This is our harness error,
  NOT corrupt source data, provider error, OOM or a slow A1 job.
- **Codec suite NOT RUN; A1 measurement NOT RUN; no qualification PASS.**
  One fixture start used; the conditional measurement start is NOT usable
  as a fixture retry. No second start or native fallback was attempted.
- No GET/publication/updater/deletion. Original248 inputs/old receipts remain.
  Standard build slot and five leases were released on controller exit.

### Accounting caveat — conservative debit is NOT measured CPU consumption

Worker result/accounting is missing. Fail-closed completion consumes the full
new CPU/read ceiling rather than treating failure as zero:1200CPU-s/16GiB,
then adds measured controller costs, reporting1201.574152CPU-s and
17193823812readB. **Those are conservative ledger charges, not observed worker
usage**; the receipt correctly does not claim within-budget qualification.
The actual container lifetime is0.424wall seconds. Preserve that original
completion unchanged; no refund, reset or runtime retry is authorized.

New directory allocation at closure:278528B output,0B retained temp, plus
8MiB output allowance. Existing root/volume free-space measurements and final
integrity/hash checks are recorded separately in the additive audit.

### Source correction after stop — no new worker authority

`resource_sample` now handles missing optional peak telemetry exactly as the
existing A1 meter: peak=null and explicit unavailable status, with separately
labelled memory.current/process peak RSS. It never invents a cgroup peak or
weakens mandatory memory.max/noSwap/actual Docker limits. A tiny regression
covers old/new kernels. Source correction does not alter frozen attempt1,
old failure evidence or grant another start. Actual corrected codec/container
tests still require a separately approved successor; full N2 remains incomplete.

## Final read-only checks after source correction

- 26 tiny stdlib fixtures PASS in0.209s; these are NOT actual-codec acceptance.
- Manifest remains exact `dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8`.
- Old measurement remains exact
  `6dcac1d74e86d4a6625b0178aa9d31eddf6be332addecfb2b20567e81b75e9e6`;
  old failure remains
  `f589ef3c3275b9159fdf6b37775998a66636b7cb0bf817759745c0f13e2ad147`.
- Measured available: root209712541696B (~195.31GiB),
  volume1223778476032B (~1139.73GiB). One start receipt, no measurement start.
- Corrected source is prepared only; the original frozen ZIP/result/actual
  terminal/completion are unchanged. No automatic use of the second start.
