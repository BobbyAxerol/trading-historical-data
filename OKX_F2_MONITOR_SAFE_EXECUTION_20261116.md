# F2 monitor-safe recovery — approved execution, 16Nov2026

## 1. Authority and immutable history

Bobby's latest **“DUyệt hết nhé”** approves §§8–10 of
[the recovery proposal](OKX_F2R_MONITOR_STOP_AND_NEXT_GATE_20261116.md).
This is new additive authority, not a restart/refund of either failed F2.
The original A1 disposition remains `BLOCKED_RETAINED`.

- New total allowance:60,000CPU-s/768GiB read/56GiB retained output/zero GET.
- Whole F ceilings:300,000CPU-s/3,584GiB read/272GiB output; original
  GET4,000/response16GiB/temp128GiB remain. All139,200CPU-s of historical
  charges and every historical read/output debit are retained.
- ExactlyONE new actual data worker; old1 + first recovery1 + new1 =3.
  There is no automatic fourth worker or borrowing from F3/F4/F5.
- Fixed deadline remains **18Nov2026 02:14:31 Asia/Saigon**. Prep began
  **16Nov08:36:19.4528816UTC**, not a fresh36-hour execution clock.
- Prep1 has a fixed three-hour window ending11:36:19UTC and a full reserved
  1,500CPU-s/8GiB read/256MiB output/128MiB temp, including all source,
  agents, tests, preflight, failed preparation and finalization.
- Worker50,000CPU-s/700GiB read/48GiB output; publication6,000CPU-s/
  32GiB read/4GiB output; controller2,500CPU-s/28GiB read/16MiB output.
  Both CPU and read sum exactly to the new allowance; output fits56GiB.

Physical runtime:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261116-F2-M-v1`.
Authority SHA256:
`838fcd4a4b031cef17560d6a29e1d255cc5ba830e3cc273de6f7e194517a45bd`.
Original and first-recovery ledgers are opened read-only; the already reserved
Prep1 was adopted into a new ledger, not reserved a second time.

## 2. Corrective implementation

Additive `f_finish_f2m_*` modules preserve the original qualification/data,
full audit/readback, reader, genuine Bobby/Thanhvuong shadow/post and CAS gates.
Original210/218 source maps, first-recovery222 map, all three configs and
original ZIPs remain byte-identical. No source patch targets those generations.

`f_finish_f2m_monitor.py` bounds/stabilizes the monitor read, records only
sanitized enum diagnostics and the exact sample hash, and reuses the existing
bounded `core30.MonitorGate`. An unhealthy episode pauses forward data work
for at most300s; hard resource/identity/clock/accounting guards and host ACKs
remain active during the pause. A persistent or unsafe failure stops.
Diagnostic files are exclusive/fsynced/private, max512events/4MiB. A private
setgid directory2700 is permitted like0700; group/other access is not enabled.

`f_finish_f2m_metadata.py` replaces only the NEW controller's expensive
Path-based metadata traversal with a descriptor-relative, no-follow walk.
It still visits every live regular inode, checks device/directory identity,
deduplicates the same inode across source/control and charges max(size,blocks).
No payload scan, sampled allocation, cached disk operands or removed guard.

Future settlement may use a proven SAME-BOOT whole-lifetime actual-quota CPU
upper bound; it is NOT an exact final CPU measurement. Final-cgroup mode uses
the entire all-children terminal usage, never subtracting a sampled baseline.
Unknown, killed/restarted/OOM/identity-drift components retain FULL charges.
Started read/output stay FULL. No historical settlement is revised.

## 3. Preparation evidence, not acceptance

- The first preflight refused inherited private SGID2700 before observing a
  monitor sample. Its receipt is retained; the narrow validator was fixed.
- `prep-1/preflight-2/result.json`: PASS after121.32s, three distinct fresh
  updates across at least120s/two actual cycles, same boot/manifest/pinned
  monitor+budget source. Four prior containers remained truly terminal,
  noOOM/restart0. This receipt is pinned in the new separate config.
- Initial controller model:3,743CPU-s, outside2,500. It was not admitted.
  The second measurement stopped because its caller cwd was not the physical
  project; its generated fixture is retained. All preparation stays charged.
- After equivalent metadata optimization, `controller-measurement-3.json`
  (also frozen as `controller-measurement-final.json`): **1,909CPU-s and
  13,767,512,442read bytes** for the entire27h model, cold+warm samples,
  unchanged2x margin, all FOUR prior actual inspections, root/volume guard,
  unit/worker inspection and maximum512diagnostic entries. Inside2,500CPU-s/
  28GiB. These are conservative fit estimates, NOT physical usage or release.
- First matching-image fixture:334tests PASS, zero skips/errors/failures,
  ~175,564KiB peakRSS,3.742processCPU-s. Existing image only; Arrow20.0.0,
  DuckDB1.5.5,pandas2.2.3. A final frozen-source fixture is required after
  binding the preflight receipt. No market mount/provider request in fixtures.

## 4. Ordered execution and stops

1. Commit functional source/tests and this guide; commit exact execution
   config separately. Re-run matching frozen fixtures in Bobby's ordinary
   `primus-build` slot. Settle Prep1 at its full reservation, retaining failures.
2. New finite controller uses the normal slot, exact image,2CPU/4GiB/noSwap,
   read-only root, no network/capabilities, NNP, restart=no and original locks.
   Controller0.25CPU/256MiB; shared envelope3CPU/8GiB. Admission8GiB available,
   runtime4GiB, active-volume305GiB/root105GiB/inode100k floors remain.
3. Only after actual profile/kernel, matching native regression and fresh
   four-WHOLE-window no-savings fit may this same worker run the complete audit,
   canonical Parquet, readback and private reader preparation. Earlier partial
   outputs are preserved, not silently treated as proof or progress savings.
4. Genuine terminal exit0/noOOM/restart0 → metadata/package checks → both real
   users' shadow probes → exact one-dataset CAS → both post probes. Until all
   pass, no claim of a full F2 consumer release.
5. Only own successful F2 release can unlock a NEW recovery-aware F3 handoff.
   Never copy a new PASS into the failed old namespace. F3/F4/F5 retain their
   existing caps/deadlines, acceptance, capacity and operations gates.

OOM/137/kill/reboot, identity/mount/hash/accounting drift, unsafe floors,
missing measurements, exhausted clock/quota, persistent monitor failure or
precision/lifecycle ambiguity stop before the next gate. No image build/pull,
market GET, manifest repin, old retry, raw deletion, venv edit or push/merge.

This guide records approved execution/preparation. It does not itself assert
that a new worker has started, a dataset is accepted or an endpoint published.

## 5. Actual startup and first bulk observation —16Nov09:19UTC

The above finalization gates are now complete for PREPARATION, not release:

- Functional commits:`886a353`, `78b305b`, conservative no-intent correction
  `336fa2f`; separate final configuration commit:`195366a`.
- Final frozen source ZIP:
  `20e46148c201fb961011de222626f8b31afae5befce77ee171670f15f3c269f4`;
  config:`33961058619368c7ab2b48cee578a68dc72d54b2204b87e710f5e9e0b08242e9`.
- Final matching-image fixture **343/343PASS**, zero skips/errors/failures.
  The actual data worker independently ran **343/343PASS** as well.
- Prep1 settled its full1,500CPU-s/8GiB/256MiB; all failed preparation and
  source agents remain included. Three completed source-only fixture
  containers were removed after preserving their source, logs, actual
  terminal inspections and reports. No market data/image/raw was deleted.
- Controller:`primus-hmd-okx-f2m-20261116.service`, ordinary Bobby slot.
  Actual ONE new worker CID:
  `37a4757dff88bafcbd24cd0cef8a96f25f579208c35e74cf44480ab787c2a3ec`,
  started09:13:37UTC, running/noOOM/restart0. Actual kernel CPU quota
  `200000 100000`, memory4,294,967,296bytes; pinned profile passed.
- Fresh four-whole-window qualification and no-savings fit PASS; the SAME
  worker advanced to `FULL_ORIGINAL_CANONICAL`. Fit upper estimates:
  47,292workerCPU-s,310,523,550,935read bytes,10,886,150,153output bytes;
  unchanged2x uncertainty plus1,500CPU-s extra remaining reserve. These are
  fit estimates, not resources already consumed or a completeness claim.
- First bulk progress sample:261.206chargedCPU-s/35,741,625,119chargedread
  bytes/13,250,560output bytes; forward allowed. Controller10.514CPU-s/
  62,608,154chargedread bytes; no refused operand. Samples are not terminal
  usage and cannot refund reservations or imply acceptance.

Canonical manifest remains
`c11c2c061cb987a7d3d2c42e3f4f3018c7829eaf78241ebd0ead5d033f83174f`.
No additional fetch or endpoint publication occurred. `startup-observation.json`
retains actual start/profile/kernel/test evidence in the new private runtime.

F3/F4/F5 have NOT started from this worker. The old F3 inspector cannot consume
F2M by copying/relabeling a PASS. An attempted early F3 preparation reservation
was refused by the execution safety layer BEFORE running; no F3 ledger row,
new namespace or worker was created. The unused temporary launcher was removed.
Wait for genuine F2 acceptance/publication, then prepare/authenticate the new
explicit F3 handoff inside its unchanged remaining allowance. The active goal
is not complete; current F2 background work retains its fixed guards/deadline.
