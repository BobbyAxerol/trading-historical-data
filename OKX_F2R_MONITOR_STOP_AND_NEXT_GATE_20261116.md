# F2-R monitor stop and required next authority —16Nov2026

## 1. Actual authority and result

Bobby approved the complete original F2-R proposal and the three-file F4
trades bridge. Source and config were separately committed as `2fcff12` and
`1e6d41b`; F4 bridge/evidence is `4a4c606`. This report does NOT activate a
new recovery, change a settled charge, promote data or publish a manifest.

**F2-R stopped, not accepted/released. F3/F4/F5 did not start from it.**
The earlier startup observation is historical, not current running status.

## 2. Actual attempt and stop

- Controller `primus-hmd-okx-f2r-20261116.service`: failed/MainPID0/exit1.
- Exact worker CID
  `bda6495ab1683874fb2bc4ee2a7b62f27a49bafef62baaabff0c90fce3202e01`.
- Actual worker started **16Nov15:06:20 Asia/Saigon**, finished **15:07:56**;
  exited1/noOOM/restart0/Pid0. Controller settled about15:08:08.
- Worker stopped in `QUALIFICATION`: `F2_QUAL_HEALTHY_MONITOR`.
  Controller independently stopped at `F2_CONTROL_STALE_MONITOR_STOP`.
- Fresh four-window qualification/no-savings fit did NOT complete; no bulk
  canonical generation, actual users, CAS or consumer publication followed.

## 3. What passed before the stop

Exact actual2CPU/4GiB/noSwap/offline/cap-drop/NNP/read-only profile and kernel
were verified. Full matching254native tests PASS/zero skips/failures/errors,
both in source-only fixture and inside the actual worker. Both original
210/218 source maps/configs and original F2 ZIP remained unchanged.
Controller whole27h model:2,003CPU-s/12,776,309,038read bytes at unchanged2x
margin, inside2,500CPU-s/28GiB; this was fit evidence, NOT acceptance.

## 4. Known cause versus unavailable evidence

Both processes observed an unhealthy monitor sample. At15:13:32 the monitor
was fresh/PASS/no blocked checks; current operational status was
`pass_with_accepted_waivers`. This does NOT prove the failed sample was safe.
The failure receipts did not preserve its exact reasons/blocked checks/raw
state hash. The bounded monitor log window contained no diagnostic entries.
Do not guess Discord outage, stale timestamp or a particular dataset check.

The deterministic orchestration weakness is clear: the frozen qualification
and controller immediately raise on one unhealthy sample instead of using
the existing bounded `core30.MonitorGate` pause/recovery primitive. They also
omit that health sample from failure diagnostics. No running source was
hotpatched. No monitor gate has been waived or policy changed.

## 5. Accounting —not physical usage

PREP1 settled its full1,500CPU-s/8GiBread/256MiBout reservation. The actual
worker launch caused the controller to retain the complete58,500CPU-s/
760GiBread/52GiB+16MiBout reservation after failure, as written in the frozen
source. Therefore **the added60,000CPU-s/768GiBread allowance is exhausted**.
This is conservative accounting, NOT60,000CPU-s physically consumed.

Last durable worker sample:53.172236CPU-s,11,729,729,290chargedread bytes.
Last controller failure operands:6.867857CPU-s,42,480,386chargedread bytes;
none of its clock/CPU/read/output operand caps had failed. These are samples,
not invented exact terminal whole-process measurements or refundable costs.

Original F charges remain79,200CPU-s, including immutable original F2
60,000CPU-s/`UNCLASSIFIED_STOP`. Added recovery charges remain60,000CPU-s;
amended whole charged139,200CPU-s. F3 already charged3,500CPU-s, leaving
exactly26,500CPU-s for its existing full pipeline, not extra unbudgeted prep.
F4 charged5,700CPU-s, remaining9,300. F5 remains untouched.

Unused numerical start count is NOT quota. Do not restart under exhausted
F2-R, borrow F3/F4/F5 or relabel the new failure as an allowlisted correction.

## 6. Preserved data, endpoint and disk

Manifest remains exactly
`c11c2c061cb987a7d3d2c42e3f4f3018c7829eaf78241ebd0ead5d033f83174f`.
No provider GET, new image build/pull, user-environment change or raw deletion.
All original capture, earlier partial Parquet/checkpoints and new diagnostics
remain. A1 is still `BLOCKED_RETAINED`.

Three own source-only fixture containers were removed AFTER retaining source,
logs/results and actual terminal/profile evidence. Failed market worker and
its evidence are retained. New recovery namespace physical allocation at
observation:10,862,592bytes, including metadata/source fixtures; this is NOT
new market-data coverage. Free root205,782,487,040bytes; active volume
1,092,260,216,832bytes. No raw/image space reclamation is claimed.

## 7. Evidence

Physical private runtime:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261116-F2-R-v1`.

Authoritative bounded observation: `monitor-stop-observation.json`.
Preserve `startup-observation.json`, `prep-1/after-settlement.json`, all three
native fixture generations and all worker/control/failure/settlement files.
Key SHA256 pins:

- `worker-1/completion.json`:
  `37d7a4d614dd78099de23280f411d2b9d472a16f30daa4619bd6c8fcf63a6e1b`
- `worker-1/out/failure.json`:
  `4067ed2e5045d196def2ffd1801c6d599c6b3dce880bcf9c93ba924f20e202d6`
- `worker-1/control/settlement-actual.json`:
  `11d670f40efa281640fd944dbdb4fa4d823ac6332e761d42790aaea4233420c5`

## 8. Proposed corrective package —NOT approved or started

One complete new monitor-safe recovery, rather than repeated small starts:

1. New additive source/fixtures: preserve a sanitized failed monitor sample
   BEFORE refusal; reuse bounded pause/recovery while all hard guards remain
   active. At most300seconds waiting per unhealthy episode, no data writes
   through the failure; persistent failure stops. Never fabricate heartbeat,
   ignore blocked checks, re-pin manifest or weaken disk/memory/identity gates.
2. A finite preflight covering at least two monitor cycles, followed by
   matching-image regression and frozen source/separate config. Inspect any
   reproduced failure before admitting a market worker; no blind retry.
3. Preserve all historical debits. For FUTURE reservations only, prepare and
   test terminal resource evidence and conservative upper-bound settlement;
   charge unknown components fully. Never treat an early stop as proof of zero
   cost or refund old settled rows. This prevents an adequately measured
   technical stop from automatically consuming every future stage allowance.
4. ExactlyONE additional new private F2 data worker, after fresh native/kernel/
   profile and whole no-savings fit. No prefix savings without source proof.
5. All original acceptance/readback/reader/Bobby–Thanhvuong/shadow/CAS/post
   gates remain. Only own successful F2 publication may unlock a separately
   frozen F3 recovery-aware handoff; then original F3–F5 scope/caps/gates.

## 9. Proposed numerical authority —NOT a reset

Add60,000TOTAL CPU-s/768GiBread/56GiBout/zeroGET, including ALL new source,
tests, failed prep, preflight, controller, worker, finalization and cleanup.
Whole F ceiling would become300,000CPU-s/3,584GiBread/272GiBout; retain ALL
139,200CPU-s already charged, all read/output debits and original GET4,000/
response16GiB/temp128GiB. Other stage caps remain unchanged. No borrowing.

Keep the EXISTING fixed F2-R deadline **18Nov2026 02:14:31 Asia/Saigon** and
the original F deadline22Nov16:50:38; do not restart the36h clock. Preserve
2CPU/4GiB/noSwap worker and0.25CPU/256MiB controller, normal build slot/shared
3CPU/8GiB, exact image, original locks and305GiB-volume/105GiB-root/100k-inode/
8GiB-admission/4GiB-runtime floors. Exactly one actual new worker, so old1 +
first recovery1 + proposed1 =3 maximum total. No automatic extra retry.

## 10. Stop and approval

OOM/137/kill/reboot, identity/mount/hash/accounting drift, unsafe resource
floors, missing measurements, exhausted clock/quota, persistent monitor
failure or data/precision/lifecycle ambiguity stop before the next gate.
No image/global prune/raw/partial deletion, external repin or push/merge.

Suggested one-time approval:

> Duyệt gói monitor-safe recovery ở mục8–10, thêm60.000CPU-s/768GiBread/
> 56GiBout, whole-F300.000/3.584GiB/272GiB; giữ mọi debit và deadline cũ,
> đúng một worker mới. Source/test/preflight PASS mới chạy, rồi tự chuyển
> acceptance → publication → F3–F5 trong quota cũ; không miễn gate hay xoá raw.
