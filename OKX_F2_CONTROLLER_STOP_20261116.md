# F2 actual terminal stop — 16 November 2026

## Disposition and authority

`F2_STOP_RETAINED_NOT_FULL_RELEASE`. This is an observed failed terminal,
not an acceptance result, a new recovery grant or a reset of any cost.
Original authority remains [packet F](OKX_FINISH_F_APPROVED_PACKET_20261115.md)
and its explicitly approved direction-A / exact-c11 amendments. A1 remains
`BLOCKED_RETAINED`; its data is neither repaired nor promoted here.

At **05:20 UTC / 12:20 Asia/Saigon, 16 November 2026**:

- Exact F2 container
  `8b3c0d8360d8b0f8803d3254a24e3bfda40f9d2ac5b10225f7b7b12bd8c7596c`
  exited **1** at `2026-11-16T05:18:33.588952883Z`.
- Actual `Running=false`, `Pid=0`, `OOMKilled=false`, `RestartCount=0`.
- Both `primus-hmd-okx-f2-direction-a-20261116.service` and
  `primus-hmd-okx-f3-after-f2-20261116.service` are failed/MainPID0.
- F3 has no `f3-stage-1` generation and has not created its data worker.
  Its failed queue must not be mistaken for an independently running phase.
- Canonical manifest is still exact approved
  `c11c2c061cb987a7d3d2c42e3f4f3018c7829eaf78241ebd0ead5d033f83174f`.
  No CAS, consumer install, GET, raw deletion or new image occurred.

## Failure evidence and diagnostic limit

Controller completion records `QualificationError` with reason
`F2_CONTROL_FIXED_CLOCK_ALL_CLIENT_CPU_AND_READS`.
`f_finish_f2_control.controller_costs()` combines fixed clock, CPU and
`rchar + logical` read checks into this single message. Its controller caps
are 600 CPU-seconds (forward fence below 570) and 512 MiB read; the global
deadline is 22 November 2026 09:50:38 UTC.

The failure occurred before that deadline. However, **the retained completion
does not contain the final controller CPU/rchar operands**. The actual
terminal cgroup is already gone. It would be false to assert that specifically
CPU or specifically read crossed its cap, or to substitute the worker's
counters for the controller's. The observed cause is the controller resource
guard; which CPU/read operand failed is not authenticated by current receipts.

The worker's `out/failure.json` records the consequent finite-stop handler,
`TimeoutError: F2_QUAL_FINITE_STOP_RETAIN_EVIDENCE`. Its charged resource
snapshot is 6,049.136766 CPU-seconds and 46,032,478,713 read/decode bytes.
This is **not** complete controller or whole-attempt accounting and does not
refund the conservative settled reservation. Kernel OOM was not observed;
this stop also does not prove that the uncompleted data audit would pass.

## Retained progress, not accepted coverage

- Matching-image native suite: **218 PASS, zero errors/failures/skips**.
- Qualification: four physical complete windows / 178,560 rows with private
  queries; not full coverage, installed-user acceptance or publication.
- Canonical progress before stop: **46,720 / 116,131 pages**, **117 windows**,
  **4,954,434 emitted private rows**. Nomination had 289 eligible windows /
  12,349,668 rows; nomination is not acceptance.
- Full original reconciliation, all-window readback/query benchmark,
  installed-reader/user probes and publication were not completed.
- All input raw, frozen ZIPs, original receipts, partial Parquet and candidate
  databases remain. Partial file/count existence is **not** an authenticated
  resume certificate. No claim is made that a successor can skip these 117
  windows without a separate genuine prefix/row/hash proof.
- Retained F2 allocation at settlement: 432,181,248 bytes total, including
  432,078,848 output bytes and 102,400 temporary bytes. This is not the total
  size of the existing market-data lake.

## Accounting and next allowed gate

The existing controller conservatively settled its **entire** original worker
reservation: 56,600 CPU-seconds, 786,515,886,080 read bytes and
55,851,352,064 output bytes. Including previous F2 preparation, stage F2 is
now charged **60,000 / 60,000 CPU-seconds**. Its stored fault is
`UNCLASSIFIED_STOP`; do not rewrite that historical row to obtain a retry.
At the observation above the ledger had no pending lease and no global stop
reason. Other stages' unused quota is not permission to borrow or reset F2.

A corrective source/measurement/recovery packet must:

1. Preserve this terminal, all prior debits/UNKNOWN, frozen source/configs,
   partial data and the original F deadline; never relabel failed output PASS.
2. Persist distinct controller clock/CPU/read measurements **before** refusal,
   include transport/child costs, and measure the whole controller lifetime
   envelope instead of pricing only worker data work.
3. Qualify a bounded metadata path and whole remaining fit, plus genuine
   partial-output reuse proof if reuse is proposed. No blind restart or
   fabricated checkpoint/prefix saving.
4. Obtain explicit authority for any new F2 execution/accounting envelope:
   the existing stage has no CPU headroom and the historical fault is not an
   allowlisted settled technical correction. Do not run a new data worker,
   restart F3 or change policy/classification from this closeout document.

Independent F4 source preparation remains within its original scope, but
actual commissioning/F5 must not bypass their release/reader/user gates.
No new recovery configuration or worker has been activated here.

## Immutable evidence references

Runtime files below
`state/okx_historical/phase_f_finish/20261115-F-v1/f2-stage-1`:

| File | SHA256 |
|---|---|
| `completion.json` | `a3b4f067e436327ab616282750c66af59f88bff5832831a552ff06bf8daea18a` |
| `out/failure.json` | `f118a050bba5cb8fcd7942b313168ef7e233dffad1ca1dd00e69455be93efc9d` |
| `out/tests.json` | `183388a82c7838f3cd51cbb8d2db6a7c3e611af568226ae307ba02134d464f20` |
| `control/settlement-actual.json` | `5b7ef2ae0cd7567db4b3ef1c0d9289e3d7820780d8b5868f2a1dbd2e1109cc0b` |
| `control/worker-registration.json` | `f040aea3ef703a9256e27810e027511c6694701d1e80183f24bbb13e504ecf43` |

Fresh post-terminal source check: all **210 F2 / 218 F3** member hashes match
their unchanged separately committed configurations (SHA256 `84a92503…` /
`b878f9ca…`). Existing unrelated dirty work is preserved.

Physical free space at closeout: root 206,035,910,656 bytes; active volume
1,090,979,618,816 bytes. No data was deleted or space reclamation claimed.
The bounded read-only observer exited normally; it created no runtime files.
B0 remains `pass_with_accepted_waivers`; no B0 or consumer gate is waived here.
