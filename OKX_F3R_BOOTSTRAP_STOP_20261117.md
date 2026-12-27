# F3R actual STOP —17Nov2026

## Verified outcome, not a publication

Source2b1d238/ec9f81e, configurationcda0143/a578577. Latest frozen source
SHA7e1484c52ba2248cec59da370b8e14cb7f7072923f370ecbfda01ac1d1c8f3ac.
Matching native preparation200/200 PASS, no skips. This did not prove the
controller/worker handshake; the subsequent real start exposed a clock bug.

Exactly one recovery start at04:15:58.800UTC17Nov. CID:
`f976f3c27838647070779a266472945164c0354f6e9d5288d487f0493fa1087f`.
Actual exited1/noOOM/restart0 at04:16:02.835UTC. Not restarted.

Controller fault:F3_CONTROL_BOUNDED_KERNEL_BOOTSTRAP_ONLY.
Original supervisor fault:F3_FRESH_EXACT_CONTROLLER_PREDECESSOR_AND_PROFILE_ACK.
Native kernel facts and codec-bootstrap receipt exist. Native child, new
reader wheel, market audit and user publication were NOT reached. No raw or
canonical Parquet was deleted/converted; no provider GET, manifest/environment
mutation or image build. Canonical manifest remains the owner-approved
SHA9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1.

## Cause and correction boundary

This was our orchestration bug, not disk exhaustion or a data-quality finding.
The new phase start correctly includes preparation (04:07:13UTC), but THREE
bootstrap comparisons incorrectly reused phase_started+90 instead of an
independently authenticated worker-admission instant:

- Host wait for kernel.json.
- Supervisor's permission for the initial unqualified profile ACK.
- Supervisor's wait for profile.json.

The whole eight-hour deadline must remain unchanged. A correction must seal
worker_admitted_epoch in the exact registration, validate it in the protocol,
and use min(admitted+90,original-worker-end−60,original-phase-end−60) at all
three sites. Never use a sliding latest ACK timestamp as a fresh90s window.
Added pure helper/tests demonstrate arithmetic only; they are NOT hotpatched
into the retained frozen worker and do not claim real-worker qualification.

## Immutable accounting and next authority required

Recovery preparation was charged once at500CPU-s/2GiB/64MiB, including both
matching fixture runs. Recovery worker settlement20.063CPU-s and the full
conservative352.5GiB read/3GiB+8MiB output reservation. Read debit is NOT a
claim that352.5GiB physical market data was read. No refund or old-row edit.

Cumulative F3:4,965.618CPU-s /711.25GiB read /6,694,109,184output bytes.
Residual old CPU25,034.382s; read8.75GiB. No pending reservation remains.
The ONE new worker start is consumed. F3/F4/F5 have no worker running.
F2's genuine12,623,268-row publication remains intact. A1 stays blocked.

Unactivated recommendation for ONE further recovery, after all three actual
clock call sites and an admission-delay regression are frozen/tested:

- Keep the CURRENT first04:07:13UTC and fixed end12:07:13UTC/19:07VN.
- Add345GiB read only: F3 cumulative ceiling1,065GiB; whole-F4,393GiB.
- No new CPU: inclusive future prep250 +worker15,000 +final9,000
  +controller500 =24,750CPU-s, below25,034.382remaining.
- Future read1 +224 +128 +0.5 =353.5GiB; unchanged output/temp/profile.
- One new data-worker start/no automatic retry. Freeze source/config
  separately; matching regression plus delayed-admission handshake fixture
  before launch. Preserve every actual old receipt and debit.
- Same native/data/reader/user/CAS gates; F4/F5 only on real F3 PASS and
  their original remaining limits, within the same fixed end.

This recommendation is NOT activated by this report. It needs explicit
authority for another start and the additive read cap. No request to reset
the clock, grant more CPU, overwrite data or broaden the symbol universe.

Disk after stop: root190,787,506,176bytes free (~177.68GiB); volume
1,090,418,991,104bytes free (~1,015.53GiB). No disk pressure/OOM observed.
Runtime retained under phase_f_finish/20261117-F3R-v1.
