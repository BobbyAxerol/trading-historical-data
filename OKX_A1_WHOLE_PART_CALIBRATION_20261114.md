# A1 CAL1 — exact whole-physical-part calibration

## 1. Status and authority

ACTUAL_EIGHT_GROUP_MEASUREMENT_COMPLETE; full acceptance remains incomplete.
This additive, finite measurement
implements the owner's ordered completion goal/auto-approved recommended
in-scope transitions. It does not reuse DR1's consumed start or change its fit.
No full acceptance, publication, incremental or historical capture follows
automatically from a calibration PASS.

### Actual execution and settled evidence

The one start is CONSUMED; do not run CAL1 again. Exact CID
`bc96c86d91a4534de06ac4bb7c307feda8f437d6212320e64b5041e0cfdc9440`
started13:53:47.883706558UTC, finished13:54:31.820384565UTC14Nov2026,
actual exit0/noOOM/restart0. Actual Docker/kernel/mount validation passed
before147matching Arrow20/duckdb1.5.5 fixtures PASS/zero skips. All8whole
files,77,089rows completed. Frozen source ZIP9560fb8c... is unchanged.

| Group | Whole rows | Input bytes | Ingest CPU-s | Finalize CPU-s |
| --- | ---: | ---: | ---: | ---: |
|1/FUTURES/ETH-USD|1,946|135,869|0.448|0.202|
|1/OPTION/ETH-USD|1,937|145,384|0.432|0.618|
|1/SPOT/BETH-ETH|1,947|142,640|0.366|0.180|
|1/SPOT/ETH-USDT|1,943|136,556|0.361|0.162|
|1/SWAP/ETH-USD|1,940|133,417|0.419|0.167|
|1/SWAP/ETH-USDT|33,076|2,086,706|5.900|2.219|
|2/FUTURES/ETH-USD|1,917|121,725|0.588|0.209|
|2/OPTION/ETH-USD|32,383|1,840,235|8.116|2.548|

Worker actual cgroup36.792188CPU-s/process36.788727CPU-s, process rchar
123,357,000B, physical process read83,996,672B and294,620KiB RSS peak.
Cgroup memory.peak is unavailable, not substituted with RSS/current.
Settled total276.792188CPU-s/458,901,320readB INCLUDES nonrefundable prep/
controller reserves; these are charged costs, not actual CPU execution time.
Own retained allocation27,512,832B:7,491,584output+20,021,248scratch/temp;
64MiB tmpfs and report allowances remained inside caps. No extra downloads,
source mutation, raw deletion or manifest/publication/user environment action.

Controller process CPU2.099103s/rchar17,840,088B are below reserved ceilings.
Its lifetime ru_maxrss reports629,120KiB, including pre-limit preparation/exec
history; do NOT use this as evidence that the entire preparation stayed below
256MiB or that its cgroup peak was measured. The256MiB scope limit was applied
after source preparation. Worker isolation/profile and the above measurement
receipts are actual evidence; full prep-controller resource qualification is
not proved by this run's green completion string. A future successor must
bound/record source preparation separately and qualify controller limits from
the beginning. Do not rewrite old receipts to hide this telemetry limitation.

Small receipts below private state/phase_h06_acceptance/20261114-A1-CAL1-v1:

- activation7a3c65a8bb6749bc0e71fddbc4be32b3d98d23ff6cc7451a1464fa62e1e35ce1.
- measurementsd9da819838edf03730f3b476da14be9a731f07d4d1db744324d4af9ccfcccc2d.
- terminal369ac3ec8717d5ed020ccc92c14f408035cfb9d60241c3ef2a6acad595b12bd5.
- completion1ae02ef057facbccdd31b028a6e6bffb35d0965b38ed896cdb543c7709b93560.

### Next fit is NOT yet proved

Separating physical-source charges already changes the two large groups'
ingest denominator from1,743/1,705 sampled rows to33,076/32,383 whole rows.
A read-only diagnostic over ALL144,853,961archive rows, using exact3xphysical
input bytes plus whole-part per-row finalization and2xmargin, gives166.758GB
core-read and76,665.897core CPU-s. Neither includes all recovery/copy/proof/
S1/controller costs and neither is a full acceptance/admission receipt.

Blindly scaling every small sample temp peak instead gives183.167GB, ABOVE
the128GiB ceiling. That includes fixed DB/catalogue and bounded WAL costs and
is NOT a trustworthy spill model; it is also not permission to dismiss the
ceiling or inflate it. Before a full successor: account durable DB growth,
bounded WAL and full-size external-sort spill separately, include all old
costs and actual controller/preparation bounds. Reuse a previous exact prefix
only with identical original DB/WAL hashes and authentic proof/source pins;
the changed closed DR1 scratch file alone is NOT that proof. No new full
worker has been launched from this result.

## 2. Objective

Measure the unchanged A1 pipeline on entire physical files so whole-file IO
cannot be extrapolated using a single row-group denominator. Preserve exact
normalization, precision, dedupe, native units, provenance and full finalization.

## 3. Scope and exclusions

Eight exact existing files, one per native group, each <=65,536 rows/16MiB;
total <=524,288 rows. Select deterministically from the original pinned
inventory using TWO-field `(report_sha,path)` keys, never `row_group` selectors.
No GET, new raw, source/ledger/DB mutation, full acceptance, source repair,
manifest/ACL/consumer environment change, image build/pull, timer, raw deletion,
push/merge or other-project action. Existing V06 stays independent and untouched.

## 4. Authoritative inputs and actual diagnosis

DR1 CID `b2d7da30c4433ed536014696f3647bead142ff4c511ab3e26f91e87f680b235c`
actually exited1 at13:23:17UTC14Nov, noOOM/restart0. Its receipts remain intact:

- completion `ce4ae3a83c5465af3f1bf4ede1dcd8dd89af4afbaf860dcbee455fb89217e6be`.
- terminal `d1a86e858e8cb1be344e5400c5d96bcfe80ff5d0d95deb1f4796b026aa4782a1`.
- prefix `a3897face5522dc4ccf024b049480984eda30c6cc4b62b2f9920da6d69ac9afe`.
- fit `d16b6e55a6ab6c584fe4f5cd94237c72d3ffd40d485c7f6afce5f7b219b7f6cd`.

Exact prefix PASS27,876,073 rows/14,473 source groups is NOT full acceptance.
DR1 charged30,428.63768 CPU-s plus31.873467 controller CPU-s; new recovery
read charged252,617,453,064B, actual process physical read61,836,754,944B.
Older unavailable read tail remains UNKNOWN_NOT_REFUNDED.

The fit stopped ONLY on read estimate1,217,434,023,725.6B. This is NOT actual
disk/read consumption. `a1_inventory` selects group0 on batched files;
`a1_pipeline` reserves3x WHOLE-file bytes; `a1_dr1.remaining_fit` multiplies
that cost by remaining/sample ROWS. In the two affected samples, fixed physical
charges represent99.4%/99.7% of ingest reads. Do not divide the estimate by19
or silently change the old model: legacy and batched files coexist.

## 5. Detailed guide and reuse

implementation_plan ordered goal/H06/H07/H10; unified OKX guide §§12,22,23,27;
recovery preflight §7. Reuse a1_pipeline.build, exact_checker, nonbook_input,
QueryInterrupts, a1_meter, existing pinned Docker/kernel validator, normal-slot
and mount/monitor guards. All frozen DR1/V06/P1 semantic files stay unchanged.

## 6. Deliverables

tools/okx_overnight/a1_calibration.py and tests/test_okx_a1_calibration.py;
one frozen committed code-only source ZIP, activation/registration/exact-ID
profile/fixture receipts, eight labelled measurements and settled terminal
resource accounting under private state/phase_h06_acceptance/20261114-A1-CAL1-v1.
No candidate.json/source-accepted flag from this measurement.

## 7. Ordered work

1. Verify retained exact STOP/pins/settlement; deterministic metadata selection.
2. Run tiny source regression; commit reviewed source and this finite packet.
3. Ordinary Bobby primus-build slot; healthy monitor/volume/identity/boot,
   resource floors and actual clean-cache memory admission. Hold five leases
   for the whole lifecycle; do not bypass a busy slot or steal another lease.
4. One network-none pinned-image worker; controller validates ACTUAL Docker
   and kernel/exact mounts BEFORE allowing matching codec fixtures or payload.
5. All matching fixtures PASS/zero skips, then SAME pipeline on each whole
   physical file, preserving hash/schema/all-row validation and finalization.
6. Settle actual logical/rchar/physical IO, CPU, RSS/temp/output, exact terminal
   state. Report separate physical/receipt/other-ingest/finalization units.

## 8. Tests

Actual preparation:26new tiny tests PASS/0skip in0.005s; preceding combined
38tests PASS/0skip in2.364s before the final registration fixture was added.
AST/bootstrap compile PASS; both frozen DR1/V06 ZIPs and checkout members still
match. Source commits5a5d7a4/655ec82;103-member353332B ZIP
9560fb8cd28372ae293be942181a94d2cf6add24777da145530ce49c0aa549ef,
registered in configs/okx_a1_cal1_source_20261114.json before runtime. Exact
eight selected whole files total77,089rows; not yet actually decoded by CAL1.

Synthetic tests cover whole-part selectors, counts, deterministic identity,
fixed charges/residual units, wrong/uncertain predecessor, exact isolation and
clock. Actual Arrow20/duckdb1.5.5 fixtures run inside the one worker; host
synthetic PASS is not that qualification. Full-store acceptance remains NOT_RUN.

## 9. Finite runtime and resource envelope

- Fixed prep-inclusive clock13:44:30--14:29:30UTC14Nov2026 (20:44:30--21:29:30VN),
  START1794663870, deadline1794666570. No renewed clock after a wait/failure.
- 2CPU/4GiB/noSwap/128PIDs worker,0.25CPU/256MiB controller, unchanged shared
 3CPU/8GiB parent; existing image sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45.
- One container start, zero retries. Total1,200CPU-s/8GiB read/2GiB temp/1GiB
  ALL output including prep/tests/controller/tmpfs/retained own failed output.
- Nonrefundable prep120CPU/64MiBread/16MiBout plus controller120CPU/256MiBread/
 16MiBout; charge larger actual controller costs. Worker <=960CPU including
  finalization, forward CPU/wall reserve60s. Original historical110,000CPU
  ceiling and all old DR1/N2/R1/R2 costs remain; no old read quota is reset.
- Per build512MiBread/256MiBtemp/64MiBpayload/4MiBindex. Private volume free
 305GiB/local105GiB/inodes100k and existing healthy monitor/mount guards.
- Exact command after review: PRIMUS_HMD_OKX_A1_CAL1_20261114_APPROVED=approved
  /usr/local/bin/primus-build -- /home/bobby/pool_alpha/.venv/bin/python -B
  -m tools.okx_overnight.a1_calibration (Bobby, repository cwd).

## 10. Exit criteria

Actual clean exact-ID exit0/noOOM/restart0; all matching fixtures zero-skip;
eight complete physical-part counts/hashes/measurements and within-cap final
accounting. This proves calibration only, never full248 acceptance or reuse
of a durable stopped DB whose final signature/hash has not been qualified.

## 11. Stop and recovery

Changed input/pin/profile, actual source mismatch, missing accounting, lease,
deadline/cap/monitor/disk pressure stops and retains all evidence. No retry,
native fallback, enlarged cap, old fit rewrite or source deletion. Docker
observation timeout is not worker termination; do not launch a replacement.

## 12. Handoff and cleanup

Use actual measurements plus exact physical-byte/part counts to derive a NEW
conservative recovery fit: separately count full prefix re-verification,
DB-copy/hash/proof, physical source/receipt reads, per-row residuals, full-data
external sort/finalization, S1 and controller/prep, safety margins. Do not
call an unexplained residual pure row cost or a tiny in-memory sort a full
spill benchmark. Register a finite successor before any full acceptance start.
Keep only this small calibration evidence; no authorized obsolete duplicate
payload or raw deletion is identified by this packet.
