# F2-R — approved recovery execution

## Authority and fixed clock

Bobby's latest **“Duyệt hết nhé, bạn làm tiếp”** approves the complete
[F2-R proposal](OKX_F2_RECOVERY_ENVELOPE_PROPOSAL_20261116.md), SHA256
`532721036184de6169504defa4435ef8e7ef5dd91966c99bc3c430de60720054`,
and the separately requested three-file F4 trades bridge. Historical proposal
wording and historical failures remain unchanged.

First F2-R preparation: **16/11/2026 14:14:31 Asia/Saigon**
(`1794813271`); inclusive 36-hour deadline **18/11/2026 02:14:31 Asia/Saigon**
(`1794942871`). The original F deadline remains 22/11/2026 16:50:38.
Preparation, queueing, tests, failed attempts, controllers and cleanup all count.

Added F2-R ceiling: **60,000 CPU-s /768 GiB read-decode /56 GiB output**;
zero GET/response. Whole F ceiling becomes **240,000 CPU-s /2,816 GiB
read-decode /216 GiB output**. GET4,000/response16 GiB/temp peak128 GiB and
all other stage caps remain unchanged. This is authority, not measured usage.

Runtime authority is separate from the original F ledger:
`state/okx_historical/phase_f_finish/20261116-F2-R-v1/authority.json`.
The original settled reservation prefix is retained verbatim. New original-F
reservations remain subject to the unchanged original caps; recovery reservations
also check the amended aggregate. No historical refunds/reclassification/reset.

## Preparation already reserved

`prep-1/registration.json` reserved BEFORE source/test work:
1,500 CPU-s /8 GiB read /256 MiB output /128 MiB temp, zero network;
token `8d67c0890ac9b56474e70a1a042c5e62308a2a51b6fcbaa28ecd9645a2813caf`.
Its deadline is **16/11/2026 17:14:31 Asia/Saigon**. Adopt this reservation
verbatim into the additive ledger; creating SQLite does not restart its clock.

## Execution design and gates

1. Separate clock/CPU/read operands; durably retain actual operands before a
   refusal. Measure cold/repeated host-controller operations and reserve their
   entire remaining lifetime with unchanged 2× uncertainty margin.
2. Use a NEW private generation and actual Docker identity. The existing
   worker can be reused unchanged with new explicit runtime/release/publication
   modules; do not monkeypatch old module constants or fake Docker documents.
3. Assume ZERO prefix savings. The 117 partial windows remain retained, not
   accepted. Clean work is admissible only after a fresh whole no-savings fit.
4. Feasible inclusive allocation to qualify: preparation1,500 + unchanged
   worker50,000 (includes native tests/four-window qualification) +
   publication6,000 + controller2,500 =60,000 CPU-s. Reads8+700+32+28=768 GiB.
   Actual controller measurement and full remaining fit MUST pass first.
   Allocation is not an increase or an actual measured cost.
5. Full original/current/global reconciliation, eligible coverage/lifecycle,
   precision/units/provenance/readback, bounded native queries, actual clean
   terminal and accounting precede existing-reader regression, BOTH actual
   Linux-user shadows, exact-pin CAS and BOTH post-publication probes.

At most two additional actual F2 workers; only one settled allowlisted
technical correction. Old `UNCLASSIFIED_STOP` remains immutable. Preserve all
210/218 old frozen members and all raw/partial/evidence. No old launcher retry,
manifest auto-repin/rollback, image build/pull, GET, raw deletion or Git push.
A1 remains `BLOCKED_RETAINED`. F3–F5 retain their original gates/quota.

## Current disposition

Authority and PREP1 reservation adopted verbatim into the additive ledger.
F4 trades bridge was separately committed as `4a4c606`:295 stdlib/44 native
PASS, not commissioning or a timer. Its full original-F PREP7 charge remains.

F2-R frozen-candidate fixtures: **254 native tests PASS, zero skips/failures/
errors**, existing pinned Arrow20.0.0/DuckDB1.5.5/pandas2.2.3 image, offline
source-only container,1CPU/2GiB, actual exit0/noOOM/restart0. Suite wall2.264s,
processCPU3.079s, peakRSS173,748KiB. Source ZIP222 members,
`52b5a90246878920fdca99796465b7a0530cb20e4e6be39293fb94a15b4ed0c3`.
Earlier251/253-test source fixtures and preparation failures remain retained;
their costs are included, not refunded or relabelled market-data successes.

Cold/repeated complete-controller measurement (27h, unchanged2× margin):
**2,003CPU-s /12,776,309,038read bytes**, inside2,500CPU-s/28GiB reserve.
This includes existing sudo Docker CLI/children, wire reservations, full mount
guard, actual prior systemd status, source/control stat and operand writes.
Removed one redundant metadata scan; no accounting or health check removed.
Clock/CPU/read/output refusals persist separate operands first; signal stops
also retain final measurements. Direct Docker socket access was refused and
abandoned; no socket permission, broker or privilege change was made.

Fresh immutable checks passed for both original210/218 source maps/configs
and original F2 source ZIP. Explicit new runtime/stage/release/publication
modules preserve original audits, actual-profile checks and CAS/user gates;
host validation passes exact authority bytes rather than a container path.

Evidence is under `20261116-F2-R-v1/prep-1/`: `native-fixtures-frozen/`,
`controller-measurement-final.json`, `old-frozen-sources.json`, and
`early-prep-diagnostics.json`. Neither fixture PASS nor measured controller
fit admits bulk work: the actual fresh worker must still pass kernel/profile,
matching native fixtures and four-window whole no-savings remaining fit.

No recovery acceptance/publication or timer is implied here. F3 still needs
a separate recovery-aware frozen admission/queue authenticating the OWN
successful F2-R ledger, CAS and both user probes; the failed old queue cannot
consume a copied/relabelled success. A1 remains `BLOCKED_RETAINED`.
