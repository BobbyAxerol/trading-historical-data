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

Authority and prep reservation created; source preparation is in progress.
No new F2 data worker, recovery acceptance, publication or timer is implied by
this document. Later factual receipts must distinguish these gates explicitly.
