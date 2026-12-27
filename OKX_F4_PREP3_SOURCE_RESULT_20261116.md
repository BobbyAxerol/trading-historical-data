# F4 source preparation and actual F2–F5 handoff — 16 November 2026

## Actual disposition

**SOURCE/FIXTURE PASS, NOT COMMISSIONING.** Original authority remains
[packet F](OKX_FINISH_F_APPROVED_PACKET_20261115.md). No new data worker,
provider request, publication, consumer install or timer was started;
no image was built or pulled.
This document does not renew F2 authority or certify its partial data.

| Stage | Actual state at handoff |
|---|---|
| F2 | `STOP_RETAINED`, exit1/noOOM/restart0. Full acceptance/publication incomplete. |
| F3 | Queue failed after F2; no data worker and no consumer finalization. |
| F4 | Independent source work/tests below completed; actual integration/canary/scheduled cycle/timer remain unqualified. |
| F5 | Not started; applicable release, operations and measured capacity gates still apply. |

F2 retained 117 windows / 4,954,434 emitted private rows. These are **not**
accepted coverage or authenticated resume savings. Exact terminal, diagnostic
limits, frozen receipts and the exhausted F2 allocation are recorded in
[F2 closeout](OKX_F2_CONTROLLER_STOP_20261116.md). Both F2/F3 units were
rechecked failed/MainPID0; there is no running F2 job to wait for.

## Focused source commits

- `6303ccd`: exact journal-object auditing uses `NOT GLOB 'sqlite_*'`.
  SQLite LIKE treats `_` as a wildcard; an unexpected `sqliteX...` table
  must not be hidden as an internal table. Actual generated-journal regression
  verifies refusal before acceptance.
- `47a46d3`: cycle-local ORIGINAL SDK instances hash an immutable index once
  per dataset/product profile, not once per series. At most seven readers:
  three minute, three daily and one joined-metrics profile. No row cache;
  actual SDK/physical-shard checks still run for each query. Manifest,
  descriptor and index identities stay pinned. Changed pins/callbacks or a
  closed context refuse; a separately authenticated own CAS needs a new cycle.
  Candidate preparation accepts this explicit context; no worker is rewired.
- `45f72fc`: additive post-commissioning accounting primitives reuse the
  SAME shared DailyLedger/Registry/inode/binding/growth history across UTC
  days, without extending finite F authority. Six explicit qualified families,
  settled finite links and externally authenticated proof are required.
  Terminal validation receives exact canonical costs/growth/time; unknown
  requests, pauses, mutated leases and source/scope changes refuse admission.
  Failed A1/nonbook and core bars/mark cannot acquire authority through this API.
- `56e231d`: RFQ/Nitro metadata union retains ALL original public event IDs,
  paths and revisions. A new Store allocates IDs above the authenticated
  original descriptor's FULL records watermark, including pending/excluded
  rows—not merely indexed maximum/count. Complete mixed-underlying RFQ groups
  and cursor updates are atomic. Exact repeats are reported; financial
  revisions are retained, never overwritten. Nitro 1m/1Dutc stay distinct.
  SQLite is streamed in bounded batches; sidecars, nonregular inputs, identity
  drift and schema mismatch refuse. No old Parquet is rewritten/opened here.

The liquidity union is a **private metadata candidate**, not an actual RFQ
source/overlap/Parquet/user audit. New IDs must be allocated BEFORE original
materialization. Metadata renumbering of already written row IDs is forbidden.

## Tests actually executed

- **232 stdlib tests / 22 modules PASS, zero errors/failures/skips** on
  Python3.12.13. An import guard denied pyarrow/duckdb/pandas/numpy; none were
  imported. Final recorded sweep: 17.973s wall / 7.980s process CPU.
- **34 native fixtures PASS, zero errors/failures/skips**, in existing image
  `sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45`.
  DuckDB1.5.5 / pandas2.2.3 / Arrow20.0.0, 6.103s test wall / 7.796s process
  CPU / 159,976KiB peak RSS. Whole container lifecycle: 10.948s.
- Actual fixture isolation: ordinary Bobby primus-build slot, 1CPU/2GiB,
  no swap/network, read-only root, no privileges, restart=no; ONLY a frozen
  source ZIP mounted read-only. **No original market-data/runtime mount.**
  Exact terminal exit0/noOOM/restart0 was inspected before cleanup.
- Native coverage includes original journal/source audits, exact canonical
  readback, original SDK tails/overlap and immutable-index candidate chains.
  The new liquidity union/ongoing adapter are stdlib-tested primitives, not
  newly qualified native whole-service paths or real exchange data audits.
- Early in-flight 14-case ongoing fixtures failed one assertion/one callback
  check; the final frozen 16-case suite passed. An initial broad sweep used
  system Python3.10 and failed importing `tomllib`; it was rerun on supported
  Python3.12 without skipping the module. Earlier observations are retained,
  not relabeled PASS or hidden as production failures.

## Runtime evidence, accounting and cleanup

Private evidence root (not a researcher endpoint):
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1/f4-prep3-native-20261116`.

Native source ZIP: `dcc4e1fdfccc211469d4690554f53142fba82470c21fd71bb3d081d4493b2fb4`
(82 members, 281,223bytes). Native `result.json`:
`8d138f4b049273a827295dab8c49868ec8c9143b79e96fc1d95025fa67debc0c`;
stdlib `stdlib-result.json`:
`02ee510d78640647b7985e5e5b2e6cf7dd95d9ab2f751619b4a24fd9e0b530ba`.
Retain source/logs/inspect/controller, direct source pins, authority and both
settlement receipts. Direct F4 pins are not a transitive-source attestation.

PREP3 token `f6ca5e25b16a184071ca0dc88299ad1964d11f5c7c02545dff6e0a4915ab2374`
settled the FULL original conservative reserve: **1,000CPU-s /4GiB read /
32MiB output /512MiB temp peak**. These are accounting debits, NOT measured
physical consumption. F4 totals after PREP3: 3,000CPU-s /5,100,273,664readB /
83,886,080outputB; 12,000CPU-s of its original stage allocation remains.
Shared F0 handoff documentation reserves another 80CPU-s /64MiB /8MiB;
`handoff-after-settlement.json` records final cumulative totals. No old F2
debit, policy, classification, deadline or start counter was changed.

Only disposable fixture container
`6f816b4d45c676a723f526948cfba160d67fb2bdc323e548423037b5a010fe4d` was removed
after retaining its full inspection/logs. Its temporary controller was removed
from `/tmp` after retaining a copy. No image, original raw, partial Parquet,
checkpoint or another project's resource was deleted. Before final closeout,
fixture artifacts occupied 325,895logical /348,160allocated bytes; closeout
adds only small metadata. Observed free space: root205,972,815,872bytes,
physical volume1,090,956,697,600bytes; these are free-space observations, not
an attributed whole-host disk delta.

Fresh original source checks still match **all210 F2 /218 F3 members**.
Canonical manifest remains
`c11c2c061cb987a7d3d2c42e3f4f3018c7829eaf78241ebd0ead5d033f83174f`.
All unrelated dirty work is preserved. Focused local commits only; no push/merge.

## Remaining actual gates — no false automatic transition

1. F2 needs a newly authorized execution/accounting envelope: its original
   60,000CPU-s stage allocation is fully conservatively settled, and its
   historical fault is `UNCLASSIFIED_STOP`. Do not refund/reclassify/borrow
   quota or restart F3. Recovery must price the WHOLE controller+worker+
   finalization, persist individual guard operands, and prove any prefix reuse.
2. F3 still requires its worker, native/causal-reader proof, exact HMD-only
   installed-user finalization and release gates after a genuine predecessor.
3. F4 still needs whole-job integration: complete daily-universe membership
   extension; qualified core observed-trades/Nitro1D Registry/request routing;
   finite/ongoing transport adapters; actual old/new source reconciliation,
   reader/user/CAS proof and exact kernel-supervised commissioning controller.
   No series renaming or successful callback/model can replace those gates.
4. Freeze the complete F4 source/config, prove remaining whole-work fit, then
   run dual-debited finite canary, alert/heartbeat/failure/checkpoint tests and
   a real scheduled cycle. Only actual PASS admits a long-lived timer.
5. F5 follows applicable release/operations/capacity gates: six ETH groups
   on01Jan2025; extend through07Jan only if measured fit remains safe.
