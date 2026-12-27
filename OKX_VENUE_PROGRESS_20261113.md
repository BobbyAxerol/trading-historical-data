# OKX venue supplement — verified handoff 13 November 2026

Status observed **17:35 Vietnam time**. This report distinguishes frozen
preparation, running private data capture and an accepted consumer release.

## Parallel work actually completed

- Exact daily universe/matrix and metrics/funding/resample primitives:
  local commit `cab5890`.
- Five bounded reader source exports plus complete consumer contract:
  `e485cac`. Legacy `data_loader` and namespaced imports reference the same
  objects; existing Binance discovery remains unchanged.
- Archive-first minute planner, durable transport and streaming exact
  converter with per-instrument REST samples: `578e8c5`.
- Isolated live-runtime-independent R2 fixture: `326b9bd`.
- Owner-approved separate V03 packet, five-lock queue and worker: `d802f75`.

Final matching regression **137 host PASS + 137 frozen-image PASS**, zero
skips, 1.530s/1.450s unittest time, through ordinary `primus-build --wait`.
An earlier aggregate had three errors; their evidence was not a passing run:
two transport control-clock reload errors and one fixture reading live state.
All were corrected before final source freeze. No new image was built/pulled.

## R2 — actually running, not minute backfill completion

Pinned CID `9a4e46330f417190dd1949d9be075bf77b5377e63cfb525ff1a83a89536b8188`.
Started 17:10:46 Vietnam time, source ZIP
`a43dd9d5fab858dba0e77baf6ee12f9645e65e50a94d88815b097841b6b1dacc`.
At 17:34:35: **344,384 rows / 1,615 committed pages / 1,622 cumulative GET**;
four whole delivery series still quarantined for listing conflicts. These
counts are mixed private daily/metrics/funding rows, NOT 1m history coverage.
Container was running, no OOM, restart count zero. Original R2 caps/deadline
remain unchanged. Its result/coverage must be checked on actual exit.

## V03 — persistent frozen queue, ZERO new provider GET so far

Systemd controller `primus-hmd-okx-venue-v03-queue-20261113.service` active.
Own runtime namespace:
`state/okx_historical/phase_venue_compat/20261113-v03-v1`.
Queue created 17:34:29 Vietnam time; frozen HEAD `d802f75`, source ZIP
`550fb0fd663f2de2194f1b40af576ffde8fd265b23c07053c90aafef9b7c862d`.
Conservative measured preparation charge 138.497604 CPU seconds remains
inside the fixed **240-second debit**, not added to 7,200. One GiB prep reads
is likewise deducted from the 16 GiB cap. Queue/output occupied **312 KiB**.

No worker registration or transport ledger existed at observation: **no new
V03 provider request or minute Parquet yet**. Controller waits without holding
writer leases. It may activate exactly once after the pinned R2 exits without
OOM and has its terminal receipt, all five leases are free, source/authority
pins and fresh host/disk/monitor gates pass. A changed pin, cap/health failure
or finite admission deadline stops it with evidence; no automatic retry/reset.

The worker retains 2 CPU/2 GiB/no swap, four hours from activation,
7,200 total CPU seconds, 600 GET at at most 1/s, 4 GiB responses,
12 GiB all output and 16 GiB read+decode. Core5 perpetuals first, then BTC/ETH
spot/concrete delivery within remaining caps. Current delivery exclusions and
unknown expired IDs remain explicit unresolved coverage, never invented data.

Measured available disk: volume **1,231,549,288,448 bytes**, local filesystem
**223,027,961,856 bytes**. These are free-space observations, not a forecast
that all requested history will fit or complete inside this finite packet.

## What is NOT finished or changed

- Candidate data is not canonical acceptance or a published consumer API.
  No manifest change, wheel/environment install or permanent updater.
- Earlier-than-archive history and expired delivery identity proof remain
  separate source gaps; cap-limited output never means full historical PASS.
- Native metric retention/populations are labelled; no fake taker ratio,
  synthetic quote volume, forward fill or current-contract-factor conversion.
- N01 is still stopped at 183/248 on its part-cap gate. This separate grant
  does not resume N or certify S1/T1 acceptance.
- No raw deletion, image prune, push/merge or unrelated project mutation.

Next automatic in-scope action: safe V03 activation after R2 handoff. Next
manual verification: inspect terminal coverage, hash/readback/REST proofs and
quota/checkpoints, then define the separate canonical acceptance/publication
gate; do not point a researcher at private acquisition state.
