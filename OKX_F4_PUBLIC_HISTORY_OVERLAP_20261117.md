# F4 original public-history overlap — PREP10,17Nov2026

## Authority and bounded scope

Source composition under the original approved F packet, not a new provider
worker, updater, publication or F3Y rerun. Fixed PREP10 window
17Nov17:15:36.733UTC →18:45:36.733UTC;180TOTAL CPU-s,2GiB read,16MiB output,
128MiB temp,zero GET/response. Original F expiry22Nov09:50:38UTC and every
earlier debit/UNKNOWN remain unchanged. Reservation token
`bbfc3a0232d5fb4304d33afd749eb268696d32003586db10c02ba977709fbc04`.

Immutable receipts live under
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1/f4-prep10-public-history-20261117/`.
PREP9 predecessor terminal SHA
`5fd846b68e30298a73c9d58f7fc142f430071fdb6038e90d47354cbf5a8d9076`.
F4 had8400CPU-s before this180CPU preparation; this is a reservation inside
the old allocation, not new quota or a consumed market-worker start.

## Original reader and overlap contracts

- `PublicHistory` calls the ORIGINAL core and RFQ/Nitro SDK class methods
  against a pinned manifest, descriptors, locator and physical Parquet.
  No supplied green iterator, private-state fallback or automatic latest pin.
- Every touched shard is bounded/hash-checked and its exact native schema,
  row count and row-group size checked BEFORE SDK decoding. Account original
  SDK plus preflight IO/decode. Queries own at most1200 core rows or16384
  liquidity rows/16MiB; liquidity keyset pages256rows/1MiB preserve equal-ms IDs.
- The two separately accepted index intervals are NOT stitched across their
  unsupported gap. Only the latest interval can nominate forward extension.
  Page-capped trades/borrow remain page-capped. Event maxima merely propose
  bounded original-SDK queries; they are NOT accepted complete-through marks.
- Core overlap compares every original economic and causal field, excluding
  only the ORIGINAL acquisition provenance fields. Missing/added old events,
  units, prices, known-time or capacity revisions STOP; no silent overwrite.
- RFQ reconciliation retains original public row IDs/provenance and all
  mixed-underlying package legs. Validate complete packages with the SAME
  original validator even though SDK leg queries arrive in instrument order.
- Existing liquidity metadata union intentionally does NOT deduplicate.
  Reconciliation therefore nominates ONLY genuinely new rows and original
  overlap IDs. This helper does NOT materialize that delta: a later caller
  must write/index only the nominated delta before union. Original private
  capture rows/receipts are retained for source audit, not deleted to dedupe.

## Source tests and frozen native proof

327/327 stdlib tests PASS,zero errors/failures/skips; native imports denied.
Actual16.102s wall/6.840s process CPU/88352KiB peak RSS. Eight new tests cover
exact Decimal/nested payload bounds, core overlap and non-acquisition changes,
failed-A1/BTC exclusion, RFQ same-ms packages, missing legs/orphans/revisions
and original IDs/delta-only nomination. The initial focused run had two
fixture subtest errors: it expected QualificationError where the original
whole-package validator correctly raised ValueError. Only expected exception
types were corrected; no production gate was relaxed. Disposition retained.

At this source checkpoint native tests and actual public-tail probes are
NOT_RUN. Fixed `f_finish_f4_history_preflight` runs55 matching native tests
first, then bounded actual public tails using the SAME committed source ZIP.
Normal primus-build slot; existing pinned image/no build or pull;1CPU/2GiB,
no swap,read-only root,no network/capabilities,128PIDs,128MiB tmp. Only input
probe mounts physical canonical storage, read-only. No environment install.

## Still open — not F4 completion

Delta materialization/index union, whole-cycle source qualification and fit,
both real-user shadow probes, CAS/post-publication checks, actual canary and
scheduled-cycle/heartbeat/alert proof remain.0/3 F4 market-worker starts used,
no updater/timer/F5. A1 stays BLOCKED_RETAINED;70 daily quarantines unresolved.
Do not label a source test or a last-event query as complete historical data.

## Initial native packaging stop and bounded correction

Source4036f2a/ZIP7807cb0f… ran50 native tests PASS plus one test-module import
ERROR; the five new native tests did NOT execute. Existing test fixture imports
`reader_candidate` through legacy sys.path and the dynamic source was absent
from the frozen bundle. Actual exit1/noOOM/restart0; no canonical mount or GET.
Original source ZIP/logs/inspection/result are retained, never overwritten.

The explicit r1 generation adds that ORIGINAL file as a closure root without
changing production or original bundler behavior. Require actual original
container terminal and exact retained import failure first. New exclusive
r1/fixtures and r1/inputs receipts, SAME deadline/PENDING reservation and all
old costs. Native matching tests must PASS before inputs; no loop/retry grant
or market-data worker is created by this harness correction.

R1 actually ran55 tests:54PASS,one subtest failure. The corruption fixture
modified the first arbitrary part (an RFQ LEG), then queried RFQ PACKAGE;
correct bounded SDK reading did not touch that unrelated shard. R2 corrects
the fixture to corrupt the exact queried package shard. Production is unchanged.
R1 exit1/noOOM/restart0 and all receipts/costs retained. This is the second and
last automatic technical harness correction, not a new quota/deadline/start.
New r2 exclusive receipts require the exact retained R1 failure/actual terminal.
