# V06 bounded canonical-batch preparation

1. **Authority/status:** Bobby's ordered A1 → V06 → operations completion;
   additive source preparation only. Existing A1 frozen closure is unchanged.
2. **Objective:** coalesce tiny native minute pages into bounded batches for
   canonical Parquet, without buffering a complete monthly/multiyear series.
3. **Scope:** minute-only private batching and generated regression. No
   physical source scan, runtime launch, GET, canonical publication or timer.
4. **Inputs:** an original MinuteRequest, exact page projection, current-row
   reconciliation and final window result from the existing source auditors.
5. **Guides/reuse:** implementation_plan.md H06/H07/H10; unified guide§§26,
   28.7,28.8,28.11,29. Reuse request_binding, header,
   reconcile_page_current, _DescendingGrid and original sparse-row digest.
6. **Targets:** collectors/okx/venue_canonical_batches.py and generated tests.
   The admitted future writer still owns physical hashes, canonical schema/
   Decimal readback, lifecycle/quarantine, immutable index and actual users.
7. **Order:** batch invariants → generated fixtures → focused local commit.
   These callbacks never authorize a writer, publication or worker start.
8. **Tests:** real normalized source fixtures; page/current identity,
   duplicates/overlap, native quantities/provenance, gaps, nonterminal and
   failed-sink behavior, row AND byte limits and end-to-end row conservation.
9. **Resources:** tiny stdlib/generated fixtures only, one-CPU affinity,
   512MiB AS,60CPU-seconds total,16MiB source reads/2MiB source output;
   first preparation09:25UTC15Nov, hard stop09:40UTC. No native import,
   heavy-slot bypass or quota borrowed from any old runtime packet.
10. **Exit:** tested bounded batching source, NOT codec validation, canonical
    materialization, complete history, publication or measured native speedup.
11. **Stop:** malformed/source-revised/unreconciled page, byte/row limit or
    callback failure is sticky; retain already emitted private evidence.
    No retry, synthetic fill, source-row rewrite or hidden cursor advancement.
12. **Handoff/cleanup:** future finite actual runner must authenticate source,
    qualify whole-window/global gates BEFORE release and use existing public
    schema/index/cursor. No original data/evidence/env deletion or Git push.

## Measured source result

- Final generated minute batching + original current/window + handoff regression:
  **75/75 PASS, zero skips**, wall0.570s, CPU0.470s, peak RSS30,248KiB;
  native imports and network denied. These are not Arrow/Parquet measurements.
- The complete three-page fixture reconciles7selected source rows, including
  2unchanged boundary overlaps, and emits exactly5original owned rows. With
  a2-row ceiling it emits batches2+2+1, each sorted, conserving every source
  value, base/native/quote quantity and original response provenance.
- A separate byte ceiling flushes before the row ceiling; oversized rows,
  bad current locators/digests, duplicate/crossed pages, revisions, unresolved
  empty/partial windows and missing native minutes stop without synthetic fill.
  A failing sink is not retried, and any subsequent add/finish is refused.
- The buffer retains at most its configured4096rows/8MiB encoded rows PLUS
  one <=300-row page; this is not an exact Python heap/RSS guarantee. The
  actual frozen container, Arrow byte/readback and query/RAM gates remain.
- No original DB/raw/Parquet was scanned or modified. No new runtime packet,
  API request, canonical index/manifest, user environment or timer activated.
- Two added generated-SQLite checks wire the buffer into the existing
  read-only inventory/current/global/window auditors. Original fixture DB
  SHA256 stays unchanged; a corrupted current digest stops before any batch.
  Injected raw/part callbacks are generated source evidence, NOT real codec
  or original V06 payload acceptance.
