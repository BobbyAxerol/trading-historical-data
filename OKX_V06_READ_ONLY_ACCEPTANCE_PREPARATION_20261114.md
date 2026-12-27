# V06 — read-only committed-page acceptance preparation

## 1. Status and authority

SOURCE_IMPLEMENTED_STDLIB_AND_ARROW24_HOST_FIXTURES_PASS. Within the ordered
auto-approved goal and V06 acceptance source preparation, not another capture
grant. Both frozen DR1/V06 workers and their existing costs/starts stay intact.

## 2. Objective

Connect actual V06 retained pages to the existing ordered-minute reconciliation
without constructing a writable VenueJournal/NativeMinuteJournal on the source
directory. Validate original response, exact native/base/quote quantities,
schema and per-page provenance with bounded memory and one read per file.

## 3. Scope and non-goals

Only committed native1m and core5 native5m metric pages of the frozen V06
request profiles. No provider GET, retry, quota transfer/reset, source repair,
current-events overwrite, canonical write, publication, timer or environment
change. This module is not a complete acceptance controller or source-history
certificate. An empty response or exact-ID50047 never becomes historical EOF.

## 4. Inputs and prerequisites

The caller must freshly verify the exact terminal writer ID, settled accounting,
source/plan/manifest pins, immutable journal checkpoint and complete committed
page inventory. Actual full-store IO waits for separately finite admission and
the ordinary build slot. These prerequisites are NOT certified by accepting
a synthetic terminal_guard callback in a fixture.

## 5. Detailed guide

Follow implementation_plan H06/H07/H10, the unified requirements guide H06/H10
and V06 execution's parallel-source preparation. Reuse the exact original
request, normalizer and venue schema; never splice archive close prices onto
unrelated native volume. Source qualification, publication and real-user
reader isolation remain independent gates.

## 6. Deliverables

- collectors/okx/venue_page_acceptance.py: request/binding/path/count checks;
  bounded raw projection; physical file/Arrow read-only auditor.
- tests/test_okx_venue_page_acceptance.py:21tiny generated source fixtures.
- tests/test_okx_venue_page_acceptance_codec.py:4actual Arrow fixtures,
  now PASS through the ordinary build slot after its earlier busy refusal.
- collectors/okx/venue_window_acceptance.py and18tiny fixtures: exact committed
  ordinal/cursor chain and final checkpoint checks, bounded overlap forwarding.
- Existing venue_acceptance_preparation.audit_ordered_minutes remains the
  owner of ordered gap/duplicate/revision reconciliation, not rewritten here.

## 7. Ordered work and remaining connection

Before file access: actual terminal/pin/accounting gate, resource guard, exact
request/page binding, including the original native cursor-grid checks. Open
root and binding directories through anchored no-follow FDs, then each member
read-only/no-follow/nonblocking; reject FIFO/nonregular files before IO and
verify same-device, size and file/directory inode/time identities. Reserve
read bytes BEFORE IO, then hash the SAME
bytes used for JSON/Arrow parsing. Parse each retained response once; preserve
all normalized overlap rows, not only rows written to that page's part.

Check exact footer/schema/one row-group and declared decode bound before Arrow
read. Validate every retained value, amount24/price18 Decimal, null unsupported
Binance fields and native source/observation/availability provenance. Preserve
revision blockers. Recheck physical identities after parsing. No SQLite or
writer lock is opened by this helper.

Still required in the eventual full acceptance controller: read-only stable
journal inventory; wire and execute the prepared window-chain audit on actual
committed pages; unchanged-source/current
event reconciliation; cross-file ordered minute/metric completeness; source
listing/expiry qualification; independent accepted38-day overlap; compacted
candidate/index/footer/hash audit; actual reader/cursor/RAM benchmark. A page
PASS must never bypass any of these whole-store gates.

## 8. Tests and actual results

49tiny stdlib source regressions PASS/0skip in0.047s:21new plus existing
minute acceptance and full-history planning tests. Cases include changed raw
or inode, invalid binding/path/cursor/count, duplicate native keys, incorrect
sort, float/NaN/schema/provenance/unit drift, overlap retention, revision stop,
empty-not-EOF, unconfirmed bars, metrics and refusal before IO by writer/budget
guards. Review found and fixed missing delegated cursor alignment, an ancestor
path-swap race and possible blocking FIFO open. Additional fixtures exercise
those cases and a directory swap after decoding, even with the same leaf
inode. One initial mutation fixture was corrected to really change bytes;
the final suite passes. No live data or runtime receipts were modified.

The initial Arrow fixture command through Bobby's normal primus-build returned
exit75, `Build slot busy; ... No job started.` No bypass occurred. After DR1
became actually terminal and the slot became free, the SAME finite45s command
ran through primus-build as Bobby:4tests PASS/0skip in0.423s. The first sandboxed
launcher observation could not use its internal sudo; the authorized normal
launcher was then run outside that sandbox, not with a sudo prefix or bypass.
These are generated Arrow24 host fixtures, not actual V06 journal acceptance
or qualification of a future pinned worker's Arrow20/container profile.

### Window-chain continuation

The18new stdlib fixtures, together with the earlier49, PASS67/0skip in0.062s.
The page proof now includes the ORIGINAL incoming raw cursor. The window audit
checks exact request/series/binding, contiguous ordinals, strict older progress,
no page after terminal/empty, final cursor/pages/status equality and per-page
counts. It forwards ALL normalized overlap rows one page at a time. Tests
include missing/duplicate/reversed/extra pages, individually valid cursor jumps,
partial/empty/unstarted windows, metric requests, revision blockers and lazy
stream consumption. Callback errors propagate once, without retry.

This completes the SOURCE of the window chain, not current_events/digest or
global continuity/coverage reconciliation. No source-history/full acceptance
claim follows from a locally exact page or window checkpoint.

## 9. Resource and write gates

Per page: raw<=4MiB; native response<=2MiB; part<=16MiB; decoded Arrow<=8MiB;
<=300minute or100metric rows; one row group. Bound Thrift strings/containers.
The outer worker must also meter actual rchar, RSS, CPU, temp/output and whole
finite packet caps; these page limits are NOT a total-process memory promise.
No new worker/runtime start occurred and no old quota was consumed or reset
as authority for an acceptance run. Existing DR1 owns the normal heavy slot.

## 10. Exit criteria

Source preparation passed67tiny and4actual Arrow24 host fixtures. Matching
container qualification plus complete V06 acceptance/benchmark remain pending.
No accepted interval/frontier or
consumer capability advances merely because the module imports or a page
projection passes. Terminal V06 alone is not data acceptance.

## 11. Stop and recovery

Unsettled writer/accounting, changed pin, ambiguous cursor, symlink/mount/identity
drift, schema/precision/source mismatch or budget refusal stops before further
IO. Keep all raw/parts/checkpoints/evidence; no mutable journal recovery or
automatic row deletion. Revisions and unchanged rows require global proof.

## 12. Handoff and cleanup

Main agent reviews/commits these additive source/tests/docs only. Frozen
DR1/V06 ZIPs and the separately pinned DR1-P1 source must remain unchanged.
No publication/ACL/CAS, image build, user/kernel/venv change or raw cleanup.
Temporary generated fixtures self-cleaned; actual market data was untouched.

## 13. Read-only original-journal inventory connection —14Nov2026

Source-only continuation under the ordered auto-approved H06/H07/H10 goal;
NOT a runtime scan, new capture start or accepted V06 coverage. New
`collectors/okx/venue_readonly_inventory.py` connects the stopped original
SQLite inventory to the EXISTING physical page/window auditors. Both live
worker ZIPs/pins stay unchanged; no writer constructor is used.

1. **Status/authority:** additive acceptance preparation, actual V06 writer
   remains live. No original DB/payload opened during development or fixtures.
2. **Objective:** immutable, lazy window/page inventory rather than accidentally
   invoking journal initialization/recovery while auditing original data.
3. **Scope/non-goals:** original minute/metrics journals only; zero GET, source
   recovery, checkpoint/manifest/ACL/timer/user-env changes or raw deletion.
4. **Inputs/prerequisites:** actual clean terminal writer, settled accounting,
   authentic source/plan/manifest and exact original DB SHA256 plus integer
   device/inode/size/mtime_ns/ctime_ns. Caller owns finite scan admission.
5. **Guide/reuse:** this card, H06/H07/H10, `venue_page_acceptance` and
   `venue_window_acceptance`. No duplicated source normalizer or cursor logic.
6. **Deliverables:** new inventory module and tiny generated SQLite tests;
   lazy `audit_committed_windows` connection to the existing auditors/sinks.
7. **Ordered work:** terminal/budget guard BEFORE source access; anchored
   read-only/no-follow/nonblocking directory/file FDs; reject every WAL/SHM/
   rollback sidecar, even empty. Hash the exact FD, then SQLite opens that
   SAME inode using `/proc/self/fd` and `mode=ro&immutable=1`. No immutable
   open that silently ignores an uncheckpointed WAL. Recheck identities and
   terminal gate; verify all six tables/column order/primary keys. Stream
   primary-key queries in at most32-row batches; <=300/100 rows stay within
   delegated page limits. Current-event lookup is indexed and explicitly not
   complete digest reconciliation; pending rows never become committed pages.
8. **Tests/results:**84tiny source tests PASS/zero skips in0.678s (0.871310s
   including discovery/imports),0.579827processCPU-s/30980KiB peakRSS;
   27new SQLite fixtures plus57existing window/page/minute regressions.
   Includes unchanged source hash/identities/no sidecar writes, actual SQLite
   write/ATTACH/temp/PRAGMA/extension denials, WAL refusal before open, exact
   primary keys, FIFO/symlink/path swaps, nanosecond types, hash/budget stops,
   SQL progress-stop propagation, pending isolation, native metrics, source
   overlaps and missing pages. Fixtures only, not actual original-journal/
   codec/full-store or native-user acceptance. Both live ZIPs126/43members and
   all7DR3 startup receipt hashes freshly MATCH; changed files are outside
   both source closures. No continuing HEAD guard in live worker loops.
9. **Resources:** tiny stdlib tests limited to1CPU affinity/512MiB address
   space/30CPU-seconds/60wall-seconds; no heavy-slot bypass. Cache4MiB, no mmap
   or extension loading; deny writes/ATTACH/temp tables/PRAGMA/functions after
   setup. Reserve DB-hash reads before IO; caller MUST also meter actual SQL
   process-rchar, RSS, CPU and whole scan caps. A DB-size hash charge alone is
   NOT a SQL read-budget proof. Structural16GiB DB/150000pages/16039windows
   bounds are refusal limits, NOT new runtime quota. No actual scan admitted.
10. **Exit criteria:** source wiring tested, original-store audit still NOT_RUN.
    Global source/current-events/revision/count reconciliation, quarantines,
    independent accepted overlap, compaction/index and reader/RAM benchmarks
    remain required; no page/window result substitutes for those gates.
11. **Stop/recovery:** a live writer, changed inode/clock/hash, missing table/
    primary key, sidecar, source error or budget stop propagates; no retry,
    repair/checkpoint, file copy/adoption or quota refund. Keep failed evidence.
12. **Handoff/cleanup:** main-agent allowlisted local commit only. Fixtures use
    disposable temporary directories and self-clean; no runtime raw/parts/
    checkpoints or duplicate source copies removed. No image/wheel build,
    package install, CAS or updater started. B0 historical status remains
    `pass_with_accepted_waivers`, not freshly revalidated by these tests.

## 14. Actual V06 metadata/source disposition —16:53 UTC14Nov2026

This is bounded read-only metadata and official-page research, not an original
DB/pending-raw/Parquet audit. No provider API GET, journal write or source
correction occurred. Local source implementation committed separately as
`c91c5ea`; its84tiny fixtures do not certify the findings below as accepted
market data.

Original plan `plan.json` is519928B, SHA256
`53e67223fd5cd6b4747a247f9d5943b3b42449d6073c06151d03f6c2e98787b9`.
The observed2109B `capture/quarantines.json` is SHA256
`c6ba9ffe70008e54cdff9bca45c465ccf2b2a82bc216cd323fa83dca4d021848`.
Its internal ordered-plan hash5490a913... is a DIFFERENT hash namespace from
the full plan-file SHA above, not an interchangeable file pin. All three
witnesses say `OKX_PRE_LISTING_ROW`, `source_history_complete:false` and retain
their raw hashes/page/cursor without advancement:

| Native ID | Plan listTime UTC | Retained cursor UTC | Pending page ordinal |
| --- | --- | --- | ---: |
| BTC-USDT |2021-01-29 08:08:06|2021-01-29 12:00:00|12|
| ETH-USDT |2021-01-29 08:08:06|2021-01-29 12:00:00|12|
| SOL-USDT-SWAP |2021-01-22 07:00:00|2021-01-22 10:00:00|46|

The official [SOL/LON USDT perpetual launch announcement](https://www.okx.com/en-gb/help/okx-to-enable-margin-trading-savings-and-list-perpetual-for-sol-lon)
states launch at07:00UTC22Jan2021, including API support; it identifies SOLUSDT
perpetual with USDT settlement and1SOL face value. This agrees with the SOL
plan timestamp. **Inference/next action:** do not lower that listTime simply
to accept earlier candles. Independently qualify the retained whole source
page and any provider correction; keep the current quarantine. Article body
was not archived/hash-qualified here, and historical legal/native continuity,
raw-page values or a complete valid-time interval are NOT certified by a
web search/article. No qualified evidence record or mask removal follows.

The six expired ETH delivery IDs in this exact plan all have `listed_ms:null`;
two are separately source-unavailable. Null means UNKNOWN, not "listed since
2020", and an old capture cursor is not lifecycle proof for a dated contract.
Preserve their original IDs/expiry evidence; full acceptance still needs
independent lifecycle/identity qualification and actual bounded coverage.
Never join a continuous alias, infer listing solely from an expiry suffix,
discard conflicting rows or silently substitute another instrument.

These V06 witnesses are NOT the70daily-series audit and cannot be added to it
as73distinct series or used to alter its66spot+4delivery masks. No accepted
interval/frontier, consumer endpoint, manifest, quota, timer or environment
changed. Both frozen workers remain independently active.

## 15. Batched source/current-event reconciliation —14Nov2026

1. **Status/authority:** SOURCE_IMPLEMENTED, source/SQLite fixtures PASS only,
   under the owner-auto-approved ordered H06/H07/H10 goal. No actual V06 DB
   or payload opened, no new finite runtime scan/clock/unit activated.
2. **Objective:** avoid one request parse and SQLite query for every source
   row in the eventual acceptance scan, while checking ALL original overlaps
   and exact canonical-current pointers, not only written Parquet rows.
3. **Scope/non-goals:** source/current consistency for committed minute and
   metric pages only. No capture retry, GET, source correction, journal write,
   publication, environment change, timer or raw/evidence retirement.
4. **Prerequisites:** actual clean stopped writer, settled costs, authentic
   DB/plan/source/manifest pins and separately finite normal-slot admission.
   Keep the existing immutable read-only inventory and anchored physical
   page-audit gates; a fixture callback does not prove these runtime facts.
5. **Guide/reuse:** H06/H07/H10 and sections7/13 above. Reuse the writer's
   `venue_journal.digest`, original native request/normalizers, existing
   physical page audit and window-chain audit; no alternate economic digest.
6. **Deliverables:** `venue_current_acceptance.reconcile_page_current`;
   `current_batch` on the immutable inventory; opt-in
   `audit_committed_windows(..., reconcile_current=True)` connection; source
   fixtures. Page proof now preserves its exact `written_source_times`.
7. **Ordered work:** audit the original raw/physical page once; retain sparse
   normalized rows and ordered written times. Query the current_events
   composite primary key with ONE bounded `series=? AND event_key IN (...)`
   SELECT, validating the request ONCE for that page. Check every source
   digest, including unchanged overlaps. Written rows must own the exact
   binding/page/sorted-part row_no. Unchanged source must point elsewhere,
   earlier if in the same window. Missing/extra keys or any revision STOP.
   Preserve `raw_json` and all original digest semantics: only source_sha256
   and ingested_at are excluded by the original writer. Do not hash the full
   physical Arrow dict: NULL padding changes that sparse-row digest.
8. **Tests/results:**103tiny stdlib/SQLite regressions PASS,0skips in0.807s;
   0.990268s including discovery/imports,0.608622processCPU-s and31892KiB peak
   RSS. This includes19new tests plus84prior inventory/window/page/minute
   tests. Actual generated300-key minute and100-key metric DB fixtures each
   execute ONE SELECT and ONE request parse, not300/100 of either. This is
   a query-count/source test, NOT a full-data performance speedup claim.
   Cases cover sparse-vs-physical digest, exact excluded digest fields,
   unchanged overlap, locator/digest/series/key/schema/count/type corruption,
   revisions, empty-not-EOF, cap refusal/no retry and read-only source hashes.
   Real generated three-page SQLite chain checks all4selected source rows,
   including one unchanged overlap, with3indexed page lookups and bounded
   consumption. Actual V06/container/reader benchmark remains NOT_RUN.
9. **Resources:** tiny tests limited to1CPU affinity/512MiB address space/
   30CPU-seconds/60wall-seconds. No heavy-slot bypass or old budget reuse.
   At most300/100 source/current keys retained per page, SQL cursor batches32,
   same4MiB cache/no mmap. Outer admitted runtime MUST meter actual process
   rchar/CPU/RSS and whole IO/temp/output caps; per-query bounds are not a
   whole-process memory or read-budget proof.
10. **Exit criteria:** bounded source/current page reconciliation is wired,
    NOT full-store acceptance. Every actual page still needs auditing; global
    current-event cardinality/extraneous keys and revision-table reconciliation,
    pending/quarantine disposition, lifecycle/coverage, independent accepted
    overlap, compaction/index and actual reader/cursor/RAM benchmark remain.
    `current_events_reconciled`, `data_accepted`, `source_history_complete`
    and `consumer_released` stay false in these source summaries.
11. **Stop/recovery:** source/identity/hash/cursor/quantity/digest/pointer drift,
    missing key, revision, live writer or budget refusal propagates without
    retry, row deletion, mutable journal recovery or quota refund. Preserve
    frozen workers, all failed receipts and market-data inputs/checkpoints.
12. **Handoff/cleanup:** focused allowlisted local commit only, after fresh
    frozen ZIP/startup pin verification. Tests self-clean disposable fixtures;
    no original raw/Parquet/state deleted, no image/wheel/environment build or
    install, CAS, updater or push. B0 remains historical
    `pass_with_accepted_waivers`, not a newly executed B0 acceptance.

## 16. Global committed-table cardinality and unresolved pending —14Nov2026

1. **Status/authority:** SOURCE_IMPLEMENTED_STDLIB_SQLITE_FIXTURES_PASS under
   the ordered owner-auto-approved goal. Actual V06 scan is NOT_RUN; no
   original journal/payload opened, new runtime clock/start or grant consumed.
2. **Objective:** close the source/current consistency gap after section15:
   passing individual page lookups alone cannot exclude extra current keys,
   orphan pages or revision rows omitted by per-page counters.
3. **Scope/non-goals:** committed native minute/metric journal integrity only.
   Not complete source history, lifecycle qualification, accepted intervals,
   a reader benchmark, publication, incremental commissioning or a retry.
4. **Prerequisites:** all section13/15 actual terminal/accounting/pin/physical
   IO/admission gates still apply. Actual process-rchar/CPU/RSS/whole packet
   accounting is REQUIRED for COUNT scans as for original hash/page reads.
5. **Guide/reuse:** sections7/13/15, original six-table/primary-key schema,
   writer digest and page/window audits. The original VenueJournal override
   never creates capture_scopes entries; do not substitute its parent's
   different capture-ID semantics or a new writer constructor.
6. **Deliverables:** fixed `inventory.counts()` and stronger pending-reference
   checks; global assertions in the existing opt-in committed-window pipeline;
   eleven new generated SQLite regressions, existing source tests preserved.
7. **Ordered work:** before payload audits, read six fixed native COUNT(*)
   aggregates under the pinned immutable DB/guard. Reject nonempty revisions
   or capture_scopes. Stream pending records, validate each exact parent
   nonterminal request/window and NEXT uncommitted ordinal; retain all pending
   evidence. Terminal windows cannot legitimately have another pending page.
   Audit every committed page and every selected source/current digest using
   the existing bounded batch path. Match scanned window/page totals and
   written-row count to whole-table counts. All written rows already proved
   distinct exact current ownership; equality with TOTAL current rows excludes
   extra keys, including an unknown/unvisited series. No history-sized set
   or Python iteration over every current-event row is needed.
8. **Tests/results:**114tiny source/SQLite tests PASS/0skips in1.091s;
   1.280516s including imports,0.775814processCPU-s,34000KiB peakRSS. Tests
   include actual generated SQLite native COUNT results, only6COUNT queries
   plus3page lookups for the three-page fixture, unknown-series extra keys,
   orphan pages, hidden revisions, unexpected capture scopes, pending ordinal/
   parent/terminal-state drift, native-count-only authorizer, bounded-count/guard failure,
   preserved DB hashes and pending evidence. No actual V06/full-data/runtime
   or native-user acceptance follows from these generated fixtures.
9. **Resources:** same tiny-test1CPU affinity/512MiB AS/30CPU-s/60wall-s limits;
   no heavy-slot bypass. Six scalar aggregates,32-row metadata cursors and
   <=300/100-key page maps, same4MiB SQLite cache/no mmap. The16GiB DB/
   150000pages/16039windows constants are structural refusal bounds, NOT a
   new actual scan quota. COUNT IO is not covered by DB-hash byte charges.
10. **Exit criteria:** an eventual ACTUAL admitted run may report global
    committed current-event consistency only after all these checks. The
    source summary now sets current_events_reconciled/global cardinality
    true on that path, NOT data_accepted/source_history_complete/released.
    Nonzero unresolved_pending_rows explicitly blocks release. Pending raw
    values/quarantine disposition, listing/expiry, continuous coverage,
    independent accepted overlap, compacted index and actual reader/RAM
    benchmark remain separate required gates. A locally green count is not
    a full-store acceptance certificate.
11. **Stop/recovery:** hidden revision/scope, orphan/missing/extra row, pending
    parent/ordinal mismatch, changed hash/identity, live writer or budget
    refusal STOP without retries/checkpoint repair/row deletion/refund. Only
    native SQL count is added; other scalar/UDF/extension functions and all
    writes/ATTACH/temp/PRAGMA remain denied after read-only setup.
12. **Handoff/cleanup:** focused reviewed local source/tests/docs commit;
    verify both frozen ZIP/source closures and DR3 startup receipts before
    moving HEAD. Generated fixtures self-clean; no runtime raw/evidence,
    Parquet, user environment, image, manifest or timer changed. B0 remains
    historical pass_with_accepted_waivers, not freshly revalidated here.

## 17. One-pass requested-window grid coverage —14Nov2026

1. **Status/authority:** SOURCE_IMPLEMENTED_TINY_FIXTURES_PASS under the
   ordered auto-approved H06/H07/H10 goal. Actual V06 original-store acceptance
   remains NOT_RUN while its writer is live. No new scan/runtime grant.
2. **Objective:** count leading/internal/trailing gaps across original page
   boundaries during the EXISTING immutable audit, not a second payload pass,
   whole-history timestamp set or additional DuckDB sort just for coverage.
3. **Scope/non-goals:** V06 native1m candles and four native5m metric families;
   no interpolation, interval substitution, listing-mask change, source EOF,
   historical-PIT assertion, compaction or consumer publication.
4. **Inputs/prerequisites:** original page/window proofs and current-event
   reconciliation from sections13–16, actual clean/settled writer and exact
   frozen plan/accounting pins before any future admitted original-store scan.
   A callback or synthetic fixture does not prove those runtime prerequisites.
5. **Guide/reuse:** implementation_plan H06/H07/H10 and this card; reuse
   exact native request/page/current auditors. The existing ascending minute
   coverage checker remains unchanged and is used for parity fixtures.
6. **Deliverables:** optional grid accumulator in venue_window_acceptance.py;
   opt-in reconcile_coverage in venue_readonly_inventory.py; twenty generated
   grid/SQLite tests in tests/test_okx_venue_grid_coverage.py. Default window
   API retains its prior result and no new completeness certificate.
7. **Ordered work:** reconcile source/current digests first; traverse each
   already sorted <=300minute/100metric page backwards as pagination advances
   to older times. One frontier/previous key counts missing grid points and
   adjacent overlap without double-counting. Keep1m/5m separate; enforce the
   half-open native grid and effective expiry bound. Store at most8gap
   witnesses plus exact total gap/point counts. Verify unique+missing equals
   the expected requested-window grid and all forwarded row counts agree.
   Empty, partial and unstarted windows stay incomplete; boundary alone does
   not make a sparse grid complete. Inventory opt-in REQUIRES current-event
   reconciliation, so identical timestamps cannot hide a changed digest.
8. **Tests/results:**143tiny stdlib/source/SQLite fixtures PASS/zero skips
   in1.177s;1.361320s including imports,0.755244CPU-s,33776KiB peakRSS.
   Includes all64six-point sparse grids, source overlap, leading/internal/tail
   gaps, native5m metrics, partial/empty/unstarted windows, expiry, bounded
   witnesses/page sizes, wrong grid/order/types, changed digest refusal and
   unchanged original fixture DB hash. The integrated3page SQLite fixture
   retains exactly6COUNTs+3indexed current lookups and one source audit/page;
   these are generated fixtures, NOT a measured full-V06 speedup or acceptance.
9. **Resources:** tiny tests bounded to1CPU affinity/512MiB AS/15CPU-s/
   30wall-s; no normal heavy-slot bypass. Coverage retains one bounded page,
   constant counters and8witnesses per current window; it does not collect
   whole-window/history timestamps. Actual full-process CPU/rchar/RAM/temp/
   output accounting and finite scan admission remain mandatory.
10. **Exit criteria:** future admitted actual run may report requested-window
    grid counts only after full original page/current checks. Sum of per-window
    points is NOT a deduped whole-plan union. Exact frozen-plan membership,
    missing/unregistered windows, historical listing/expiry, accepted38day
    overlap, pending/quarantine disposition, compaction/index and actual
    reader/cursor/RAM benchmark still require their own checks. All final
    data_accepted/source_history_complete/consumer_released flags remain false.
11. **Stop/recovery:** wrong page/grid/order/row count, current digest or
    locator mismatch, live/unstable source, budget/identity refusal STOP;
    no source rewrite, cursor advancement, retry, deletion or gap filling.
    Changed native values are never accepted merely because a grid is full.
12. **Handoff/cleanup:** focused source/test/docs commit; verify both frozen
    worker closures/ZIPs and7DR3startup pins before moving HEAD. No running
    worker, original DB/Parquet, manifest, timer, user environment or raw
    evidence is changed. Generated fixtures self-clean. B0 remains historical
    pass_with_accepted_waivers; actual V06 full scan is the next separate gate.

## 18. Gap-shape counting without another payload pass —15Nov2026

1. **Authority/status:** owner-auto-approved ordered H06/H07/H10 source work;
   SOURCE_AND_TINY_FIXTURES_PASS only. Actual R2 has since settled exit0;
   both M2/M3 workers and their controllers are terminal before source edits.
   This is not another audit worker, retry, capture or runtime registration.
2. **Objective:** distinguish repairable internal holes from leading and
   wholly empty requested windows without a second full raw/Parquet scan.
3. **Scope/non-goals:** extend the existing requested-grid counters and
   aggregate inventory result only. Positions do not qualify listing, EOF,
   source identity, accepted history, publication or permission to fill gaps.
4. **Inputs:** the existing checked page/current stream. Section19 separately
   inspects only the settled frozen plan/capture/audit metadata; no source DB
   or market payload is opened again and no retained receipt is rewritten.
5. **Guide/reuse:** H06/H07/H10, sections13–17 and the settled R2 closeout.
   Reuse `_DescendingGrid` and `audit_committed_windows`; no new collector,
   normalizer, full-history set, repair framework or economic conversion.
6. **Deliverables:** `gap_shape_points`/`gap_shape_runs` for whole_window,
   leading, internal and trailing relative to the effective requested bounds;
   inventory sums these in the SAME source/current/page scan. Default
   non-grid inventory returns null, not invented zero coverage.
7. **Order:** existing page/current checks → descending native grid → four
   exact shape counters → cardinality equality → existing report/sink. The
   eight-witness cap stays; shape totals remain exact after that cap. Expiry
   defines the effective end, not fictitious missing post-expiry candles.
8. **Tests:**132tiny Python3.12 stdlib/generated-SQLite tests PASS/zero skips,
   7.908749s including imports,2.508861processCPU-s,34492KiB peakRSS. Includes
   independent ascending oracles for ALL64six-point sparse grids,20gap-runs
   beyond8witnesses, overlaps, empty/partial windows, native5m units, expiry,
   default no-claim behavior, unchanged source/digest guards and the SAME
   6COUNT+3indexed-lookups/one payload-audit-per-page SQLite fixture. First
   local run had one wrong expected fixture shape; original seeded minutes
   are0/2/3, so missing1is INTERNAL and4TRAILING. Expectation corrected after
   inspecting original fixture; no production predicate/assertion removed.
9. **Resources:** source fixtures only,1CPU affinity/512MiB address cap/
   15CPU-s/30wall-s. Import guard forbids Arrow/DuckDB/pandas/numpy; none
   loaded. Eight integer counters per window plus eight aggregate counters;
   no extra SQL, source IO, temporary full-history table or heavy-slot bypass.
10. **Exit:** new source tiny tests PASS, actual matching-container/new-source
    full audit NOT_RUN. Old174fixture R2 audit belongs to its OLD source ZIP;
    do not attach these new fields or this test result to its frozen receipts.
11. **Stop/recovery:** keep source mismatch, changed digest/locator, pending,
    listing/expiry/identity, revision and finite-budget guards unchanged.
    No old-start reset, automatic fetch/recovery, interpolation or mask clear.
12. **Handoff:** focused local source/test/docs commit, preserving unrelated
    dirty files. Original source ZIPs/receipts, manifest754bb142..., datasets,
    user environments, timers and raw remain untouched. Full goal stays OPEN.

## 19. Actual retained-metadata gap disposition —15Nov2026

This is a **metadata interpretation of the old R2 audit**, not a new payload
audit, source-history certificate or use of the new section18 implementation.
It authenticates the four prior plan/capture/result/completion pins below and
freshly pins the window report. The result does NOT itself cryptographically
bind `windows.jsonl`: its fresh hash/identity and exact membership/count
reconciliation with authenticated plan/capture/aggregate totals are useful
diagnostic evidence, not a substitute for source-page/physical witness proof.

All paths below are relative to
`/srv/primus/historical-market-data/state/okx_historical/`:

| Metadata file | Bytes | SHA256 |
| --- | ---: | --- |
| phase_venue_compat/20261114-v06-v1/plan.json |519928|53e67223fd5cd6b4747a247f9d5943b3b42449d6073c06151d03f6c2e98787b9|
| phase_venue_compat/20261114-v06-v1/attempt-3/result.json |507764|ad827fb55b8a07577de746d165495dd0bee4977b1f71c7c504692a6d44dab513|
| phase_venue_acceptance/20261115-source-r2/out/result.json |28140|1005640e2458f145ca1581b8a33c1cb9d2da95836444ec52145aeb3c296cec10|
| phase_venue_acceptance/20261115-source-r2/completion.json |1248|249f324d143a687ebb6601bb8d3d6a8ae1bf189947c58591243cd5b846daba00|
| phase_venue_acceptance/20261115-source-r2/out/windows.jsonl |1537284|a3a76e05dc2b405ec5346eafe6f4e48cc40b3c1dfa17879c7d7b532dec64d863|

The window file physical witness is dev2048/inode29770885/size1537284/
mtime_ns1794720946590331297/ctime_ns1794720946590331297. Leaf O_NOFOLLOW and
before/after fstat+path stat agreed; all five identities remained unchanged.
Read2,594,364metadata bytes; measured0.401544wall/0.392765processCPU-s,
31568KiB peakRSS. Guard1CPU affinity/256MiB AS/20CPU-s/40wall-s/4MiB metadata
cap; audit hook refuses socket operations and sqlite3.connect. Zero market
GETs, original DB/payload reads, runtime writes or cleanup. Public official
HTML documentation was researched separately, not through a market endpoint.

Every one of1,179initialized window IDs, series, pages, written rows, cursor
and disposition matches the frozen capture and exact1,553task plan using
`planned_requests`/`retained_windows`; row/page/grid totals reconcile to the
authenticated audit result. No window has capped gap witnesses here, so all
reported gap intervals can be classified without extrapolating missing ones.

### 19.1 Missing requested-grid points are not one repair queue

| Native interval | Shape | Runs | Missing points |
| --- | --- | ---: | ---: |
|1m|whole effective requested window empty|351|15,334,080|
|1m|leading|11|319,848|
|1m|internal|1|1|
|1m|trailing|0|0|
|5m metrics|leading|20|22|

Minute total15,653,929 =15,334,080+319,848+1. Among1,159initialized minute
windows,796have a complete requested grid and363have gaps. The ONE internal
gap is **SOL-USDT-SWAP,28Aug2026 08:30:00–08:31:00UTC**, binding
`15c800cd7bc27814fcb82cede6f309621e05f86eac6283ef825753f5b13ebebe`;
its source disposition is REQUEST_BOUNDARY_REACHED, not complete continuity.
This identifies a bounded recovery/independent-source-check target, not proof
of a tradable minute, transport fault or authorization to issue a new GET.

### 19.2 Uninitialized tasks are already source-blocked

| Native ID(s) | Planned | Initialized | Uninitialized | Retained blocker |
| --- | ---: | ---: | ---: | --- |
|BTC-USDT|119|71|48|OKX_PRE_LISTING_ROW quarantine; one pending page|
|ETH-USDT|119|71|48|OKX_PRE_LISTING_ROW quarantine; one pending page|
|SOL-USDT-SWAP|119|71|48|OKX_PRE_LISTING_ROW quarantine; one pending page|
|ETH-USD-260814|116|1|115|source-unavailable ledger; initialized window has0pages|
|ETH-USD-260821|116|1|115|source-unavailable ledger; initialized window has0pages|

Thus374uninitialized =144quarantine-blocked+230source-unavailable. The frozen
capture's232unavailable task classification includes the TWO initialized
zero-page windows, and147quarantined/skipped includes THREE initialized
pending windows. Preserve all three pending envelopes/cursors; do not start
capture4, retry374tasks, lower listTime or relabel these as qualified EOF.
All six dated-delivery lifecycles remain independently unqualified, including
the four IDs with ancient native rows already documented in capture §13.
These are NOT additional daily masks: the66spot+4delivery daily quarantines
remain a separate70series disposition, unchanged.

### 19.3 Metrics boundary and repair order

All20metric windows requested09Nov06:55 through14Nov06:55UTC half-open:
1,440native5m points per feature. Eighteen start at09Nov07:00 (one missing);
BNB account-long/short and top-position-long/short start07:05 (two missing).
There are NO internal/trailing metric gaps in the retained window reports.
All20still say SOURCE_EMPTY_UNRESOLVED; no completeness flag was changed.

The [official contract open-interest API](https://www.okx.com/docs-v5/en/#trading-statistics-rest-api-get-contract-open-interest-history),
[top-account ratio API](https://www.okx.com/docs-v5/en/#trading-statistics-rest-api-get-top-traders-contract-long-short-ratio),
[top-position ratio API](https://www.okx.com/docs-v5/en/#trading-statistics-rest-api-get-top-traders-contract-long-short-ratio-by-position)
and [account ratio API](https://www.okx.com/docs-v5/en/#trading-statistics-rest-api-get-contract-long-short-ratio)
describe a latest1,440entry limit. At5m that is a nominal five-day span.
**Inference only:** these leading losses are consistent with the source
horizon moving while capture proceeds; this does NOT establish an off-by-one
bug, definitive provider fault or actual recoverability of those22points.
Do not substitute1H/daily data, invent5m values, silently shrink the original
requested range or promote an empty response to complete historical coverage.

Next source work is targeted: independently qualify the one internal SOL
minute, the three pending pre-listing pages and six delivery identities;
retain explicit leading/empty/unavailable coverage otherwise. Only after
those dispositions and canonical/read/benchmark gates pass may expanded
V06coverage be published. No new scan/capture/publication authority is created
by this report; M3-r1 and broad S1/T1/H07/H10/H09A work remain incomplete.
