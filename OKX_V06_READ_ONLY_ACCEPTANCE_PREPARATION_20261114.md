# V06 — read-only committed-page acceptance preparation

## 1. Status and authority

SOURCE_IMPLEMENTED_STDLIB_PASS / ACTUAL_CODEC_NOT_RUN. Within the ordered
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
  prepared but NOT_RUN because the normal build slot is occupied.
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
journal inventory; per-window cursor-chain continuity; unchanged-source/current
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

Actual Arrow fixture command through Bobby's normal primus-build returned
exit75, `Build slot busy; ... No job started.` No bypass or retry. Therefore
physical codec/schema/decode execution is NOT_RUN, not skipped-as-PASS.
Run these4fixtures in the future matching pinned container/normal slot before
actual payload acceptance; host dependency success alone is not that profile.

## 9. Resource and write gates

Per page: raw<=4MiB; native response<=2MiB; part<=16MiB; decoded Arrow<=8MiB;
<=300minute or100metric rows; one row group. Bound Thrift strings/containers.
The outer worker must also meter actual rchar, RSS, CPU, temp/output and whole
finite packet caps; these page limits are NOT a total-process memory promise.
No new worker/runtime start occurred and no old quota was consumed or reset
as authority for an acceptance run. Existing DR1 owns the normal heavy slot.

## 10. Exit criteria

Source preparation passed its stated pure fixtures. Actual codec plus complete
V06 acceptance/benchmark remain pending. No accepted interval/frontier or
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
