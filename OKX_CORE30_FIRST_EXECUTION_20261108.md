# OKX CORE30-first — execution and reader handoff

Current status2026-11-09: **RELEASED_NATIVE_PRICE_LEVEL_REPLAY**, reader rc7,
four CORE30 products. See [latest acceptance and limits](#native-profile-release--2026-11-09).

Original normalizer handoff below (historical, before the native-profile
decision): **NUMERIC_COMPLETE120/120; source/replay release pending**.
Completed2026-11-08T18:20:59UTC (01:20:59Nov9Asia/Saigon). All120 receipts
contain full source CRC and exact numeric readback PASS. Offline independent
artifact/native-reader acceptance is recorded in the continuation below;
neither completion count nor transport query PASS is a released L100 endpoint.
Owner approved completing four core products first from the existing capture;
delivery/options remain on the roadmap with raw retained. No new dates fetched.

## Scope and actual actions

- UTC2026-10-05..2026-11-03 inclusive:4products ×30days =120exact inputs.
- ETH-USDT, BETH-ETH, ETH-USDT-SWAP, ETH-USD-SWAP.
- Same180-file inventory SHA256
  `e11882e63158274407964966ea5e4702e57070887578793897501aba73498120`.
- Current11-dataset canonical manifest pinned at
  `7bc7cde13b8d08973770166b7a58bf003f2db490d069659d1d7954a69836ed8e`.
  The previous day's7227a1b... pin correctly rejected the first preflight.
  Current update time01:12:21UTC matches authorized Binance daily maintenance;
  its audit SHA256
  `e194493b29b7f50f639338127a591bef70565b92ea22ae4170d08ee4fb34a7f4`
  matches the manifest. No authority file was restored/edited by OKX work.
- Existing image reused:
  `sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45`.
  No image build/pull/install, network/provider request or source-code bind.
- Four completed Nov1 pilot parts are verified and reused. Other116 inputs
  stream directly gzip/tar→one daily numeric Parquet; no expanded JSON on disk.

## Implementation

[Normalizer/audit](collectors/okx/core30.py) retains all native levels/actions,
exact scale9 integers and source row positions. Zstd6 and delta only on cursor/
time columns; dictionary instrument/action.8MiB source chunks,32MiB decoded
hard ceiling; every group exact logical readback, full CRC, source SHA, UTC
bucket/physical-order validation. Candidate book diagnostics retain full depth,
record zero removals/replacements/snapshot barriers/crossings without claiming
an absent venue sequence or treating a later snapshot as a checksum.

One part is fsynced/renamed, then its immutable result/partition manifest is
fsynced, then the ingest checkpoint advances. Completed exact results are
verifiable independently; a partial file is never considered completed.
No consumer uses diagnostic checkpoints with unqualified semantics.

The additive [private native-message inspector](loaders/okx_messages.py) now
supports these completed CORE30 receipts directly. It is deliberately not an
alternate released order-book endpoint: NATIVE_MESSAGES_NOT_BOOK_STATES,
native scaled quantities without economic conversion, replay/public release
false. It opens one daily part at a time, verifies full part hashes, prunes
groups/ranges, emits byte-bounded owned Arrow batches and binds continuation
to index/instrument/range/projection/physical position. Batch size may change
on resume without dropping same-time rows. No provider call/eager DataFrame,
stateful profile fabrication or shared consumer install was introduced.

[Private stateful reader](loaders/okx_books.py) requires a qualified profile
and explicit immutable per-day file/result list. It implements past-snapshot
pre-roll, whole-state L100 projection, half-open intervals, cross-day source
ordering, exact same-timestamp continuation, no prefetch and byte-bounded
Arrow output. Resume reconstructs from an accepted past snapshot. Quantity
conversion/PnL/queue simulation are not silently inferred. This module is not
exported from `data_loader`, not installed into other users' environments and
does not accept a mere numeric result as an approved market-data release.

## Tests and commands actually run

```bash
cd /srv/primus/src/historical-market-data
PRIMUS_HMD_OKX_CORE30_APPROVED=approved /usr/bin/python3 -B tools/run_okx_core30.py --check
PRIMUS_HMD_OKX_CORE30_APPROVED=approved /usr/bin/python3 -B tools/run_okx_core30.py --run-approved
```

Matching-source pinned-image tests: **34/34 PASS, zero skipped,1.148s**.
Evidence:
`/srv/primus/historical-market-data/state/okx_historical/phase_h04_core30_tests/20261108T044109Z/`.
Synthetic state fixtures prove implementation invariants, not actual venue
semantics/units or end-to-end QuantBT acceptance.

Latest code after explicit close/timestamp-tie/resume-budget edge tests:
**38/38 PASS, zero skipped,1.887s**; evidence
`phase_h04_core30_tests/20261108T045004Z/`. Running normalization retains the
original checked packet/source bundle; it was not hot-replaced or restarted.

The finite normalizer started04:41UTC. Runtime evidence/log:

```text
/srv/primus/historical-market-data/state/okx_historical/phase_h03_core30/20261005-20261103/
  packet.json                 fixed scope/image/source hashes/budgets
  worker.log                  per-input committed completion
  progress.json               aggregate committed results
  PRODUCT_YYYY-MM-DD/
    messages.parquet          new inputs only; pilot adoption references old part
    result.json               exact part hash/group bounds/snapshot index/diagnostics
    checkpoint.json           only after part+result are durable
  result.json                 written only if all120 succeed
  failure.json                written on guarded failure; raw retained
```

Operator can follow without starting another job:

```bash
tail -f /srv/primus/historical-market-data/state/okx_historical/phase_h03_core30/20261005-20261103/worker.log
```

Do not rerun `--run-approved`: this is one fixed consumed packet, not another
capture/backfill batch or a way to reset CPU/expanded/output/deadline budgets.
For a later graceful guarded failure ONLY, `--resume-approved` admits the same
scope after a fresh matching-source test. It requires the durable failure
receipt, debits prior CPU/expanded reads, preserves the original absolute
deadline and output cap, rehashes completed parts and retains incomplete
generated directories under quarantine. A killed/OOM worker without a receipt
requires forensic accounting, not an assumed zero-cost restart. No resume is
admitted with a reset budget. The original job later stopped; see the exact
owner-reviewed exception below instead of treating this paragraph as live status.

Limits:2CPU/4GiB/128PIDs;128MiB tmpfs;12h absolute wall,24000CPU-s,
240GiB expanded input,40GiB cumulative output,105GiB free reserve; one heavy
job with existing project locks. Monitor and canonical manifest checked during
work; health/hash/schema/precision/order/disk failures stop without deleting raw.

## Acceptance still required

1. Complete and inspect all120 results; actual total disk ratio/RSS/time,
   per-source anomalies and source-profile dispositions, not a pilot estimate.
2. Qualify exact recent archive snapshot/update/native quantity profile from
   real evidence; no borrowed WS assumptions, unknown historical contract factor
   or claim of venue continuity. Invalid intervals remain explicit blockers.
3. Real qualified L100 one-shot/batch/seek/resume equivalence and bounded query
   measurements; public release/packaging/docs via applicable manifest gates.
4. Only after replacement/release/pin/reference gates, prepare exact non-shared
   raw allowlist and durable retirement receipts under guide31.2. Raw deleted0
   now; H02-shared inputs and delivery/options raw stay intact.

B0 remains recorded `pass_with_accepted_waivers`; monitor `pass`, blocked[] at
preflight. No legacy loader source or canonical dataset/manifest was changed.

## Interim observation —04:51UTC /11:51Asia-Ho_Chi_Minh

3/120 committed source audits: BETH-ETH800rows, ETH-USD-SWAP1,875,016rows,
ETH-USDT1,896,470rows (3,772,286total). These are exact pilot adoptions, not
new downloads/re-encodings; whole native-state diagnostics are newly checked.
The large linear-swap adoption is still running. No failure receipt/OOM.
Prior candidate equals the next new source snapshot84/84 BETH,75/95inverse,
54/95spot; mismatches are not labeled missing updates. No candidate crossed
book so far. Max native side depth400 for both active products,37/25 BETH.
This is interim evidence, not completed120-file acceptance or a release.

## Guarded recovery —2026-11-08 (historical incident)

Original worker stopped09:56:23UTC /16:56Asia/Saigon with
`ArchiveError: stale/unhealthy monitor`.99/120 committed outputs,
250,833,779messages: BETH30/30, spot30/30, inverse30/30, linear9/30.
Recorded all-message CRC/logical readback PASS for all99, result receipt hashes
and referenced part sizes match. No fresh independent full-tape scan yet.
The unfinished2026-11-03 linear file has3,716,388 provisional rows; these are
not accepted rows and will be retained/quarantined, not appended blindly.

The old guard discarded monitor age/status/blocked check details; monitor
stdout has no events for09:50..09:59. Current fresh monitor status pass/
blocked[] and no corresponding source errors in the checked09:49..09:59 host
logs are not sufficient to identify the historical subcause. The confirmed
application defect is immediate termination plus insufficient health evidence,
not a proven Parquet fault or false operational alert.

Patch adds a fail-closed pause: up to300s/poll10s with no forward conversion/
writes until health recovers. All disk/output/deadline/manifest gates remain
checked while paused. Dedicated fsynced health-events.jsonl contains only
allowlisted reasons/status/age/blocked checks. Persistent failure keeps an
explicit FAILED_RETAINED aggregate plus detailed failure receipt. No change
to the running monitor, active collector registry, Discord secrets or images.

Owner explicitly approved total48000CPU-s and deadline
2026-11-09T01:00:00Z /08:00Asia/Saigon. Original18489.412521569CPU-s are
charged (new process allowance29510CPU-s); original56,956,784,640expanded
bytes, retained output/partials all remain charged.2CPU/4GiB/128PIDs,
128MiBtmpfs,40GiB output/240GiB expanded/105GiB free reserve unchanged.
Evidence-bound configs/okx_core30_resume_20261108.packet.json is single-use;
original packet SHA d6295146.../failure b31130ff... must match before action.

Exact reviewed commands (from the same Bobby checkout):

```bash
PRIMUS_HMD_OKX_CORE30_APPROVED=approved /usr/bin/python3 -B tools/run_okx_core30.py --check
PRIMUS_HMD_OKX_CORE30_APPROVED=approved \
PRIMUS_HMD_OKX_CORE30_RESUME_20261108_APPROVED=approved \
/usr/bin/python3 -B tools/run_okx_core30.py --resume-approved --budget-extension-approved
```

Before restart, pin99 result receipt hashes in the attempt packet. Worker
rehashes all referenced parts before reuse; old logs/failure saved in attempts/,
partial directory retained in quarantine/. No re-download or re-encode of
completed parts. No automatic second invocation after a later failure.

Host tests12/12 PASS; full matching-source pinned-image tests46/46 PASS,
zero skipped,1.008s. Evidence phase_h04_core30_tests/20261108T133407Z/.
Runtime resumed13:34:50UTC /20:34Asia/Saigon with exact approved command.
Attempt packet: attempts/packet-20261108T133450Z.json; host session41990,
container primus-hmd-okx-core30. Old packet unchanged, old failure and worker
log retained in attempts/, old partial retained in
quarantine/ETH-USDT-SWAP_2026-11-03-20261108T133450Z/.

At13:35:26UTC all99 prior result pins were preserved and full referenced
part SHA/size reverified by the resumed worker. Aggregate250,833,779accepted
messages unchanged; new Nov3 partial245,760rows at13:35:49UTC is provisional,
not file100. Runtime2CPU/4GiB/no swap/networknone/readonlyroot/image3ebae593...;
initial observed221.1MiB,0OOM/restarts. Disk free189.43GB before new writes;
monitor pass/blocked[],B0 pass_with_accepted_waivers.

This is an early running snapshot, not completion or a guarantee of ETA.
Measured linear CPU/byte throughput suggests roughly5–6CPU-hours for the
remaining9.594GB raw, with I/O/host contention additional; approved budget
leaves29510CPU-s (~8.2hours). No automatic next attempt if it fails again.
New data/source/replay/reader/release gates remain distinct; raw deleted0,
canonical manifest7bc7cde...unchanged. No source/image/dependency/legacy-reader
change and no public endpoint promotion was performed.

## Completed CORE30 and independent reader acceptance —2026-11-09

Normalizer finished2026-11-08T18:20:59.391934UTC,01:20:59Nov9Asia/Saigon.
Aggregate result SHA256:
`4c88b9e9ba13d07c9fb8d5bc82f182f7fbb4c4d957b5e389d01df60aff8d8d2e`.

| Product | Days | Native messages | Matched raw gzip bytes | Referenced Parquet bytes |
| --- | ---: | ---: | ---: | ---: |
| BETH-ETH |30|122,380|1,163,957|961,368|
| ETH-USDT |30|97,548,915|3,281,371,612|3,199,121,720|
| ETH-USD-SWAP |30|98,783,859|2,826,556,948|2,993,209,494|
| ETH-USDT-SWAP |30|197,371,231|11,853,885,091|12,724,993,002|
| Total |120files|393,826,385|17,962,977,608|18,918,285,584|

All120 numeric receipts record whole gzip EOF/CRC and all-group logical
readback PASS, no first-failure/crossed candidate/missing-bootstrap anomaly.
These diagnostics do not certify venue sequence continuity or source economics.
Four Nov1 parts remain adopted rather than rewritten. No extra data downloaded.

### Actual offline check

```bash
cd /srv/primus/src/historical-market-data
PRIMUS_HMD_OKX_CORE30_ACCEPTANCE_APPROVED=approved \
  /usr/bin/python3 -B tools/check_okx_core30_acceptance.py
```

Evidence root:
`/srv/primus/historical-market-data/state/okx_historical/phase_h04_core30_acceptance/20261109T041437Z/`.
Exact packet SHA256:
`9f27f23d84fd8c7630b951f948eb7e34547bee5612c02f1f2a3980c6e2c35712`.
Result SHA256:
`68fc662c08737eeeff6880c8465b558cbc12166f0bc6564b65342d4f27fa24f7`.

- Same existing pinned image, no build/pull/install/source bind/network;
 1CPU/2GiB,128PIDs/128MiBtmpfs, input RO, acceptance evidence only RW.
- Matching-source **53/53 tests PASS, zero skipped** before real reads.
- **120/120 full Parquet SHA256 and length checks PASS**; all schema/footer/
  row-group counts, aggregate scope, unique files, receipt and durable checkpoint
  pins match. No independent second full CRC/logical scan was repeated: their
  original PASS is bound to unchanged full part hashes and pinned source receipts.
- **17/17 real query cases PASS**: first/middle/last and midnight ranges for
  each product, plus whole30-day BETH; exact all-native-field row digest equality
  for uninterrupted versus differently-sized resumed batches; DuckDB range
  counts agree. Cancellation performs no prefetch; stateful real-data gates
  reject all four private native indexes. No synthetic qualified profile used.
- Worker119.011s wall/115.349CPU-s; peak216576KiB =211.5MiB RSS. Exit0 and
  host completion receipt at04:16:38UTC /11:16:38Asia/Saigon.

| Measured native query | Rows | Iterator seconds | DuckDB count seconds |
| --- | ---: | ---: | ---: |
| BETH whole30days |122,380|5.629|0.0114|
| ETH-USDT cross-midnight2s |94|0.934|0.0191|
| ETH-USD-SWAP cross-midnight2s |122|0.877|0.0305|
| ETH-USDT-SWAP cross-midnight2s |148|3.599|0.0374|

Iterator timing includes full touched-part SHA verification and row-wise
native equality hashing; DuckDB column-pruned count is not the same workload.
OS cache was not flushed; do not claim cold-cache numbers. Query maximum
decoded group7,189,120bytes; max baseline batch backing115,693bytes. Output
targets tested128KiB/256KiB/1MiB; configured hard decode32MiB/output≤8MiB.
These are native-message queries, NOT qualified L100 state latency benchmarks.

### Actual disk, measured directly on `/srv`

DecimalGB below; `du -x -B1` allocated bytes, not symlink inode size or Docker
virtual image totals. Summed referenced file sizes above are logical bytes;
some parts live in adopted pilot directories, so do not add them twice.

| Physical OKX directory | Allocated bytes | GB |
| --- | ---: | ---: |
| phase_h09_raw30 |30,630,948,864|30.631|
| phase_h03_core30, including retained partial |18,778,439,680|18.778|
| phase_h03_numeric30, including adopted parts |2,582,872,064|2.583|
| phase_h03_numeric30_tuning |747,909,120|0.748|
| phase_h03_estimate |845,746,176|0.846|
| phase_h02, including shared raw |675,872,768|0.676|
| H01/tests/reader reports and directory entries |401,408|0.0004|
| All OKX |54,262,190,080|54.262|

This acceptance added180,224 allocated bytes =176KiB; no new Parquet/image.
At this snapshot, filesystem free178,982,576,128bytes =178.98GB/166.69GiB,
74%used,77,281,149free inodes. Other authorized live services can move df;
project-specific growth is measured separately. Referenced CORE30 Parquet is
**5.32% larger** than corresponding compressed raw, though much smaller than
expanded JSON. No extra expanded raw JSON directory exists.

### Gate disposition and next exact work

| Gate | Disposition |
| --- | --- |
| CORE30 source-complete numeric preservation / integrity |PASS120/120|
| Private bounded native-message reader / cursor / DuckDB counts |PASS; not public|
| Exact archive snapshot/update completeness and historical units |NOT_PASS; producer/profile evidence still required|
| Real qualified full-state L100 pre-roll/replay/seek/resume |BLOCKED by actual profile, not another phase approval|
| Canonical endpoint / shared reader package |NOT_RELEASED; legacy contracts unchanged|
| Raw retirement dry-run |0eligible /0deleted; raw/pins/quarantine retained|

Next: obtain/accept exact archive-profile evidence described in
[H02 section13](OKX_H02_SOURCE_QUALIFICATION.md#13-core30-whole-source-evidence--2026-11-09),
then real qualified L100 equivalence and applicable canonical release gates.
Only afterwards compute exact non-shared/unpinned raw allowlist and durable
retirement receipts. No more captured-date downloads or repeated conversion
is necessary for this step. Do not substitute a message or snapshot-only API
for the requested full-state L100 capability or silently waive unknown units.

At handoff current canonical authority matched this check's pin; legacy
data_loader.py/storage_manifest.py/loaders/deribit_options.py and frozen plan
tail match HEAD. Monitor pass/blocked[]; B0 stays pass_with_accepted_waivers.

<a id="public-sdk-contract-check--2026-11-09"></a>

## Public SDK contract check — 2026-11-09

Supersedes only the earlier statement that no additive exports exist in source.
Legacy loader implementations/signatures remain unchanged; the accepted shared
rc6 wheel was not replaced or installed. No consumer dataset was promoted.

Owner requested completing current30-day endpoint/optimization work and
researching official policies directly. Read the detailed OKX guide, canonical
consumer/packaging architecture, official archive page/Field information asset
chain and historical API docs. See [H02 documentary findings](OKX_H02_SOURCE_QUALIFICATION.md#14-official-archive-documentation-reviewed--2026-11-09)
and [machine-readable evidence](configs/okx_archive_documentary_evidence_20261109.json).
Field mapping/time is supported: archive `ts` is push-time milliseconds, not
matching-engine time or client receive-time. Exact archive snapshot/depth
retention, absolute/delete-zero rules and product units remain unproven by
those archive descriptions; current live WebSocket rules are not their proof.

### Implemented SDK and bounded reader changes

- `HistoricalOrderBook`/`HistoricalDataCoverage` plus lowercase Python aliases
  exported additively from data_loader and the same namespaced package.
  No HTTP server or changes to legacy DataFrame router/endpoint semantics.
- Resolve accepted canonical authority → SHA-pinned release bundle → relative
  instrument manifest/receipt/part and accepted profile evidence. Reject
  unknown profile/unit, path escape/symlink, changed hashes or private bypass.
- Pull immutable Arrow full-state records, actual top≤100 each side, retain
  deeper source state for level101 promotion, exact scale9 native integers.
  No per-level Python dict conversion or collector import in reader hot path.
- Input group≤32MiB; output and backing≤selected1KiB–8MiB, row ceiling≤65536;
  no background prefetch. Close/cancel/error releases files/admission.
  One active process-local session is not a host memory/concurrency guarantee.
- Strict aware-time `[T0,T1)`, past-only initial context, equal-ms physical
  cursor bound to request/revision; continuation is delivered position, not
  engine ACK/state. H05 causal multi-leg merge is explicitly not implemented.

### Actual tests, not production qualification

First run20261109T043956Z:80/80 PASS. Added dense L100/backing and malformed
cursor regression; final run **20261109T044331Z:82/82 PASS,0skipped,exit0**.
Evidence root:
`/srv/primus/historical-market-data/state/okx_historical/phase_h04_public_reader/20261109T044331Z`.

| Evidence | SHA256 |
| --- | --- |
| packet.json |43bfec59b82bb8e2705611ab0d5d2723b839743ae6753a62cf89e2a08e142e59|
| tests.json |4ec04646235af321a3fe5fc18c2cfd2a25cccdf8a593b0ad4be6924c3a037957|
| result.json |c29d69b2e3eaf32fda301938bb3ab8a8f581892bf78f649461f6d32f008dbfbf|

Tests cover complete/sparse L100, deeper-level promotion without mutating old
output, both byte/backing and row caps, cross-day range/tied-time resume,
past-only context/no false T0 pre-state, invalid cursor/request/profile,
draft/undeclared/mutated authority, path/symlink escape, cancellation/admission
and error release. Legacy Parquet/resample/discovery/storage-manifest tests
and namespaced object-identity tests PASS. Separate reader-only ZIP import
loads no collectors; it is a packaging-dependency smoke, NOT an installed wheel.

Final worker3.824s wall/3.152CPU-s; peak159040KiB =155.3MiB RSS. Existing image
3ebae593... uses Python3.12.13/pandas2.2.3/Arrow20/DuckDB1.5.5. It is NOT the
pinned pandas2.3.3/Arrow24 reader dependency environment; acceptance there and
real qualified L100 correctness/throughput remain NOT_TESTED. No whole120-part
scan repeated: prior full-artifact result68fc662c... is pinned as prior evidence,
not relabeled as matching-new-source full replay. No CPU budget/reset reuses
the completed normalizer job. gc.collect66objects, Arrow allocated0bytes after
best-effort pool release.

Actual canonical test returns **book_replay=false / OKX_NOT_RELEASED**, and
open_replay raises. Fixtures are explicitly SYNTHETIC_ONLY; production has no
invented REPLAY_QUALIFIED profile. No wheel/shared environment install, manifest
promotion, fetch/lookback, image build/pull, data rewrite or raw deletion.

### Current disk and gate disposition

Two check directories added86,016allocated bytes (84KiB). Direct `/srv` OKX
allocation54,262,276,096bytes =54.262GB; no new Parquet/image. Filesystem free
178,344,853,504bytes =178.34GB,74%used at this snapshot; unrelated live writes
can move filesystem df. Conditional raw eligible/deleted remains0/0.

Thirty days are sufficient to exercise a one-month pilot, not all strategy
regimes or the full arb dependency bundle. Four core books have numeric
preservation; delivery/options/references and H05 causal engine integration
retain their separate gates. Public SDK code exists; **real stateful L100 and
shared release remain blocked by exact-profile evidence**, not by requesting
another owner document or an extra archive download. Source qualification,
real replay equivalence, pinned-reader acceptance, per-scope release and
conditional retirement must not be collapsed into the unit-test PASS.
B0 stays pass_with_accepted_waivers.

<a id="real-source-audit-and-release-cursor-fix--2026-11-09"></a>

## Real-source audit and release-cursor fix — 2026-11-09

Owner requested continuing the existing work immediately. Execution began
11:56Asia/Saigon (04:56UTC), with no new archive request, Parquet rewrite,
image build/pull, shared environment modification or consumer promotion.

### Correctness fixes

- A public continuation previously bound the instrument manifest but not the
  containing release bundle. It now binds BOTH, so a legitimate bundle
  revision cannot silently accept an old cursor just because this instrument
  manifest was unchanged. Arrow metadata `snapshot_id` is the bundle hash;
  `instrument_manifest_sha256` carries the distinct instrument manifest hash.
- Pinned release JSON is bounded-read once, then hash-checked and decoded
  from those exact same bytes. Malformed object/profile/instrument mappings
  now produce typed unavailability instead of unhandled AttributeError.
- Added negative regression for cross-bundle resume and malformed documents,
  plus request-type and aware-timezone equivalence tests. Legacy endpoints
  and frozen release data remain unchanged.

### Actual finite real-source audit

Runner `tools/check_okx_public_reader.py` retains its finite offline budgets;
the owner's continuation adds read-only39-part audit,≤8GiB rehash and159244
messages. Matching-source **88/88 tests PASS,0skipped**, reader-only import
PASS, actual canonical open rejects OKX_NOT_RELEASED. No synthetic qualified
profile was applied to the real files; the auditor uses explicitly labelled
hypothesis/reference diagnostics instead of bypassing public loader gates.

| Actual source selection | Parts | Inspected messages |
| --- | ---: | ---: |
| BETH-ETH, whole30 UTC days |30|122380|
| ETH-USDT, first4096 on Oct5/Oct20/Nov3 |3|12288|
| ETH-USD-SWAP, same prefix scope |3|12288|
| ETH-USDT-SWAP, same prefix scope |3|12288|
| Total |39|159244|

Full touched parts rehashed1,955,970,115bytes (1.956GB); ordered receipt/part
pins unchanged. Reference maps and optimized candidate diagnostics agree
after every inspected event, including L100 projection. Per-day hashes and
first real changed-quantity/delete witnesses retain source member/row/price/
quantity/count identity. Their expected states are hypothesis-derived, not
independent venue observations. Not a public real-L100 acceptance certificate.

BETH candidate-before-later-snapshot matches: absolute/delete-zero2847/2850;
additive/delete-zero262/2850; absolute/ignore-zero2136/2850. These counts
include later snapshots with no preceding update, so they differ from the
earlier after-update-only2612/2615. Snapshot differences are not inferred
source gaps. All four archive products' source-profile/unit gates remain
explicitly unaccepted; missing venue sequence remains UNVERIFIABLE_NO_SEQUENCE.

Evidence root:
`state/okx_historical/phase_h04_public_reader/20261109T045600Z/`.

| Evidence | SHA256 |
| --- | --- |
| packet.json |da60bfa3b6969346b5350713f47c1704d7a75af50246959c8fef7130ce5188db|
| result.json |57dee9b6c4afe24258f91b681d466c4903a48d02a5be2549b75ba947bc697cfa|
| profile-audit.json |31ae2fcc5ee019c49d413f0b591638496f6e85e261d8499fa28a52668ce7658f|

Completed exit0,46.902s wall/45.452CPU-s; peak196652KiB≈192.0MiB. Test/audit
used existing maintenance Python3.12.13/pandas2.2.3/Arrow20/DuckDB1.5.5; pinned
reader dependency and installed-wheel acceptance remain NOT_RUN. OS cache not
flushed; this is not a cold-cache or engine throughput SLA. Cleanup collected
66objects; Arrow allocated0bytes after pool release.

This run added126,976allocated bytes (124KiB) of evidence; no durable data
duplication. Filesystem free178,307,379,200bytes≈178.31GB at snapshot,74%used.
No raw eligible/deleted, no canonical authority mutation. B0 remains
pass_with_accepted_waivers. A separate research-preview quality tier was
proposed as an explicit owner choice, NOT enabled or called execution-grade.
Strict release/profile requirements remain unchanged while that decision is
pending; no request for Bobby to find vendor documents is necessary.

## Native profile release — 2026-11-09

Current disposition: **RELEASED_NATIVE_PRICE_LEVEL_REPLAY**. Owner approved
the versioned mapping and separate capability gates, superseding the earlier
pending-policy disposition for this CORE30 scope, not inventing a vendor
certificate. Policy: configs/okx_native_profile_20261109.json; detailed guide§33.

Exact command on feat/option-ingestion/HEAD1e1c29735872a2a74537a8d94b20c114ed2d0ff9:

```bash
PRIMUS_HMD_OKX_NATIVE_RELEASE_APPROVED=approved /usr/bin/python3 -B tools/release_okx_core30.py
```

First attempt20261109T055910Z passed95installed-wheel tests, then stopped
before promotion: Parquet's anonymous LIST child `element` differs from
Arrow's default `item`. Read-only Arrow24 diagnosis confirmed identical
types/nullability/provenance. Fix compares structure and schema metadata
separately, with a regression rejecting changed types/provenance. No Parquet
rewrite. Failed evidence/candidate retained; the second attempt reused the
same hash-locked dependency wheels, without another download.

Successful evidence: `state/okx_historical/phase_h04_native_release/20261109T060223Z/`.
Existing image3ebae593..., reviewed ZIP/stdin, no source bind/build/pull;
clean ephemeral environments, networknone checks,2CPU/3GiB/128PIDs/1GiBtmpfs,
one-heavy/manifest locks, fresh healthy monitor and105GiB free reserve.

- 96/96 installed-wheel tests PASS/0 skips; Python3.12.13/pandas2.3.3/
  Arrow24.0.0/DuckDB1.5.5. Installed imports, not source-reader imports.
- 120/120 full-part hashes/footers/schema PASS:18918285584bytes and393826385
  native messages. Same normalized files, not a new replay of every state.
- Production reader independently matched159244events: all30BETH days plus
  first4096events of each dense product onOct5/Oct20/Nov3 (39parts). No mismatch.
- All-four cross-day resume checks PASS; event counts1/171/204/243 for BETH/
  spot/inverse/linear; bounded DuckDB scalar projections also PASS.
- Native acceptance354.816s, peak268812KiB≈262.51MiB process RSS. Not a cold-
  cache or engine-throughput SLA. Cleanup called gc/pool release;252.125KiB
  Arrow buffers remained in the function's last local batch. Workers then
  exited/removed, releasing all job memory; no zero-byte pool claim.
- Actual canonical public-reader smoke PASS from a separate clean installed
  wheel. BETH's one-second window legitimately had0events; past state was
  available. Dense products each delivered13rows in their first64KiB batch.
- Thanhvuong identity read all120part headers and the wheel; no storage write
  or private state/log read. No home/venv changes or other project changes.
- All11prior datasets/build/artifacts/Git identities preserved; only OKX
  dataset/contract added (12total). No raw/Parquet rewrite, fetch or writer.

| Item | SHA256 |
|---|---|
| Reviewed dirty-source packet |8cb3b3c28815ddd20c7b7b7aba7978e425588eda1f5461318f00ebb2f607099d|
| Reader rc7 wheel,61318bytes |ee0252e07519d018c2095c1f20cf5aceb872ae1ca70837f0412e55fd13e0f13f|
| Bundle/snapshot |d2c8a324c697ea5747675194466f335f548059bf1b55734958e9864d70cb9f2f|
| Prior canonical authority |fd1a56a8ba1fe0192c6b2ae5437e38666b7d9f23b567d438902437fb99cd5236|
| Promoted canonical authority |7e5564278c5df24a115c5c4d3887a5eaf0f96bd4084e5d81d84949e1c311be63|

Consumer root: `storage/crypto/okx/orderbook_l400/version=v1/snapshot=20261109T060223Z`.
Relative immutable receipts/profile/bundle, reader wheel and consumer-safe
acceptance summary are reader-accessible; no private raw path is required.
All120parts are same-filesystem hardlinks: **new Parquet payload0bytes**.
Exact dataset ACL only; state parents remain private.

Retained allocations excluding linked Parquet, including both attempts,
artifacts and public metadata:122105856bytes≈116.45MiB, including~98MiB
reusable dependency wheels. Filesystem free177541779456bytes≈177.54GB,
74%used. Other host-job growth is not attributed to this task. Raw deleted0,
new images0, market-data requests0. Existing rc6 environments unchanged.

Coverage startsOct5 at00:00:00.006UTC (inverse00:00:00.005), exclusive endNov4
midnight. Native replay/quantity pass; economic conversion, venue continuity,
queue, exchange/receive timestamps and engine multi-leg remain unavailable.
This is owner-accepted empirical mapping, not a proof of no missing message.

See [installation/call examples](CONSUMER_ENDPOINTS.md#okx-core30--released-native-l100-replay).
Exact built source ZIP retained; later documentation-only changes do not
alter wheel identity. No Git commit/push/merge. B0 remains
pass_with_accepted_waivers; monitor pass/blocked_checks[] at06:12:28UTC.
Next gate: explicit installation by the consumer-environment owner, or a
separately reviewed H05 integration; no engine change/new fetch is implied.
