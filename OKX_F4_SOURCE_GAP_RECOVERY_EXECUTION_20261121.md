# F4 SOURCE-GAP RECOVERY — execution, 21/11/2026

## Current status — qualified source, final no-auto-repin guard needs new native pair

Owner approved both immutable documents:

- [Source-gap card](OKX_F4_SOURCE_GAP_RECOVERY_PROPOSAL_20261120.md), `f3c2abf`.
- [Clock/read-pin amendment](OKX_F4_SOURCE_GAP_CLOCK_PIN_AMENDMENT_20261121.md),
  `9dc26b9`; exact reply: “Duyệt F4 SOURCE-GAP RECOVERY CLOCK/PIN đúng bản bổ sung”.

PREP ends21/11/2026 **18:00 VN**; pipeline ends22/11/2026 **14:00 VN**.
No clock reset. All packet/stage/day/whole limits and old debits remain.

At11:11 VN, current monitor healthy/pass with accepted waivers; no active
monitor reasons. Original finite/shared pending were0 before activation;
manifest remains `f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad`.
Stage7 remains FAILED, not resumed/relabelled or refunded. A1/F5 stay closed.

## Source and scoped tests

Source commit **`ac5c188`** adds exact append-only authority, a scoped N04
wire subclass, original dual-ledger adapter and native normalizers. No new
HTTP framework, financial DB or generic provider allowlist. New financial
caps alone do not admit market workers or publication.

Scoped host fixtures through normal Bobby primus-build, actual1CPU/2GiB:
**67 tests PASS, zero skips** in1.468s. Includes new source-gap fixtures,
existing host profile, finite budget, dual accounting and N04 wire tests.
An earlier run had64/65 PASS because a generated future-time fixture was
not actually in the future; corrected that fixture without changing the
native timestamp validator. These are not full native/container qualification,
full-density matching, real source proof or commissioning receipts.

Separate frozen config: `configs/okx_f4_source_gap_probe_20261121.json`.
Probe source ZIP SHA:
`056ba809d82ed3785c8ed7a3ef97a90659fe5aaf43a91e1b2075d3c8a58293f2`,98members.
The exact60 queries cover20 native streams × latest/old/begin-end boundary;
the64GET total cap includes any failures. No adaptive universe/interval
substitution. Store exact request/raw/hash before parsing and settlement.

## Actual activation and one source probe

PREP was admitted through the normal Bobby build slot at about11:16 VN.
The immutable authority and original PREP hold were appended; stage7 was not
restarted or settled again. One frozen ZIP probe completed at11:17:47 VN:
**60/60 observations,60 GET,171.803 response bytes,60,77 wall seconds**.
Process peak RSS629.120 KiB within the actual1CPU/1GiB/swap0 profile.
These are observed usage; financial conservative reservations remain distinct.
The probe debited its full300 CPU-s/2GiB read/128MiB output allowance, plus
the actual60 GET/171.803 response bytes. PREP remains pending; shared pending0.

All20 latest native streams have a complete six-hour candidate grid:
**21/11/2026 [05:15,11:15) VN**,72 buckets per instrument/feature.
All20 old-window queries returned empty, still SOURCE_EMPTY_UNRESOLVED and
not EOF/retention proof. No source rows are canonical or consumer-released.
Evidence under the private recovery root: `probe/source-proof.json`,
`probe/completion.json`,60 observations and original durable wire receipts.

## Bootstrap source regression

Added an explicit typed bootstrap path; the default contiguous path still
requires genuine overlap. New independent capture audits reuse all four
original native/raw/wire/grid auditors and original typed Zstd Parquet writer.
The immutable index copies only metadata, preserves old rows/shard references,
and records two separate accepted intervals plus SOURCE_UNRESOLVED disposition.
Subsequent normal tail append preserves this gap disposition.

**102 scoped host regression tests PASS,zero skips in12,089s**, normal slot,
actual1CPU/2GiB. Includes generated real Parquet/native/index regressions and
old contiguous/source/candidate/cycle suites. An earlier run exposed a real
missing upper-bound check in the old contiguous Window guard; fixed it to
require start<certified_end. Also corrected a fixture's timestamp boundary
and used the same QualificationError type in new shape validation.
This is not full native54/55, full-density matching, acceptance or release.

## Stage8 controller, fixed-window freshness and shared PREP

The new source integrates the existing controller as a distinct stage8,
native54/55 (conditional pre-market56/57), never a retry of FAILED stage7.
The old manifest bridge remains authenticated as a transitive predecessor;
the new approved read bridge is verified separately against full bytes.

Host qualification: **886 tests PASS/zero skips in60,683s**, normal Bobby
slot1CPU/2GiB. After additional consumer/public-quality/accounting changes,
**45 affected regression tests PASS/zero skips in0,384s**. Full native and
matching density for this source still have not run.

The frozen six-hour window is not moved after seeing the probe. At canary
start, exactly20 latest-page revalidation GETs must demonstrate both a fresh
common native watermark and continued availability of every frozen bucket.
They belong to the single market transaction's original675GET allowance,
wire clock and shared/finite ledgers, not a second probe permission. Missing
coverage or stale source stops before bootstrap publication.

The shared UTC-day ledger will charge the **full PREP7000CPU-s/128GiB read/
2GiB output** envelope as well, including planning/tests already performed.
It does not claim these conservative debits are actual resource usage, refund
unused CPU, backdate a reservation or change the natural UTC day. Financial
finite and shared-day ledgers are separate views, not additive whole-F spend.
Fresh calendar FIT must include this charge and all remaining modes.

Public metrics quality will preserve explicit gap boundaries and
source_history_complete=false. The unchanged installed reader's `.coverage()`
must expose the separate intervals in all three real environments before
CAS; a merged interval or false completeness stops publication. Shadow/post
coverage must match. Gap warnings appear in commissioning heartbeat/Discord.

## Consumer use of disjoint accepted intervals

No import, schema, method signature or environment installation changes.
V1 `.page()`/`.load()` return actual rows, not an automatic rejection of a
cross-gap query. Researchers must inspect coverage before continuous tests:

```python
from data_loader import OKXFuturesMetrics5m

reader = OKXFuturesMetrics5m()
coverage = reader.coverage("ETH-USDT-SWAP")
assert coverage["continuous_between_intervals"] is False
print(coverage["source_history_complete"], coverage["source_disposition"])
interval = coverage["intervals"][-1]
assert interval["missing"] == 0
result = reader.page(
    instrument="ETH-USDT-SWAP",
    start_ms=interval["start_ms"], end_ms=interval["end_ms"],
    max_rows=1000, max_bytes=4 * 1024**2,
)
```

Use the returned snapshot-bound cursor for subsequent pages. Do not join
two intervals and describe the intervening absent rows as continuous tape.
This metrics policy does not weaken orderbook replay's fail-cross-gap gate.

## Next conditional steps

Finish host planner/controller integration, then freeze the complete new
source for native54/55 and fresh matching density/FIT. No canonical payload,
manifest, environment or timer has changed in this execution.

Fresh source revalidation must pass inside the admitted canary before
bootstrap capture/publication. Empty old responses stay
SOURCE_UNRESOLVED, not EOF. An incomplete recent mandatory feature stops
the packet with retained evidence; no partial-scope commissioning claim.

No cleanup is authorized for raw/checkpoints/evidence. No images built,
pulled or pruned; no push/merge or unrelated dirty work included.

## Actual native/matching closeout and remaining contract defect

Native54/55 each **1069/1069 PASS/zero skips**, actual2GiB/1GiB, clean
exit0/noOOM/restart0. Matching finite and ongoing on the same initial source
both PASS against real OLD data. Before market, the one approved correction
fixed protected heartbeat/ongoing gap-phase compatibility; native56/57 each
**1071/1071 PASS/zero skips**, also clean exit0/noOOM/restart0. All receipts
and charges remain; no evidence or start count was reset.

Further root-path review found `_foreman()` still automatically entered
`current(metadata_transition=True)` and `_metadata_transition()` could
accept a future metadata-only external manifest. CLOCK/PIN explicitly permits
the one approved read pin only, not further automatic repinning. This is a
policy defect even though native fixtures PASS. Do not commission that source.

Added an explicit source-gap-context refusal in `_metadata_transition`,
BEFORE opening the writable ledger, creating transition intent or changing
the root pointer. Own accepted CAS chains and predecessor contexts are
unchanged. **76 scoped host regression tests PASS/zero skips in3,578s**,
including denial-before-IO tests for both source-gap contexts. This guard is
NOT yet full-native qualified; no source hotpatch or market worker was used.

At12:08VN21November: manifest still exactly`f3484d82…`, stage8 absent,
four native starts used, two matching starts used. Finite pending is only
the original PREP; shared pending is only its inclusive PREP work hold.
No market generation, publication, timer, environment or raw data changed.

The card permits only four native starts and they are exhausted. Keep the
remaining two matching starts unused until a final source can be qualified.
A narrow proposal asks for exactly native58/59, within the SAME PREP7000CPU/
128GiB/2GiB and unchanged clocks/day/whole budgets, not another financial
pool, source probe, market generation or retry. No extra starts are activated.

## Final58/59 count-only approval —21November2026

Owner explicitly approved **“thêm native58/59 trong PREP cũ”**, activating
only the exact additional allowance in the immutable final-pin qualification
addendum (`5229f30`,SHA`cbc6c1a8b02131cd90014fbf54aa20baef3b37e144c809030aa4eb747db871b8`).
The original authority bytes remain unchanged. A separate immutable record
in the SAME finite DB authenticates four clean native and two clean matching
terminals, original pending PREP/probe and the exact card. No new reservation,
GET, clock, financial cap, read pin or market-start permission is created.

Fixed final context selects ONLY58/2GiB→59/1GiB. Total native maximum6,
matching maximum4; no native retry or further corrective pair. The remaining
two matching starts must use the winning final ZIP. Conservative preparation
ceilings3870CPU-s/68GiBread/1648MiBout fit the unchanged PREP7000/128/2.
PREP ends18:00VN21November; full pipeline ends14:00VN22November.

85 scoped regression tests PASS/zero skips. An additional host full-suite
attempt incorrectly selected operational context globals (9failures/27errors,
1080tests); retained as a PREP execution error, NOT a native attempt or data
acceptance. Native harness intentionally isolates those legacy fixtures from
host operational context; rerunning that same isolated fixture inventory is
required before freezing58. No market/probe start or manifest change occurred.

The isolated retained inventory subsequently PASS **1080/1080, zero skips**
in100,835s through normal Bobby primus-build at1CPU/2GiB. This includes all
1011 retained executions plus final pin refusal and count-only regressions.
Host fixtures do not replace the two actual native Docker qualifications.

## Native58 stopped BEFORE Docker exec —21November2026

Count-only record actually appended once:
`b83391f3c50d17a840bb5d099c3496bd58a56588dac4be43aff16320a33d2ad0`.
Source/config were separately committed as`c6eb359`/`31b2540`.
Native58 STOP_RETAINED: Python subprocess raised `OSError/E2BIG` while
executing sudo, BEFORE Docker was spawned or any container ID existed.
The exclusive native-start intent and result are retained; it is a consumed
attempt, NOT a PASS or an unused/refunded attempt. Native59 remains unstarted
and cannot qualify1GiB without the required same-source2GiB PASS.

Exact retained native58 result SHA256:
`461e3a0ded664e1dd87cad121d0e608044daf02719643881ba97b68af26340ec`.
The prior1071-test argument was130699bytes;1080tests increased it to131819,
above Linux MAX_ARG_STRLEN131072bytes (32×4096B pages). This is a launcher
transport defect, not Docker memory, CPU pressure, source API or market data.

Source-only repair compresses the SAME canonical JSON parameters, checks
their SHA256 after bounded1MiB decompression, and passes every unchanged ID
to the existing native inventory verifier. Actual1080-ID argument34354bytes.
Added preflight64KiB/single-argument and128KiB/whole-argv checks BEFORE freeze
IO/start intent. No tests are removed, no resource/pin/data gate weakened.
33 scoped protocol/native/count/runtime tests PASS/zero skips in1,386s,
including an actual harmless Python subprocess round-trip of2000test IDs
and refusal of an oversized parameter document. No native/Docker retry.

Manifest remains exactly`f3484d82…`; stage8 absent, no market/CAS/timer/env
change, GET unchanged. Keep every earlier debit and both pending PREP holds.
Separate native-argv recovery approval is required; this source repair does
not grant another attempt or turn the failed58 receipt into qualification.

## Native-argv recovery explicitly approved —21November2026

Owner confirmed **“Duyệt F4 NATIVE-ARGV RECOVERY đúng card.”** Exact card
`dcf4e42`,SHA`fa28318b841602312356065389f253b84a2022bff20dceb110e0163a4b54c01f`.
Separate immutable same-DB record authorizes ONLY60/2GiB→61/1GiB; failed58
remains consumed and59 is forfeited. Seven attempt ceilings (six possible
actual native containers), four matching ceilings, original financial and
shared PREP, tokens, read pin and18:00VN/next14:00VN clocks all unchanged.
Mandatory hashes, actual prior terminal/container observations and original
pending finite/shared PREP are authenticated before activation. No GET or
market start in this count amendment. Remaining two matching starts qualify
only the final winning ZIP; no native or market retry after a failure.

95 scoped authority/protocol/native/source regression tests PASS/zero skips
in3,234s at1CPU/2GiB through the normal Bobby slot. Functional source must
be committed first; each frozen config/hash is a separate later commit.

## Winning native pair60/61 and fresh finite matching

Actual native60/2GiB and61/1GiB both PASS1089/1089, zero skips,
exit0/noOOM/restart0, same ZIP
`0e32ab25578dc293b578a41ca7ef29914dadc85e659572336ef0b14331e48fec`.
Separate pre-start config commits`9b023f2`/`3f27e52`; actual native results
recorded in the qualification document and`cbba1e8`. Failed58 and forfeited59
remain unchanged. No provider requests or canonical mount in either native.

Fresh winning-ZIP finite matching PASS at1CPU/2GiB, actual terminal exit0,
noOOM/restart0. It checked541physical venue tails,556native plans,8core
profiles and all9752physical referenced files by SHA; original liquidity
union preserves1361637old events. Measured85,161311CPU-s,
5609812621read/decode bytes,97,598886wall-s and266896KiB peak RSS.
Scratch peak271486976bytes; zero provider requests/public placement.
This is actual read-only density qualification, NOT commissioning.

The fourth and last permitted matching start is ongoing1GiB, in progress.
CREATE-only inspection and full financial/calendar FIT remain mandatory;
no market generation, publication, installed environment or updater change
has been authorized by these PASS receipts alone.

## Fresh ongoing and CREATE-only PASS; full FIT STOP before admission

Fresh winning-ZIP ongoing1GiB matching subsequently PASS, exit0/noOOM/
restart0, zero GET; actual container
`42187bc072e33aae1091e85a39b5f4667bde96fec57bd860a1c66b2651944b25`.
124,707901CPU-s/8121283293read-decode bytes/127,684132wall-s,
265948KiB peak RSS/402145280bytes scratch. Full SHA scan9752files PASS.
All four permitted matching starts are now consumed, including the two
retained older-source measurements; no matching retry remains.

The ONE permitted CREATE-only inspection also PASS, actual container
`970ef8adc7d7f394f46c00916fc266f4b21cbd87599f1afa2d87b89bc4938b35`.
It remains CREATED/never started; source/profile/mount/argv checks passed.
This container is not a market generation or a running background job.

Original controller prepare then reached all14-term/six-pin/fixed2x arithmetic
FIT, but the independent complete-pipeline screen STOPPED at
`F4FINISH_FULL_PIPELINE_FIT_REQUIRED`. Exact retained report SHA256:
`2ecc00c1d11c5866124180a512002a61883e7c312dc2846cb8d6d77891963f33`.
Only failed fields are `R_RM_FINISH.requests` and
`R_RM_FINISH.response_bytes`; there are no unknown/unpriced terms.

Diagnosis, not a waiver: `f4gap_authority.RETAINED=dict(parent.CAPS)` copies
old network CEILINGS4500GET/1610612736response bytes as if they were old
usage. `CAPS` inherits those same network ceilings, so any positive new
network price necessarily fails. The original approved card§9 instead keeps
finite4000GET/16GiB and whole4500GET/16GiB, with NEW3200GET/2GiB within that
headroom. Actual original finite ledger records71GET/363471response bytes
(11old plus60probe), not4500GET. Neither diagnostic changes authority/caps,
debits, the failed report, frozen source or allows execution.

Computed inclusive new price is14625,338CPU-s/285203963396read bytes/
9229565952output bytes/3174GET/1196166182response bytes. These are PRICES,
not usage or admission. The NEW screen's skipped network-field checks must
also be considered in a future correction; no cap should be removed or
silently widened. Fresh day/calendar packing was NOT reached or certified.

Actual fail-safe state: original shared PREP was already settled once at
the full conservative7000CPU-s/128GiBread/2GiBout before pricing, with its
actual inclusive wall time. Finite original PREP remains PENDING/full-held;
stage8, market admission, canary, waiter and new timers are absent. Manifest
remains exactly`f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad`.
No new provider requests, payload mutation, environment install or publication.

A proposed one-time finite PREP FAILED/full-debit closeout was rejected by
the execution safety reviewer BEFORE process start, requiring explicit owner
confirmation of that irreversible state change. Read-only verification
confirms no closeout intent/receipt and the same single finite PREP hold.
No workaround, retry, settlement, source hotpatch or extra qualification was
performed. Keep all receipts/shadow/data/checkpoints and await direction for
the narrow accounting correction and explicit closeout; this card's attempt
and failure-stop rules do not grant another pair or market retry.

## Owner-approved exact PREP closeout —21November2026

Owner answered **“Duyệt hết nhé, bạn làm tiếp nhé”** to the explicit request
to close the finite PREP FAILED/full debit and prepare the FIT correction
packet. This approval does not activate a not-yet-written successor card.
Through the original finite settlement API, the exact PREP token was settled
once as FAILED/`FULL_PIPELINE_FIT_NETWORK_CAP_AS_DEBIT_RETAINED`, preserving
the FULL7000CPU-s/128GiBread/2GiBout and zero network usage for that PREP.
Financial charged totals are byte-for-byte unchanged before/after; the
reservation was already included at its full amount. Pending is now0 in
both original ledgers, shared active stop is null; no market hold or stage8.

Immutable closeout receipt SHA256:
`0f21c662645e18d0e3f22ec2e7d45c98fb9492bef6e60a05ec631d55445c5bb0`.

Finite charged:168121,323CPU-s/2810937513776readB/129926955008outB/
71GET/363471responseB. F4 charged:93675,768CPU-s/1603414169392readB/
70478987264outB. Every failed native/count/source/measurement/FIT receipt
is retained, including the historical safety refusal. No GET, image build,
worker start, cleanup, environment or manifest mutation in this closeout.

Next action is planning ONLY:
`OKX_F4_FIT_ACCOUNTING_FINAL_PROPOSAL_20261121.md`. Its prospective starts,
source-window renewal and day-read amendment require exact owner approval;
no new authority table, reservation or execution was activated by drafting it.
