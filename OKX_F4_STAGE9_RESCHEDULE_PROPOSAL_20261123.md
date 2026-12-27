# F4 STAGE9 — reschedule and narrow daily-audit handoff

**PROPOSAL ONLY — NOT RUNTIME AUTHORITY.** Prepared after Bobby requested
continuation on23Nov2026. That request is not treated as an unstated new
deadline, extra quota or automatic manifest-read-pin change.

## 1. Status and approval boundary

The previous CLOCK queue never reached admission. Its successor directory,
authority table, PREP reservation and stage9 worker reservation are absent;
finite/shared pending0. No92/93/94/95/native/matching/CREATE/market start was
spent. The queue was cancelled after its admission window, not retried.
Source commits a93c809/057b25b and closeout b5fbd00 remain immutable.

The prior PREP ended00:00VN23Nov and the whole packet ended14:00VN23Nov.
Read-only observation at14:23VN23Nov is already past BOTH. This proposal
changes only the clocks, exact initial read pin and a narrowly scoped
pre-Work daily-audit handoff described below. It adds NO financial budget,
container starts, provider scope, retry pool or raw-deletion authority.

## 2. Objective

Finish actual F4 commissioning: matching-codec/profile qualification,
full-density prices, canary, separately scheduled cycle, three actual reader
environments, publication, heartbeat/alert and three natural updater cycles.
Target remains `COMMISSIONED_INCREMENTAL_WITH_DOCUMENTED_HISTORICAL_GAPS`,
not full historical backfill. A1 stays `BLOCKED_RETAINED`; F5 is excluded.

## 3. Scope and exclusions

Reuse the already approved original whole union, actual user boundaries,
source/Parquet/precision/coverage checks, native92/93 and optional94/95,
two matching profiles and at most one source-only PREP correction. Do not
relabel old failures, reuse a consumed name/CID/receipt or retry market work.

No new image build/pull, dependency/user-venv/kernel/schema edit, raw or
checkpoint deletion, BTC/pre2025 books, A1 recovery, F5/ETH2025 expansion,
other-project/global-host change, Git push or merge.

## 4. Prerequisites and factual inputs

Read-only checks23Nov2026:

- Finite charged205490367CPU-ms/3464434922804readB/152997724160outB/
  111GET/562357responseB. Exact retained finite/F4 baselines MATCH.
- Original eight consumed F4 worker reservations retained; stage9 absent.
- Both ledgers pending0; shared active stopnull, historical stop acknowledged.
  Today's shared charges0; growth highwater310841344B, NOT reset/refunded.
- Monitor healthy, no blocked checks; operational
  `pass_with_accepted_waivers`. B0 remains `pass_with_accepted_waivers`.
- Three updater timers actually not-found/inactive. Shared build slot had
  no holder in the read-only snapshot; this is not a reservation of that slot.
- Actual HOST volume `/dev/sda` isext4/rw. The sandbox's separate read-only
  view was not mistaken for a host mount failure; no remount was attempted.
- Host free root146257313792B and volume1071382999040B; MemAvailable
  12957736KiB. Fresh guards remain mandatory at every admission.

## 5. Detailed guides and reused architecture

- Approved quota/start/quality scope:
  [CLOCK card](OKX_F4_STAGE9_CLOCK_COMPLETION_PROPOSAL_20261122.md).
- Original time amendment:
  [CLOCK amendment](OKX_F4_STAGE9_CLOCK_AMENDMENT_20261122.md).
- Actual non-admission:
  [execution record](OKX_F4_STAGE9_CLOCK_EXECUTION_20261122.md#admission-outcome--22-november-2026).
- [Implementation plan, H10](implementation_plan.md#okx-phase-h10),
  detailed OKX guide H10/operations and runbook D1/E1/E2 remain controlling.
- Reuse `f4_calendar_forecast`, `f4finish_fit`, original finite/shared ledgers,
  `f4full_anchor` and root-only serialized pre-Work metadata checkpoint.
  Do not introduce a second scheduler, quota ledger or mutable latest pin.

## 6. Deliverables and source/config boundaries

Implement one explicit rescheduled context/witness using the unspent CLOCK
allocation, retaining original first1795331851 (22Nov07:17:31UTC). Verify
the unadmitted CLOCK record/reservation is still absent before activation.
Never edit an existing authority row, historical ZIP, stop/ACK or failure.

Scope source edits to the existing CLOCK/context/qualification/control and
root pre-Work metadata paths plus focused regressions. Freeze functional
source and config/doc pins in separate reviewed commits. Actual new
qualification must use ONE identical committed ZIP in2GiB then1GiB;
old source tests or Docker receipts cannot qualify a different ZIP.

The new initial read pin is EXACTLY:

```text
old c64ebe764f7e17b3a4b5e00c8a95be91e1ecbeadd4c39965d86364562ef6673b
new d3dd5a1e1c31271c0d5695b5522ab744e3a9d73e97dd05aee0e6485cc36e6653
```

All19 dataset entries and artifacts are unchanged except these TWO leaves:

```text
/datasets/5/audit_sha256   (dataset_id remains binance_daily_matrix)
  2faa1a67efa53ae03addab9600630e4f7d3d566e6edfba2857e835494c64584b
  -> cccc269d0877d8856d4d5d69e01ff5bc6961e17d3139871ae078364929e3cd38
/updated_at
  2026-11-22T01:12:09+00:00 -> 2026-11-23T01:11:50+00:00
```

The exact c64 preimage was reconstructed from the retained earlier manifest
and already recorded22Nov two-leaf transition, then SHA-verified against
c64 and validated through the original bridge. It was not claimed to be a
newly found original c64 file. Current source audit is4393B, SHA matches the
new dataset reference, status`pass`. No canonical manifest was changed.

### Narrow recurring handoff needed for a stable updater

Current GAP/CLOCK contexts explicitly refuse ALL external manifest drift.
The installed foreman already has an immutable root-only metadata-anchor
path, but that refusal also blocks a legitimate later Binance daily audit.
Without a scoped handoff, a successful one-off re-pin does not solve the
next day's incremental operation. This policy change needs explicit approval.

Permit ONLY a clean **pre-Work** handoff of the same TWO semantic leaves:
the `binance_daily_matrix` audit SHA and monotonically advancing top-level
`updated_at`. Independently read the exact protected source-audit location,
verify its bytes/SHA/status`pass`, preserve dataset identity/order and every
other manifest field. Preserve exact old/new byte hashes and immutable
receipts under the existing root/ledger/manifest locking discipline.

At most one such handoff perUTCday; debit metadata IO/CPU/output to the
existing phase or ongoing shared-day budget. Keep existing graph/read caps,
source/certificate/user gates and full CAS comparisons. This is NOT canonical
manifest-write authority or permission to update any data/index/endpoint.
No worker in flight or unresolved/PENDING/unknown-accounting lease may exist;
never change a live worker's pin. A change during work still STOPS safely.
Any other drift, missing audit, non-PASS audit, backwards/ambiguous time,
mixed mutation or stale frontier STOPS; no broad latest/auto-repin fallback.
Regression and actual native qualification precede enabling this policy.

## 7. Ordered work, automatic transitions after approval

1. Implement/test the rescheduled context and narrow handoff; commit source.
2. Fresh normal-slot/health/mount/ledger/pin/clock admission; append authority
   and reserve the SAME unspent PREP once. Planning UNKNOWN is not zero.
3. Native92/93, finite/ongoing matching and CREATE-only; source-only correction
   may use94/95 within the existing pool, never another grant or hotpatch.
4. Only qualified source/profiles/producer-pin-validator joins may use the
   single conditional20GET renewal; no repeated renewal or age waiver.
5. Reprice ALL14terms/fourOLDfreezes with2x margin; component, aggregate,
   shared-day and full calendar FIT before unused stage9 reservation.
6. Canary -> scheduled at least600s later -> actual three-environment reader/
   ACL checks -> CAS/publication/heartbeat/oneDiscordPOST, all gates required.
7. PASS only: install the six existing N2 unit files; observe venue, ETH REST
   and archive through NATURAL timers. No forced cycles or market retry.
8. Settle actual network/non-network costs with original APIs, pending0;
   record PASS/FAIL, disk delta and any remaining historical limitations.

## 8. Tests and expected evidence

Require fixtures for expiry/admission, unchanged original first/costs,
context isolation, matching producer/config/validator paths, two-leaf-only
handoff and negative variants, source-audit mismatch, pending/live-worker
refusal, immutable frontier/anchor and CAS race. Preserve full old test IDs;
actual matching installed-codec qualification has zero skip/error/failure.

All actual hash/schema/precision/source/full-union/user/terminal/kernel
profile gates remain. Tiny fixtures or the forecast below are NOT current
Docker qualification, source acceptance, publication or commissioning.

## 9. Runtime, resource, clock and financial limits

**Clock changes proposed:** PREP hard end **22:00VN23Nov2026**
(23Nov15:00UTC,1795446000); whole hard end **14:00VN24Nov2026**
(24Nov07:00UTC,1795503600). Original first remains1795331851.
Full11760s still required before first admission: strictly BEFORE
**18:44VN23Nov**. Busy-slot waiting does not extend any clock. Transition
early if PASS; never wait out PREP unnecessarily or reset a phase clock.

No quota increase or reset. Original inclusive23500CPU-s/400GiBread/
18GiBout/3200GET/2GiBresponse remains. Both FAILED PREPs retain full
7000CPU/112GiBread/4GiBout and original20GET/99464responseB. New remaining
16500CPU/288GiBread/14GiBout/3180GET/2147384184responseB is unchanged.
The unspent5000CPU/96GiBread/4GiBout PREP covers ALL preparation, tests,
control, both candidates, proposed metadata handling and old planning
UNKNOWN; it is NOT a new5000CPU allocation. No extra financial authority
is manufactured because the previous queue never reserved it.

Native starts cumulative9, matching7, actual container starts21 and
CREATE-only3 stay unchanged. All unused91 rights remain retired. At most
one source-only PREP correction; zero market retry.

All previous finite/F4/whole-F corresponding caps are unchanged. Temporary
scratch stays inside4GiB output; persistent ongoing growth cap32GiB.
Keep1CPU2GiB native/finite and1CPU1GiB lower/ongoing qualification, swap0,
PIDs128 and pinned image3ebae593...; installed worker profiles unchanged.
Normal Bobby `primus-build` slot/shared3CPU8GiB only; never bypass or stop
another session. Keep305GiBvolume/105GiBroot/100kinodes/fresh-health guards.

Propose the SAME finite commissioning day ceilings on UTC23Nov and24Nov:
4000GET/2GiBresponse/16000CPU-s/256GiBread/16GiBout/57600wall-s.
Append exact date-scoped witnesses, retain earlier day charges/authorities;
no clock backdating or ledger reinitialization. Ordinary ongoing ceilings
remain3000GET/1GiBresponse/8000CPU/64GiBread/4GiBout/14400wall-s perUTCday,
not one quota per service. Keep minimum1010ms request spacing/backoff.

## 10. Whole-pipeline feasibility, not admission or an ETA guarantee

Read-only arithmetic23Nov14:23–14:27VN uses SHA-verified retained price
36b312571088e279f3ebcda4e5befc09a569bdc8a08dffb5fbe75947ed14128f.
This is explicitly OLD-source forecasting, not new qualification. Same
component upper bounds,2x margin and full PREP included:

```text
CPU       14615.844s <=16500s
read      295293015604B (275.013GiB) <=288GiB
output    11242831872B (10.471GiB) <=14GiB
GET       3130 <=3180
response  1179388966B <=2147384184B
```

Conservative market start AFTER PREP22:00VN23Nov, natural calendars unchanged:

| Step | Start VN | Latest modeled end VN |
| --- | --- | --- |
| Canary |23Nov22:00|24Nov00:05:25|
| Scheduled |24Nov00:15:25|24Nov02:20:51|
| Natural venue |24Nov02:30|24Nov04:08:25|
| Natural ETH REST |24Nov04:15|24Nov05:53:11|
| Natural archive |24Nov10:00|24Nov10:12|
| Finalization |24Nov10:12|24Nov10:32|

Aggregate reports `FIT_NOT_ADMISSION`; the complete calendar reports
`FORECAST_PACKABLE_NOT_ADMISSION`.
Renewal bound is included; no current-day settled costs are subtracted.
The next Binance daily update at the previously observed daily time would
fall AFTER the REST modeled end and before the archive natural cycle;
narrow pre-Work metadata handoff is
therefore an explicit gate, not a hidden future pin change.
Fresh actual matching prices/shared costs/slot/leases can still refuse work.

## 11. Exit, stop and recovery

Commissioned only after actual full-original-union acceptance, all profiles,
two finite cycles, three real reader environments, preserved old datasets,
CAS/heartbeat/Discord, six installed units and three NATURAL observations,
with actual terminal noOOM/restart0 and both ledgers pending0.

Stop on unknown/unsettled costs, overrun, expiry, unsafe resource/health/mount,
OOM/137, data/hash/schema/precision or unapproved manifest drift, provider
failure, bad ACK/lease, user/ACL or CAS failure. No budget/day/clock reset,
automatic extra worker, market retry, forced timer or raw retirement.
Keep all old/current evidence and data; no deadline extension in flight.

## 12. Evidence, handoff and exact one-time approval

Commit this proposal and subsequent focused source/config/test/docs locally
on `feat/option-ingestion`; preserve unrelated dirty work. Runtime receipts
belong only under the approved physical HMD control/storage/log roots.
Append explicit clock/pin/daily-policy witnesses; do not rewrite old cards.
Keep user-facing status factual; B0 waivers are not newly passed gates.

Suggested approval:

**“Duyệt F4 STAGE9 RESCHEDULE23 đúng card: PREP22:00VN23/11,
hard end14:00VN24/11; pin d3dd5a1e… và narrow pre-Work Binance-daily audit
handoff như mô tả; giữ nguyên toàn bộ quota, chi phí cũ và số lượt chạy.”**

After this exact amendment is approved, all in-scope steps and the existing
single source-only PREP correction auto-transition when their gates PASS.
Do not ask again merely to advance a named approved step; stop and report
if a new resource/clock/scope/pin change outside this card becomes necessary.
