# F4 CACHED-WITNESS QUALIFICATION — same metered PREP, proposal only

## 1. Status / requested decision

**NOT APPROVED / NOT runtime authority.** The PREP-ACCOUNTING CLOSEOUT card
was approved and activated correctly; its exact 98/99 pair passed all 1,298
tests in both kernel profiles. The new finite matching run exposed a source
performance regression. No ongoing matching or market work may follow a
failed finite action under that card. Actual finite terminal is now
`STOP_RETAINED_NO_RETRY`, exit 1 / PID 0 / no OOM / restart 0. Its full physical
hash scan passed all 9,752 inputs; full acceptance did not pass. Worker CPU
570.027417 s hit the unchanged finalization-reserve gate below 600 s.

This proposal requests ONE fourth source candidate and its qualification,
not additional PREP money or a retry of the failed frozen ZIP. It requires
separate approval because source/start limits, not data scope, must change.

## 2. Objective

Restore bounded immutable-proof authentication cost, qualify the new source,
then finish the already approved canary → scheduled → users/publication →
natural updater pipeline. F4 completion remains
`COMMISSIONED_INCREMENTAL_WITH_DOCUMENTED_HISTORICAL_GAPS`, not full backfill.

## 3. Concrete diagnosis

The source in `cb785ca` added `f4prep_closeout.authenticated_deadline()` which
calls full `witness()`/historical ancestry verification at every `_meta` call.
The original RESCHEDULE implementation already has a bounded 15-second
immutable-proof cache. The new implementation omitted that equivalent cache.

Read-only actual progress comparison:

- Previous finite: 130,011 `ledger_meta` calls / 44.470632 CPU-s.
- New finite at 32,200 calls: 307.906581 CPU-s in `ledger_meta` alone,
  approximately 28× more per call. Total worker CPU at that snapshot was
  389.656284 s. This is a partial progress snapshot, not a full-run cost.

This is our implementation regression, not RAM/disk exhaustion or bad market
data. Native correctness PASS did not establish full-density cost FIT.

## 4. Exact source correction / exclusions

ONE narrow candidate: cache only authenticated immutable clock/authority
proof on the exact DB connection, raw bytes/hash and monotonic time, bounded
to 15 seconds / four connections. Detect changed records immediately and
reject backward monotonic time. Revalidate full historical ancestry at TTL.
Never cache mutable meta/binding/policy/last_ms/stop/pending/cost/GET/ACK,
health, reader, price, data or source acceptance. Existing live checks remain.

Add explicit qualification/context/pair/action routing only as necessary to
authenticate that new candidate without changing the original financial
witness or selecting a historical context. No globals copying, environment
impersonation, hotpatch or latest-green fallback.

No GET quota, data scope, schema, image/build/pull, dependency/venv/kernel,
raw/checkpoint deletion, other-project change, A1/F5, push or merge.

## 5. Preconditions / original architecture

Follow [controlling PREP card](OKX_F4_PREP_ACCOUNTING_CLOSEOUT_PROPOSAL_20261123.md),
[actual evidence](OKX_F4_PREP_ACCOUNTING_CLOSEOUT_EXECUTION_20261123.md),
H10/runbook/detailed OKX guide. Use original finite/shared ledgers and the
SAME new PREP token; append one flat immutable qualification amendment only.

Actual old/current containers must be terminal / PID 0 / no OOM / restart 0.
Require exact failed finite result/terminal/action hashes, zero new GET,
one unchanged pending PREP, no ongoing intent, stage 9/market absent,
original manifest pin and shared pending 0 / active stop null / ACK intact.
Keep all disk/memory/inode/monitor/source-age floors and freshness gates.
Exact retained failure pins (no latest discovery):

```text
result 9d2f7326a0f0e3780fd1446b9358ef4159fe9a4690f5fd868e5891012d31fd88
terminal 44ffbdf9f7093993ecadb4a5f5230f2b1a0b6796ad7dee035b1d413538f1fda6
inspect d4b6d73cade8a48b394f0fb5ebaecdb547b008a40a2b7d73407a5fc0f3a3db61
action 2ef16e2d722388f9e620583a88079a06a00e689550dc3d42a2277a9fd8c1ac8c
```

## 6. Ordered work and automatic transitions

1. Retain the actual failed matching ZIP/receipts/full posted 630 CPU-s /
   (16 GiB + 64 MiB) read / 392 MiB output debit. Never relabel it PASS.
2. Source fix + generated negative/cache-expiry/performance fixtures FIRST;
   benchmark generated metadata only inside the already posted source upper.
3. Commit functional source separately from pins. Append the one approved
   qualification/amended action-plan receipt; no new reservation or ledger.
4. Freeze/run native 100 / 2 GiB → 101 / 1 GiB, once each, SAME ZIP and all
   earlier 1,298 IDs plus new cases. No replacement/error retry.
5. ONE new finite matching in an explicit fresh private directory/name;
   PASS permits the ONE unused ongoing matching action under the new source.
   Old finite failure stays separate; it cannot qualify the new source.
6. Reuse unused CREATE and conditional 20-GET renewal, then reprice all 14
   terms / four OLD / 2× margin / components / aggregate / shared/calendar.
7. Only FIT PASS settles the SAME PREP and admits the original unused stage 9
   worker. Automatically continue canary → separately scheduled cycle ≥600 s →
   actual three-environment reader/ACL/CAS/publication/heartbeat/one alert →
   existing six N2 units → THREE NATURAL modes → pending 0 / actual closeout.

No further approval between PASS transitions. Any new failure stops; no
automatic retry, extra market start, forced natural timer or clock reset.

## 7. Tests and evidence

Generated tests must prove exact bytes/connection identity, no auto-repin,
TTL/monotonic/backward-clock behavior, no stale mutable meta/stop/binding/
policy/pending authority and no cross-connection/context cache leak.
Test qualification immutability, exact failed action exception, retained
debit, one new candidate and refusal of any other failed/unresolved action.

Keep all previous lifetime/ACK/source/precision/native/user/whole-union gates.
A measured low-cost metadata loop is not full matching/commissioning PASS.
Actual same-source 2 GiB/1 GiB and BOTH full-density profiles remain mandatory.

## 8. Exact numeric changes — starts only

- Source correction ceiling **3 → 4** (one new candidate).
- Cumulative native ceiling **11 → 13**, ONLY 100/101 added.
- Cumulative matching ceiling **7 → 8**, ONLY one new finite added; reuse the
  already unused ongoing start, never restart the failed finite ZIP.
- Cumulative actual container ceiling **24 → 27** (two native + one finite).
- CREATE 3, finite market 2, natural modes 3, conditional renewal 20 GET and
  one Discord POST remain unchanged. No additional provider/response quota.

## 9. Budget — NO increase / no reset / prepost complete uppers

Keep SAME PREP **5,000 CPU-s / 96 GiB read / 4 GiB output including scratch**.
Original immutable action plan remains 3,500 CPU-s / 58,753,810,432 read B /
1,595,932,672 output B, including the failed finite FULL upper and all earlier
planning/source uppers. Do not refund any of those posted amounts.

Post additional native 100/101 at 315 CPU-s / 2.5 GiB read / 128 MiB output
EACH; two freezes at 60 CPU-s / 256 MiB read / 16 MiB output EACH; one new
finite at 630 CPU-s / (16 GiB + 64 MiB) read / 392 MiB output.

Amended entire PREP upper is **4,880 CPU-s / 81,906,368,512 read B /
2,308,964,352 output B**, inside SAME 5,000 / 96 GiB / 4 GiB. New source,
generated tests, qualification amendment and config work must fit the original
posted source/config upper, not a newly invented zero-cost allowance.

Reuse ONLY the unused original ongoing/CREATE/renewal/FIT action uppers and
start slots. No source/start substitution without the new exact qualification.
All original finite/F4/whole-F/shared-day/GET/response/growth caps stay fixed;
the earlier full failed PREPs/UNKNOWN and current FULL finite failure stay.

## 10. Resources / clocks — unchanged

Normal Bobby primus-build slot / shared 3 CPU / 8 GiB, no bypass or killing
another project. Own host/native/finite 1 CPU / 2 GiB; lower/ongoing worker
1 CPU / 1 GiB; swap 0 / PIDs 128. Installed original profiles unchanged.

Original first 1795331851; PREP end **23 Nov 22:00 VN**; whole end
**24 Nov 14:00 VN**. No new clock or deadline. Fresh full remaining upper
10,440 s must fit before admission, strictly before 23 Nov 19:06 VN and
earlier for additional source work. Busy slot does not extend either end.

## 11. STOP / recovery

No candidate work while the current worker is live. Require actual terminal
and authenticated immutable failure evidence first. Refuse partial/ambiguous
qualification, any new failure, stale source, changed pin, unproven accounting
or failed calendar/reader/data/resource gate. Retain failed evidence; do not
automatically settle/reopen/reset PREP, clean payload, retry or enlarge caps.
Idle coordinator sleeps with bounded metadata checks, never owns an idle slot.

## 12. Handoff / exact approval

Report commits/pins, actual profiles/tests/matching/GET versus reservations,
pending/stop, disk/scratch delta, user/publication/units and remaining gaps.
Preserve B0 `pass_with_accepted_waivers`. No new source correction/start is
authorized by drafting this file.

Exact requested approval: **Duyệt F4 CACHED-WITNESS QUALIFICATION đúng card**.
