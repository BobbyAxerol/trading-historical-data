# F4 dated-day exception — source qualification and completion amendment

Status: **numerical day exception APPROVED; source/qualification amendment
below PROPOSED, NOT activated.** No new native, matching, CREATE or market
start has occurred under this document. Do not treat this file as approval.

## 1. Approval already received; omission in the previous recommendation

The owner's “duyệt bạn nhé” accepts the proposed commissioning-only day
exception for25–26November2026:16000CPU-s/256GiB-read/12GiB-output/
4000GET/2GiB-response/12h-wall per UTC ledger day. Existing worker CPU/RAM,
rate limit, packet totals, debits/checkpoints and actual commissioning gates
remain. Do NOT ask for those same numerical day caps again.

Ledger dates are UTC, not Vietnam midnight: the exception window is
25Nov00:00UTC through27Nov00:00UTC, exclusive; in Vietnam,
25Nov07:00 through27Nov07:00. It is neither launch+48hours nor a permanent
production increase. Ordinary caps resume outside the window or after F4
commissioning completion.

The prior recommendation omitted a necessary source transition. Existing
HOST-PRESTART authority explicitly permits ZERO new native/matching/CREATE
starts and requires the SAME qualified worker ZIP. Its worker independently
calls `DailyLedger.reserve`; changing only the host forecast cannot admit
GETs when the worker still applies64GiB/4GiB ordinary day caps. This is a
real code/authority conflict, not a busy build slot, provider error or OOM.
It is the recommendation's omission, not a missing approval by the owner.

## 2. Preparation actually completed, not runtime activation

Commit`c8d55e4` adds only a pure terms/selector module and13fixtures:

- `tools/f4_dated_day_policy_20261126.py`.
- `tests/test_f4_dated_day_policy_20261126.py`.

13tests PASS/0skip with the installed reader Python. Generated SQLite
fixtures retain the FULL old failed-work debit, reproduce the ordinary-cap
refusal and demonstrate the proposed selector in TEST-ONLY scope. They
also check all six exact caps, UTC boundaries, expiry/completion reversion,
manifest/financial token/source bindings, no bool/int coercion and no input
mutation. This helper is NOT imported by the frozen production worker.

Independent recheck: original ZIP
`760d7bcb5cc9e9fe916b3a5bf03771be14209bbf2a49449a4052d29415c07825`,
all529members, zero checkout mismatches. No old ZIP, policy digest, SQL
reservation, manifest, environment or provider request was changed.

At25Nov19:34UTC (=26Nov02:34Vietnam), the original metadata waiter remains
active, PID1596357, restart0, about11MiB RAM and0.199CPU-s cumulative.
It still waits for26Nov00:00UTC (=07:00Vietnam). No commissioning intent or
new market start was observed. Original finite WORKER and HOST PREP remain
unused for network; this document does not stop or supersede that waiter.

Final read-only reconciliation again found both original rows PENDING with
0GET/0response and no commissioning intent. Manifest remains
`f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52`.
Root filesystem has124GiB available; the market-data volume1009GiB
(`df -h`, rounded). No cleanup, new image or payload copy was performed.

## 3. Proposed cohesive source transition; no old financial-row rewrite

After approval of THIS amendment, automatically perform the following gates:

1. Recheck the exact idle waiter, no child/intent/provider admission, both
   original pending holds, immutable witnesses, manifest, volume and STOP.
   Journal a graceful handoff of ONLY this idle HMD waiter. Never stop an
   actual worker or another project's session; retain the old unit/receipts.
2. Prepare one separately frozen qualified source successor. Changes are
   limited to dated-cap selection, immutable authority/financial-source joins,
   host/worker/root bootstrap/config plumbing and corresponding fixtures.
   Collector algorithms, precision, schemas, provenance, request plans,
   storage payloads, reader semantics and phase fences are unchanged.
   Preserve every old ZIP/config/witness; no in-place frozen-source patch.
3. Record a separately hashed additive witness in the two existing ledgers.
   Join the unchanged original WORKER token/source/reservation-row hash to
   exactly ONE new qualified executable ZIP. Keep the distinction between
   original financial source and new executable source in every receipt.
   No UPDATE of that reservation, new financial WORKER, cost refund, token
   reset, policy-digest reset or relabeling old tests as new qualification.
   The new PREP below is additional, not borrowed from the unused WORKER.
4. Tiny regression PASS before freeze; then at most TWO native offline starts
   for the SAME new ZIP, sequential1CPU/2GiB and1CPU/1GiB, noSwap/netnone,
   followed by ONE finite/ongoing real-density matching pair and ONE
   CREATE/noSTART profile check. Existing standard slot and independent
   source/kernel/data audits remain mandatory. No runtime retries; a failed
   gate stops with full costs and evidence. All old PASS/failure receipts
   remain historical and unchanged.
5. Only after new-source qualification and complete original/global/day/
   lifetime/freshness fit: activate separately pinned successor config and
   resume the already UNUSED market chain. Use the existing unused20GET
   renewal allocation ONCE, then canary → scheduled → three real reader
   environments/two users → CAS → heartbeat/alert/install → actual NATURAL
   observations for venue/ETH-REST/archive → final settlement.
   The exception must be applied by host, finite worker, ongoing worker and
   installed root verifier, not by a host-only cap override.

The original numerical day approval is NOT approval of steps1–4 under the
old unchanged-ZIP/zero-start card. Those are the precise additional actions
requested here. Existing unused market starts/GET caps are not increased.

## 4. Proposed additional allowance and complete remaining fit

ONE new PREP: **3600CPU-seconds/64GiB-read/2GiB total output**. Includes ALL
preparation, tests, source/config freezing, qualification, control, handoff,
fit and documentation; keep every earlier charge at its posted/full value.
Existing4GiB scratch ceiling stays unchanged; this packet's own retained
and temporary allocations also count against its2GiB output bound.
ZERO additional provider GET/response, image build/pull or market retry.

| Included bounded component | CPU-s | Read cap | Output/temp accounting |
| --- | ---: | ---: | ---: |
| Two native profiles,255CPU-s each |510 |4GiB |272MiB |
| Matching finite/ongoing,600/900CPU-s |1500 |40GiB |752MiB |
| Source/fixtures/seals, including current preparation |300 |4GiB |128MiB |
| Controller/handoff/CREATE |160 |2GiB |64MiB |
| Fresh complete-fit checks, no extra GET |50 |128MiB |64MiB |
| Settlement/docs |60 |512MiB |16MiB |
| Unallocated remainder, not a retry grant |1020 |13.375GiB |752MiB |

Basis: previous exact native runs used96.096030/91.311521CPU-s and about
1.533GB read each. Matching used305.726901/526.031713CPU-s and
9.045/12.693GB read; original matching work bounds600/900CPU-s and
16/24GiB are retained, not replaced with faster guesses. Recheck all actual
subcaps before each start; do not silently raise a source phase limit.

Add the FULL proposed PREP to every affected envelope; no existing cost or
UNKNOWN is discounted. Network caps remain exactly as previously approved.

| Envelope | Proposed CPU-ms | Read bytes | Output bytes |
| --- | ---: | ---: | ---: |
| New-inclusive |53800000 |1052266987520 |37044092928 |
| Wider inclusive |65800000 |1275605286912 |45634027520 |
| Cumulative |264290367 |4619781125428 |194336784384 |
| Original finite |264300000 |4643933388800 |204547817472 |
| Whole F |422300000 |8704824967168 |350576705536 |
| F4 stage |190300000 |3474628542464 |135828340736 |

The previous COMPLETE quote48745468CPU-ms/970945058356readB/
32231129088outputB plus this FULL PREP becomes52345468CPU-ms/
1039664535092readB/34378612736outputB, below the proposed new-inclusive
limits. This arithmetic is NOT new-source qualification or live admission.
Fresh complete pricing/actual charged totals must PASS before any renewal
or market start; failure retains evidence and stops.

## 5. Clocks, forecast and stop conditions

Keep FIRST1795331851 and hard end1795935908 =29Nov14:05:08Vietnam.
Propose changing ONLY the absolute PREP cutoff from26Nov08:00Vietnam to
**26Nov18:00Vietnam** (=26Nov11:00UTC). This extension is NOT yet approved;
it provides a daytime decision/qualification window without another short
expiry amendment. No launch-relative reset of any old clock.
Qualification and handoff wall upper8400seconds includes a bounded1800second
ordinary-slot wait; do not start unless the WHOLE remainder fits before that
fixed cutoff. The new qualified successor may use the already approved
dated window rather than the old host's26Nov00:00UTC not-before boundary,
but only when genuine current-day/whole-pipeline admission PASS. Expiry of
the dated-day exception does not create an additional high-cap day.

Read-only forecast at26Nov02:34Vietnam, assuming immediate eligibility
and480seconds remaining PREP, placed natural archive observation at
27Nov10:00 and finalization at10:32. All quoted bounds, charges and original
venue→ETH-REST→archive order were retained. It returned
`FORECAST_PACKABLE_NOT_ADMISSION`, `may_start_work=false`.
The earlier26Nov10:30 estimate is stale and withdrawn. Actual finish is not
guaranteed; qualification, elapsed time and current ledger/health may change
the fresh forecast. Never manufacture a timer observation to meet a date.

No A1 recovery, F5/historical expansion, raw deletion, payload rewrite,
consumer install, manifest repin, image build/pull, push/merge, other-project
change, worker CPU/RAM increase or permanent high-cap updater is included.

Requested exact approval: **Duyệt F4 DATED-DAY SOURCE COMPLETION đúng card**.
After that approval, steps inside this exact packet auto-transition only on
PASS; no further approval of its already specified actions is required.
