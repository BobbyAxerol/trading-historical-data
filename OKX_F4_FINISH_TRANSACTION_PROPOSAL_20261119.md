# F4-FINISH — one conditional source-to-operations amendment

**PROPOSAL ONLY. No new authority, reservation, container or market work has
started.** Owner may approve this entire card once. Technical corrections
inside the specified start/count/cost limits then need no separate approval.

## 1. Objective and unchanged data scope

Complete F4 for exactly the six already released eligible families: OKX
OHLCV1m, joined native futures metrics5m, daily universe, core history,
RFQ public executions and Nitro market history. Keep schemas, units, SDK
imports, quality flags and original missing-feature semantics unchanged.
No A1 recovery/release, F5/ETH2025, new symbols/books/provider, historical
gap stitching, BTC/pre2025 expansion or QuantBT/Portal work is included.

## 2. Actual predecessor, not a renewed RM

RM is terminal `F4RM_SOURCE_QUALIFIED_NOT_COMMISSIONED_RETAINED_COST_STOP`:
native12/13 and its one measurement are consumed; PREP is BLOCKED, pending0.
No market stage2 generation/reservation exists. Full PREP/failure/debit and
the historical shared-day stop/acknowledgement remain immutable.

Source corrections already committed: `d1f3ad8` complete-day daily finalizer,
`6727906` daily selection capacity for the real half-hour calendar.109 tiny
model tests PASS. These commits are NOT native qualification or deployment.
See [source report](OKX_F4_POST_RM_SOURCE_PROGRESS_20261119.md) and
[RM closeout](OKX_F4_RM_EXECUTION_20261119.md#terminal-result--not-commissioned).

## 3. Why one narrow profile amendment is recommended

The remaining common publisher/user bound alone is920CPU/1,680wall-seconds
with the original2x margin. This is an UPPER bound, NOT an observed duration,
lower bound or ETA. Repeating a measurement cannot make that unchanged bound
fit900seconds. Do not truncate it or waive hash/ACL/user checks to claim FIT.

Separate the worker execution clock from the whole transaction clock, then
propose these explicit ceilings for REST and venue ONLY:

- Existing worker1CPU/1GiB/no-swap remains; wall ceiling900→**3,600seconds**.
- Whole foreman/planner/worker/publisher/users/root transaction has an
  explicit **5,400second** wall ceiling. Foreman stays0.25CPU/256MiB.
- Three pre/post user environments remain sequential1CPU/2GiB and offline.
- Archive stays2CPU/2GiB/3,600seconds, genuine guarded-idle only, no download.
- Keep the original REST15minute and venue30minute calendars. A busy slot
  skips/refuses work; no queued duplicate controllers, retry loop or overlap.

These are proposed hard STOP ceilings, not predicted runtimes. The fresh
worker-only AND full-transaction prices, including margin, must fit each
ceiling independently. No runtime constants/units have been changed yet.
Do not require all host/user CPU to fit the worker's CPU clock, or omit it
from the actual aggregate/shared ledger. All scopes are accounted explicitly.

## 4. Reuse and remaining source work

Use the SAME collector, journal, typed Parquet, immutable indexes, publication
locks/CAS, original finite/shared ledgers and six N2 unit descriptors.
No second updater, new ledger, copied market archive or blind hash cache.

Qualify the committed complete-day finalizer and16-daily/26-physical-tail/
41-native-window selection bounds. A complete old day is read through the
original SDK; a subset may never become a new daily ranking. Existing
memberships, gaps and provenance remain visible.16x48=768 is theoretical
selection capacity, not measured GET/acceptance throughput or catch-up ETA.

Price REST, venue and archive separately rather than dividing one full-six
price and charging that same cycle independently for several services.
Preserve every original immutable file hash, identity/stat check and required
user probe. Only actual qualified bounded work may earn a lower cost.

## 5. New work budget — all-inclusive, original ledgers

NEW upper bound from this amendment, INCLUDING source/prep/tests, native
attempts, real-data measurement, two finite cycles, installed observations,
all host/user/root/alert costs and retained failures:

**8,000CPU-seconds /136GiB read-decode /5GiB retained output /4GiB scratch.**

Within this, one PREP reservation at most **2,000CPU-seconds /24GiB read-decode
/256MiB retained output**. Reserve its inclusive source/drafting component
at least100CPU/128MiBread/16MiBout, or actual if greater. All four permitted
offline starts plus parents are included (maximum1,260CPU); allow400CPU for
one bounded offline real-data/whole-mode measurement and240CPU for remaining
source/control/closeout. No separate uncharged measurement or helper.

After full conservative PREP, execution has at most6,000CPU/112GiBread/
4.75GiBout, before subtracting any additional actual costs. Scratch is peak,
not additive. Keep all old debits; do not refund a failed or closed PREP.

Amend only the cumulative R+RM+FINISH ceiling to **11,200CPU-seconds /160GiB
read-decode /6.25GiB output**, keeping original4GiB scratch and GET/response
ceilings. R+RM already conservatively consumed3,160CPU/21.0625GiBread/
0.7578125GiBout. Adding this new maximum yields11,160CPU/157.0625GiBread/
5.7578125GiBout, within those proposed cumulative ceilings.

UNCHANGED outer limits remain F4stage30,000CPU/512GiBread/22GiBout;
finite180,000CPU/2TiBread/160GiBout/4,000GET/16GiBresponse;
wholeF316,000CPU/5,891,621,388,288readB/304,942,678,016outB/4,500GET/
16GiBresponse. Known F4 debit21,119.430CPU leaves8,880.570CPU, so this new
8,000CPU maximum does not require raising the F4stage CPU cap. Fresh original
ledger headrooms, not this historical arithmetic, must pass before reserve.

## 6. GET, time and shared-host limits remain real gates

No NEW market-request allowance. Consume only still-available original
GET/response caps and both original ledgers. At most one exchange GET per
1.010seconds; source backoff, overlap and revision stops stay unchanged.
One genuine Discord alert POST is only through the existing secret-safe path.

Shared day:3,000GET/1GiBresponse/8,000CPU/64GiBread/4GiBout/14,400wall-seconds,
32GiB growth. Keep every prior debit, stop acknowledgement and growth baseline.
No pending work across UTC midnight. If the next full transaction cannot fit,
wait WITHOUT reservation for a valid calendar/day, or stop at the fixed end.
Never borrow tomorrow's capacity, reset the ledger or backdate work.

Normal Bobby `primus-build` slot and actual aggregate3CPU/8GiB apply to all
local heavy work. No busy-slot exception, other-session interruption, host
limit modification or system-wide build/process control is included.

## 7. Exact source qualification, finite correction allowance

Freeze functional source and config in separate local commits. Authenticate
Python3.10 import/metadata BEFORE every container intent. Retain all applicable
744 prior test IDs and new ranking/capacity/profile/pricing/failure regressions;
no skip/removal to obtain PASS. The exact suite/list/hash is frozen in config.

Allow pair**14(1CPU/2GiB)→15(1CPU/1GiB)** on one immutable ZIP, each once.
If a technical qualification defect occurs BEFORE market IO, allow at most
ONE corrected pair**16→17**, again exact matching ZIP/suite and profiles;
preserve failed evidence/costs. If14/15 pass,16/17 remain unused and are not
extra work/retry rights. No market failure can consume this correction pair.

Each native keeps255CPU-hard/600wall/2GiBread/128MiBtmpfs; parent60CPU/
16MiBout, network none, read-only root, no swap,128PIDs, existing image only.
Maximum FOUR container starts, counted at the original actual intent boundary.
Use no extra container for the one bounded read-only real-data measurement.
No image build/pull or environment installation. Both winning profiles must
be fresh, actual exit0/noOOM/Pid0/restart0 and identical-source before FIT.

## 8. Complete measurement and admission, not a partial quote

Use that winning ZIP for ONE offline real-data qualification runner, bounded
400CPU/15GiBread/64MiBout within PREP. The four native read ceilings total
8GiB, leaving the balance of24GiB for source/parents/control; do not give
each helper another24GiB allowance. Measure full old publication/index
work, bounded REST/venue paths, complete-day finalization and archive idle.
No exchange requests, public placement/CAS, user-environment edits or updater
start during this measurement. Any generated new delta is marked as a model,
never relabelled actual provider capture/financial acceptance.

Authenticate old receipts and actual fresh resource evidence; price all
remaining finite and installed transactions, codecs/reads/temporary storage,
users pre/post, placement/CAS, root audit, actual alert and finalization.
Retain the original2x margin and price maximum permitted work, not one tiny
sample as full-density proof. Unknown or non-fitting terms STOP before market.
Do not silently shrink source/window/output bounds just to make arithmetic fit.

## 9. Conditional automatic execution after all gates PASS

1. Append immutable FINISH authority joined to RM completion and unchanged
   original ledger identities. Reserve PREP, freeze/test/measure/price.
2. Settle PREP once. ONLY on all whole/worker/mode/day/deadline FIT gates,
   use the still-unused original stage2 market generation/reservation. No
   new market generation beyond that original allowance.
3. Run original full-six finite canary, settle; wait the original600seconds
   and run its genuine scheduled second cycle, settle. Never redownload or
   reconvert a completed checkpoint; no market retry after IO/failure.
4. Per CAS, require source/precision/overlap/gap/hash/native gates, clean
   actual writer/container stop, all THREE real installed-environment checks
   before AND after, original own-chain CAS and independent root audit.
5. Genuine heartbeat/Discord HTTP success and protected root certificate
   precede installing the exact six qualified N2 unit files. Observe genuine
   installed REST and venue timer market cycles, with clean terminal state,
   settlement/reader/accepted-frontier evidence. Archive is explicitly idle,
   not historical capture. All observations consume the SAME inclusive caps.
6. Only then report F4 commissioned, exact coverage/deferred work and any
   limitations. Rendering/enabling a timer or an idle-only result is not PASS.

Internal technical fixes do not need another approval if within this card's
finite pre-market correction/start/budget limits. Actual market/CAS/quality,
OOM, unknown-terminal or accounting-stop failures retain evidence and STOP;
no new generation, hidden retry, pin adoption or safety waiver is automatic.

## 10. Fixed deadline, pins and storage safety

Do NOT extend the previous end: **20Nov2026 10:00Vietnam /03:00UTC**,
epoch1795143600. Preserve R first-work19Nov02:30UTC and older clocks.
Do not reset a clock after fix/test/slot wait; admit a transaction only if its
complete priced duration plus closeout fits before day/packet end.

Canonical read pin remains
`eef3603e2c922b7d156aeb672f09b922ab682d7ea40cee2f3a455fe93336b6c7`,
then only this packet's own verified CAS chain. External drift stops.
Keep other thirteen manifest entries untouched. Mount/UUID/ACL guards and
root105GiB/volume305GiB/100kinode floors stay unchanged. No deletion of raw,
data, evidence or caches to manufacture headroom. No secret disclosure,
dependency/venv/kernel changes, push/merge or other-project deployment.

## 11. Acceptance and handoff

Report scoped commits/source/config hashes, all consumed starts/failures,
original finite/shared-day accounting and actual disk growth/free space.
Record exactly which datasets advanced, which daily ranking was complete,
which tasks remain deferred and which installed timers genuinely fired.
Keep all measurement-vs-cap, model-vs-native, accepted-vs-private and
source-qualified-vs-commissioned distinctions explicit.

## 12. One owner decision

Approve the WHOLE F4-FINISH card: NEW8,000CPU/136GiBread/5GiBout including
PREP2,000CPU/24GiBread/256MiBout; cumulative R+RM+FINISH11,200CPU/160GiBread/
6.25GiBout; at most14→15 plus one pre-market corrected16→17 pair; REST/venue
worker wall3,600seconds and whole transaction5,400seconds; all other original
caps/pins/fixed end unchanged. Then automatically follow source→qualification
→whole FIT→canary→scheduled→publication→root/alert→installed observation,
only on the gates/stop conditions above. Until explicitly approved, this card
does not reactivate RM, grant a native start or authorize any market work.
