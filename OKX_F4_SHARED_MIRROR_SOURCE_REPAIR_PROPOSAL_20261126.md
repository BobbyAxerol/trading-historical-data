# F4 SHARED-MIRROR SOURCE REPAIR — proposal, not activated

## Confirmed blocker

The RESOURCE-WAIT supplement was approved, but no supplement witness or RAM
attempt was activated. Two bootstrap terminals are retained unchanged:

| Unit | Result | CPU seconds | RAM/native/GET starts |
| --- | --- | ---: | ---: |
| primus-hmd-f4-resource-wait-20261126 | exit1, no OOM | 0.615652 | 0 |
| primus-hmd-f4-resource-wait-bootstrap-fixed-20261126 | exit1, no OOM | 1.250135 | 0 |

The first HOST adapter incorrectly authenticated financial ancestry in the
sparse shared mirror; fixed at e08adf6 and directly verified against BOTH
original ledgers. The second bootstrap exposed the SAME category of error
inside frozen `f4fastpath.shared_caps()`: `shared.report()` dispatches through
`f4now_day.caps()` to full financial `authority(shared_db)`, which requires
`f4_cache_prefreeze_path_correction_20261125`. That financial-only table is
intentionally absent from the shared ledger. Do not copy/invent it there.

Correct financial authority still authenticates as7fa81966…; original113
reservation rows/four pending holds and0GET remain intact. native128/129,
matching pair, CREATE and market rights remain unused. Source ZIP/config
remain9a241c4a…/0cdbb906…; no release/consumer/updater was changed.

## Why the wait-only approval cannot finish this

The approved supplement explicitly requires the SAME552-member frozen ZIP
and grants no source requalification. Fixing only the HOST adapter would
leave full pricing/commissioning with this frozen shared-budget failure.
Bypassing `shared.report()`, disabling validation, following another context,
rewriting old witnesses or copying financial tables is NOT a safe repair.
No more runtime bootstrap, native or market start is authorized by this note.

## Recommended additional authority

Approve source repair and replacement qualification for the TWO native rights
that have NOT started, then continue the original chain only on actual PASS:

1. Correct shared-cap validation using exact mirrored authority bytes/SHA,
   validated card fields and the existing authenticated recovery→dated→read-
   reconciliation chain. Keep full ancestry/holds checks in the financial DB.
   Preserve original day caps/expiry, financial identity and all old costs.
2. Before any new native, qualify the actual full shared report/FIT admission
   route on generated sparse mirrors and read-only in-memory copies of BOTH
   original metadata DBs. Check mutation/missing records, expired/complete
   day fallback and all original mutable gates. No provider or payload IO.
3. Commit corrected source/tests first; add an explicit append-only source
   correction witness, keep original authority/reservations byte-identical,
   retain old unused ZIP/configs/receipts and separately pin the corrected
   closure/configs. Never overwrite the original source_commit witness or
   substitute an old native PASS. Replacement IDs130(2GiB)/131(1GiB), source
   ceiling131 but exactly TWO actual starts, original unused128/129 barred.
   Separate root `f4-fastpath-shared-mirror-repair-20261126-v1`; never relabel
   or overwrite old freeze/action/native receipts as this generation's proof.
4. Use exactly TWO replacement offline native starts (2GiB→1GiB), one original
   finite/ongoing matching pair and CREATE; real PASS/FIT only then proceeds
   to the original renewal/canary/scheduled/publication/updater chain.

No additional work quota is requested: retain5000CPU/64GiBread/4GiBoutput PREP
and all older full debits, including both bootstrap costs above; retain1792s
old wait debit under3600s total and the ONE still-unused900s RAM admission.
Keep1CPU/native2GiB→1GiB, phase240s fence, original GET/response/financial
WORKER/market limits, same manifest pins and all stop conditions. Require
the COMPLETE remaining cost and10800s wall bound to FIT BEFORE any runtime
activation; if not FIT, stop and report, never silently increase caps.

Clock unchanged: fixed PREP end26Nov16:00UTC (23:00VN), dated exception ends
27Nov00:00UTC, hard end29Nov07:05:08UTC. No launch-relative reset. No fetch/
image build/pull, raw deletion, payload copying, user-env change, other-project
action, push or merge during preparation. No runtime retry after actual failure.

Requested approval: **Duyệt F4 SHARED-MIRROR SOURCE REPAIR trong quota và clock cũ.**
