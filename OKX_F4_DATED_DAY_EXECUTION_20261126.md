# F4 DATED-DAY source successor — actual execution journal

Owner approved the complete card `OKX_F4_DATED_DAY_SOURCE_COMPLETION_20261126.md`
with “Duyệt F4 DATED-DAY SOURCE COMPLETION đúng card”. The immutable card at
commit `2f9ffd7` retains its original proposal wording; this journal records
the later approval and actual execution, not a rewrite of the approved bytes.

## Current gate: source preparation, not commissioning

26 November 2026, 04:38 UTC: 40 generated/tiny regression tests PASS, zero
skips (dated policy/authority/handoff, legacy context and prefreeze tests).
No new native/container/market start or provider GET yet. Source qualification
must precede activating the new executable binding or the existing market chain.

The previous metadata waiter is actually terminal: failed/exit1/MainPID0,
restart0, end 26Nov00:00:30 UTC, cumulative 0.551372 CPU-seconds. Its error
is `F4SINGLE_CHAIN_INITIAL_HARD_FIT`: the idle parent lowered RLIMIT_CPU HARD
to30, which the unprivileged commissioning child cannot raise to its already
approved enforcement ceiling6000. This is not an expired market request,
provider error, busy slot or OOM. Keep its old intent/error/unit unchanged.

The successor has an explicit context, private root and `f4-stage-10` path;
native124 (2GiB) and125 (1GiB) are the ONLY permitted new native starts. The
financial WORKER token and original ZIP remain unchanged. An append-only join
must name ONE genuinely qualified executable ZIP before any worker admission.
Ordinary daily caps remain unchanged; the additive day witness is scoped to
the exact UTC dates and reverts on expiry or commissioning completion.

PREP cutoff remains fixed at26Nov11:00UTC (18:00Vietnam); whole hard end
29Nov07:05:08UTC (14:05:08Vietnam). All prior FULL costs, UNKNOWN and holds
remain charged. No image build/pull, payload copy/delete, manifest repin,
consumer installation, A1/F5 expansion, push or merge is authorized here.

## Pending gates

Reserve the single approved PREP with both-ledger additive authority; commit
source; freeze exact committed bytes and commit config pins separately; run
both native profiles followed by one finite/ongoing matching pair and one
CREATE/noSTART audit. Then fresh whole/global/day/lifetime/freshness admission
before the original unused renewal/canary/scheduled chain. A failure retains
evidence and stops; this card grants no runtime retries.

## Actual preflight stop — 26Nov04:41UTC, before authority/reservation

Source commit `35b7afb` contains the successor's core authority/context/day/
financial-source hooks, offline qualification routing and handoff fixtures.
72 tiny/generated regressions PASS/0skip in1.675seconds, using the installed
reader Python. This is NOT native qualification or completed commissioning.

The single preparation invocation used the ordinary `primus-build` launcher
and narrowed its OWN scope to1CPU/1GiB/noSwap. It stopped at
`F4DATED_NO_MANIFEST_REPIN`, BEFORE creating the new private root, additive
SQL witnesses or PREP reservation. Preserve a conservative FULL100CPU-second
bootstrap debit inside the approved3600CPU-second PREP, not a refund/reset.
No container start, provider GET, market admission, retry or payload IO ran.
No further execution after this failed gate is claimed or scheduled.

Read-only reconciliation at04:42:52UTC:

- Original financial WORKER and HOST PREP remain PENDING with0GET/0response.
- Shared pending reservations0; no new finite/shared authority table and no
  new PREP row; new private root absent. Old unit/intent/error retained.
- Approved read manifest remains privately retained at
  `f4-utc-cache-prefreeze-20261125-v1/read-manifest.json`, hash
  `f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52`.
- Actual global manifest hash is
  `fa7db6b2793b30458d78245560b00002a1c11f9e8da9ab71cd153cc6dfdab41c`,
  mtime26Nov01:12:32UTC. Both documents contain19datasets. Exact semantic
  diff is ONLY `datasets/binance_daily_matrix/audit_sha256` from
  `600796b5d0d7f20dc1a0bd3715cdaebb7c631253e97dfbef28c5ce869a75222f`
  to `3b0602bbf1a0bdc3bb87aa6e1d44d5c3c300b0e2b3b670840953c0ab81be4b4b`,
  plus global `updated_at`25Nov01:12:37→26Nov01:12:32UTC.
- Every OKX dataset entry is semantically identical. The new audit hash also
  matches `/srv/primus/historical-market-data/state/audits/binance_daily_matrix_phase_e.json`
  (4393bytes). `collectors/data_health_maintenance.py:publish_references`
  updates exactly these fields for the normal `binance_daily` maintenance job.
  This supports a routine maintenance change; it is NOT an OKX data failure.
- Actual available disk: root129651769344bytes (~120.75GiB), data volume
  1082935209984bytes (~1008.56GiB). No deletion, migration or image build.

The approved card explicitly excludes manifest repinning, so unchanged OKX
entries alone do NOT authorize changing the read pin or ignoring this stop.
See the narrowly scoped reconciliation proposal below; NOT activated.

## Read reconciliation approved and independently checked —26Nov2026

The owner subsequently approved the narrow reconciliation card with
“duyệt hết nhé”. Keep the card at`2bf84bf` immutable; this entry records the
approval, not an alteration of its historical proposed wording.

Actual full19-dataset JSON comparison and independent4393-byte audit hash
PASS for the exact f2f41597→fa7db6b2 transition. The6OKX entries are unchanged.
The successor now names financial_manifest and read_manifest separately;
dated terms still bind the ORIGINAL financial manifest/token/ZIP. No original
reservation or manifest has been updated. New witnesses are append-only.

124tiny/generated and prior host contract regressions PASS/0skip in1.849s.
An initial fixture assertion used ValueError instead of the system's Refused;
it was corrected before runtime activation, without changing a gate.
An additional read-only diagnostic copied the348160-byte original finite DB
to an IN-MEMORY SQLite clone: full additive-authority/reserve/pending admission
PASS with exactly3clone holds. Original reservation rows stayed identical;
this is not claimed as actual runtime admission or qualification.

Bootstrap now checks matching container names and includes the existing
physical-file bootstrap contract. Stage10 has distinct container/precreate/
waiter names and origin selection, avoiding historical stage9 collisions.
The financial executable join requires ACTUAL native, matching and CREATE
receipts and leaves every financial reservation row unchanged. No new native,
matching, market or provider start is claimed at this source-preparation point.
The100CPU-second failed-preflight debit remains inside the original3600PREP;
all other bounds and clocks remain unchanged.

## Activated preparation and separately pinned native124 configuration

26Nov04:55UTC: ordinary-launcher begin returned
`DATED_SOURCE_PREP_RESERVED_NO_MARKET`. The additive authority/read witness
is recorded in both ledgers; original financial rows stayed unchanged.

Source freeze124 completed from functional commit
`479fd622dbfd8f3136ee5dad8271ebc180569edf`;539members,1615tests:

- Source ZIP:`98b5d03441f99f4ad57bcbd896cda88b73269c4a8dd9c745e2ce90d282883f10`.
- Config124:`d6e8da35b8288afc3f1bc21767fbf39ae19176e67fd6c63e983227cc69663f48`.
- Exact test-ID inventory:`7a188af06fc969c76062ad1af361a196718291593fc23a495f80f19f733d99f0`.

Native124 is the single2GiB/1CPU/offline/noSwap qualification; native125
may run only after124actuallyPASS and must reuse the identicalZIP/test IDs.
This separately committed configuration pin is NOT a native PASS claim.
