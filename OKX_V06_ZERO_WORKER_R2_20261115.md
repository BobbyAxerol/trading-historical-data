# V06 original-source audit R2 — 15 November 2026

1. **Status/authority:** source preparation under Bobby's active ordered,
   auto-approved completion goal. NEW zero-worker queue generation, not old
   R1 restart/capture4. Original one actual audit start remains unused. All
   original caps/clocks/costs retained; no new resource grant is inferred.
2. **Objective:** execute the original full stopped-source/page/current/grid
   audit after R1 failed before worker creation. Not full venue release.
3. **Scope/non-goals:** same two V06 journals/1,553 frozen tasks/116,131 pages;
   no GET, original DB write/checkpoint, image build, manifest/CAS, environment,
   timer, raw deletion, Git push/merge or other-session intervention.
4. **Inputs/prerequisites:** R1 registration97c7bb9b…/ZIPd9d92b79… and exact
   PID3886077 journal SHA b7b6930b2ebce3d6d8162e0d81b3d234bc2500eabf167f74d767b8b197fbb055.
   Actual unit failed/exit1/MainPID0; no exact worker/name/launch/command/worker
   registration. Failure V06_AUDIT_UNCHANGED_MANIFEST occurred in host_checks.
   Recheck original writer exited0/noOOM/restart0 and all other pin holders.
5. **Guide/reuse:** implementation_plan H06/H07/H10;
   [original audit](OKX_V06_ORIGINAL_SOURCE_AUDIT_20261114.md), original page/
   immutable inventory/current/grid code, normal-slot controller/profile and
   matching-codec fixtures. Explicit context replaces no module-global pins.
6. **Deliverables:** shared runtime context plumbing; new v06_audit_r2 module,
   focused fixtures, separately committed immutable source config. New private
   phase_venue_acceptance/20261115-source-r2; old directories untouched.
7. **Order:** source fixtures → focused commit → deterministic source/config
   commit → bounded registration → ordinary primus-build --wait → matching
   offline codec/profile fixtures → original full audit → terminal settlement.
   Registration/worker are NOT_STARTED at source preparation.
8. **Tests:** generated default-R1 and explicit-R2 policy/profile/cost/mount/
   baseline fixtures; actual results appended after execution. A fixture PASS
   is not native Docker/kernel/original-source/coverage/release evidence.
9. **Exact unchanged envelope:** original prep14Nov18:18:47UTC/epoch1794680327,
   hard15Nov12UTC; full6h+60s required at worker admission. SAME12,000totalCPU/
   128GiBread+decode/128MiBtemp/256MiBALLoutput; worker2CPU/2GiB/no swap,
   networknone/read-onlyroot/dropALL/128PIDs; controller0.25CPU/512MiB.
   Old FULL reserves1080CPU/1536MiBread/32MiBout retained, plus360prep+180
   controller/768MiBread/16MiBout: floors1620CPU/2304MiBread/48MiBout. No
   refund for small observed use. Shared parent remains3CPU/8GiB; zero retry.
10. **Explicit new baseline, not old repin:** pin754bb1421bd7b48b7f0c3a67a688ad4db94cba66fd06659f6296485108cf7284
    is accepted19-dataset manifest with the same eight known OKX release index
    hashes. Canonical/old R1 registration remain untouched. Exact olddfdf→754
    diff is UNKNOWN: old preimage unavailable. Timestamp matches Binance daily
    maintenance, not a claimed complete diff or actor proof. Drift STOPs; no
    following latest. Original V06 input pins and H07/public wheels unchanged.
11. **Exit/recovery:** exact full original audit+actual clean terminal+all
    charged caps; still data_accepted=false/consumer_released=false. Any source,
    manifest, health, clock, profile, sidecar, cost, digest/locator failure
    preserves evidence and STOPs. No retry/clock extension or fake EOF.
12. **Handoff/cleanup:** record actual unit/CID/tests/receipt hashes/costs and
    unresolved pending/quarantine/lifecycle/grid coverage. Full V06 acceptance,
    reader benchmark and publication remain separate. S1/T1 DR3 failed and
    cannot be published; H07 fixed source is not installed; H10 commissioning
    and H09A still pending. No retained raw/DB/failed evidence cleanup.

Literal registration (only after exact committed source/config and fixtures):

```bash
PRIMUS_HMD_V06_AUDIT_R2_20261115_APPROVED=approved /usr/bin/python3 -I -B -c 'import os,resource,signal,sys; os.sched_setaffinity(0,{min(os.sched_getaffinity(0))}); resource.setrlimit(resource.RLIMIT_AS,(536870912,536870912)); resource.setrlimit(resource.RLIMIT_CPU,(355,360)); signal.alarm(120); sys.path.insert(0,"/srv/primus/src/historical-market-data"); from tools.okx_overnight.v06_audit_r2 import register; register()'
```

## Actual preparation verification

170 generated stdlib/source/SQLite fixtures PASS/0skip on existing Python3.12.13
with site/native codecs disabled:1.533822wall/0.941454CPU seconds,34044KiB RSS;
one CPU affinity/512MiBAS/30CPU/45wall, socket connects denied. Initial host
Python3.10 attempt had40 sqlite.setlimit errors plus one assertion-type error;
the assertion was corrected, and the original required Python3.12 was used.
No original DB/payload or worker was accessed by either fixture run; no source
gate was weakened for Python3.10. Actual matching-codec tests remain NOT_RUN.

Deterministic candidate closure130members/487984ZIP bytes; only the three
new/edited V06 source/test members differ from committed HEAD at preparation.
Actual current baseline schema/status19datasets/eight OKX index pins PASS.
No claim of exact old-manifest diff. All previous costs/reserves remain charged.

## Committed-source configuration

Source commit e0dc2953a6ba81731c5ce2f0e4956a3983a283e4 pins all130members;
ZIP487984bytes SHA2569f41e759269ea100bcc786e9e5b2cdfe97299b886ccf55d454ab2f3866a550c2.
The separate configs/okx_v06_source_audit_r2_20261115.json records source,
old-failure journal, prior-cost floor, exact new baseline and unchanged clock/
caps. No registration/worker at this config preparation. Source/config must
remain byte-identical to committed Git objects before actual registration.

## Actual registration and first native tests

Config commit5c1c99f preceded the sole successful registration at
15Nov03:09:50.188996UTC. Original ordinary-slot command completed exit0;
actual controller unit primus-hmd-okx-v06-source-audit-20261115-r2.service
active/running/MainPID2010740. Worker exactCID
95d807847a42d4ce13f338b7c9731a19f4b4c7baba5ff9f8ca27e3dfae70b39d
actually started03:09:53.073778UTC, running/noOOM/restart0,2CPU/2147483648B/
networknone; controller and in-worker kernel profile acknowledgment retained.
The one actual audit worker start is now CONSUMED: never restart/retry it.

174 matching-image fixtures PASS/0skip/0errors/0failures,5.201972wall/
1.644775CPU seconds/121296KiB RSS, Arrow20.0.0/DuckDB1.5.5. These are actual
image fixture results, NOT completed original-store acceptance or consumer
Arrow24/native-user qualification. Original hash/page/current/grid work began
only after profile and fixture gates; original data stays read-only.

| Receipt | SHA256 |
| --- | --- |
| control/registration.json |282fceb4d6fb48171d8432670d21fcdee7c5ae4fa1149c3ee2290cb95752fc07|
| control/worker-registration.json |14345307e1858450aa407d1c69b2c32e966f71b7d8f6eb5eb5f8e84f62aaded4|
| out/tests.json |823ca99b0c3b1e884191af3c9cb4e66870f948097821fbf803143a1c499f4376|

First03:11:45UTC progress:1692.2416chargedCPU seconds including1620full
prior/prep/controller reserves,20212448770chargedreadB,122836KiB measured
RSS,16KiB output/temp0. This is live progress, not final resource settlement
or a guarantee that the remaining audit fits. Hard deadline still12UTC, worker
wall at most6hours from actual start. Keep controller/worker running normally.
Old R1 registration97c7bb9b…/ZIPd9d92b79… and canonical754bb142… rehashed
unchanged after launch. No source/manifest/user environment/GET/cleanup change.

## Actual source-audit closeout —15Nov05:38UTC

- Actual worker95d807847a42... exit0 at05:37:30.101854366UTC, noOOM/restart0;
  actual controller inactive/MainPID0. Completion accounting settled, failure
  null;174matching fixtures PASS/zero skips and ALL116,131pages audited.
- Result SHA `1005640e2458f145ca1581b8a33c1cb9d2da95836444ec52145aeb3c296cec10`;
  completion SHA `249f324d143a687ebb6601bb8d3d6a8ae1bf189947c58591243cd5b846daba00`.
  Final charged9,649.124083CPU-seconds/49,171,486,501readB/148,709,376outputB,
  temp0; measured process peak122,836KiB. Original12,000CPU and other caps fit.
- Original committed journals:34,593,470minute rows/115,811pages and28,778
  native metrics rows/320pages. All committed current events reconcile;
  revision tables empty. This proves source/current consistency, NOT complete
  source history or reader/canonical acceptance.
-1,179of1,553planned task windows initialized;374uninitialized are NOT EOF.
  Minute journal retains3pending rows;6delivery lifecycle IDs remain unqualified.
  Requested-grid accounting reports15,653,929missing minute points and22metrics
  points, BEFORE listing/expiry/source-availability disposition. Do not call
  all missing requested points corruption or valid pre-listing emptiness.
- No compact/materialize/reader benchmark/publication was performed; original
  runtime writes/GET/raw_deleted0, source_history_complete/data_accepted/
  consumer_released all false. Next V06 gate is lifecycle/coverage disposition,
  pending resolution and independent canonical/reader acceptance; no automatic
  capture4 or broad quarantine removal. Published manifest754bb142... unchanged.
