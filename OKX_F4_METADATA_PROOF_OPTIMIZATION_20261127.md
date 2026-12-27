# F4 — source-only metadata/guard optimization, 27Nov2026

Status: **SOURCE VERIFIED; FULL-DENSITY MATCHING NOT RERUN; F4 OPEN**.
Owner requested continuation after the retained disk-readmission finite STOP.
This work fixes source and exercises generated data only. It grants no new
container start, reservation, market request, manifest change or updater.

## Actual failure being addressed

The [previous execution](OKX_F4_DISK_STOP_READMISSION_EXECUTION_20261127.md)
passed both native profiles (1,760 tests each) and the complete physical SHA
scan of 9,752 referenced files. Its `worker_old` phase then reached
240.053775 CPU-s against the unchanged 240 CPU-s limit. The last completed
union mark was `copy_parts_and_series`: it stopped INSIDE event copying,
not after completing `copy_all_events`. No output is accepted by this report.

The measured quick guard cost was 136.013760 CPU-s/101,125 calls, including
62.673272 CPU-s of nested ledger-meta work. Nested costs are not added twice.

## Source changes

1. `f4_witness_snapshot.py`: replace sorted UNION flags with independent,
   bounded LIMIT2 cardinality/byte comparisons combined by bitwise `&`.
   No short-circuit: every table is read even if an earlier witness differs.
   A missing row and a duplicated row cannot cancel in a global count.
   Keep the original <=16-table fence, separate parent/additive groups,
   exact binary type/body/hash checks, no-repin and full 15-second validator.
2. `f_finish_budget.py`: remove only the duplicate successful authority-table
   existence SELECT in the SAME invocation. Presence and complete live-row
   checks still execute on every call; disappearance/errors never fall back
   to a green or newly adopted authority.
3. `f_finish_f4_liquidity_union.py`: use the already allowed 256-row batch
   instead of 128. Keep all per-batch guards, 10,000-VM progress handlers,
   output bounds, old IDs/paths, precision/revisions, both rebuilt indexes,
   complete final reconciliation, integrity check, hash and fsync.
4. Avoid re-deriving an identical input-index metadata summary between the
   allocator and union. At most four immutable scalar summaries, keyed by
   exact index SHA/bytes, descriptor SHA, cardinality limits and live validator
   inputs. **Every use first opens/checks the physical FD, rehashes the ENTIRE
   index, charges the same hash bytes, checks sidecars and inode/mtime/ctime,
   and runs live guards.** Failed hash/schema/guard never produces a proof.
   Cache no rows, payloads, DB handles, STOP, ACK, lease, quota or admission.
   The newly built output still gets its complete uncached metadata audit.

These are backend-only changes. No consumer endpoint/schema, canonical
Parquet, manifest, installed reader or user environment was changed.

## Regression

Final commands, Bobby/Python3.12.13, stdlib/generated SQLite only:

```bash
cd /srv/primus/src/historical-market-data
/home/bobby/pool_alpha/.venv-hmd-reader/bin/python -B -m unittest \
  tests.test_okx_f4_witness_snapshot tests.test_okx_f4exact \
  tests.test_okx_f4disk tests.test_okx_f4cpuclock_repair \
  tests.test_okx_f4binding_continuation tests.test_okx_f4cache_authority \
  tests.test_okx_f4cache_prefreeze tests.test_okx_f4_guard_path \
  tests.test_okx_f4_guard_cost tests.test_okx_finish_f4_liquidity_union \
  tests.test_okx_finish_f_budget tests.test_okx_overnight_n04_budget \
  tests.test_okx_f4_production18_phase
# Final: 237 tests, 7.712s, PASS; zero skips.
```

Ten additional test IDs, no old IDs removed. Tests exercise byte/type/case
changes, duplicate/missing rows, external commits/rollback, changed policies,
post-validation STOP, inode replacement after cached success, changed bounds,
invalid rehash, dangling sidecars, full-field output equivalence, no mutable
dictionary alias even INSIDE the context and no proof on a failed exit,
and bounded proof storage. Original 240 CPU-s/6GiB source
phase and strict clock/resource/ACK behavior remain unchanged.

Development evidence: an earlier 190-test command had one NEW fixture assertion
expecting the later byte-size error instead of the earlier fail-closed
`F4_LIQUIDITY_EXACT_INPUT_PINS`. Corrected the assertion, not the production
gate. Earlier benchmark draft used the fixture's 2-row batch for the repeated
metadata measurement; the final measurement below explicitly uses 256. Do not
use that draft's larger speedup. These were source tests, not native starts.

## Bounded measurement (generated fixtures, NOT full-data FIT)

Run under the ordinary shared launcher, no sudo prefix:

```bash
/usr/local/bin/primus-build -- /usr/bin/timeout 90 \
  /home/bobby/pool_alpha/.venv-hmd-reader/bin/python -B \
  -m tools.okx_overnight.f4_guard_microbench_20261127
```

The script enforces 45 CPU-s/512MiB, uses temporary generated SQLite only,
and pins baseline commit `b9c31140b781dc7bf5966297cbfeb52d6b1ef975` and
module SHA `943d091624f9a76b5e4597220d0ada653b8af7a9c867358a6b0dd36f4609b29f`.
Shared launcher was acquired normally. An initial sandbox-only launcher check
failed due to sudo/no-new-privileges before any command; the actual measurement
used the normal launcher as Bobby outside that sandbox, not a slot bypass.

Final ABBA measurements (sum/mean of two samples, not a production estimate):

| Work | Retained/cold | Optimized | Meaning |
| --- | ---: | ---: | --- |
| SQL, 6,000 groups of 16+2+1 generated witnesses | 0.531500 CPU-s | 0.383737 CPU-s | 27.80% lower CPU; same 18,000 statements per variant |
| SQL query-plan temporary sort nodes | 19 | 0 | Every witness still read on each call |
| Full 8,193-event union batch work | 513 guard calls | 353 guard calls | 31.19% fewer batch-related calls, progress/guard code unchanged |
| Same union, mean CPU | 0.136921 CPU-s | 0.122734 CPU-s | 10.36% lower on this small no-op-guard fixture only |
| Repeated input metadata derivation, batch256 | 0.028640 CPU-s | 0.003294 CPU-s | 88.50% lower for this repeated step, after FULL index rehash |
| Repeated derivation rchar/sample | 1,433,822B | 721,118B | Full hash still charged/read; redundant SQL traversal avoided |

Each union produced 684,032B. ALL tables/fields/IDs/revisions are identical;
logical-output SHA256
`0d2c31317299481dc8e7127b081cc36714369c6b8ebdbb99e628cb0775f5e250`.
Both input files retained exact SHA. Peak process RSS34,680KiB. No original
ledger, real market payload, GET, container or runtime write in the benchmark.
Timing is subject to shared-host variation. Do not multiply these percentages
into a claimed whole-pipeline FIT or skip either fresh installed native profile.

## Read-only runtime reconciliation before local commit

Actual138 and139 remain exited0/noOOM/restart0. Finite matching remains
exited1/noOOM/restart0. No live source hotpatch or successor was started.
117 financial rows/8pending, ALL-row SHA256
`96877306806d99e7c2b5d7517e17675c4077da974186670f3c488e967bd57575`.
The116 older rows retain
`0cbde3cde09a08ee1c92013490454b6df69cef67ce0b77ac3a63d957140c8faf`.
Read manifest remains
`f551982ef7310a036267cab10b85268dcae21605bef979373d7c8698bc3c908b`.
Root STOP remains
`7ca24ccf62bfff0d97f4746326c79f615b1b05c5e8d620af7f6f75076066a3f4`;
failed finite result remains
`6ead12639c812c91c457a511fe3358c18324a2ef0eb16a111410f37a237b1784`.

## Next allowed gate

Source tests/measurements are complete. A fresh explicitly priced qualification
successor is needed for changed source: separate frozen pins -> installed
2GiB/1GiB tests -> actual full finite/ongoing matching -> whole financial,
calendar and lifetime FIT. Only PASS may reach original unused commissioning,
publication/user checks and natural updater observations under their existing
authority. The consumed readmission card does NOT authorize another retry.
No new runtime approval or completed F4 is asserted here.
