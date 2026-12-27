# F4 exact SQLite witness comparison — source preparation

Owner approved the proposed guard optimization and fresh qualification with
“Duyệt hết nhé”, after the finite resource-stop report at commit e4c2e9f.
This records implementation and light diagnostics, not a financial increase,
native qualification, runtime admission or permission to reuse a failed run.

## Change and unchanged safety semantics

The immutable-witness guard now compiles already authenticated body/hash
bytes into a bounded SQLite comparison statement. Every invocation reads
EVERY current witness row and compares exact BLOB bytes inside SQLite;
it returns only ordinal/match flags instead of copying proof text to Python.
Hex literals avoid SQL quoting and text collation differences. Initial full
hash/authority validation, revalidation every15s, post-validation reread,
one-row cardinality, duplicate detection, text types,64KiB body bound,
sixteen-table query fence and per-connection bounded cache remain unchanged.
An external valid rehash is still a change, never a new accepted pin.

No caching or thinning of mutable financial/shared meta, pending/state,
STOP/overrun, clock, ACK, lease, cgroup/OOM, read/output/growth or host pins
was introduced. The inherited240CPU-s worker_old phase is NOT increased.
No collector, Parquet/schema, reader endpoint or consumer environment change.

All old frozen ZIP/config/result/STOP files are preserved. The working-tree
source is a new candidate only; native134/135 qualify the PREVIOUS source,
not this change. No new runtime activation/native/container/GET/CAS/updater.

## Regression and diagnostic outcomes

150stdlib/generated-SQLite tests PASS0skip using
`/home/bobby/pool_alpha/.venv-hmd-reader/bin/python -B -m unittest`
with these nine selectors:

- tests.test_okx_f4_witness_snapshot
- tests.test_okx_f4binding_continuation
- tests.test_okx_f4cpuclock_repair
- tests.test_okx_f4cpuclock
- tests.test_okx_f4cpu
- tests.test_okx_f4_guard_path
- tests.test_okx_f4_guard_cost
- tests.test_okx_f4r_recovery
- tests.test_okx_f4_whole_union

Six new fixtures cover payload-free return values, Unicode/escaped NUL/
quotes/NOCASE, oversized/duplicate rows, mutation during full revalidation,
same-connection cache immutability and external commit/rollback. Every
retained test remains. No skips or fixture relaxation was used.

An initial system-Python149-test diagnostic had two existing SQLite
error-attribute incompatibilities; it is NOT a PASS. A new external-commit
fixture initially left its generated source transaction open before backup.
Only that own test PID1355511 was stopped with SIGTERM after SIGINT could
not interrupt SQLite backup; original/runtime ledgers were never opened by
that test. Commit the generated fixture transaction before backup. The
corrected project-Python suite passed all150tests in2.171s with a30s timeout.
Its exact orphan0-byte fixture.sqlite and empty private temporary directory
were removed after owner/contents/no-open-reference checks. No market raw,
checkpoint, evidence or container was removed.

## Actual bounded A/B, not full-density qualification

Python3.12.13/SQLite3.53.1; original financial DB mode=ro then RAM backup.
All115reservation rows retain SHA256
`8713c7ae50f2bb9184c89ec29b080d6cae4b49e64c07ce0c19a420aca5ca2e15`.
Baseline is the exact previous committed snapshot module, not an injected
green guard. ABBA arms execute the actual financial `_meta` with both
authenticated witness groups,2,000calls/arm, separate initial authentication.

| Arm | Calls | CPU seconds | Wall seconds |
| --- | ---: | ---: | ---: |
| Baseline | 2,000 | 0.464256549 | 0.472145233 |
| Candidate | 2,000 | 0.297481988 | 0.302119085 |
| Candidate | 2,000 | 0.279245853 | 0.281191968 |
| Baseline | 2,000 | 0.443695439 | 0.451228287 |

Combined CPU0.907951988→0.576727841s:36.480359% reduction for THIS metadata
path. An earlier sandbox diagnostic measured37.413%; do not substitute that
for the project-Python result. No original write or provider request. Neither
figure is a whole-guard/pipeline speedup, proof of fitting240CPU-s, native
qualification or grounds for reducing the complete remaining price.

## Next gate and accounting

Keep previous FULL failed finite630CPU-s/16GiBread/376MiBout and every old
cost/UNKNOWN/reservation/source/STOP. The whole successor needs new source
qualification; it cannot borrow134/135 receipts or remove the failed intent.
Cost the ENTIRE remaining offline sequence, including prep/tests/freeze,
both new native profiles, finite+ongoing matching and original unused CREATE,
before registration. Existing scope approval does not silently add numerical
quota, starts or a RAM window. Fixed clocks, market limits and all exclusions
remain until an explicit numerical successor card is approved. F4 is OPEN.
