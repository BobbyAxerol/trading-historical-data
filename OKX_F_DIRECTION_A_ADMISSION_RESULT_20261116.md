# Direction A admission result — stopped before data start

Functional change committed `9122e94`; 40 generated stdlib regression tests
PASS, zero skips, CPU 0.456 s / peak RSS 34384 KiB. This is NOT matching
native qualification. No native/data worker, environment edit or CAS occurred.
Authority remains `OKX_F_DIRECTION_A_APPROVED_20261116.md`, unchanged.

Actual A1 failed terminal/controller and immutable failure/source receipts
authenticated successfully. Original 186-member A1 source unchanged.
Baseline comparison then correctly refused
`F_A_EXACT_INITIAL_BASELINE_NO_LATEST_OR_FAILED_A1_REPIN`.

Canonical manifest is now
`c11c2c061cb987a7d3d2c42e3f4f3018c7829eaf78241ebd0ead5d033f83174f`,
`updated_at=2026-11-16T01:12:41+00:00` (08:12:41 Vietnam).
Read-only field comparison found exactly one dataset-field change:
`binance_daily_matrix.audit_sha256` changed from
`05c4fbc0c0e2bf23309eb76390b137d7b92ac2d481cba5723914cb79013a4d83`
to `916114013941393206ea5995fd93032d34e19208b9dce09b1b30f879d11aab27`;
top-level `updated_at` also changed. All OKX dataset descriptors are equal.
This comparison is NOT validation of the new Binance audit or its origin.

The owner explicitly prohibited automatic pin changes. Therefore no new F2/
F3 successor config was created or activated, and no F2 data start consumed.
Do not roll back another writer's manifest or call this an OKX data error.

F4 source-only preparation was settled with its FULL original reservation;
it is not commissioning PASS. Direction-A F2 preparation retains its FULL
800 CPU-s / 256 MiB read / 16 MiB output debit. F total conservative debit:
18300 CPU-s / 39728447488 read B / 306184192 output B; GET 0, starts 0.

Next necessary authority: approve a separately frozen read/CAS baseline at
the EXACT observed `c11c2c06…` after validating the changed audit metadata.
Preserve both manifest versions and all old source/config/debits; no current/
latest lookup, runtime overwrite, quota renewal or deadline extension.
