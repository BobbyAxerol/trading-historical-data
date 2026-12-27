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

## Read-only follow-up: audit metadata reconciled, pin still NOT adopted

- Canonical hash remains exactly `c11c2c061cb987a7d3d2c42e3f4f3018c7829eaf78241ebd0ead5d033f83174f`.
- Current audit JSON SHA256 matches the changed manifest field exactly:
  `916114013941393206ea5995fd93032d34e19208b9dce09b1b30f879d11aab27`.
  It reports PASS/errors=[], 2511 daily rows, 356 symbols, all five features,
  01 Jan 2020–15 Nov 2026; zero continuity gaps, incomplete OHLC or OHLC-bound
  errors. This is the retained report's assertion, not a fresh Parquet audit.
- Maintenance receipt reports PASS at 01:12:41 UTC; all five payload hashes,
  row/symbol counts and date bounds agree with that audit. Its JSON SHA256 is
  `edea959fbe81f0e339a005e9b69d0037d630af2e0d394a265f03502a8e1bf3b1`.
- Existing `data_health_maintenance.publish_references('binance_daily')`
  updates exactly `audit_sha256` and `updated_at` after the daily PASS. The
  source explains the observed change; it is not independent proof of which
  running image wrote the manifest. No other project or writer was changed.
- No Parquet/native imports, full payload scan, GET, config activation,
  manifest adoption/publication or worker start. Private evidence:
  `phase_f_finish/20261115-F-v1/direction-a-binance-audit-metadata-20261116.json`.
- Follow-up reserves/retains a further 100 CPU-s / 64 MiB read / 4 MiB output
  INSIDE F2. Total F debit is now 18400 CPU-s / 39795556352 read B /
  310378496 output B; no pending lease or starts. F2 prep 3300 + original
  whole pipeline 56600 = 59900 CPU-s, below its unchanged 60000 CPU-s cap.
- Necessary owner decision remains narrow: permit exact `c11c2c06…` as the
  new separately frozen read/CAS preimage, preserving original `754bb142…`,
  all old costs and every original source/native/user/release gate. No generic
  latest repin, original policy mutation, new quota or extended deadline.
