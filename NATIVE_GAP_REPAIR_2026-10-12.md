# Native gap repair — October 12, 2026

Owner scope: repair the remaining non-spot availability issues. **BTC Spot and
Deribit are excluded**. No historical input deletion, old-VPS import, adjusted
price substitution, synthetic candles, forward-filled metrics or retrospective
REST depth snapshots are allowed.

## Measured baseline

Counts were computed from canonical Parquet, rather than stale August reports.
These are gaps **between stored timestamps**, not expected-tail latency.

| Scope | Gap intervals | Missing native buckets |
| --- | --- | --- |
| BTC metrics 5m | 160 | 638 |
| ETH metrics 5m | 14 | 146 |
| BTC orderbook 1h | 17 | 269 |
| BTCUSDT_260925 orderbook 1h | 3 | 34 |
| BTCUSDT_261225 orderbook 1h | 3 | 34 |

Both metrics have zero missing OI/OI-value cells. Historical nullable ratio
fields are part of the repair scope, but require a native value at the exact
timestamp. Do not replace them with zero or copy BTC values to ETH.

VN equity scope is the 35 older-source symbols and CBB/KDF/DXR from the
accepted maintenance report. This is not a new universe. VN30 has three
whole missing positive-volume trading days in the accepted raw archive:
2024-03-05, 2024-03-11, 2024-03-14. Conservative minute-grid candidate counts
are separate from confirmed lost data: no trade in a minute can be legitimate.

## Exact operator gates

Use one reviewed maintenance image tag, with its existing pinned dependency
layer. Run the literal services sequentially, never a bare Compose `up`:

```bash
cd /home/bobby/historical_market_data
tools/run_data_health_maintenance.sh maintenance-native-gap-binance
# Wait for exit zero and inspect its report before starting the next one.
tools/run_data_health_maintenance.sh maintenance-native-gap-vn-coverage
tools/run_data_health_maintenance.sh maintenance-native-gap-vn30-audit
```

Each module checks a separate literal approval. The runner gates fresh monitor
health and prevents simultaneous maintenance one-shots. All jobs share the
existing heavy-cycle flock with daily refreshes. A container may be started but
waiting for that lock: let an in-progress daily cycle finish; do not kill it.
Logs/heartbeats use `native_gap_JOB`; proof/report JSONs use
`state/maintenance/native_gap_JOB*.json`. At most one CPU/1536 MiB per job;
DuckDB projects needed columns and is bounded to two threads/512 MiB.

## Native recovery policy

- Binance: request only affected closed-day metrics/bookDepth archives, at
  most 800 per symbol. Record exact URL, HTTP status, response checksum and
  recovery counts. Request/parse failures are not confirmed no-data. Durable
  per-archive proofs allow safe resume. Preserve every existing valid metric
  cell; only fill same-timestamp null cells or insert missing native rows.
  Orderbook only inserts absent hours and preserves REST BBO fields. Native
  bookDepth cannot recover historical best bid/ask that it never supplied.
- The prior orderbook collector skipped a whole date if it had **any** row.
  It now requires all 24 unique hourly buckets before skipping that archive,
  and only appends missing hours. An upstream incomplete archive is still
  incomplete; this predicate does not invent its absent samples.
- VN equity: KBS is queried through the installed, pinned vnstock adapter,
  which expresses equity OHLC in thousands of VND. No provider upgrade.
  Existing VCI rows remain authoritative. With existing data, require at
  least three overlap bars and <=1% relative OHLC discrepancy before insert;
  reject incompatible raw/adjusted scales. Native no-data and operational
  errors remain separate. Approved fallback symbols are recorded in
  `state/maintenance/vn_daily_source_overrides.json` and used by the existing
  daily updater thereafter. Rebuild/audit the matrix after native inserts.
- VN30: observed positive-volume VNDIRECT daily bars define reference dates.
  Compare only conservative continuous-trading minute ranges 09:00–11:29 and
  13:00–14:29, local time. This does not assert auction/pre-open minutes or
  fabricate a full exchange calendar. Check at most 60 affected monthly
  VNDIRECT/DNSE windows, with overlap/price-scale proof. DNSE uses only existing
  protected runtime credentials, never printed. Auth/access failures remain
  access failures, not confirmed empty history. Missing native volume is not
  silently converted to zero.
- Valid VN30 fills are kept below
  `vn/futures/continuous/1m/_repair_inputs/symbol=VN30F1M/version=v1`.
  The materializer includes those inputs in its fingerprint and inserts them
  only where raw/provider bars are absent. Raw values win; original inputs are
  unchanged. Deploy the reviewed materializer before storing any repair input
  so future live refreshes cannot erase accepted fills.

Only affected non-Deribit source-report references are appended to the manifest.
Loader imports, endpoint signatures, schema and the rc6 reader remain unchanged.
Source gaps cannot be declared repaired unless new native rows/cells exist.

## Execution and acceptance

Bounded source recovery has completed; upstream/source-access limitations
remain explicitly open. Initial source tests: **59 passed** on the host
(3.547 s) and in the first repair image (4.323 s). The final checkpoint fix
passed 55 focused host tests (3.074 s), then **60 tests** including DNSE
regressions in the isolated final image (3.146 s).
Tests cover same-timestamp coalescing, idempotence, partial-day recovery,
HTTP/no-data distinction, scale mismatch rejection, native-fill persistence,
and absent DNSE volume. The initial host test was rerun with isolated runtime
roots after a test fixture attempted to log into the read-only checkout.
Never interpret `pass_with_source_*` as gap-free coverage.

### Binance native repair — completed at 17:13 on October 12 (Asia/Saigon)

The container exited zero, without OOM or request/parse errors. All **815**
affected native archive dates have durable proofs: 812 HTTP 200, three HTTP
404. Existing valid values/BBO are preserved. The accepted source report is
`state/maintenance/native_gap_binance.json`; per-archive URL/status/checksum
proofs are in `state/maintenance/native_gap_binance_progress.json`.

| Scope | Missing buckets before → after | Native recovery |
| --- | --- | --- |
| BTC metrics 5m | 638 → 634 | Four missing rows; 12 null ratio cells filled in three existing rows |
| ETH metrics 5m | 146 → 140 | Six missing rows |
| BTC orderbook 1h | 269 → 250 | 19 missing hourly rows |
| BTCUSDT_260925 orderbook 1h | 34 → 0 | 34 missing hourly rows |
| BTCUSDT_261225 orderbook 1h | 34 → 0 | 34 missing hourly rows |

Both metrics still have zero null OI/OI-value cells. BTC nullable ratios after
repair: 5,797 account long/short; 92,226 top-account long/short; 92,192
top-position long/short; 37,271 taker ratio cells. Remaining buckets/cells
have no valid same-timestamp value in the checked native source; they are not
claimed repaired. Status is `pass_with_verified_source_gaps`, not strict
continuity pass. The two quarterly orderbook scopes are internally gap-free
within their stored spans, not a claim of observations before listing/after
expiry.

### VN daily source verification — completed at 17:18 (Asia/Saigon)

All 38 targeted symbols were checked through the pinned KBS adapter:
33 returned the same available coverage; CBB/DXR/KDF/SJF returned confirmed
no-data for the requested window; AME returned two overlap bars, below the
three-bar write-acceptance threshold. AME's native latest date was October 2,
the same as stored coverage. No fallback bars or source approvals were added;
original VCI rows and SJF's older history remain intact. No HTTP/schema or
validation errors occurred.

The configured raw-equity audit passed. The five-feature matrix passed with
**2,690 dates × 396 columns**, January 4, 2016 through October 12, 2026.
Three configured equities (CBB/KDF/DXR) still lack source history; the matrix
has 395 available equities plus the VN30F1M auxiliary column. Source proof and
acceptance are in `state/maintenance/native_gap_vn_coverage.json`, status
`pass_with_source_availability_limits`.

The existing VN daily live updater is deployed from the reviewed maintenance
image. Proof-first KBS fallback support is ready, but no symbol was approved
by this run; VCI remains the actual primary source. Do not describe sparse,
delisted, suspended or source-unavailable symbols as repaired to October 12.

### VN30 native recovery and resume — completed at 17:24 (Asia/Saigon)

Checked 25 affected monthly VNDIRECT windows: 23 explicit `no_data`, two
successful responses. One valid missing minute in June 2026 was recovered
with five exactly matching overlap bars. The original 1,837 conservative
minute-grid candidates decreased to **1,836**. This number includes possible
legitimate no-trade minutes and must not be presented as 1,836 proven lost
trade records.

The three confirmed whole-day holes remain **2024-03-05, 2024-03-11,
2024-03-14** (720 conservative continuous-session slots). VNDIRECT returned
HTTP 200 with explicit `no_data` for March 2024. DNSE credentials were **not
present in the approved runtime environment**, so DNSE was not called. This
is an unresolved source-access prerequisite, not proof that DNSE has no
history. Configure credentials through the protected project runtime process,
never in chat/Git, before requesting another source attempt. No claim that
DNSE will supply 2018/2024 history is made without a live source proof.

The accepted materialized series now contains **529,343 rows / 106 monthly
parts**, January 2, 2018 09:00 through October 12, 2026 14:45 local time.
The recovered input is retained separately; original raw/provider inputs are
preserved. A second resume pass changed zero partitions and retained the
recovered minute. The live materializer also includes recovery inputs.
Import/schema/reader contract remain unchanged.

The checkpoint now distinguishes a checked VNDIRECT window from a checked
DNSE window: once approved DNSE credentials become available, prior proofs
with absent credentials, access errors or unconfirmed empty responses do not
suppress the DNSE attempt. Recovery totals survive resume. Source report:
`state/maintenance/native_gap_vn30_audit.json`, status
`pass_with_source_availability_limits`. There were no request/parse errors
and no OOM; absence of credentials remains recorded separately.

### Deployment and handoff

Only the existing `primus-historical-market-data:maintenance-20261012` tag was
used; its final image ID is
`sha256:0ff78fb37cd1373e7c28548b8e0cf64efaf0af6fcfc30a8b94443b1bc268d1aa`.
The verified dependency layer was reused, without a package/version change.
The VN daily updater and VN30 materializer were scoped-redeployed after
their running cycles ended. Other live tails remain running with unchanged
scope/schedules; BTC Spot and Deribit were not restarted or repaired.
Repair containers exited zero and their host logs, heartbeats, source proofs
and reports are retained. No canonical/legacy inputs were deleted.

Strict B0 status passes with the existing accepted waivers, not new waivers;
all 11 manifest contracts remain accepted and all four Deribit dataset
entries are unchanged against the retained pre-maintenance manifest. Reader
smokes pass for BTC/ETH metrics, both repaired quarterlies, VN daily and VN30
historical 5m reads. Remaining source holes/nullable fields are not hidden by
the structural and operational acceptance.
