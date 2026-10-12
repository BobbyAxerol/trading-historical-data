# Non-Deribit data-health maintenance — 2026-10-12

Owner approved remediation after the October 12 read-only audit. This is not
a new Deribit batch, a broader source universe, or an authorization to delete
canonical/provider inputs. Runtime root: `/srv/primus/historical-market-data`.

## Scope and policy

| Job | Change | Evidence |
| --- | --- | --- |
| Monitor | Current active-heartbeat filtering; inactive DNSE probe cannot block live services | `state/monitoring/discord_monitor.json` |
| BTC metrics | Replace only timestamps with missing OI using native Vision rows; bounded REST fallback if a recent archive is unavailable | `state/maintenance/btc_oi.json` |
| VN30 1m | Raw archive through its last timestamp; VNDIRECT strictly after that cutoff | `state/maintenance/vn30_stitch.json` |
| Binance daily | Incremental five-feature refresh using the established crypto-perpetual universe policy, strict source/continuity audit | `state/maintenance/binance_daily.json` |
| VN daily | Resume configured equities from on-disk coverage, preserve explicit source-no-data outcomes, rebuild five-feature matrix | `state/maintenance/vn_daily.json` |

Existing archives, source gaps and quality flags are preserved. No synthetic
OHLCV/OI, forward-fill, adjusted-price substitution, or old-server access.
Deribit raw, candidate tape, dimension and reader contracts are unchanged.

## Reviewed runtime

One shared image: `primus-historical-market-data:maintenance-20261012`.
Build with `docker/Dockerfile.maintenance` after verifying its local base image
ID matches the comment in that file. The ordinary collector build is blocked
by `vnai==2.5.6` no longer being available from the registry. This maintenance
image deliberately reuses the functioning provider dependency layer:
`vnstock 4.0.5`, `vnai 2.5.6`, `pandas 2.2.3`, `pyarrow 20.0.0`, `duckdb 1.5.5`.
It does **not** claim to be a fresh install of `requirements-collector.lock`.
The reader wheel keeps its own pinned pandas/Arrow/DuckDB dependencies.

Only the exact named runner is admitted; no bare Compose `up`:

```bash
cd /home/bobby/historical_market_data
tools/run_data_health_maintenance.sh b0-discord-monitor
tools/run_data_health_maintenance.sh maintenance-btc-oi
tools/run_data_health_maintenance.sh binance-futures-metrics-5m
tools/run_data_health_maintenance.sh maintenance-vn30-stitch
tools/run_data_health_maintenance.sh maintenance-binance-daily
tools/run_data_health_maintenance.sh maintenance-vn-daily
```

These commands are **not** an unattended sequence: wait for each one-shot to
exit zero with `state/maintenance/JOB.json: status=pass` before starting another.
Stop the old BTC metrics writer before an OI repair. The runner checks current
monitor health, accepts only literal jobs, and blocks concurrent one-shots.
Collectors also serialize heavy cycles with a shared flock. Each initial pass
may then enable its exact live counterpart:

```bash
tools/run_data_health_maintenance.sh maintenance-vn30-stitch-live
tools/run_data_health_maintenance.sh maintenance-binance-daily-live
tools/run_data_health_maintenance.sh maintenance-vn-daily-live
```

Live registration preserves the existing active-heartbeat list. Confirm a fresh
monitor cycle and record monitoring evidence after registration. VN30 checks
both its minute provider heartbeat and the materializer's heartbeat: a healthy
materializer cannot hide a stopped VNDIRECT source. VN30 checks
input size/mtime each minute and rewrites only changed monthly partitions.
Daily schedules use Asia/Ho_Chi_Minh: Binance 08:10, configured VN equities
16:35. VN requests today's daily candle only after 16:00; before close its
effective end is yesterday. VN source rate limit remains 15 calls/minute.
One-shot limits are 1 CPU/1536 MiB; VN30 live is 0.5 CPU/512 MiB.

## Reader contract

Reader `0.1.0rc6` keeps all public imports, method signatures, default seven
OHLCV columns and `hmd-loader-v1` unchanged. Only VN continuous file selection
changes: prefer accepted `symbol=VN30F1M/version=v1` materialization; use the
existing source-specific path if no materialization exists. Never discover
both paths together, which would double count volume.

```python
from data_loader import VnDerivativesContinuous1m
vn30 = (
    VnDerivativesContinuous1m()
    .load_resampled("VN30F1M", timeframe="5m", check_val=True)
    .sort_values("time")
    .rename(columns={"time": "datetime"})
    .set_index("datetime")
)
```

`VnFutures1m` intentionally remains the separate raw historical archive.
`columns="full"` exposes original source labels and quality flags in the
continuous materialization. Vietnam times are local-naive. The stitch is an
alias bridge, **not** an adjusted or contract-roll reconstructed series.
Install rc6 in the actual notebook environment and its uv lock; restart the
kernel to discard modules imported from an older wheel.

## Validation and observability

- BTC repair: timestamp-exact patches only, unchanged keys/row count, no
  unresolved OI before acceptance; historical sparse ratio fields stay null.
- VN30: full per-month OHLCV validation after atomic Parquet write; duplicate
  keys rejected; raw archive values take priority; restart skips unchanged files.
- Matrices: five identical axes, no duplicate dates, finite nonnegative observed
  values, valid OHLC bounds. Prelisting/provider no-data cells remain unavailable.
- Production logs are rotating files under `logs/maintenance_JOB.log`; progress
  heartbeats are under `state/heartbeats/maintenance_JOB.json`; VN restart
  checkpoint is `state/maintenance/vn_daily_progress.json`.
- Only affected non-Deribit manifest source references/audit hash are updated.
  A different global manifest hash after that update does not imply Deribit
  data changed; compare its dataset contracts and immutable inventories.

## Execution record

- Final combined focused maintenance/source/reader/monitor/entry-point,
  packaging, manifest, preflight and matrix suite: **86 tests passed** in
  3.543 seconds. Shell syntax, Compose `config -q` and diff checks passed.
- The same 86 tests also passed inside the final image, with no network and
  isolated temporary runtime roots, in 3.791 seconds. All 58 installed
  collector dependencies match the unchanged collector lock. A separate clean
  reader environment installed eight hash-locked dependencies plus rc6 and
  successfully read 2018 VN30 data; it did not use the source checkout.
- Monitor redeployed and reports `pass_with_accepted_waivers`, no blocked checks.
- BTC native archive recovery: 238/238 missing-OI rows repaired, no unresolved
  timestamps or request failures, structural audit
  `pass_with_documented_source_gaps`; one-shot exited zero.
- VN30 initial stitch exited zero: 106 monthly parts, 529,337 rows, from
  `2018-01-02 09:00` through `2026-10-12 14:25` local. The minute maintainer is
  running and changes only the current monthly partition.
- Final accepted VN30 coverage is **529,342 rows**, through October 12
  **14:45 local**, in the same 106 monthly parts. The current full 5m consumer
  read returns **110,720 rows**, beginning in 2018, with no duplicate keys.
- VN30 source overlap (August 2026): 2,892 common minute bars, median
  raw/provider close ratio `1.0`, 98.1328% identical close, p95 absolute close
  difference `0.0`; ratio range `0.999536..1.000579`. No scale adjustment was
  required or performed. Last raw close was `1874.0` at August 18 14:45;
  next native-tail close was `1876.6` at August 19 09:00. Small native-source
  differences are preserved under the documented raw-priority cutoff.
- Binance daily exited zero: five features, 2,476 UTC days x 406 symbols,
  `2020-01-01` through closed day `2026-10-11`; strict source/continuity audit
  passed. The existing monthly ranking policy selected top 400 plus six
  retained eligible columns; no new asset family was introduced.
- Reader rc6 built from source commit `622fd04`, SHA-256
  `8ac277cbcb61d065d5b2527d29436614dbbc58b425747a2434cab3510ca6af2e`.
  Bobby's `.venv` and shared `.venv-hmd-reader` were upgraded, with successful
  reads as both Bobby and Thanhvuong. The full 5m read yielded 110,719 rows,
  started in 2018 and had zero duplicate timestamps. DuckDB/pandas results
  were identical across the raw/provider boundary (196 aggregate rows).
- Pool Alpha project/uv lock now pin rc6. Only the reader was installed with
  `uv pip install --no-deps`: dry-run full sync would downgrade/remove existing
  user-installed research packages, so no unrelated dependency was changed.
- A transient five-retry/rate-limit event was observed at `07:30:55 UTC`.
  The daily matrix subsequently passed and all live heartbeats were healthy;
  new starts remain gated until the configured ten-minute event window expires
  naturally. The event was not cleared or suppressed.
- VN daily initial refresh completed: 398 configured symbols resolved,
  395 with native data, CBB/KDF/DXR explicitly confirmed source-no-data;
  zero fetch errors. Exhaustive raw audit: 974,707 rows / 4,102 yearly parts,
  `2016-01-04` onward, zero duplicate/time/numeric/OHLC/negative/source errors.
  Five-feature matrix: **2,689 dates x 396 columns**, through **2026-10-09**,
  including the VN30F1M auxiliary column. Both audits passed.
- VN timestamp freshness is deliberately not overstated: 360 data-bearing
  equities reach October 9; 35 have older provider timestamps (table below).
  Every symbol was queried through October 11. Do not infer a specific halt
  or delisting reason from this audit or fabricate candles for missing dates.
- Source commit `2b47279` reduces VN audit GC from every tiny yearly page to
  once per bounded symbol, with per-symbol audit heartbeats. Fetch checkpoint
  preserved all 398 completed outcomes. The final offline
  audit/universe/matrix cycle started `08:15:22 UTC`, exited zero at
  `08:17:33 UTC` (131.6 seconds), and made no new source fetch. No OOM.
- The five maintenance-related resident services are enabled: monitor,
  BTC metrics, VN30 materializer, Binance daily scheduler, configured VN daily
  scheduler. They use the same final image ID
  `sha256:2dad212f89ed65cb5f87e9120391841ae552f0d480c76cffae16519c43da5c55`.
  VN daily starts at 16:35 local (normal ~27-minute source-limited fetch plus
  ~2-minute audit/matrix); Binance starts at 08:10 local. Original FPT-only
  service remains unchanged; partition/manifest locks prevent duplicate rows.
- Final live monitoring reports `pass_with_accepted_waivers`, no blocked
  checks. Existing non-Deribit tails remain running; no Deribit writer ran.
- Read-only frozen Deribit recheck: all four reader contracts accepted; raw
  22,720,096 rows / 3,539 parts, candidate 46,007,419 / 3,562, dimension
  120,216 / one part, exactly matching immutable release inventory and schema.
  Cache lifecycle was dry-run only, with no deletion.
- Final strict `collectors.production_preflight status --strict --json`
  exited zero: **pass_with_accepted_waivers**, no blocked checks. Legacy build
  metadata had omitted Docker versions and used artifact/configuration field
  shapes incompatible with the B0 checker. The exact offline helper
  `tools/reconcile_data_health_release_metadata.py` reconciled those fields
  against the verified current wheel, locks and image. Original metadata is
  retained in `state/maintenance/pre_metadata_reconciliation_2026-10-12.json`;
  result evidence is `state/maintenance/metadata_reconciliation_2026-10-12.json`.
  All 11 dataset entries, including all four Deribit contracts, were identical
  before/after. No canonical data or frozen release evidence was altered.
  The build scope explicitly records dependency-layer reuse, not a fresh
  registry reinstall. Both Bobby and Thanhvuong/shared-reader reads passed
  again after the atomic manifest update; Thanhvuong remains read-only.
- Accepted machine-readable handoff:
  `state/maintenance/acceptance_2026-10-12.json`. Four successful maintenance
  one-shot containers were removed; their logs, state and all source/canonical
  data remain available. The exact runner recreates those containers if needed.
  One final maintenance image tag remains; no other project's images, services
  or user-owned worktree changes were cleaned up.

### VN older native-provider coverage (requested end 2026-10-11)

| Latest native date | Symbols |
| --- | --- |
| 2026-10-08 | SFI, DXV, HAP, VAF, VNA, VLA, VGG, KTS, DBT, GTA |
| 2026-10-07 | OPC, HNA, TMS, PMC, CSI, BTT |
| 2026-10-06 | PRT |
| 2026-10-05 | VDL |
| 2026-10-02 | AME, MLS, BNA, AIC |
| 2026-09-30 | CLW, S4A |
| 2026-09-29 | COM |
| 2026-09-25 | SCD |
| 2026-09-23 | TIX |
| 2026-06-19 | LTG |
| 2026-01-28 | VOC |
| 2025-10-08 | BCG |
| 2024-09-25 | ITA |
| 2024-09-13 | TNA |
| 2024-07-25 | SJF |
| 2024-07-17 | CAV |
| 2022-08-11 | ROS |

Historical availability is preserved, not labelled an operational fetch failure.
No endpoint signature or schema was changed; restart the notebook kernel for
the newly installed reader. Thanhvuong's personal environment was not modified;
the shared reader is upgraded and the rc6 wheel/personal-upgrade command is
documented in Pool Alpha `READER_ARTIFACT.md`.
