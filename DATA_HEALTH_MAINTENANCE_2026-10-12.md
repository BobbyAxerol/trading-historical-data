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

- Focused maintenance/source/reader/monitor tests: 48 passed.
- Entry-point, packaging, manifest, preflight and Binance matrix tests: 37 passed.
- Monitor redeployed and reports `pass_with_accepted_waivers`, no blocked checks.
- BTC native archive recovery: 238/238 missing-OI rows repaired, no unresolved
  timestamps or request failures, structural audit
  `pass_with_documented_source_gaps`; one-shot exited zero.
- Remaining initial refreshes and rc6 deployment: in progress; append measured
  results below before declaring completion.
