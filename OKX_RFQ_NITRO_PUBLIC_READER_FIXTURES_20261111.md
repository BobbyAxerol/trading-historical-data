# Packet L — immutable public-reader fixtures, 11 November 2026

## Actual result, not a release certificate

Owner approved one isolated run of 28 offline fixtures while the normal shared
build slot remained occupied. Unit
`primus-hmd-liquidity-L-fixtures-once-20261111-v1.service` ran as Bobby inside
the existing `primus-build.slice` aggregate (3 CPU / 8 GiB), with its own
1 CPU / 1 GiB / no swap / 64 tasks / 120 second ceiling, private network,
private temporary directory, read-only system and no privilege escalation.
It neither acquired nor modified the other session's Git/build lock.

At **2026-11-11 13:00:38 UTC (20:00:38 Vietnam)** it exited successfully:
**28 tests PASS, zero skips, 1.892 seconds; 1.737 CPU seconds**. Thirteen
private-candidate fixtures plus fifteen new public-snapshot fixtures exercised
exact Decimal/schema/origin, native dataset separation, indexed half-open time
ranges, tied-event ordering, cursor/query binding, immutable snapshot behavior
during new capture, pending rows, hardlinks, source/index corruption, draft
manifest refusal, privacy and row/byte/path bounds.

Command inside the finite unit:

```bash
/home/bobby/pool_alpha/.venv/bin/python -B -m unittest -v \
  tests.liquidity_pilot.test_reader_candidate \
  tests.liquidity_pilot.test_public_snapshot
```

## Implemented candidate boundary

`collectors/okx/liquidity_pilot/public_snapshot.py` builds a NEW typed public
SQLite locator from a fixed private read transaction and same-volume qualified
Parquet hardlinks. It does not copy the private operator database. It audits
every selected row against the source revision and keeps file-origin metadata.
There is no network, ACL grant, manifest CAS, scheduler or updater in this builder.

`loaders/okx_liquidity.py` provides candidate `HistoricalRfqExecutions` and
`HistoricalNitroHistory` classes against an explicitly accepted public manifest,
immutable locator and bounded Arrow pages. No eager whole-history DataFrame,
private ledger, arbitrary SQL or implicit resampling is exposed. Candidate
classes are NOT yet exported from `data_loader` or installed in users' wheels.

## Remaining before packet L publication

The fixture run is consumed; it does not authorize further build-slot exceptions.
Real frozen-watermark inventory/index size, all selected payload readback,
actual memory/query measurements, truthful snapshot-specific source disposition,
nested provider-JSON privacy hardening, pinned wheel/exports and actual Linux
reader ACL/deny checks remain mandatory. An exact post-R prior manifest and
additive two-dataset diff must be recorded before publication. No RFQ/Nitro
consumer endpoint or permanent updater was published by this test run.

Existing finite RFQ/Nitro capture continues under its original ledger, quota and
deadlines. No raw, failed artifact, checkpoint, Parquet or source was removed.
See [packet L](OKX_RFQ_NITRO_RELEASE_PACKET_20261111.md) for the release contract.
