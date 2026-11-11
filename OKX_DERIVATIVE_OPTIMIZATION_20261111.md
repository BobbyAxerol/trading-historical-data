# OKX derivative converter optimization —11Nov2026

At11:51Asia/Saigon: **OPTIMIZED_WORKER_RUNNING23/60 / R_WAIT_BATCH**.
The native ETH delivery/options month is NOT yet fully accepted or published.

## Scope and result

Owner approved clean-checkpoint optimization/resume and subsequently the exact
packetR manifest pin37e2dcbc...->a8c8ab8e... . This implements
[plan card](implementation_plan.md#okx-derivative-optimization-20261111) and
[detailed guide§42](<QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md#okx-derivative-optimization-20261111>).

SAME60 captured family/day inputs: ETH-USD futureschain and optionchain,
UTC05Oct–03Nov2026. Preserve22accepted files and all prior sources/grants/
failure receipts. No network fetch, new dates/symbols, image/wheel build/pull,
consumer-environment install, raw/partial deletion, Git operation or external
project change. Native explicit-ID/CONTRACTS endpoints and economic limitations
stay unchanged: options premiumETH, delivery priceUSD; no automatic ATM20%,
economic conversion, venue sequence guarantee or engine implementation claim.

## What changed

- Additive collectors/okx/derivative_fastpath.py, installed ONLY inside a
  freshly launched frozen-source worker. Original ZIP and module bytes remain.
- Decode JSON once per message, bounded65536-entry exact numeric cache;
  duplicate fields, schema/action/identity, decimal precision/overflow and
  native shape checks remain fail-closed.
- Empty updates use an equivalent book-audit path preserving metrics/cursors/
  time/bootstrap/crossed-state behavior, not dropping observations.
- Pipeline: one spawned parser child; at most two outstanding source groups,
  each bounded by4MiB/8192rows. Parent alone reads/accounts gzip, updates
  statistics/books, writes Parquet/progress and commits. No unbounded queue.
- Preserve physical source order, original row-group boundaries, schema,
  i64scale9/Zstd6, <=8MiB Arrow groups, every-group digest readback, full
  archive EOF/CRC and whole-member native acceptance. DuckDB/reader layout
  and public API are unchanged; no separate dense L100 materialization.
- Monitor remains fail-closed but may wait660s instead of300s for a transient
  10-minute alert. Original CPU/output/disk/deadline/manifest guards continue
  during waiting. Host read supervision no longer aborts immediately on the
  same transient health condition; launch still requires fresh passing health.

## Actual tests and benchmark

76/76 matching frozen-source tests PASS, zero failures/errors/skips,11.491s.
Includes real synthetic interruption/checkpoint tests that failed on direct
host execution: those incorrectly read host-root cumulative cpu.stat rather
than a fresh isolated container counter. They pass in the intended runtime.
Earlier host47test result40PASS/7FAIL is retained as a test-environment issue,
not concealed as a production data pass.

28/28 focused stdlib controller/stop/source-admission/metadata-pin/attestation
tests PASS,0.089s,zero skips. Cover isolation drift/OOM/unclean exit, missing
equivalence/skips, exact owner/source/grant pins, metadata-only amendment,
bounded timeout retry, original cooperative pause-grant identity and ONLY the
three collector mutable files' ownership restoration. No extra heavy suite.

Bounded benchmark:100000already-captured messages per family, using private
prefix fixtures; no whole-history scan or new fetch.

| Native family | Original | Optimized serial | Optimized pipeline | Pipeline gain |
| --- | ---: | ---: | ---: | ---: |
| ETH-USD futureschain |4.8358s |2.7858s |2.6095s |1.8532x |
| ETH-USD optionchain |4.1959s |2.6045s |2.4358s |1.7226x |

Combined measured gain1.7901x; pipeline selected. Exact Parquet byte SHA,
groups, decoded digests and native audit metadata match baseline. These small
prefixes do NOT certify complete original archive CRC or establish full-batch
ETA. Full-day checks still run before each production checkpoint.

Expanded reads107694080bytes(102.71MiB), including original prefixes and all
three fixture scans. Benchmark wall20.905s; parent peakRSS207880KiB is NOT a
container-wide peak. Temporary prefix/Parquet fixtures were removed.
Probe container used2CPU/2GiB/PID128/tmpfs768MiB/networknone/ROroot/capdropALL/
NNP, exit0/noOOM, lifetime51.387427s(10:56:57–10:57:49VN).

The live host supervisor receipt was missing after the queued probe ended.
Attestation was reconstructed from the exact stopped container/state/source/
mounts/resources/timestamps/logs/result hashes, not by rerunning or inventing
aggregate CPU measurement. check/probe.json records sampled_cpu_seconds=null and
continuous_supervisor_receipt_available=false. FULL600CPU-s/600active-wall-s/
256MiB expanded ceiling was conservatively charged to the original ledger.

## Accounting and corrected implementation failures

Prior settled attempt12:22/60,30424.285875CPU-s,
30324.918764755952active-wall-s,93747558400expanded bytes. Its300s monitor
stop converted no new day. Prior evidence/accepted parts remain unchanged.

Attempt13 is the conservatively debited probe, NOT a data conversion lease.
The root debit initially recreated ledger.json/attempt-result.json/progress.json
with owner root:root. Production a14 exited in0.313326s BEFORE ledger.begin
with PermissionError; no input/day processing and no uncertain RUNNING ledger.
Retain failed container/source/log/unchanged13ledger proof. Original begin/
finish API charges30CPU-s/30wall-s/0expanded for a14; restore ONLY these three
mutable collector files to1000:1000/0640. Protected root grants stay protected.
Real Bobby identity reads all three successfully. Additive r1 controls and
settled14resume pin preserve the original deployment/control evidence.

Before current a15, cumulative settled values are:

| Item | Value |
| --- | ---: |
| Completed files |22/60 |
| CPU seconds |31054.285875 |
| Active wall seconds |30954.918764755952 |
| Expanded bytes |94015993856 |

a15 adds its own cgroup/lifetime/expanded spend at the next clean boundary.
Totals remain96000CPU-s/108000active-wall-s/512GiB expanded reads/32GiB output
INCLUDING partials, deadline12Nov2026 19:00VN. No prior spend reset/discount.

## Observed runtime and packet R

- a15 launched11:45:38VN from22. Log has22REUSED_HASH_VERIFIED_DAY events,
  then DAY_START ETH-USD-futureschain-2026-10-16. Full hashes reused, not rebuilt.
-11:47:24VN per-day progress1728512messages/238970880expanded bytes; this
  was unfinished input progress at that snapshot, not a committed day yet.
- By11:50VN Oct16futures is fully accepted/committed:5826011messages,
  6members,712groups,95024532Parquet bytes; completeCRC/all-group readbackPASS,
  no rejected members. PartSHA256:
  9fc731b132cd686827675fada06aebe532dcda679b6d7850298a0ba5396f62e9.
  Actual encoder/audit/readback wall164.145s. This first complete production
  file is further evidence beyond prefix benchmarking, not the whole-monthPASS.
  Current23/60, now converting ETH-USD-optionchain-2026-10-16;37files remain.
- One snapshot160.33%CPU(1.60CPU),638.4MiB RAM,7PIDs. Hard caps remain
  2CPU/4GiB/no swap/128PIDs/768MiBtmpfs/networknone/ROroot/NNP. Not peak claims.
  Later11:50snapshot148.31%CPU/864.7MiB/7PIDs while processing options;
  container Running=true/OOMKilled=false and monitorPASS observed.
- Controller active/running,1CPU/512MiB/swap0/64tasks/Restart=no. Only accounted
  scheduled clean leases auto-continue; errors/operator pause stop supervision.
- Monitor freshPASS/blocked_checks=[]; historical B0 remains
  pass_with_accepted_waivers, not a newly fabricated all-gatesPASS.

R prior manifest exact a8c8ab8efda86c767728eafb8429aa40f8bffba9a46a88c25893f41013588c49.
Only binance_daily_matrix.audit_sha256 and top-level updated_at differ from
37e2dcbc...; exact current audit pass/hash validated. No manifest was written
or rolled back by this operation; original12datasets remain.

Queue-v3 preserves original112source/authority/reader pin history, explicitly
amends ONLY approved current manifest and reviewed publisher-source predicate,
adds exact new optimization/control evidence pins. rc8 wheel unchanged.
The waiter initially hit the startup gap while ledger was still STOPPED; it
correctly stopped BEFORE any publisher call. Reattached same queue only AFTER
actual a15RUNNING/controller-active/no-R-activation/all-pins verification.
At11:46:41VN it reports WAIT_BATCH,0.5CPU/1GiB/swap0/128tasks/Restart=no.

R invokes ONCE only after COMPLETE60/60, actual native acceptance, matching
successful receipt and clean final converter exit0/noOOM; then full source/
footer/schema/reader/ACL/health/disk/CAS checks. No latest repin or automatic
publisher retry. Future authority/source drift still stops it. No native
derivative public endpoint is announced merely because this waiter is active.

## Immutable controls and evidence

Runtime candidate root:
/srv/primus/historical-market-data/state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1

Optimization artifacts below derivative-optimization-20261111-v2:
source/bootstrap, prior ledger/receipt, check/results/log/benchmark/probe,
probe-debited-ledger, grant, exact R old/new manifests/audit/pin receipt,
bootstrap-ownership-recovery1 and deployment-r1. Old source and prepared v1,
failed original optimizer controls, R v1/v2 configs and journals are retained.

| Artifact | SHA256 |
| --- | --- |
| Original worker ZIP |8cf3823218098e540fe85da78c9f348c62a7fb60e55268e3eec7cd15a2d7bd83 |
| Optimized worker ZIP |15379ada8f0f316ee1831d2ae5c49b509ecc9f1e52b337b95eb7f5688f194fcf |
| Optimized bootstrap |cb50b19b5b09fd0aba481243bd19cd93d52b69dd530dd0aa44c5add1a31944e9 |
| Root optimizer-20261111-r1.py |3c91c0a374c1dc836045727e8738803e79914e9ace7f11763489280aaa440aa2 |
| Root optimizer-20261111-r1.json |c01037c707ef3712e5bc140e4c4eff848dc5b47d1516dfa86acafb5d4be22b9f |
| Root optimizer-stop-20261111-r1.py |a10edcab66f0c72f905b7eec5d80042f1ac648178cbe302a5a1e5a4be39eba1c |
| R queue-v3 config |8474aad4bba5a33292f45a27beb08236844495c683ec37c5df47e4f18dbf3051 |

Root controls live only below /etc/primus-hmd-volume and the existing HMD
controller's additive20261111-z-optimization-r1.conf drop-in. No fstab,
Docker-wide/other project/reader environment changes. No live source hotpatch.

## Disk, cleanup and next gate

11:47VN actual filesystem free: local232.95GiB, shared volume1189.07GiB;
floor policy unchanged105GiB local/305GiB volume/100kinodes. Shared free-space
changes are not attributed entirely to HMD. Optimization-v2 evidence totals
805727bytes at that sample; active Parquet growth is separate.

Temporary synthetic fixtures were removed automatically. No new image/cache
was built, and no canonical/raw/partial/checkpoint/consumed evidence was
deleted. Tiny stopped probe/failed-bootstrap containers remain for forensic
comparison; their tmpfs was released on exit. Do not prune required artifacts
to create an artificial cleanup result. Runtime writes remain off Git checkout.

Next allowed gate: finish same60conversion/native acceptance; already-approved
R is conditionally attached. No new history/lookback or bulk raw retirement.
This is a one-use deployment: do NOT replay activate/deploy or reset ledger.

Read-only status:

```bash
cd /home/bobby/historical_market_data
sudo journalctl -u primus-hmd-derivatives30-volume-20261110.service -n20 --no-pager
sudo journalctl -u primus-hmd-okx-native-r-20261111.service -n5 --no-pager
sudo docker logs --tail 20 primus-hmd-okx-derivatives30-volume-20261110-a15
/usr/bin/python3 -I -B tools/release_okx_derivatives30.py --check
```

Worker names advance at scheduled clean leases; use controller journal to
identify the current exact container, not a stale hardcoded a15 indefinitely.
