# H09A — actual six-group capacity recheck,14November2026

## 1. Status and authority

ACTUAL_READONLY_STAT_MEASURED_NOT_FETCH_AUTHORITY at
2026-11-14T17:27:03.084151+00:00. Preparation within the owner-auto-approved
ordered completion goal; H06/H07 acceptance/publication and H10 commissioning
still precede new H09A fetch. This is not an N205 restart or quota renewal.
The earlier12:50 observation in OKX_H09_CAPACITY_INVENTORY_20261114.json is
preserved unchanged; the volume's free space is shared and changes over time.

## 2. Objective

Use actual existing30-day sizes of ALL six ETH book groups, not just option
quotes or one small market, to prepare the finite2025 pilot and avoid promising
that compressed Parquet alone makes full history fit the current volume.

## 3. Scope and non-goals

Existing180raw and180Parquet parts only, UTC05Oct–03Nov2026. No payload data
scan, fresh SHA/CRC/semantic validation, DuckDB query, provider request, fetch,
conversion, manifest/publication, timer, environment or raw/partial deletion.
These file lengths are not a fresh full-data acceptance certificate or total
filesystem-usage attribution. No BTC/pre2025 book expansion.

## 4. Inputs and prerequisites checked

Reused tools/liquidity_pilot/okx_capacity_six_groups.py without modification.
It reads the existing RAW30 inventory, CORE30 result/receipts and native
derivative publication plan; stats every referenced raw/Parquet file, checks
declared lengths,30matching dates per group and distinct device/inode pairs.
No original input is opened for writing. These are logical compressed file
lengths (`st_size`), NOT a measurement of each file's allocated `st_blocks`.

Actual findmnt/stat additionally confirmed:

- Canonical storage is an ext4 bind from /dev/sda's
  /primus/historical-market-data/storage, not a /home shortcut or vda1 copy.
- /srv canonical storage and /mnt physical-volume storage have identical
  device2048/inode26607619.
- Private OKX state and its physical-volume path likewise share
  device2048/inode26607621.

One source name per payload is counted; public hardlink names do not create
another payload copy in this arithmetic. Receipts, DBs, scratch, other datasets
and host/project usage are not assigned to these six payload totals. Current
free space already reflects the contemporaneous shared filesystem occupancy.

## 5. Guide and reuse

implementation_plan H03/H09/H10, unified guide §§22/26/27/28.13/44,
OKX_NIGHT_N2_APPROVAL_PACKET_20261114.md N205 and existing N05 plan. Preserve
the latest full-chain30-day decision and the current raw-retention policy;
do not silently change universe, update cadence or durable retention to fit.

## 6. Actual deliverables and measured sizes

| Product | Days | Compressed raw bytes | Parquet bytes |
| --- | ---: | ---: | ---: |
| BETH-ETH |30|1163957|961368|
| ETH-USDT |30|3281371612|3199121720|
| ETH-USD-SWAP |30|2826556948|2993209494|
| ETH-USDT-SWAP |30|11853885091|12724993002|
| ETH-USD-futureschain |30|2041417975|2607878926|
| ETH-USD-optionchain |30|11059459385|16768889615|
| Total |30|31063854968|38295054125|

Totals:28.930469GiB raw +35.665048GiB Parquet =64.595518GiB. Parquet/raw
ratio1.2327849896430794. This compares typed Parquet with ALREADY COMPRESSED
source archives, not uncompressed JSON/CSV; the measured Parquet is not
smaller overall. It remains useful for typed, projected and bounded queries.

## 7. Ordered measurement and next action

Bound the read-only Python process before importing the existing tool; measure
its referenced files and statvfs; verify actual bind/physical path identities;
record arithmetic without changing runtime. No extra market-data scan/test
or image was required for this metadata-only recheck.

Next H09A execution remains a NEW finite, committed/pinned packet after real
acceptance → publication → qualified incremental gates. Retain the planned
01Jan2025 six-file pilot and its catalogue/CRC/native-replay/quantity/index/
query/RAM checks, not an unbounded full-year fetch or a quieter substituted day.
Expired N2 clocks/consumed starts are never reused. New source/index reference
availability and fresh resource/capacity guards must be verified at admission.

## 8. Results, sensitivity and limitations

At the measurement instant:

- Volume available:1148707692544B; reserved305GiB =327491256320B.
- Usable after reserve:821216436224B =764.817406GiB.
- Remaining2025-through-yesterday days excluding the retained30:652.
- Same30-day mean, raw+Parquet retained:1507400290955B =1403.875920GiB;
  exceeds usable by686183854731B =639.058514GiB.
- Parquet-only sensitivity:832279176317B =775.120385GiB; exceeds usable by
  11062740093B =10.302980GiB BEFORE new working scratch/metadata/growth.
  Raw pruning is NOT assumed or authorized by this sensitivity.
- About355additional days at the observed raw+Parquet mean fit the arithmetic;
  this is NOT an admitted batch, coverage certificate or resource guarantee.
- Existing conservative30-day2x-mean payload envelope:138717818186B. A finite
  pilot/batch can fit while the complete652-day retained-raw expansion cannot
  be promised. Even full calendar2025 alone at the same mean is785.912133GiB,
  above the current764.817406GiB usable figure before extra working costs.

Activity, strikes/expiries, source composition and compression vary by day/year.
No sample-based speed, peak-scratch, full-year capacity or future query latency
claim follows. Actual2025 pilot measurements must determine later batch sizes.

## 9. Measurement resource envelope

Tiny read-only diagnostic,1CPU affinity/256MiB AS/15CPU-s/30wall-s, no heavy
build-slot bypass. Actual0.430233wall-s/0.272094processCPU-s/33404KiB peakRSS.
Only existing metadata reads/stat calls and stdout; zero provider GET, original
DB opening, runtime writes or source/raw/Parquet copy. Resource caps for future
capture/acceptance/publication/commissioning are separate.

## 10. Exit criteria and still-unproven gates

Actual six-group file-size/volume observation and correctly labelled sensitivity
are complete. Full H09A is NOT complete: actual2025 catalogue/source/reference,
finite pilot conversion/replay/CRC checks, DuckDB/chunk/cursor/RAM measurements
and a later accepted additive release remain required. Neither a stat nor a
source fixture substitutes for those actual gates.

## 11. Stop and recovery

File-length/identity/calendar mismatch, missing source, capacity/resource/health
failure or missing prerequisite stops admission. Preserve all original evidence,
raw, Parquet, checkpoints and spent costs. No live worker signal/re-pin, retry,
silent raw deletion, owner-reserve reduction or broader paid storage action.

## 12. Handoff and cleanup

Focused local documentation commit only; old capacity observation remains in
Git and on disk. Both frozen worker closures and startup authority remain
unchanged. No temporary payload copies or cleanup targets created this round;
no original market data removed. B0 remains historical
pass_with_accepted_waivers, not freshly revalidated by this capacity diagnostic.
