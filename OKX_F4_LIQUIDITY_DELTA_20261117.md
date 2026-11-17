# F4 delta-only RFQ/Nitro projection —17Nov2026

## Authority

PREP11 is composition/fixture work inside original F4,not a new market-data
worker or ongoing service. Fixed first preparation17Nov17:41:22.524UTC,
deadline19:41:22.524UTC.360TOTAL CPU-s/4GiBread/128MiBout/128MiBtemp;
zero provider GET/response/CAS/install/timer. No old costs/clock reset.
Original F4 had8220CPU-s before reserving this360;0/3 market starts used.
Whole-F cap316000CPU-s and original F expiry22Nov09:50:38UTC unchanged.

Receipts:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1/f4-prep11-liquidity-delta-20261117/`.
Token`a4713029c3d21f98705c6110487926529adfd1fb42cd608ef67c784ba2251a5a`;
PREP10 terminal SHA
`80d100a5903f6b463c63103dfc69237a255f8608e058710a118cf2f7fc370c33`.
An initial bootstrap token-format refusal happened before reserve/worker/IO;
retain its disposition and charge preparation,keeping the first clock.

## Implementation and boundaries

`f_finish_f4_liquidity_delta.project_delta` reuses ORIGINAL RFQ/Nitro bridge
native source audit,Store,Parquet writer and public-snapshot builder. No
replacement decimal/schema/materializer and no new dependency/image.

1. Independently call the exact original bridge CLASS native source auditor,
   not a supplied green report or instance override. Require qualified window,
   original receipts/typed parts/first observations and all captured rows.
2. Bound one capture to16384rows/16MiB. Compare every original non-acquisition
   field with supplied pinned-public-SDK overlap; require complete RFQ packages
   with ALL mixed-underlying legs. Revisions or missing source keys STOP.
3. Preserve original capture SQLite/raw/parts/checkpoint. In a NEW private
   projection Store,insert ONLY nominated new records with their exact original
   IDs,payload bytes,revision and provenance; never auto-ID or renumber.
4. Materialize with the original bounded exact-decimal writer and full
   readback,then build the original immutable public locator. Keep ID gaps.
   Reserve the FULL authenticated capture watermark even when the highest IDs
   belong to excluded overlap; later allocators must not reuse those IDs.
5. Zero new rows writes no projection and advances no frontier. Nonempty
   output≤64MiB including private DB/partials/shadow links,at most256parts.
   Preserve failures/partials,never overwrite/delete a previous destination.

The helper does NOT authenticate caller-supplied public rows by itself. Its
result explicitly requires actual pinned original public SDK/physical source
proof before the existing no-dedupe metadata union and later release. Original
public parts/IDs/descriptor are not rewritten. New PRIVATE descriptor finalizes
the capture watermark before freezing; no shared manifest is changed.

## Qualification at source checkpoint

Seven matching-image native fixtures prepared:RFQ whole-package delta+SDK,
Nitro signed exact values/high excluded-ID watermark,all-overlap/no-write,
revision/missing-key refusal,original class auditor resisting green overrides,
original metadata union retaining old IDs and only delta,and destination/
ambient import refusal. Native tests NOT_RUN at this source checkpoint.
Fresh full stdlib regression precedes the frozen native bundle. Existing
image1CPU/2GiB/noSwap/networknone/read-only root/128PIDs/128MiBtmp;
normal primus-build slot,source-only mount,zero real market-data mount/GET.

This is not F4 commissioning:whole controller/actual overlap and two-user/CAS/
canary/scheduled/heartbeat/alert gates and fit remain before an updater/F5.
A1 stays BLOCKED_RETAINED and70 daily quarantines remain unresolved.
