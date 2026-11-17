# F4 RFQ incremental bridge — PREP9,17Nov2026

## Scope and fixed authority

This is source composition under the original F packet, NOT a new market-data
worker, endpoint publication, F3Y rerun or ongoing updater. Original F expiry
remains22Nov09:50:38UTC. PREP9 started17Nov16:57:13UTC and ends18:27:13UTC:
300TOTAL CPU-s,2GiB read,16MiB output,128MiB temp,zero GET/response. All source,
fixtures, control and closeout are included; keep every earlier debit/UNKNOWN.
Token3797b658f4c7b7d629d928fac4ae385b0b6433034577f1cf3bc0c79e975d0669.

Physical immutable receipts:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1/f4-prep9-rfq-bridge-20261117/`.
Predecessor is PREP8 terminal SHA
`6f6c240ea17a4239e637852934fa13b988abced3c0fd62a0c06463e96ca32827`.
The original F4 allowance before PREP9 was8700CPU-s; this prep reserves300,
not new quota. Whole-F before prep238056.661CPU-s. Keep original ledger and
all successor charges independently; no consumed clock/start is renewed.

## Reused architecture and source semantics

- `f_finish_f4_rfq.Bridge` uses the SAME original liquidity Store, actual
  pinned public-locator row-ID allocator, finite+shared-day CommissionLedger,
  global pause registry, first fsynced wire receipt and original Parquet writer.
  No replacement network/accounting/financial schema or legacy request ledger.
- `NativePage('rfq_packages','ETH',start_ms,end_ms)` retains opaque text endId
  up to30digits; it is NOT a timestamp, public row_id, float or cursor+1.
  Route `/api/v5/rfq/public-trades`,100packages/page,max64pages/window,<=14days.
  Exact-page wire authentication cannot fall back to the older generic route.
- Check every native package/leg before selecting ETH-containing packages.
  Retain ALL mixed-underlying legs and original decimal text/quantity units.
  Original modeled availability is event+15min, not observed publication time.
  An excluded BTC-only package may witness a strictly older source boundary;
  it is NOT published as ETH package data.
- Same-ms distinct block IDs survive. Equal-boundary-ms is NOT a lower witness.
  Empty/page-cap are unresolved, not EOF/complete history. Overlap is retained
  as an anomaly and prevents a qualified-source claim for that window.
- Raw precedes atomic package+all-legs+cursor commit. Crash recovery adopts the
  original response without GET, extra debit, new observation or new row IDs.
  Exact repeats keep first provenance. Financial revisions retain raw+stop and
  pause the SAME global series; a crash before pause can restore it, not resume.
- State holds <=64 small page receipts, not one growing reference per leg.
  Duplicate detection is linear with indexed Store lookups, no quadratic scan.
  Native audit re-derives rows from original raw and checks typed values, exact
  schema, hashes, original receipts, all legs and first observation, read-only.

## Source qualification before native execution

319/319 stdlib tests PASS, zero failures/errors/skips, native imports denied.
Includes14 new RFQ tests: boundary/overlap/empty, opaque cursor and wrong-route
refusal,18-place decimals, mixed legs, crash recovery, revisions, provenance,
same-page duplicates, forged status and no duplicate debit/GET.16.276s wall,
6.687s process CPU,46360KiB RSS; generated transport only, no real provider.
Initial14-test focused run also PASS, retained as preparation cost.

Matching native source is prepared but NOT_RUN at this source checkpoint.
The one-shot PREP9 fixture harness requires the normal primus-build slot,
exact committed closure, existing PENDING PREP9 reservation and fixed deadline.
It uses the existing pinned image,1CPU/2GiB/no swap,read-only root,no network,
no capabilities,128PIDs,128MiB tmp,only the immutable source ZIP mounted.
No image build/pull, canonical payload mount, environment or manifest change.

## Still required before F4 commissioning

This bridge is NOT a complete finite cycle/controller or ongoing-ledger
adapter. Actual public overlap/source/reader/two-user/CAS/terminal/canary,
scheduled-cycle/alert proof and whole-pipeline fit remain required. Full F4
retains0/3 market-data worker starts. No timer or F5 starts here. Failed A1
data and70 daily quarantines remain excluded/unresolved as before.

## Actual closeout — PASS,18Nov00:11:47Vietnam

Source commit `cc298cf`; all131 frozen closure members matched committed
source before AND after execution. ZIP SHA
`026b20cdebcbd94e0a4cf73be927ce26426357001a861abfc9c14455bdec9a6f`.
319stdlib/50native tests PASS,zero errors/failures/skips. The three new native
RFQ cases exercise ORIGINAL materialization, decimal128(38,18), all legs,
overlap anomaly and rehashed typed-price counterfeit refusal. Old47 native
F4 cases passed unchanged, including original Nitro source/receipt checks.

Actual native run5.431s wall/5.848CPU-s/134868KiB peak process RSS,43691157B
read. Kernel memory.peak absent: UNAVAILABLE_NOT_INVENTED,notzero. Actual
container c4f8420f6f0381fdb37cad6daa80433196bae44cd00bd06867f2aab37376d95b
profile/kernel/hostname/source/mount pins matched; exit0/PID0/noOOM/restart0.
Only source ZIP mounted; no market data mounted/read by these native fixtures.
Removed that exact terminal container without force AFTER retaining all logs,
inspection/source/config; no images/raw or running collector removed.

Terminal receipt `terminal-bridge-audit.json` SHA
`5fd846b68e30298a73c9d58f7fc142f430071fdb6038e90d47354cbf5a8d9076`.
Allocated runtime evidence614400B (600KiB) before final receipt; container
tmpfs evaporated on removal. Physical free bytes at closeout: root186967629824,
market volume1089490223104. Host free-space variation is not attributed solely
to this prep. No claim of retaining or authorizing deleted market payload.

Settled PASS once with FULL300CPU-s/2GiBread/16MiBout conservative debit,
not claimed as measured workload. Original F4 cumulative6600CPU-s,
24427626496readB/234881024outB:8400CPU-s and0/3 market worker starts remain.
Original F ledger81045.555CPU-s/1231950970880readB/59682848768outB;whole F
238356.661CPU-s/5283447308288readB/205700202496outB retains ALL successor
charges. Pending0,stopnull; no cap/clock reset. Manifest still `de00e259…`,
zero GET/CAS/env/install/image/timer/F5. F4 remains NOT_COMMISSIONED; the
whole-cycle gates above are the next implementation work under original F.
