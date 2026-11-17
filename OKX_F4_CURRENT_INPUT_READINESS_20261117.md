# F4 current-input readiness — 17 November 2026

Continuation of the original [approved F packet](OKX_FINISH_F_APPROVED_PACKET_20261115.md),
not a renewal of F3Y/N3, not commissioning, and not permission to use another
packet's quota. F3Y completed certificate is authenticated independently of
its expired execution window. Original F remains valid until22Nov09:50:38UTC.

## Fixed PREP8 admission

Existing original-F PREP reservation `73a10c96…` reserves600CPU-s,4GiB read,
32MiB output and128MiB temp, with zero GET/response. Hard deadline is
epoch1794938376.966086. Source integration, regression and bounded read-only
current-input proof only. No market-data WORKER start, CAS, install, updater,
timer, raw deletion, image build/pull or source-history expansion.

All prior charges remain: whole F before PREP8 was237456.661CPU-s,
5277004857344read bytes and205649870848output bytes. Original-F F4 had charged
5700CPU-s before this reservation. Full conservative PREP8 settlement will
leave8700CPU-s of the original15000CPU-s F4 stage ceiling. Whole-F amendments
and the original namespace ledger are both required for any subsequent work.

## Implementation

- Authenticate pinned actual F3Y terminal/receipt/lock/three-installed-user
  certificates; never rewrite old candidate publication flags.
- Authenticate current manifest`de00e259…` and exactly six eligible published
  descriptors. Failed A1/non-book and option-book backfills remain excluded.
- Enumerate immutable minute/metrics/daily public indexes, then use original
  SDK and physical typed Parquet tails. One bounded tail at a time; all four
  metrics certificates share one original joined physical read. At most seven
  product-reader contexts; each SDK hashes its index once per product profile.
- Derive older-first windows from checked coverage, with5-minute overlap,
  closed-bar lag and native page limits. Daily plan contains one prior day
  plus one new day; expired delivery stays retained. A proposed window never
  advances an accepted frontier or claims full-history continuity.
- Source and generated fixtures are committed before frozen offline execution.
  Separate exclusive runtime config pins source/command/deadline/old reservation.
  Ordinary build slot held throughout, existing pinned image,1CPU/2GiB/noSwap,
  read-only root, no network/capabilities, no-new-privileges,128PIDs/tmp128MiB.
  Inputs add only a read-only canonical mount; no private market journal mounts.
- Real-input worker cap is180CPU-s/3GiB read+decode inside the inclusive PREP8
  cap. Whole-prep costs include earlier failed fixtures and host work; never
  equate tiny returned row counts with physical decoded/read bytes.

## Evidence so far (before native/current-input run)

Pure stdlib suite:303/303PASS, zero errors/failures/skips, native imports denied;
14.860s wall/6.460s process CPU/44024KiB RSS. Initial303-case run had one error
in the NEW expired-delivery fixture: USDT contract was outside original
native minute scope. Fixture changed to USD contract; production scope was
not widened. Both receipts retained under
`phase_f_finish/20261115-F-v1/f4-prep8-admission-20261117`.

Three new generated native cases cover three actual SDK/dataset profiles,
four metrics from one tail, bounded daily extension, corrupted shard/hash and
snapshot change. Native/current actual-input outcomes are NOT_RUN here and
must be recorded separately. Generated snapshots are not actual source proof.

First native fixture container stopped before tests at optional `memory.peak`
measurement: the host kernel does not expose that cgroup file. Actual exit1,
noOOM/restart0; source ZIP only, zero market mounts/GET. Source correction
reports a missing peak as`UNAVAILABLE_NOT_INVENTED`, keeps actual RSS/current
memory/hard limit/OOM evidence, and permits one explicit`fixtures-r1` receipt
only for this exact retained diagnostic. No automatic retry loop, renewed
clock, new reservation, market worker or overwrite of original evidence.

## Remaining F4 gates

This readonly readiness does not yet qualify core/RFQ/Nitro frontiers, wire
canary, exact source/global reconciliation, immutable tail publication,
Bobby/Thanhvuong probes, shared daily accounting, alert delivery or a real
scheduled cycle. The existing family bridges/session/profile/supervisor must
be composed with those actual gates before commissioning a permanent updater.
F5 remains downstream of applicable F4 release/operations gates.70 daily
quarantined series remain quarantined; no false equivalent-to-Binance metric.
