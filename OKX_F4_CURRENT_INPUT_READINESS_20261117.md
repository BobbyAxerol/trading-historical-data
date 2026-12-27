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

## Actual closeout — PASS,17Nov23:50:51 Vietnam

This PASS is **current venue INPUT readiness**, not F4 commissioning or
publication. Final stdlib305/305 and pinned-native47/47 PASS, zero errors,
failures or skips. Final stdlib14.700s wall/6.422s process CPU/46072KiB RSS.
Native fixture6.017s wall/6.093s cgroup CPU/132612KiB RSS. Initial expired-
contract fixture error and initial missing-peak container remain as evidence;
neither is relabeled successful or omitted from the full conservative debit.

Real canonical input proof used the original SDK and checked physical typed
Parquet for **541 tails:5 minute,5 joined metrics,531 daily**. All four native
metric kinds reuse their one physical joined tail, giving556 proposed native
windows. All six eligible public descriptors authenticated, but core/RFQ/Nitro
frontier qualification remains false. No failed A1, historical full-coverage,
source lifecycle, consumer-release or fresh-provider certification is inferred.

Real-input measurement:42.300s wall,40.636s cgroup CPU,171128KiB peak process
RSS,823443641bytes conservative read/decode. Actual hard1CPU/2GiB/noSwap/
128PIDs/no-network/read-only-root/no-caps/NNP and exact readonly mounts PASS;
kernel hostname tied to exact CID, namespaces distinct from controller,
exit0/PID0/noOOM/restart0. Kernel memory peak unavailable, not zero; actual
process RSS/current RAM and enforced hard limit reported separately.

Observed END-EXCLUSIVE tail frontiers are not current freshness: four1m
series end14Nov06:57UTC, one ends12Nov00:00UTC; all five metrics end
13Nov08:40UTC, all531 daily end13Nov00:00UTC. Incremental must start from
these original checked boundaries and compare overlap, not jump to17Nov.
Only the five published perpetual minute series were admitted; no unproved
spot/delivery expansion was silently added.

Source commits`921ba79`,`f537644`; exact successful ZIP127members,
SHA256`a325c3bce4f963cd5eda060e6073550db00acb24169d8f1c91aeeba0a5463340`.
Terminal audit SHA256
`6f6c240ea17a4239e637852934fa13b988abced3c0fd62a0c06463e96ca32827`,
private runtime`phase_f_finish/20261115-F-v1/f4-prep8-admission-20261117/`
`terminal-readiness-audit.json`. Source, command/config, first failures,
stdlib/native/full-tail receipts, logs and Docker inspections retained.

Exactly three OWN terminal preflight containers removed without force after
verification/log retention; no running collector stopped. No image created,
pulled or removed, no GET, raw deletion, manifest write or environment change.
Before terminal receipt, actual evidence allocation4419584B (about4.22MiB),
zero host temp; container tmpfs reclaimed. Volume free1089490870272B and
root free187536117760B at observation, above original floors. These are
timestamped physical measurements, not reserved exclusive free space.

PREP8 settled once as PASS with FULL600CPU-s/4GiB/32MiB charged, including
source prep, failed fixtures, control and closeout reserves; these are NOT
claimed as measured workload consumption. No pending lease/reset. Original
F4 cumulative6300CPU-s/22280142848readB/218103808outB;8700CPU-s remain within
its original15000CPU-s cap, and0/3 market-data worker starts used. Whole-F
cumulative238056.661CPU-s/5281299824640readB/205683425280outB, retaining every
old F2/F3 successor charge under the previously amended whole-F caps.

### Next gate under original F authority, not another F3Y run

1. Compose the existing core/RFQ/Nitro bridges with genuine public overlap,
   plus the actual556 venue plans; preserve page-capped/disjoint/event-history
   distinctions and the existing unresolved70-series masks.
2. Freeze/test the complete finite cycle/controller and price ALL remaining
   capture/audit/immutable-union/user/CAS/canary/scheduled/alert work with2x
   uncertainty and closeout reserves inside BOTH original-F4 and whole-F
   remaining caps. Do not start a partial commissioning job without that fit.
3. Only admitted actual canary, source/reader/user/publication gates and a
   real scheduled cycle may qualify the shared-day updater. No permanent
   timer is installed/enabled by PREP8. F5 stays NOT_RUN downstream of those
   operations/release/capacity gates; original22Nov09:50:38UTC deadline holds.
