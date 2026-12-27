# F4 ACK snapshot — one finite offline correction

PROPOSAL ONLY. No new execution, grant, increased CPU/RAM or market authority.

## 1. Objective / actual blocker

Finish offline guard qualification needed by F4 incremental commissioning.
The prior [execution](OKX_F4_GUARD_PATH_REPAIR_EXECUTION_20261121.md) passed1111
native executions in both RAM profiles, but matching stopped during the full
hash at the mutable ACK identity check. Actual30.874CPU-s/39.7MiB peakRSS,
noOOM/restart. This is a concurrency/read-snapshot defect, not insufficient
RAM. Do not add cores/RAM or raise phase caps to conceal it.

## 2. Exact scope / reuse

Repair ONLY reads of mutable ACK: bounded O_NOFOLLOW regular-file FD snapshot,
stable content/size/mtime across the read; tolerate a legitimate atomic path
replacement/unlink while an old FD is held. Validate JSON/fresh epoch/exact
CID/registration/manifest/profile afterward, on EVERY required check.
Never weaken the immutable bounded/pinned reader or cache a green ACK.
Finite, ongoing and matching use the same ACK helper. Keep the shared guard
scheduler and original allocation/growth baselines. Remove the redundant
second cached resource check only if regression verifies immediate read/CPU
STOP and post-expensive-work checks remain. No other optimization/refactor.

## 3. Prior gates / data

Old actual matching/native containers and supervisors must be terminal;
original finite PREP must be FAILED/settled0pending. Preserve its full debit,
all earlier debts/UNKNOWN/ZIPs/checkpoints and failed receipts. Same manifest
`f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad`;
same existing image and canonical files. No re-download/copy/normalization.

## 4. Qualification

First reproduce atomic ACK replacement deterministically, then fixtures for
in-place mutation, stale/future ACK, wrong CID/pins, oversize/symlink/partial
read, revoked lease and immediate read/CPU stops. Check explicit context host
imports BEFORE freeze. Preserve multiset1111 and all native shapes.
Commit source then config separately. Exactly native68/2GiB→69/1GiB, same ZIP;
then exactly finite2GiB→ongoing1GiB matching, original9752 physical hashes,
541tails/556plans/8core,1361637-event union and complete-daily finalizer.
Maximum4 container starts, no retry/corrective pair/CREATE-only.

## 5. New inclusive quota / unchanged resources

NEW2000CPU-s/32GiB logical read/1GiB retained output/1GiB scratch peak, zero
provider requests/response. Includes all planning/code/tests/parents/closeout;
full conservative debit even if early STOP. CPU upper bound:
320source+2×315native+2×330matching+260closeout=1870<2000.
Read4GiB native+24GiB matching+4GiB rest=32GiB. No old quota borrowed/refunded.
Keep1CPU, finite2GiB→ongoing1GiB, swap0/PIDs128/networknone, canonical/retained
RO; ordinary Bobby primus-build slot and unchanged aggregate3CPU/8GiB.

## 6. Clock

Fixed first planning clock recorded BEFORE the first functional edit after
approval;100minutes inclusive, hard21Nov11:00UTC/18:00VN. No activation after
09:20UTC. Before every start, fit ALL remaining stages, not just that start.
Worst-case2×660+2×1830+320+260=5560s<6000s. Busy slot waits consume the clock;
no exception/bypass, reset or automatic extension. This is a cap, not an ETA.

## 7. Original accounting / cumulative caps

One NEW append-only offline PREP in the ORIGINAL finite DB after exact
approval. No new shared work/network lease or market token. Preserve finite
186000CPU/F4stage112000CPU/whole344000CPU and every existing non-CPU cap.
After prior full settlement, finite179890.367→181890.367CPU-s; F4stage
105444.812→107444.812. Authenticate real totals and all dimensions before
reserve; if any do not fit, STOP before reserve. These numbers are retained
financial ceilings, not measured CPU usage or proof updater pipeline fits.

## 8. Storage / permission / cleanup

Only HMD checkout and NEW private root
`f4-ack-snapshot-repair-20261121-v1` below original CONTROL. Same original
growth baseline and local105GiB/volume305GiB/inodes100k floors. No overwrite
of failed matching or old evidence. No raw/payload/evidence deletion or new
ACL/environment/dependency/image/global-host changes; measure disk before/
after and retain bounded failures within the new output/scratch envelope.

## 9. Acceptance / costs / automatic transitions

Auto-transition authenticated reservation→source fix→fixtures→freeze/native
pair→two matching profiles→full14-term remaining-pipeline cost and original
headroom calculation→terminal settlement/report, ONLY while every gate PASS.
Keep OLD92.677285CPU/3528086653B and daily-finalizer fences unchanged. Both
CPU and read must fit. Show guard components and full pipeline, fixed2×margin;
never claim a partial SHA or tiny fixture is full matching/commissioning.

## 10. Stop / recovery

Any source/security/pin/slot-clock/schema/data/phase/native/matching/UNKNOWN
failure stops this packet, leaves evidence and full costs, no retry. Settle
the one new original PREP only after all owned processes are terminal. No
reset/relabel of prior receipts; successor requires explicit authority.

## 11. Exclusions / next decision

0GET, no source freshness renewal, canary/scheduled/publication/install/timer,
market token, A1/F5/ETH2025/backfill, image build/pull/prune, venv or other
projects, push/merge. PASS means OFFLINE ONLY. Produce ONE complete updater
execution proposal based on actual full pipeline/headroom/freshness/calendar;
do not silently start update or use a consumed old token. Raising RAM does
not fix the present defect; any additional market CPU/read budget must be
priced specifically rather than repeatedly widening local test allowances.

## 12. Approval

Requested exact approval: **Duyệt F4 ACK-SNAPSHOT REPAIR đúng card.**
Until then, only prior terminal closeout/report/proposal work is performed.
