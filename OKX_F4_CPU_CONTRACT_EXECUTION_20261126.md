# F4 CPU-CONTRACT COMPLETION — execution evidence

Authority: [approved card](OKX_F4_CPU_CONTRACT_COMPLETION_PROPOSAL_20261126.md),
commit `77fb6c6`, owner approval “Duyệt hết nhé”.

Source preparation is committed. No runtime activation, fresh native,
matching, CREATE, renewal, market or publication is claimed by this document.
All old STOPs, native130/131 and matching receipts remain unchanged.

26Nov10:39UTC:49 focused stdlib fixtures PASS0skip in the explicit CPU
context. Actual read-only RAM clones of both original ledgers PASS:113
financial rows/207 shared rows unchanged, six holds,12,000CPU-s combined
limit, sparse dated report, zero-GET rejection, full-upper settlement and
STOP rejection. Original DBs opened mode=ro; these are accounting tests,
not fresh native/full-density or provider commissioning evidence.

Implementation preserves the original WORKER row and appends one linked
CPU-only reservation (`CPU_SUPPLEMENT`, not a new WORKER) and one PREP.
Derived price allocations include exactly these approved additions; physical
ledger caps remain exactly the six values in the card, with unchanged output
and network caps. Old PREP debits are retained at their full posted upper.

Before activation: generated fixtures, then mode=ro originals backed up into
RAM only; validate six holds, sparse report, old rows, linked CPU, zero GET,
settlement and STOP. Fresh frozen native132/133 and full-density matching
remain mandatory; predecessor PASS is never relabelled.

## Actual admission STOP —26Nov10:41:52UTC

Source commit `3b8c84a`; final focused suite50tests PASS0skip. Coordinator
`primus-hmd-okx-f4-cpu-contract-qualify-20261126.service` started once as an
idle0.25CPU/512MiB unit. ALL heavy commands are launched as Bobby through
`/usr/local/bin/primus-build --wait`; the first `begin` entered its actual
normal scope and narrowed that scope to1CPU/1GiB. No shared-slot bypass.

Before creating the new root or appending authority/reservations, unchanged
`/etc/primus-hmd-volume/guard.py --require-active` returned:

```json
{"reason":"filesystem free bytes/inodes below reserve","status":"BLOCKED"}
```

Measured `/dev/vda1` available112,592,871,424B=104.860GiB, below the105GiB
floor by150,020,096B (value fluctuates with other host activity). Free inodes
74,453,774, so the observed issue is bytes, not inodes. Data volume `/dev/sda`
still has1,082,106,822,656B=1,007.791GiB available and43,159,406 free inodes.
No mount/ACL/guard/floor was changed; no OOM occurred.

Controller STOP and1second slot-wait debit retained under:
`state/okx_historical/phase_f_finish/20261115-F-v1/f4-cpu-contract-controller-20261126-v1/`.
Cumulative observed resource-wait debit is4,278s, not reset. Unit terminal
exit1/NRestarts0; no worker remains active from this attempt.

Read-only final financial check:113 original rows,4 pending, CPU authority
table absent. New PREP/CPU supplement **not activated**. Native132/133 starts0,
new matching starts0, CREATE0, renewalGET0, market0, publication0, updater0.
Original source/qualification/checkpoint/pins and every old row remain intact.
Retain source/control costs inside the card's posted PREP; do not refund or
claim this failed pre-admission as successful qualification.

## Next allowed gate

Do not rerun the stopped coordinator or lower the reserve. Recover root
filesystem headroom first, then explicitly re-admit with the same quotas,
all retained costs/STOPs, unused native starts and fixed card clocks. No
fresh deadline or budget is implied. This is separate from the healthy
data-volume capacity and requires no new archive fetch or data migration.

Read-only Docker inventory: rootful DockerRootDir `/var/lib/docker` is on
`/dev/vda1`;43.14GB images,34.96GB volumes,2.726GB build cache, of which
1.165GB is marked reclaimable. This is NOT deletion authority or a guaranteed
reclaim estimate. No image/container/volume/cache has been deleted. A narrow
unused build-cache cleanup would affect future cache hits, not accepted data,
but may affect other projects and therefore needs separate owner approval.
