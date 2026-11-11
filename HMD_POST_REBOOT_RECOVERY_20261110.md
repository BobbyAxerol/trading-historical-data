# HMD main-data recovery — 10Nov2026 UTC / 11Nov2026 Vietnam

Status at **10Nov2026 17:05UTC (11Nov00:05 Vietnam)**:
**COLLECTORS_RESTORED / SAME60_RESUME_RUNNING / NATIVE_RELEASE_NOT_READY**.
This supersedes the earlier reboot-blocked status, not its historical evidence.

## 1. Scope and actual progress

Returned to the owner-approved HMD data work after the separately approved
external build/CI resource controls. Restored only the15 registered existing
collectors/monitor; resumed the SAME captured60 ETH-USD optionchain/futureschain
archives,05Oct–03Nov2026, from15 qualified committed day files. No new source
requests, dates, symbols, images, schema change, consumer install or publication.

At17:05UTC, attempt8 is running in the existing background controller:

-15 `REUSED_HASH_VERIFIED_DAY` events: previously committed files were rehashed
  and reused, not converted again.
- Current `DAY_START`: `ETH-USD-optionchain-2026-10-12`, completed15/60.
- Current incomplete-day progress17:05:33UTC:1,204,224rows,
  166,113,280expanded bytes read; pending Parquet20,434,674bytes. These rows
  are NOT a new qualified checkpoint or a published consumer dataset.
- Interrupted output retained under
  `retained-partials/ETH-USD-optionchain-2026-10-12-attempt-8`; earlier
  retained Oct7/Oct8 partials remain. No raw/partial/checkpoint was deleted.
-60/60 settlement and actual native acceptance remain prerequisites for the
  separate evidence-bound packetR. Existing CORE30/legacy endpoints unchanged.

The top-level progress can temporarily remain `phase=RESUME_VERIFY` while the
current day streams. Read its day-level `progress.json` and bounded container
events as well; do not mistake that phase label for a stalled worker.

## 2. HostConfig drift explained without registry repinning

For all15 existing containers, IDs, image IDs and Config SHA256 matched the
old root-owned registry. Full HostConfig hashes differed after reboot.
Finite offline comparison found exactly three equivalent empty-DNS fields:

```text
Dns:        null -> []
DnsOptions: null -> []
DnsSearch:  null -> []
```

Mapping ONLY those three empty arrays back to null reconstructs the exact old
full HostConfig hash for ALL15 containers. This is local evidence of equivalent
representations, not a claim about which Docker release caused the change.

`tools/hmd_volume_lifecycle.py` now accepts that strictly pinned equivalent.
It does not update the registry or ignore other differences: changed memory,
mounts, capabilities, nonempty DNS, missing/new fields or IDs still block.
All registry bytes remain unchanged, SHA256:
`ba92871dbf54d128ff2736e93729cb10bd710020c39549714453f0806be3aac4`.

Before installing the reviewed lifecycle helper, verified both maintenance
containers' retained `collectors/common/locks.py` and
`collectors/data_health_maintenance.py` writable-layer patches against their
registered artifacts. Restored the same containers through
`primus-hmd-volume-services.service`; no recreate, image build/pull or rebase.

## 3. Reboot attempt7 conservatively settled; no counter reset

Attempt7 exited255, OOMKilled=false, without its final accounting receipt.
The previous attempt-result belongs to6 and was preserved, not relabeled.
Only the frozen worker ledger's existing `finish(success=False, ...)` API
settled attempt7 to STOPPED; no manual successful-lease claim or grant edit.

`tools/settle_hmd_reboot_20261110.py` verifies the exact stopped container,
old ledger/source/packet/launch/log/commit identities and exclusive controller
plus heavy locks. Its single exact incomplete gzip is streamed to EOF/CRC,
SHA-checked and counted without extraction or decoded disk output. Probe
ceiling:one core/384MiB/120CPU-s/180wall-s/16GiB expanded read.

The first probe completed its gzip read but host Python3.10 rejected Docker's
nanosecond timestamp during accounting. No ledger mutation occurred. Preserved
that source/intent/failure and charged its FULL120CPU-s/180wall-s/16GiB read cap.
Fixed timestamp parsing, added the actual timestamp regression test, then
performed one explicitly bounded second probe:13.806CPU-s/15.817wall-s actual,
5,028,511,744decoded bytes, matching the frozen archive SHA and compressed size.
The successful probe is also charged its full CPU/wall caps. No free retry.

Lost attempt bounds use its ENTIRE3402-second rounded container lifetime:
2CPU quota×3402+2=6806CPU-s; wall3402s. Expanded read assumes both the new
committed futures file and the ENTIRE interrupted options gzip were read,
then charges both recovery probes. This intentionally overstates rather than
invents missing telemetry.

| Settled cumulative ledger | Before recovery | After recovery |
| --- | ---: | ---: |
| CPU seconds | 14045.002454 | 21091.002454 |
| Active wall seconds | 14960.685666 | 18722.685666 |
| Expanded read bytes | 40297183232 | 68251564032 |
| Qualified committed files | 15 | 15 |

Original TOTAL96000CPU-s/108000wall-s/512GiB read/32GiB output caps and
12Nov2026 12:00UTC deadline remain unchanged. Remaining at this settlement:
74908.997546CPU-s,89277.314334wall-s,448.436GiB cumulative expanded read;
attempt8 usage is additional and settles at its next clean boundary.
No stale RUNNING/unclean exit can trigger an automatic retry. Only the
existing controller's accounted scheduled day-boundary yields auto-continue.

## 4. Runtime/resource/authority checks

At17:05UTC:

- All15 existing collectors/monitor Running, OOMKilled=false, RestartCount0.
- Actual Discord monitor status `pass`, updated17:04:54UTC.
- Existing unit `primus-hmd-derivatives30-volume-20261110.service` active.
- Attempt8 container `primus-hmd-okx-derivatives30-volume-20261110-a8`:
  2CPU,4GiB RAM,4GiB memory+swap (=no swap),128PIDs,768MiB tmpfs, networknone,
  read-only rootfs,cap-dropALL. Actual sample95.58%CPU,679.1MiB RAM,3PIDs.
- MemAvailable≈15.52GiB. No kernel OOM event since16:50UTC through this check;
  this observation is not a guarantee against unrelated future host load.
- Active UUID/bind/ACL/capacity guardPASS. Volume available1198.128GiB,
  vda1 available253.470GiB. Volume guard retains305GiB=200GiB extra CI planning
  headroom+105GiB safety, NOT a hard CI quota. Local reserve105GiB unchanged.
- Canonical manifest still12datasets, SHA256
  `37e2dcbc41aac00fda3320a6ee910d2bc27b86d9a21c6dab58faf57d8cfc3cde`.
  Native derivative candidate remains private; no endpoint/cutover claimed.
- Frozen worker SHA256 remains
  `8cf3823218098e540fe85da78c9f348c62a7fb60e55268e3eec7cd15a2d7bd83`;
  installed resume controller matches repository source. Registry, grant,
  packet, existing accepted schemas and reader contracts unchanged.

B0 historical status remains `pass_with_accepted_waivers`; current operational
monitor is a fresh PASS. This is not native derivative acceptance or packetR.

## 5. Tests, evidence, cleanup and next gate

29focused testsPASS,0failures/errors/skips,0.024s unittest time:
6reboot-settlement,8lifecycle,15volume-guard cases; bounded single-core host
test process,30CPU-s/384MiB cap. No broad suite, synthetic OOM stress or image.

Protected evidence directory:
`/srv/primus/historical-market-data/state/volume_migration/20261110/reboot-recovery/`

Contains old lifecycle, hostconfig-proof.json, both probe intents, failed-probe
source/failure receipt, exact attempt7 log, measurement.json,
settlement-prepared.json and settlement-accepted.json. Ledger retains Bobby's
UID/GID1000:1000 and0644; protected evidence is root-owned and not group-writable.
Attempt8 launch and all old receipts remain in the original candidate root.

No bulk data/image/cache duplication or deletion this round. Probe/test
temporary fixtures cleaned; no decoded raw output or abandoned lifecycle.new.
Retained partials/raw/evidence are required, not authorized cleanup targets.
Frozen legacy implementation-plan suffix must remain byte-identical.

Post-document checks: frozen suffix SHA256 remains
`1079944409c72e2414feb523fa3f04a34cecfc20fbd9ae7b3cb30750ba58101d`;
scoped `git diff --check`PASS. Actual read-only H10-A readiness CLI returns
`NOT_READY_BATCH_INCOMPLETE`, committed15/60, ledgerRUNNING,
shared_release_approved=false. This accurately blocks release, not conversion.

Next: let the existing background controller complete its SAME60-input scope;
inspect clean leases, health and guard rather than launching a second worker.
After settled60/60 plus native acceptancePASS, calculate actual release pins
and request packetR approval. No additional older history/BTC/new orderbook
fetch, manifest publication or raw pruning is authorized by this recovery.

Read-only operator checks:

```bash
sudo -n systemctl status primus-hmd-derivatives30-volume-20261110.service --no-pager
sudo -n journalctl -u primus-hmd-derivatives30-volume-20261110.service -n 30 --no-pager
sudo -n docker logs --tail 25 primus-hmd-okx-derivatives30-volume-20261110-a8
python3 -B tools/plan_okx_derivatives30_release.py
```

The container attempt number changes at scheduled clean leases. Use the unit
journal to identify the current one; do not rerun the start/recovery commands
as a monitoring command.
