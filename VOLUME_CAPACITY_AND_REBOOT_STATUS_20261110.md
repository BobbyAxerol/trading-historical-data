# Shared volume capacity and post-reboot safety — 10/11/2026

Status: **CAPACITY_APPLIED / COLLECTORS_RESTORED / SAME60_RESUME_RUNNING**.
Times below are Asia/Ho_Chi_Minh (UTC+7). No endpoint publication.

Latest11Nov00:05Vietnam: all15 existing collectors restored, fresh monitor
PASS; attempt7 conservatively settled and attempt8 resumed from15/60 verified
files. Earlier blocked/OOM records below are timestamped incident history.
Current execution, exact evidence/accounting and remaining release gate:
[post-reboot HMD recovery](HMD_POST_REBOOT_RECOVERY_20261110.md).

## 1. Actual expansion and allocation

Bobby requested using the extra approximately350GB, leaving about200GB for
CI and the rest for Historical Data. Device units are actually GiB:
1,000→1,350GiB, exactly375,809,638,400 extra bytes. ext4 was still1,000GiB.

Exact device `/dev/disk/by-id/scsi-0DO_Volume_primus-market-data-01`, UUID
`d6f27697-65af-4e65-8b24-78f735ccd84e`, existing unpartitioned ext4. After
identity/active-binds/layout/ACL/capacity checks, executed ONLY:

```bash
sudo -n /usr/sbin/resize2fs /dev/disk/by-id/scsi-0DO_Volume_primus-market-data-01
```

Completed21:20:23:353,894,400×4,096bytes=1,350GiB. No mkfs, partition,
unmount, fstab edit, reserve-percentage tuning or data migration.
Reference:[DigitalOcean ext4 expansion](https://docs.digitalocean.com/products/volumes/how-to/increase-size/#expand-the-filesystem).

| Acceptance21:20:23 | GiB |
| --- | ---: |
| Block device / ext4 block count | 1,350.00 |
| statvfs filesystem total after metadata | 1,339.16 |
| Available to non-root writers | 1,198.18 |
| HMD guard:CI headroom200+safety105 | 305.00 |
| Additional HMD growth headroom after guard | 893.18 |

Last row is available growth, NOT total HMD data or a hard quota; free space
changes with live workloads. ext4 metadata/reserved blocks are not free space
to count twice. vda1 was not expanded and this round reclaimed no data.

Physical namespaces stay separate:

```text
/mnt/primus_market_data_01/ci/                             existing UID/GID1002
/mnt/primus_market_data_01/primus/historical-market-data/  existing HMD ACLs
```

Applied `configs/hmd_volume_shared_20261110.json` atomically to the existing
root-owned `/etc/primus-hmd-volume/policy.json`; guard/worker code unchanged.
Original preparation config and previous installed policy are retained.

- CI planning budget200GiB is **not a kernel hard quota** on its directory.
- HMD `volume_min_free_bytes`=327,491,256,320bytes=305GiB:200GiB additional
  CI headroom+105GiB safety. Conservative:existing CI usage is NOT subtracted
  from that headroom. No recurring `du` in the guard.
- Local reserve remains105GiB; both inode floors100,000; UUID, canonical
  paths/binds, reader group996 and ACLs unchanged. CI inode/owner/mode/ACL
  verified unchanged. No quota feature, loopback filesystem or CI changes.
- Extra disk does not widen current worker2CPU/4GiB/32GiB output/512GiB read/
  finite time limits, fetch/lookback/symbol scope, publication or raw deletion.

Installed policy SHA256:
`40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9`.

## 2. Verification and cleanup

15guard/policy testsPASS,0failure/error/skip,0.017s unittest time, one core/
30CPU-s/256MiB Python address-space ceilings. New cases check exact305GiB
boundary, truthful no-hard-quota semantics and preserved identity/local ACL
policy. Actual active-bind guardPASS before/after grow.

Actual Bobby and Thanhvuong read the same12-dataset manifest. Thanhvuong
write denied; Bobby retains expected administrator/owner writes. Canonical
BTCUSDT Parquet footer8-byte readPASS on the volume. This is not a full
payload rehash or derivative60-file acceptance. Manifest unchanged:
`37e2dcbc41aac00fda3320a6ee910d2bc27b86d9a21c6dab58faf57d8cfc3cde`.

No data deletion, image/container creation, dependency install or wheel update.
Fixture temporary directories cleaned; atomic policy left no `.new` file.
Small control/evidence copies are intentional audit records, not duplicate
market data. Bounded CI allocated-byte walks did not yield an accepted total
before timeout/reboot; no CI usage total is invented, no further walk scheduled.

Evidence:
`/srv/primus/historical-market-data/state/volume_migration/20261110/capacity-expansion/`
intent.json,policy-before.json,resize2fs.log,accepted.json,post-grow-safety.json.

## 3. Separate OOM/reboot incident and current runtime gate

Previous-boot kernel records **globalOOM21:05:38**, victim `tsc`,UID1000,
RSS≈1,312MiB. Allocation context mentions portal-ci-rootless-docker.service,
but victim task cgroup is a Bobby session. This alone does NOT attribute all
host memory exhaustion to one CI process or to HMD. Swap0. Reboot began
21:11:32; no resize command had run before this incident.

- Attempt7 container exited255,OOMKilled=false;15committed day checkpoints
  remain. No actual60/60 acceptance result. LedgerRUNNING is stale state,
  not proof a worker is alive. Latest attempt-result belongs to attempt6;
  never certify attempt7 clean from it or reset resource accounting by hand.
- All15 HMD containers stopped. IDs/images/Config hashes still match the
  approved registry; HostConfig hashes do not. Guard correctly blocked start.
  No automatic repin/recreate. After verifying all15 stopped, stopped ONLY
  the failed HMD lifecycle retry loop; no CI/Portal service was changed.
- All raw/partial/checkpoint/source/grant evidence retained on the volume.
  No data rollback, partial deletion or batch restart.
- At21:25:22 CPU PSI some avg60≈93.89% (runnable-wait time, not CPU utilization),
  RAM available≈6.39GiB. CI service has no local cap, but parent
  portal-ci-publish.slice DOES enforce6CPU/20GiB. Do not call CI entirely
  uncapped or assume every host build process is inside that slice.

Latest21:32:44 check confirms another globalOOM at21:27:52, victim
MainThread PID19678,UID1000,task cgroup `/user.slice/user-1000.slice/session-8.scope`.
All15 HMD containers and the derivative batch were still stopped. Therefore
HMD-only caps cannot guarantee host safety. Kernel allocation context was
systemd-journald.service; that is not evidence journald caused the shortage.
After the kill, available RAM≈22.01GiB and short-term CPU pressure dropped;
do not mistake post-OOM relief for durable load control. Exact kernel lines,
actual per-container states and reader/deny checks are preserved in
post-grow-safety.json. No additional HMD workload was launched.

## 4. Next safe gate

Capacity complete; **runtime recovery remains blocked**, not retried blindly.
Next packet must coordinate/prove stable host CPU/RAM headroom; explain and
review exact HostConfig differences while retaining the old registry; verify
maintenance writable-layer patches and volume guard; restore only the exact
HMD services/monitor in dependency order. CI/other-project/user-wide caps or
stops require separate owner authority, not this capacity approval.

Investigate attempt7 and settle proven/conservative CPU/active-wall/expanded
read accounting with durable evidence before same60-input resume. Keep all15
checkpoints/partials, original packet/deadline; no fabricated clean lease,
extra budget or automatic latest pin. Actual60/60+acceptancePASS still
precedes packetR. No executable recovery runner/approval is claimed here.

Historical B0 record:`pass_with_accepted_waivers`; current operational state:
**BLOCKED_COLLECTORS_STOPPED_MONITOR_STALE**, not a fresh runtimePASS.

## 5. Subsequent owner-approved external build/CI resource control

Bobby separately approved external build/CI CPU/RAM control. Applied CI
parent3CPU/MemoryHigh6GiB/MemoryMax8GiB (previous6CPU/20GiB) without runner
restart; local build/test workers share a separate3CPU/6GiB/8GiB envelope.
Launcher preserves Bobby's identity/environment and serializes new heavy
commands. Narrow Portal CLI observer and a verified existing Playwright crawl
were scoped; IDE/SSH/preview/production/deploy and other users unchanged.

Ten focused tests and actual launcher/child/lock/kernel quota checks pass.
No OOM stress test or broad CI suite. CPU throttling verified; host CPU PSI
is still high and is not a CPU utilization percentage. Memory allocated before
handover remains charged to the original cgroup: do not claim full old-worker
RSS is represented by the new memory.current, or guarantee host-wide safety.

Administrative source, exact limits, receipts, caveats and controlled rollback:
[/home/bobby/setup/resource_control_20261110/README.md](/home/bobby/setup/resource_control_20261110/README.md).
At this resource-control handoff HMD remained stopped: that action did not settle attempt7
accounting or explain HostConfig drift, resume a batch, change a manifest,
widen a packet or change the approved disk allocation.

## 6. Subsequent main-data recovery — 11Nov00:05Vietnam

Owner requested return to HMD data work. Exact old HostConfig hashes were
reconstructed for all15 containers by normalizing ONLY three empty DNS-array
representations back to null. Registry unchanged; real resource/mount/DNS
changes still block. Both daily maintenance runtime patches verified before
restoring the existing15 containers through the reviewed lifecycle helper.

Attempt7 was settled via frozen ledger finish(success=False), charging entire
lost-lifetime resource bounds and both bounded measurement probes. No counter
reset or grant extension. Existing controller now runs attempt8 from15/60;
all15 old day-file hashes reused, current optionOct12 streaming.29testsPASS,
active guardPASS, monitorPASS, no new kernelOOM during the check interval.
Read the [execution report](HMD_POST_REBOOT_RECOVERY_20261110.md) for measured
usage, unchanged source/authority hashes and exact receipts. Native release
still waits settled60/60+acceptance and separately approved packetR.
