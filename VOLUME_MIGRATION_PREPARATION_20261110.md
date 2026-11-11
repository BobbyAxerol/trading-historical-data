# Market-data volume — layout, ACL, guard và conditional cutover

Status: **CANONICAL_CUTOVER_ACCEPTED / CAPACITY_EXPANDED / SAME60_RESUME_RUNNING**.
Latest11Nov00:05Vietnam: [post-reboot recovery](HMD_POST_REBOOT_RECOVERY_20261110.md).
All15 existing collectors restored; fresh monitorPASS. Same60-input attempt8
resumed from15verified files after conservative attempt7 settlement; no
registry repin, new fetch or native release. Earlier blocked/healthy records
below are timestamped history. [Capacity and reboot](VOLUME_CAPACITY_AND_REBOOT_STATUS_20261110.md).
Local duplicate retirement: **COMPLETE / BOTH_PORTAL_READERS_REBOUND_HEALTHY**, see§8.1.
Scheduling revision: **OWNER_APPROVED / EXECUTED**, see
[§6](#6-proposed-checkpoint-first-orchestration--waiting-owner-approval).
Owner approved10Nov2026: prepare layout/ACL/mount guard now; migrate and verify
checksums/readers only after the current batch stops safely. No new fetch,
raw pruning, manifest/endpoint change, image build or Git action is implied.

## 1. Verified device and stable logical paths

- Device by-id: `/dev/disk/by-id/scsi-0DO_Volume_primus-market-data-01` → `/dev/sda`.
- UUID: `d6f27697-65af-4e65-8b24-78f735ccd84e`; ext4, rw/noatime/discard.
- Physical mount: `/mnt/primus_market_data_01`, managed by the existing enabled
  `mnt-primus_market_data_01.mount` using UUID. No mkfs/fstab/mount-unit edit.
- Logical runtime stays `/srv/primus/historical-market-data`; reader imports,
  schema/manifest contracts and Docker `/app/storage` semantics stay unchanged.

Active physical layout after accepted cutover10Nov2026:

```text
/mnt/primus_market_data_01/primus/historical-market-data/
  .volume-identity.json    root-owned identity, no credentials
  storage/                canonical storage, reader read-only
  state/okx_historical/   OKX raw/Parquet/checkpoints/evidence, private
  staging/                private same-filesystem publication work
```

Exact binds ACTIVE since10Nov2026 11:18UTC:

| Physical source below the volume project root | Stable host target |
| --- | --- |
| storage | /srv/primus/historical-market-data/storage |
| state/okx_historical | /srv/primus/historical-market-data/state/okx_historical |

Keep other state (maintenance/locks/monitoring), logs, releases, source,
secrets and Python environments where they are. The complete OKX subtree is
a deliberate bulk-state exception: raw archives, normalized parts, adoptions
and checkpoint paths remain internally consistent without rewriting pinned
JSON/SQLite records. It is not a move of ALL control state to network storage.
Private local DuckDB scratch is prepared at
`/srv/primus/historical-market-data/state/volume_migration/duckdb_tmp`;
existing job configs were NOT changed. Future jobs can opt into bounded local
analytical spill. Publication temporary files must remain alongside their
volume destination; do not turn a cross-filesystem rename into an unsafe copy.

## 2. Permissions and actual acceptance

- Collector UID/GID1000:1000 (Bobby) can write storage/private work directories.
- Existing `primus-market-data-readers` GID996, including Thanhvuong, gets
  storage read/traverse plus inherited default ACL; no write/create permission.
- Private state/staging has no reader ACL; project parent grants only reader
  traversal. Root owns the namespace and identity/control files; Bobby uses
  sudo for administrative changes, not a writable guard policy.
- Probes passed as the ACTUAL Bobby/Thanhvuong identities: create+fsync,
  same-filesystem hardlink+atomic rename; public read/default-ACL inheritance;
  deny reader append, directory create and private state traversal.
- A hardlinked file does NOT inherit the destination directory's ACL. The
  smoke explicitly grants reader-read to that exact published inode; private
  parents still deny traversal. Preserve existing per-file ACLs during copy,
  and keep the existing release-specific explicit grant discipline.
- Only uniquely named tiny probe files were removed after testing. No input,
  canonical file, raw archive, checkpoint or failed evidence was removed.

## 3. Installed guard: preparation is not active writer permission

Source: `tools/hmd_volume_guard.py`, policy
`configs/hmd_volume_20261110.json`, unit
`configs/systemd/primus-hmd-volume-guard.service`.
Installed root-owned copies: `/etc/primus-hmd-volume/guard.py` and `policy.json`.
Unit: `primus-hmd-volume-guard.service`, enabled, active/exited, Result=success.
It requires/binds to the exact DO mount and performs a non-mutating boot check.

Checks: exact mount target/UUID/ext4/rw/by-id backing device, no symlink path
components, root-owned non-writable identity/config ancestors, layout ownership
and reader/private ACL separation, ≥105GiB free and≥100k inodes on BOTH local
and volume filesystems. The UUID remains valid after a device-name change.

Bobby can inspect preparation safely:

```bash
/usr/bin/python3 -I -B /etc/primus-hmd-volume/guard.py --check
```

`--require-active`, or `--exec COMMAND...`, additionally requires BOTH exact
canonical bind targets on this UUID, referring to the correct physical
subdirectories. They returned BLOCKED at preparation; after§7 cutover they
return ACTIVE_BINDINGS_VERIFIED on the actual canonical paths.
No bare directory, wrong subtree, root-disk fallback or prepared-only layout
qualifies a writer. Exec additionally requires the non-root collector UID.

This prep oneshot is **not a continuous watchdog** and did NOT retroactively
guard old Docker containers. The separately tested§7 lifecycle now guards
the same15 containers on volume-backed binds. Volume-backed writers need
the active guard at launch AND appropriate
mount dependencies; retain non-writable underlying canonical stubs so Docker
auto-restart cannot silently write on root disk when the volume is absent.
Do not weaken the source-specific approvals or change Docker-wide startup.

## 4. Measurements and deployment receipts

Deployment completed10Nov2026 10:03:26UTC (17:03:26Asia/Saigon).

- 13/13 stdlib offline tests PASS; zero skip/error/failure. Covers wrong UUID,
  missing/ambiguous mount, RO/wrong filesystem/target, symlink/traversal,
  reserve/inodes, scope, untrusted control path and deny premature/root exec.
- Unit verifies/starts successfully; installed guard/policy SHA equals source.
- Entire new `primus/` namespace allocated28,672bytes (**28KiB**);0Parquet bytes.
- Volume free1,011,360,043,008bytes at acceptance; local free161,833,009,152bytes.
- Read-only metadata snapshot:15,945files across storage+OKX,122hardlink groups,
  368linked names;120groups cross storage/OKX;0groups with unaccounted external
  links. This is a moving preparation snapshot, NOT a stable copy inventory.
- Joint `du -x` snapshot counts22,771,769,344allocated bytes under storage and
  37,475,598,336additional bytes under OKX after cross-root hardlink dedup;
  total≈60.25GB. Refresh after batch completion; do not extrapolate full2025.
- Batch still RUNNING attempt2,6/60committed at10:04UTC; no OOM/restarts;
  monitorpass, B0pass_with_accepted_waivers. No container was stopped/restarted.
- Shared manifest still37e2dcbc...; frozen implementation-plan suffix
  SHA1079944409c72e2414feb523fa3f04a34cecfc20fbd9ae7b3cb30750ba58101d retained.

Runtime receipts:

```text
/srv/primus/historical-market-data/state/volume_migration/20261110/source-tests.json
/srv/primus/historical-market-data/state/volume_migration/20261110/prepared.json
```

Exact completed preparation commands (do not use as a migration command):

```bash
cd /srv/primus/src/historical-market-data
/usr/bin/python3 -I -B tools/prepare_hmd_volume.py --check
sudo -n env PRIMUS_HMD_VOLUME_PREPARE_20261110_APPROVED=d6f27697-65af-4e65-8b24-78f735ccd84e \
  /usr/bin/python3 -I -B tools/prepare_hmd_volume.py --prepare
```

## 5. Conditional migration transaction — NOT executed or scheduled

Historical preparation heading/anchor retained; the transaction was later
approved and executed as recorded in§7. No new transaction is scheduled here.

Owner authorization covers migration after safe stop; timing is conditional,
not another request to approve the prepared ACLs. Do not kill the batch or
silently migrate an active/unclean RUNNING ledger to satisfy this condition.

1. Confirm actual container exit plus ledger/attempt receipt. For normal
   completion require60/60/private candidate/reader acceptance; a graceful
   STOPPED failure requires investigation and validated accounting/checkpoints,
   never a budget reset or an assumption that copying fixes its data error.
2. Inventory exact affected project writers/readers and their mount behavior.
   Pause/quiesce relevant writers in a bounded window, preserve individual
   image/container/config/heartbeat-patch identities, take existing shared
   locks and pin the current canonical manifest. No unrelated project action.
   Keep monitor honest; do not suppress errors or manufacture fresh heartbeats.
3. Refresh inventory (names/bytes/SHA/schema/ACL/uid/gid/hardlink equivalence,
   external links, symlinks and inode/capacity checks). SQLite must be quiescent;
   retain WAL/SHM consistently if present. Do not traverse source secrets.
4. Copy storage AND state/okx_historical in ONE hardlink-preserving transfer
   set (rsync archive + hardlinks + ACL + xattrs + numeric IDs, relative paths).
   No --delete, --remove-source-files, source rename/delete or extraction.
   Verify before promotion: exact per-file hashes/file set, Parquet footers,
   manifest identity and all expected hardlink equivalence classes. Record
   hashes once per inode, not per duplicate hardlink name. Never hardlink
   across local SSD and volume or claim a cross-filesystem rename is atomic.
5. Preserve existing file ACLs; reapply only the prepared TOP directory
   ownership/default ACL policy if rsync overwrites directory metadata. No
   recursive reader grants on private state. Keep all publication work on the
   volume; analytical local spill must not become publication staging.
6. Cut over the two stable aliases as a controlled transaction with protected
   empty underlying stubs and dependency-ordered project bind mount units.
   Keep original local trees intact/recoverable. Establish canonical binds
   before any affected writer starts. Re-run --require-active successfully.
7. Docker bind mounts are normally private: do not assume running containers
   see a late host mount. Verify rebind behavior and exact per-container file
   identities; preserve patched writable layers, do not blindly recreate from
   an unavailable/different image. Handle long-lived reader handles explicitly.
8. Actual public reader smoke (OHLCV/metrics/matrices/VN/Deribit/OKX as applicable),
   bounded range/chunk/cursor resume and query timing; Thanhvuong storage-only
   ACL/read smoke; original manifest/endpoint contract unchanged. Confirm
   writes land on volume, no unexpected root growth, health/heartbeats recover.
   Produce durable acceptance receipts before calling migration complete.

If any gate fails: retain BOTH copies/evidence; do not resume affected writers
into mixed roots or delete raw/original data. Original local source retirement
is not part of preparation. No automatic older lookback/BTC/full2025 fetch
is authorized by additional capacity alone.

## 6. Proposed checkpoint-first orchestration — waiting owner approval

Owner10Nov2026 subsequently APPROVED the complete packet: clean-stop tests→
migration→verification→background resume. Heading/anchor retained for links.
The exact scoped exception is recorded in AGENTS.md. Execution receipts are
in§7; approval itself is not evidence that a runtime stage passed.

### 6.1 Actual checkpoint boundary and scheduling correction

Read-only snapshot10Nov2026 10:16:50UTC (17:16:50Vietnam):

- Attempt2 RUNNING,7/60 family/day archives committed; currently normalizing
  ETH-USD-optionchain-2026-10-08. RAM approximately1.30/4GiB, CPU99%,
  OOM=false/restarts0. Monitor pass, blocked_checks empty at10:17:40UTC.
- All5 previous checkpoints were hash-verified/reused; option07Oct and
  delivery08Oct subsequently committed. An archive is qualified only AFTER
  EOF/CRC, logical readback, native audit and atomic ledger commit.
- In-file progress.json/Parquet row groups are observability, NOT durable
  ingest-resume checkpoints. Resume reuses the then-current committed set;
  at most the interrupted family/day must be normalized again. Retain and
  charge its partial output. Do not promise zero repeated work or gzip seek.
- Frozen ZIP/source matches the inspected worker/encoder. There is no live
  cooperative pause marker or SIGTERM handler in that running worker.
  Editing the checkout cannot install a hook into this immutable container.
- Current ledger CPU/wall/expanded counters represent previously settled
  attempts; progress adds some live usage. Settle the actual attempt receipt
  before calculating remaining capacity; never treat stale ledger as free CPU.

Correction: full60/60 is required for the private derivative candidate,
NOT for storage migration, offline reader/contract work or documentation.
Keep single-heavy conversion serialization, but stop serializing independent
work behind the entire month. More CPU quota alone will not parallelize the
current explicitly single-threaded worker. Two normalization workers are NOT
part of this proposal; their shared ledger/output needs a separate design.

### 6.2 Four-stage execution proposed for one owner approval

**A — Test a clean interruption, then settle the running attempt.**

1. Prepare a separate hash-pinned controller/test artifact; preserve existing
   source ZIPs, grants, launch records and failure receipts. Reuse the existing
   pinned image, offline fixtures and existing locked dependencies; no build,
   pull, current-checkout bind or production-data mutation by tests.
2. Prove the exact worker exception path AND bootstrap finally accounting
   in isolated subprocess tests: interruption during normalization/readback,
   interruption around atomic commit, writer closure, matching attempt receipt,
   CPU/wall/expanded debit, retained partials, non-duplicate resume and a
   missing-receipt fail-closed case. Run existing55 matching-source tests plus
   focused new pause tests, with zero errors/skips. Tests remain NOT_RUN now.
3. Only if those checks pass, re-resolve the exact running container/image,
   bootstrap PID and its unique worker-child identity. Send ONE SIGINT to
   that worker child, not PID1/all processes; keep the parent alive to finish
   its existing exception/finally path. Observe for at most300s. This is an
   investigated graceful stop, not a claim of an already installed pause API.
4. Require actual exit, ledgerSTOPPED, matching attempt-result, reconciled
   non-reset counters and released locks; independently rehash the committed
   receipts/parts. Preserve the raw KeyboardInterrupt/error receipt and add
   an external owner-pause reason; do not relabel success or conceal failures.
   No signal escalation, docker stop/kill/pause or manual RUNNING→STOPPED edit.
   If the test or live receipt fails, retain evidence and STOP this transaction.

`docker pause` freezes processes but does not execute checkpoint/finally code
or release their locks. A SIGTERM to bootstrap PID1 can bypass child receipts.
Neither is the proposed migration pause. Python SIGINT handling is conditional
on inherited handlers and may wait for native code: verify, do not assume.
References: [Docker pause](https://docs.docker.com/reference/cli/docker/container/pause/),
[Python signal](https://docs.python.org/3.12/library/signal.html).

**B — Bounded pre-copy, with independent work alongside.**

- After A passes, let already-enabled maintenance finish a bounded catch-up
  opportunity (≤600s); no extra repair/source job is admitted. Then use an
  allowlisted metadata snapshot for a private first copy while live tails may
  continue. A live first copy is NOT a backup, stable SQLite image or cutover.
- Copy only the existing local storage + state/okx_historical, together in ONE
  relative transfer namespace preserving hardlinks/ACLs/xattrs/numeric IDs.
  No --delete/--remove-source-files, raw pruning, source removal or symlinks.
  Exclude active/incomplete copy candidates until quiescence; retain partial
  evidence in the final copy. Never trust live SQLite/WAL/SHM as accepted.
- In parallel: prepare bounded reader/range/chunk/cursor/ACL smoke requests,
  contract/docs updates and offline tests from frozen fixtures. These have no
  canonical write, manifest publication, consumer installation or engine work.
  Hash stable copied files once per inode; record source identity/size/mtime/
  ctime and destination hash. Revalidate all changed or uncertain entries at C;
  pre-copy success alone is never final checksum acceptance.

**C — Short, explicit writer freeze and verified canonical cutover.**

- Snapshot currently shows14 writable-storage historical services plus the
  read-only monitor; exact allowlist below. Refresh their identities/config
  hashes and health before any stop. No other project, stopped old container
  or new service may enter the transaction.
- Use local migration coordination that is OUTSIDE the moved OKX subtree;
  all affected jobs must be quiescent and existing shared locks respected.
  Old OKX lock inodes must not remain held across the filesystem switch.
- Preserve existing containers/image IDs and the two daily writable-layer
  heartbeat patches. No Compose recreate or replacement by a different image.
- Final joint delta copy under quiescence; check exact file set/SHA/schema/
  ownership/ACL and every hardlink equivalence class, including120 previously
  observed cross-root groups. Fresh final inventory controls acceptance, not
  that historical count. SQLite/WAL/SHM must now be a consistent stopped set.
- Target freeze budget≤600s; pre-copy/hash outside that window. If changed
  data cannot be fully verified within the bound, do NOT cut over or silently
  extend it. Keep the original canonical root usable and report the blocker.
- Only then install project-scoped canonical bind/lifecycle dependencies and
  protected underlying stubs; prove active UUID guard AND fail-closed restart/
  reboot behavior for affected services. Existing Docker restart policies
  must not bypass the mount interlock; a oneshot check alone is insufficient.
  No global Docker/fstab/DO-mount-unit change is allowed. Per-service lifecycle
  changes must be recorded in the reviewed artifact and limited to this list.
- Restart/rebind the SAME containers in dependency order; verify each sees the
  new filesystem, original image/patches and correct UID. Refresh the monitor's
  read-only bind too; do not assume existing private Docker binds follow mounts.
  Invalidate/reopen long-lived file handles, without editing user environments.
- Require actual loader reads for existing dataset families and bounded OKX
  replay/resume, Thanhvuong storage-only read/denials, unchanged shared manifest
  and endpoint/schema contracts, truthful heartbeat recovery and volume writes.
  Retain BOTH local originals and all copied evidence. Original retirement is
  a different action, not implicit approval here.

Exact15-service allowlist, common prefix `primus-historical-market-data-`:

```text
vn30f1m-vndirect-1m-1
binance-futures-metrics-5m-ethusdt-1
binance-futures-metrics-5m-1
b0-discord-monitor-1
maintenance-vn-daily-live-1
maintenance-vn30-stitch-live-1
maintenance-binance-daily-live-1
binance-orderbook-expanded-1h-1
binance-usdm-quarterly-next-1m-1
crypto-1m-core-live-1
binance-spot-1m-1
crypto-1m-live-1
binance-usdm-quarterly-1m-1
vn30f1m-vndirect-1
vn-daily-1
```

**D — Resume in background; yield deliberately, work in parallel.**

- Resume only from settled STOPPED, after active guard, source/evidence/hash,
  health, locking, capacity and original remaining-budget checks pass. Reuse
  every committed archive and2 qualified Nov1 pilot parts. If60/60 completed
  meanwhile, verify candidate instead; never start another60-input batch.
- Prepare a separately reviewed immutable source artifact with only scoped
  pause/controller/resume accounting changes; freeze normalizer/profile/native
  audit/schema/reader/dependencies. Do not mutate old consumed artifacts.
- Add cooperative pause requests to the NEXT worker, polled at safe guards;
  normal scheduled yields occur after an archive commit. Default lease: at
  most2 newly committed files, or first commit after30active minutes.30minutes
  is a SOFT lease until the current archive qualifies, not a hard per-file ETA.
  Release global locks between leases so enabled maintenance can catch up;
  no unconditional second heavy job or infinite retries on a failed gate.
- During resume, permit only independent read-only/offline work alongside;
  no second canonical writer, full-tape materialization or unbounded scan.
  Do not mark H07/H10 complete or release option/delivery endpoint before
  their actual data/contract acceptance. Native/core released endpoints remain
  distinct from this still-private derivative candidate.
- Maintenance may legitimately refresh the manifest between leases. Proposed
  narrowly delegated read-pin procedure: only `/updated_at` and the existing
  `binance_daily_matrix.audit_sha256` may differ; validate its referenced audit,
  capture exact old/new documents and bind a new immutable read-pin receipt.
  No shared manifest write, automatic latest pin, dataset/build/schema/layout/
  capability change is allowed. Any other diff stops for owner review. This
  exception is now owner-approved; initial exact pin remains37e2dcbc....

### 6.3 Proposed finite packet and acceptance

| Lane | Proposed limits; additional to unchanged live-service configurations |
| --- | --- |
| Offline pause/controller tests | 1CPU/1GiB/128PIDs,≤600wall-s/300CPU-s,≤64MiB artifact; networknone, fixture-only |
| Copy + verification | 1CPU/2GiB, one transfer≤40MiB/s,≤4hours/7200CPU-s;≤128GiB unique destination data,≤256GiB cumulative copied bytes,≤512GiB hash-read |
| Concurrent lightweight work | ≤1CPU/1GiB,≤600wall-s/300CPU-s per finite suite,≤64MiB reports; no production write |
| Final service freeze | ≤600s; exact15services plus the settled derivative attempt only |
| Resumed derivative worker | SAME2CPU/4GiB/128PIDs/768MiBtmpfs/1worker; same60inputs,32GiB including partials,512GiB expanded,105GiB free floor |
| Original accounting/deadline | SAME96000CPU-s/108000wall-s TOTAL; settled usage retained; absolute12Nov2026 12:00UTC (19:00Vietnam) continues through pauses; no extension/reset |
| Both filesystems | ≥105GiB free/100k inodes; existing prepared UUID/layout/ACL unchanged |

Copy reports/controllers live below runtime state/volume_migration; copied
data stays within the exact prepared volume project namespace. Only scoped
root-owned guard/project bind/lifecycle units may be added outside those roots,
with originals preserved. No mkfs, raw deletion, fetch/new date/symbol, image
build/pull, consumer-env edit, new endpoint publication or Git action.

Success receipts must separately show PAUSE_SETTLED, COPY_VERIFIED,
CANONICAL_CUTOVER_ACCEPTED and RESUME_STARTED (or already COMPLETE). Each is
a factual stage, not a status label to fabricate. The historical proposal's
NOT_RUN labels are superseded only by the dated receipts in§7. Originals remain allocated
on root disk: migration alone increases volume usage, does NOT yet reclaim
those root bytes. Report actual two-filesystem bytes and resource usage.

After owner approval, record the exact narrowly superseded AGENTS.md rule
and install/test the reviewed controller before touching runtime. A failed
gate stops this transaction with evidence; no forced signals, ledger edits,
mixed-root fallback, larger grant or repeated approval requests for already
admitted steps. A genuinely changed scope/limit requires a new review.

## 7. Execution evidence —10Nov2026

Owner approved the full§6 packet. Initial frozen pause tests60/60 PASS;
ONE pidfd SIGINT to the verified worker CHILD settled at10:34:28.555790UTC,
without stopping/signalling bootstrap PID1 or forcing ledger state. Parent
preserved the original KeyboardInterrupt failure receipt, ledgerSTOPPED,
7 independently reverified completed family/day archives and partialOct8.
CPU7762.669304s,wall8197.513605173677s,expanded23124719616bytes remain debited.
No original/raw/partial has been deleted. Locks released on actual exit.

Private first copy started10:40:14UTC: exact storage+state/okx_historical
joint namespace, rsync-aHAX/numeric IDs,40MiB/s,1CPU/2GiB, no delete/remove-source.
First transfer59,216,757,118bytes;15,617 stable names hash-verified,318 changed
names (22.37MB) deferred,plus18 active/partial/DB entries. The live first copy
was not accepted final data. Stopped-set delta included all deferred evidence.

Future frozen worker68/68 offline tests PASS, including cooperative pause,
scheduled post-commit leases, original parent accounting and strict metadata
read-pin negatives. Normalizer/native audit/schema/dependencies/reader remain
AST/source-frozen. Guard/transfer/lifecycle/cutover31/31 stdlib tests PASS,
including private-clone SQLitequick_check, unknown-writer block and missing
mount fail-closed. This is not a performed host reboot drill.

Actual installed rc7 wheel baseline PASS:26 nonempty loader/resample/matrix/
Deribit queries,4 CORE30 bounded64KiB/16row replay cursor-resume checks,
12,405 canonical Parquet footers (492,883,872 rows; not a full quality audit).
Program23.26s,peakRSS565,848KiB. Shared manifest remains37e2dcbc... .
The first smoke used an unavailable Aug2026 day for the raw VN alias and
failed truthfully; retained reader-before evidence. Retry uses an actual
footer timestamp (2018-01-02) and passes; no data/loader/manifest change.

Evidence root (local control state, not moved):
`/srv/primus/historical-market-data/state/volume_migration/20261110/checkpoint-first`.
Key initial receipts:pause-settled.json,settled-ledger.json,
settled-attempt-result.json,transfer-source-tests.json,
volume-controller-tests-v3.log,reader-before-retry1/reader-result.json.

### 7.1 Accepted cutover and actual resume

- COPY_VERIFIED:15,959 exact file names,104,953directories,
  60,605,319,765unique logical bytes; every file SHA/uid/gid/mode/ACL/xattr and
  exact hardlink equivalence passed.122 link groups,120 cross storage/private
  OKX; no external link/symlink/extra target or raw removal.345 final changed
  files,1,411,674,984bytes delta. Stopped SQLite clone quick_check=ok; no DB or
  WAL mutation in either accepted tree. All original trees retained intact.
- Actual freeze11:15:32.771→11:18:10.529UTC:157.76seconds (<600s). Same15
  container IDs/images/config/UID1000 and daily writable-layer patch hashes
  verified on the new filesystem. Exact project restart policies changed to
  no; mount-dependent primus-hmd-volume-services.service supervises them.
  Both binds+lifecycle are enabled; missing/wrong mounts cannot qualify startup.
  Protected underlying canonical stubs are root-owned mode000. No host reboot
  or live volume-detach drill was performed or claimed.
- After-reader:rc7 installed offline only inside ephemeral test container;
  same26 nonempty public query contracts/samples and4 cursor replays PASS.
  12,405 Parquet footers,492,883,965 rows;93 more live-tail rows than baseline
  are normal writes, not a row-count equivalence/whole quality assertion.
  Program42.05s/peakRSS571,476KiB,all inputs RO,networknone. This is migration
  acceptance, not a new full continuity/quality audit or a cache-cold benchmark.
- Actual Thanhvuong UID1001/groups996,1001: published probe/12-dataset manifest
  readable; append/create/privateOKX/staging all DENIED. Bobby create+fsync
  landed on volume. Only exact tiny probes removed. No consumer env install,
  broad ACL grant, schema/import/endpoint/shared manifest change.
- CANONICAL_CUTOVER_ACCEPTED at11:19:44.669UTC, fresh monitorpass, no blocked
  checks. Shared manifest SHA37e2dcbc... unchanged, B0 remains
  pass_with_accepted_waivers. Reader handles/replays opened before the mount
  switch should be closed/reopened; ordinary new loader calls use the same
  existing canonical path with no import/config changes.
- RESUME_STARTED at11:20:37.661UTC:attempt3,
  primus-hmd-okx-derivatives30-volume-20261110-a3, same60inputs/from7committed.
  Logs prove all7 were hash-verified/reused and DAY_START optionchainOct8.
  Original partials/counters retained;2CPU/4GiB/1worker/32GiB output/512GiB
  expanded/96000CPU-s/108000wall-s/deadline12Nov12UTC remain unchanged.
  No OOM/restarts at11:22UTC. Native derivative candidate is STILL IN_PROGRESS,
  not60/60 and NOT published. No new archive date/provider request/image build.
- Frozen sourceZIP8cf38232... and68tests are deployed unchanged. A separate
  3-test stop hook writes exactly the tested cooperative pause marker through
  the existing container mount (including host-bind loss), waits≤300s and
  never force-signals bootstrap. The finite background controller is NOT
  enabled for boot, has Restart=no and stops on actual errors/operator pause;
  only accounted scheduled day-boundary yields may continue automatically.

Receipts:copy-verified.json,sqlite-check/,cutover-mounted.json,
lifecycle-started.json,reader-after/reader-result.json,
canonical-cutover-accepted.json,resume-started.json,
resume-stop-source-tests.json,physical-capacity.json,physical-size.log.
Transfer+verification consumed775.41CPU-s,60,628,432,102copied bytes and
121,212,122,118hash-read bytes, inside the approved envelope. At11:23UTC,
actual physical paths hold22,771,765,248bytes storage plus38,299,181,056
additional OKX bytes after cross-root hardlink dedup (~56.88GiB allocated).
Volume free876.94GiB;local free146.29GiB, both above105GiB. Source retirement
has NOT happened:0bytes reclaimed on root, all original data retained at
`/srv/primus/historical-market-data/state/volume_migration/20261110/retained-local`.

Read-only monitoring (do not start a second controller/batch):

```bash
sudo systemctl status primus-hmd-volume-services.service primus-hmd-derivatives30-volume-20261110.service --no-pager
sudo journalctl -u primus-hmd-derivatives30-volume-20261110.service -f
docker logs -f primus-hmd-okx-derivatives30-volume-20261110-a3
```

The container suffix increments on scheduled leases; resume-started.json
identifies the current one. Host progress/ledger remain at the unchanged
runtime state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1 path.
Next data gate is completion/validation of THIS captured derivative candidate,
not automatic2025/BTC/older lookback fetch or raw/original pruning.

## 8. Owner-requested vda1 reclamation —10Nov2026

Owner subsequently explicitly requested freeing the accepted local duplicate
instead of retaining it after migration; this narrowly supersedes the earlier
retention-only instruction. Review/reclaim this round's safe disposable and
redundant resources at closeout, not broad Docker/other-project/raw pruning.
The new scoped exception is in AGENTS.md. No source-delete permission is
inferred for active volume data or unvalidated artifacts.

Fresh checks before retirement:actual UUID/both binds/guard pass,15 Historical
containers remain on volume, monitorpass/no blocked checks; new offline rc7
reader26queries/4bounded replay cursors/all canonical footers PASS. Full old
file inventory still exactly matches cutover (15,959files), including hardlink
classes;174 immutable raw blobs retain the exact volume inode/size/mtime/ctime/
link identity recorded when hashed. This is identity-cache revalidation, not a
claim that all raw bytes were rehashed again. All acceptance/audit/source ZIP/
failed-attempt evidence remains intact outside the retired duplicate.

Kernel mount-namespace inspection found two consumers OUTSIDE Historical:

- portal-research-preview-portal-api-1
- portal-stable-v1-0-1-portal-api-1

Their Docker metadata still says canonical host storage, but actual /data
mount roots remain the old retained-local/storage on /dev/vda1, read-only.
These readers therefore still see the pre-cutover local snapshot. Deleting
that subtree now would empty their data mount. No other-project app files,
env/secrets or configurations were read/edited; only host mount/PID/Docker
mount metadata was inspected. Asked owner for narrowly scoped same-container
restart/rebind approval; neither API has been restarted without that approval.

Independent safe retirement COMPLETED12:04:26UTC:

```text
DELETED (exact duplicate only):
/srv/primus/historical-market-data/state/volume_migration/20261110/retained-local/state/okx_historical

UNCHANGED ACTIVE COPY:
/srv/primus/historical-market-data/state/okx_historical
  -> volume-backed canonical bind, existing raw/partials/checkpoints/evidence

RETAINED, pending external-reader rebind:
/srv/primus/historical-market-data/state/volume_migration/20261110/retained-local/storage
```

No live mount/FD/mmap referenced the deleted private subtree.120 cross-root
source hardlink classes are correctly retained through their old storage
names; only additional private bytes were reclaimed, not double-counted.
Actual /dev/vda1 available bytes156,694,368,256→194,989,199,360:
**38,294,831,104bytes =35.66GiB reclaimed;181.60GiB free** at completion.
Deletion is permanent, no extra backup copy created; active volume data is
preserved and remains the authoritative copy. Batch/monitor remain healthy;
no collector pause/restart, new fetch, data repair or manifest change.

Receipts in checkpoint-first/:source-retirement-precheck.json,
source-retirement-private-intent.json,source-retirement-private-result.json,
source-retirement-remaining-storage-inventory.json.gz;
fresh reader evidence in reader-after-retry1/. The remaining storage copy is
approximately21.2GiB and must not be retired while those two mounts reference
it. Next allowed work after explicit API approval:record exact container/
image/config identity→graceful same-container restart one at a time→verify
/data is the volume filesystem and API health recovers→repeat no-reference
check→retire only that remaining old storage subtree→measure df/health again.
No broad Portal deploy/build or artifact-volume deletion is implied.

### 8.1 Approved external reader rebind and final source retirement — COMPLETE

Owner explicitly approved BOTH exact Portal API restarts10Nov2026. This is
a narrow exception to project-only lifecycle authority, not authorization to
build/redeploy Portal or change its configuration. The pending statements in
§8 describe the earlier12:04UTC snapshot; the gate is now cleared.

Executed sequentially, preview first then stable:

- `portal-research-preview-portal-api-1`: healthy after graceful SIGTERM stop
  and same-container start; actual `/data` now has volume device2048, read-only.
- `portal-stable-v1-0-1-portal-api-1`: same result; stop→healthy7.674seconds.
- Exact container IDs, image IDs, Config/HostConfig hashes and artifact mounts
  unchanged. No build/pull/recreate, app/config/env edit or artifact deletion.
- Initial preview acceptance stopped on an order-sensitive Docker Mounts-list
  hash. Reinspection confirmed unchanged Config/HostConfig and identical mount
  set; normalized ordering cleared the tooling gate. Preview was NOT restarted
  a second time. Stable was touched only after preview acceptance.
- Docker healthchecks healthy; actual in-container reader smoke for BOTH APIs:
  release manifest `pass`, unchanged SHA
  `37e2dcbc41aac00fda3320a6ee910d2bc27b86d9a21c6dab58faf57d8cfc3cde`,
  canonical Parquet header/footer readable under each existing container user.
- Post-retirement smoke also PASS as actual Linux user Thanhvuong: manifest/
  Parquet readable, canonical storage write denied, private OKX state denied.

Final retirement gate: active exact UUID/both binds/ACL/capacity guard PASS,
all15 Historical container identities/configs and actual volume mounts PASS,
fresh Discord monitor `pass` with no blocked checks. The12,542-file remaining
source inventory exactly matched its post-private-retirement golden snapshot;
no symlinks/external hardlinks or live mount/FD/mmap references remained.
Proc scan tolerated only ENOENT/ESRCH races and kernel/zombie EINVAL, not
permission or unclassified inspection failures. Prior checksum/copy and
26-query/4-cursor/12,405-footer reader acceptance receipts remain preserved.

PERMANENTLY DELETED12:18:07UTC (exact duplicate only):

```text
/srv/primus/historical-market-data/state/volume_migration/20261110/retained-local/storage
```

Its now-empty `retained-local` parent was also removed. No new backup was
created; this removes only the obsolete vda1 snapshot. Canonical storage,
private OKX raw/partials/checkpoints on the volume and all migration evidence
remain intact. No live batch/collector pause, new fetch or manifest change.

Actual `/dev/vda1` available bytes194,978,496,512→217,749,876,736:
**22,771,380,224bytes =21.21GiB additionally reclaimed;202.80GiB free**.
Combined measured cleanup across both rounds:
**61,066,211,328bytes =56.87GiB**. Volume free at completion866.51GiB;
capacity changes during the live batch, so these are timestamped measurements.
Post-cleanup: both APIs healthy,15 Historical containers running/rebound,
monitorpass, background derivative attempt4 running with no OOM/restarts.
B0 remains `pass_with_accepted_waivers`; no new gate was bypassed.

Evidence below `state/volume_migration/20261110/checkpoint-first/`:
`portal-readers-rebind-plan.json`, per-API restart-intent/rebind-result JSON,
`portal-readers-rebind-result.json`, `source-retirement-storage-intent.json`,
`source-retirement-storage-result.json`, `post-retirement-reader-smoke.json`.
The earlier receipts and retained inventory are kept for audit, not pruned.

## 9. Additional350GiB and shared CI headroom — applied10Nov2026

Owner requested new capacity with about200GB for CI. Actual device1,000→
1,350GiB; ext4 grown online21:20Vietnam to353,894,400×4KiB blocks. Exact
UUID/canonical binds unchanged; no mkfs/unmount/move/CI ACL/image/fetch/publish.
Applied configs/hmd_volume_shared_20261110.json to the existing root-owned
project policy atomically:volume floor305GiB=200GiB conservative additional
CI headroom+105GiB safety; local105GiB unchanged. NOT a hard CI quota. Existing
CI usage is not subtracted from headroom. Accepted HMD growth≈893.18GiB.
15guard/policy tests and actual guard/reader-manifest/small-footer smokePASS.

GlobalOOM/reboot interrupted attempt7 at15/60. All15 HMD services stopped;
HostConfig drift blocks restart, monitor stale. Failed HMD retry loop stopped,
no registry refresh/ledger reset/container start. Capacity is not batch/release
acceptance. Linked report lists actual evidence and separate recovery gates.
