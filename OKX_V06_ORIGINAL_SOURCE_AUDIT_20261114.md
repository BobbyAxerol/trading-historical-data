# V06-SA1 — original committed-source audit, 14 November 2026

**Current override:** original queue stopped before any audit worker; R1 source
recovery below supersedes its registration only, never its cap/clock/costs.

## 1. Status / approval

SOURCE_IMPLEMENTED / NOT_REGISTERED at this commit. Bobby's active ordered
completion goal auto-approves recommended in-scope transitions; this is a NEW
finite read-only V06 acceptance stage, not capture 4, an old retry or a reset.
Registration may queue one normal-slot controller only after the separately
committed exact source/config check. No additional provider requests.

## 2. Objective

Actually reconcile both stopped original journals against every retained raw
response, physical Parquet page, current-event digest/locator and requested
native grid. Preserve missing/quarantined/partial/lifecycle evidence explicitly.
Source consistency is not full V06 release or earliest-history certification.

## 3. Scope / non-goals

Original frozen 1,533 minute + 20 metric tasks, 1,179 initialized windows and
116,131 committed pages; 34,622,248 recorded written rows include reused prefix.
No current-registry discovery, GET, new capture, original SQL/Parquet write,
WAL checkpoint, row clipping, listing inference, compaction, reader benchmark,
manifest/ACL change, package install, image build/pull, timer or raw deletion.
Perpetual/metrics and dated-source lifecycle dispositions remain independent.

## 4. Inputs / prerequisites

Original private root:
`/srv/primus/historical-market-data/state/okx_historical/phase_venue_compat/20261114-v06-v1`.
Capture 3 CID `796b13d9c13c54e97d0b7d34295f42d41ed9a18e2dec9533561363ff474a4bff`
is actually exited 0/noOOM/restart 0 at 17:55:23 UTC. Result, registration and
full-plan pins are the exact three constants in the new runtime. Canonical
manifest read pin stays `dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8`.
Fresh actual writer profile/terminal, active bind/identity/policy/boot, healthy
monitor, ordinary build slot and five existing leases are mandatory. All four
known manifest holders must be actually terminal at worker admission; this
does not assert their data passed. Original DB signatures remain integer ns.

## 5. Detailed guide / reuse

[Acceptance source and invariants](OKX_V06_READ_ONLY_ACCEPTANCE_PREPARATION_20261114.md),
[actual source/lifecycle witnesses](OKX_V06_CAPTURE_CLOSEOUT_20261114.md),
implementation_plan H02/H06/H07/H10 and unified guide H06/H07/H10. Reuse
original native request/normalizer/schema, same-inode immutable inventory,
page/current/grid auditors, source closure packer, actual metering, monitor,
mount guard, private exclusive/fsynced evidence and normal-slot validator.

## 6. Deliverables

- `collectors/okx/venue_capture_acceptance.py`: exact frozen-plan membership,
  two-journal orchestration and streamed evidence; no writer constructor.
- Existing `venue_readonly_inventory.py`: close suspended cursors before the
  immutable DB, preserving the original failure rather than unraisable cleanup.
- `tools/okx_overnight/v06_audit_runtime.py`: finite ordinary-slot queue,
  actual offline profile acknowledgment, original anchored hashes, metering
  and final terminal settlement. Not a publisher or long-running updater.
- Matching generated fixtures and separately committed
  `configs/okx_v06_source_audit_20261114.json` (PROPOSED until registered).
- Private output root `state/okx_historical/phase_venue_acceptance/20261114-source-v1`:
  source.zip, registration, exact command, launch, tests, DB pins, streamed
  physical witnesses/window reports, actual terminal and completion/failure.

## 7. Ordered execution / literal runner

1. Review focused source + tiny fixture results; verify live DR3/V06 frozen
   closures/ZIPs/seven startup pins unchanged; commit exact source.
2. Pack and separately commit the deterministic closure/member pins and
   this fixed cap/clock/config. Refuse any dirty closure or config byte.
3. Invoke the EXISTING module only with the goal approval guard and limits
   applied BEFORE its imports, from the physical repository:

```bash
PRIMUS_HMD_V06_AUDIT_20261114_APPROVED=approved /usr/bin/python3 -I -B -c 'import os,resource,signal,sys; os.sched_setaffinity(0,{min(os.sched_getaffinity(0))}); resource.setrlimit(resource.RLIMIT_AS,(536870912,536870912)); resource.setrlimit(resource.RLIMIT_CPU,(355,360)); signal.alarm(120); sys.path.insert(0,"/srv/primus/src/historical-market-data"); from tools.okx_overnight.v06_audit_runtime import register; register()'
```

4. The named one-shot unit calls Bobby's `/usr/local/bin/primus-build --wait`
   without a sudo prefix on that launcher. A busy slot queues; never bypass
   DR3, borrow its cap or infer completion from a lock/service alone.
5. On admission, recheck all actual holders, pins, fresh guards and fixed
   remaining six-hour window. Apply the controller's OWN normal scope limits;
   launch exactly one frozen existing-image worker. Actual Docker+kernel+
   offline/mount checks and matching codec fixtures precede original DB reads.
6. Anchored chunked hashes pin both DBs; immutable inventory independently
   rehashes the same original inode. Match ALL initialized windows against
   the frozen plan before payload. Audit one <=300 minute/100 metric page,
   source/current digests/locators and grid gaps at a time. Stream evidence;
   do not collect the history or all event keys into RAM.
7. Reconcile native global counts; preserve pending and uninitialized tasks.
   Recheck witnessed root/folder/leaf integer identities, stream digest and
   both original DB hashes. Finish only with an actual qualified clean exit
   and bounded final-tail/controller/output accounting. Report, never publish.

## 8. Tests / measured evidence

The preceding 146 generated source/SQLite fixtures PASS/0skip (1.842795 wall
seconds including imports, 0.953240 CPU, 31,996 KiB peak RSS). New finite
runtime fixtures cover real generated anchored-FD hashing, every sidecar,
short read/cap failure, symlink/signature drift, directory/leaf witnesses,
profile/security/mount drift, bootstrap pins, timeout-only observation retries,
terminal/resource-tail settlement and a simulated one-start controller.
The simulated controller is NOT real Docker/kernel/codec/original-data evidence.
Fresh combined results are appended after execution. Matching image codec
tests and original-source audit remain NOT_RUN at source registration.

## 9. Exact finite runtime / resource envelope

- Preparation clock starts **14Nov18:18:47 UTC**, epoch **1794680327**, including
  this source/test preparation. Hard deadline **15Nov12:00:00 UTC**; no rolling
  renewal. Worker admission requires the full six-hour window plus 60 seconds;
  latest admission is 15Nov05:59 UTC. Queue expiration is not a retry grant.
- ONE new container start, zero retries. Independent total **12,000 CPU-s /
  128 GiB read+decode / 128 MiB temp / 256 MiB all new output**, worker <=6h.
  Capture/DR3 and all older known/unknown costs remain unchanged and retained.
- Tiny stdlib preparation: one CPU affinity/512 MiB address space/360 CPU-s;
  full 360 CPU charged even when actual usage is smaller. Actual queue/controller
  <=0.25 CPU/512 MiB/no swap/64 tasks; own normal scope is verified before
  worker. Full 180 controller CPU and 512 MiB controller read reserve included.
- Worker **2 CPU/2 GiB/no swap/128 PIDs**, rootfs read-only, network none,
  cap-drop ALL/no-new-privileges, UID/GID1000:1000. Existing pinned image
  `sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45`;
  no build/pull. Aggregate shared parent remains 3 CPU/8 GiB.
- Read debit 768 MiB includes 256 MiB preparation + 512 MiB controller. Worker
  charges MAX(explicit read+decode, actual rchar), actual cgroup/process CPU,
  RSS and whole output/temp; no OS-cache-free-read assumption. All DB hash
  passes, SQL reads, tests and evidence rereads count. Final tail reserves
  30 CPU-s/1 MiB read, 16 MiB control/output and 4 MiB Docker log allowance.
- Read-only original input/storage/control/monitor/identity/policy mounts;
  only new private output and the five existing lock FDs writable. No new
  writer on original capture. Source ZIP tmpfs32 MiB; fixture scratch is metered.
- Fresh host MemAvailable >=4 GiB, volume >=305 GiB and local >=105 GiB free,
  >=100k free inodes on both; exact active-volume guard at admission, continued
  identity/device/boot/monitor checks. Source is frozen independently of DR3.

## 10. Exit criteria / what is NOT certified

Actual `V06_ORIGINAL_COMMITTED_SOURCE_CURRENT_GRID_AUDITED_NOT_RELEASE` result
requires all 116,131 original pages, matching written/unchanged/revision counts,
exact source/current locators and physical identity/hash witnesses; independent
controller settlement additionally requires actual clean terminal and all caps.
No missing task becomes EOF. Per-request grid sums are not a deduped whole-plan
union. All `data_accepted`, `source_history_complete`, `consumer_released`,
compaction and reader-benchmark flags remain false. Historical delivery identity,
accepted38-day overlap, pending/quarantine disposition, compacted reader/index
and actual DuckDB/chunk/cursor/RAM benchmarks remain required before release.

## 11. Stop / recovery

Changed pins/identity/source digest/locator, revision, sidecar, foreign request,
resource/clock/health failure STOP and retain every original/candidate/evidence.
Read-only inspect timeouts may retry at most three observations, never launch.
A timed-out Docker start can only discover/qualify the exact unique registered
worker; never run again. On controller failure, only the fully profile-verified
new worker may receive USR1 for its Python evidence-preserving exit. No kill9,
old-worker signal, other-project interference, forced journal edit, cap refund,
silent repin, automatic retry, data deletion or false acceptance.

## 12. Handoff / cleanup

Focused local commits only, no push/merge. Register the exact source/config
before queue activation; record actual unit/CID/profile/tests/result hashes,
costs and unresolved coverage after execution. Generated fixtures clean their
own temporary data. Do not prune retained source/raw/DB/Parquet/evidence. B0
remains historical `pass_with_accepted_waivers`; next actual gate is the source
audit, followed by product/lifecycle/overlap/reader acceptance and H10 release.

### Actual combined source verification —18:53 UTC14Nov

158 tiny generated source/SQLite/runtime fixtures PASS, zero skips;
1.948006 wall seconds including imports / 1.093067 CPU / 34,652 KiB peak RSS.
No original DB, Parquet or new runtime was accessed. Both frozen worker
closures (126 DR3 + 43 V06 members), both ZIPs, all seven DR3 startup pins and
the canonical manifest independently MATCH. New source changes are outside
both frozen closures. These results are not actual Docker/image/original-source
acceptance. No registration or worker start has been consumed at this point.

### Committed frozen source packet —18:56 UTC14Nov

Source commit `073a1911252c62ad2056649350ee7385d0a66804` is byte-identical
for all 128 closure members. ZIP 478,675 bytes, SHA256
`09bde7bdd2e7a2519ec2baa317ab2745fbfba49e99c25de4aec868e9a12e84ee`.
The separate exact config records that source, the three original pins,
unchanged canonical manifest, fixed clock/caps and one start/zero retry.
Queue activation is still NOT_RUN at config commit. The source/config check
requires committed Git bytes; no dirty source is silently frozen as a release.

### Actual registration / verified ordinary-slot wait —18:59 UTC14Nov

Config commit `a7ce7bd` preceded registration. The exact bounded command above
returned exit0 and `V06_AUDIT_ORDINARY_SLOT_WAIT_NOT_WORKER_START`.
Registration epoch1794682678.1663804 (18:57:58UTC), SHA256
`b842481809441eef3967c9af21123657c3c1ea8cf2fe444955a3961ca2404fe6`.
Frozen128member ZIP independently MATCHES `09bde7bd...`; original integer DB
signatures retained, neither original DB opened/hashed at registration.

Actual `primus-hmd-okx-v06-source-audit-20261114.service` is active/running,
host MainPID3741229, cgroup under `primus-build.slice`, CPUQuota250ms/s,
MemoryMax536870912/MemorySwapMax0/TasksMax64. Host `/proc` independently shows
`primus-build`, `locks_lock_inode_wait`, FD3 on the ordinary slot lock,
0.0% CPU/about10MiB RSS. The sandbox has a different PID namespace; its missing
PID was NOT treated as a terminal worker and no restart was attempted.

Exact audit container-name query returns no container; launch.json and
worker-registration.json are absent. Thus worker starts consumed0/1, actual
matching codec tests and full audit still NOT_RUN. The queue does not bypass
or signal DR3. Fresh DR3 exact CID remains running/noOOM/restart0 in
FORWARD_RECONCILIATION, charged47045.619447CPU/read57218047873B/temp34996498432B,
full acceptance false. Original capture/DR3 budgets/checkpoints are unchanged.
Publication must not race this queued/running manifest-pinned stage; preserve
normal-slot ordering and independently inspect any newly launched holder.

Fresh free bytes: root206118076416; market-data volume1141473849344. No raw,
Parquet, DB or evidence cleanup was performed. Generated tests clean only
their own temporary fixtures. Full source/caps/clock remain fixed, not renewed
when this queue eventually acquires the slot.

## R1 zero-worker queue recovery,14Nov2026

### 1. Status / authority

SOURCE_FIXTURE_PASS / R1_NOT_REGISTERED. Ordered completion goal auto-approves
this finite in-scope recovery, not a consumed-worker retry. Fresh actual old
unit observation: inactive/dead, MainPID0, Result success/ExecMainStatus0;
exact container-name query empty, launch/command/worker-registration absent.
Worker starts consumed0/1. Original DR3 continues running/noOOM/restart0.

### 2. Objective

Prevent an identified bootstrap/settlement bug before consuming the single
audit worker: strict market JSON parses fractional control epochs into Decimal,
making Decimal-minus-float fail; encoding a Decimal epoch also becomes a string.
Fractional CPU accounting would then be falsely rejected by exact type checks.

### 3. Scope / non-goals

Control JSON parser, zero-worker predecessor admission and conserved accounting
only. No market normalizer/grid/precision change, DB access/write, GET, capture4,
old unit restart, DR3 interruption, publication, install, timer or raw deletion.

### 4. Inputs / prerequisites

Preserve original source ZIP09bde7bd... and registrationb8424818... unchanged.
Verified old allocation499712B/three files/temp0. Check those authentic hashes,
actual inactive unit, no named container or start artifacts and bounded retained
allocation before new registration. All original input/manifest/identity pins
and actual writer terminal/monitor/mount/ordinary-slot/five-lease gates remain.

### 5. Guide / reuse

Reuse sections5–12 above and existing V06 acceptance modules. `control_json`
reuses duplicate/nonfinite validation, preserves finite binary control clocks
and exact integer signatures. Market prices/quantities retain `strict_json`'s
Decimal; this is not a float conversion of canonical market data.

### 6. Deliverables

Same `v06_audit_runtime.py` and matching runtime regressions. Separate immutable
root `phase_venue_acceptance/20261114-source-r1`, service/container name suffix
`-r1`, config `configs/okx_v06_source_audit_r1_20261114.json`. Original generation
is preserved, not edited or relaunched. Source/config precede registration.

### 7. Ordered runner

Tiny source/SQLite regression → authentic predecessor/pin checks → source commit
→ separately committed exact config → SAME bounded register command in section7
→ ordinary build-slot wait → actual profile+codec fixtures → original audit →
genuine terminal/accounting. The command calls updated committed runtime; do not
invoke the old frozen queue. One actual audit worker total, zero retry.

### 8. Tests

New fixtures exercise fractional registered/worker/deadline clocks, encoded
round-trip without strings, >2**53 integer ns signatures, fractional CPU terminal
settlement, duplicate/nonfinite/float-overflow rejection and unchanged exact
market Decimal. Synthetic predecessor checks reject live/missing-start/over-cap
evidence; simulated controller now uses fractional real-JSON controls.15runtime
fixtures PASS/0skip,0.321031wall/0.364615CPU/31072KiB peak RSS. Combined source
results and actual registration are appended below; these are not original-data
or real Docker codec certification.

### 9. Exact resources / accounting

SAME prep epoch1794680327 and hard deadline1794744000; six-hour worker window
plus60s still required at admission. SAME total12000CPU/128GiBread+decode/
128MiBtemp/256MiBALLoutput. Old full360prep+180controller=540CPU,768MiBread,
16MiBout are retained even though the queue used little CPU; no refund. Old
actual temp0 is independently checked, not an unused cap charged as actual.
New360prep+180controller makes1080CPU floor; read reserve1.5GiB, output reserve
32MiB include both generations. Settlement retains prior16MiBout plus actual
new allocation and4MiB log allowance; final30CPU/1MiBread tail unchanged.
Actual profiles remain2CPU2GiB worker,0.25CPU512MiB controller, no swap/network,
shared3CPU8GiB parent. Preparation1CPU/512MiB/355soft360hardCPU before imports.

### 10. Exit criteria

Only actual matching-codec, complete original audit and clean terminal bounded
settlement can pass this source stage. Source fixture/zero-worker stop/queue
registration do not certify market history, product identity or reader release.

### 11. Stops / recovery

Unknown/live old unit, any old worker/start artifact, pin/cost/clock/profile drift
stops before registration. No reset/second actual worker, silent re-pin, changed
source in a running ZIP, cleanup or deadline renewal. Preserve all evidence.

### 12. Handoff

Commit focused source/config/evidence separately. Carry unresolved empty/pending,
uninitialized/quarantined/lifecycle gates into product acceptance. Publication
must inspect this new pending queue/worker as well as all four earlier holders;
never race a manifest CAS against registered readers. No user env/timer change.

### R1 combined source verification

161 tiny generated source/SQLite/runtime tests PASS/0skip,5.036441wall including
imports/2.052373CPU/34160KiB peak RSS, within oneCPU/512MiB/15CPU/30wall diagnostic.
No original DB/payload or codec worker ran. Fresh actual predecessor validation
preserves all540CPU/768MiBread/16MiBout, temp0,499712allocatedB/three files.
All126DR3/43V06 frozen members, both ZIPs, seven actual DR3 startup receipts and
the canonical manifest independently MATCH after these edits. R1 queue/start
remain NOT_RUN until separate source/config commits.

### R1 actual committed registration —19:23UTC14Nov

Sourcec8710d1 and separate configdca7b0f preceded actual registration at
epoch1794684179.8060043 (19:22:59UTC), SHA256
`97c7bb9b627be0ddd6242bc85237f1b0c4beeff66e235633e5cab9e8630db438`.
Frozen128memberZIP SHA256
`d9d92b79daa43e667e311e712855eb80ced52693c44ed3153c125cf3ba24a26a`;
source-packetSHAe7647c87379722fc4ada4e4f918c4252fc3d54f2da908467cbc30adf5776d4da.
Registration retains prior540CPU/768MiBread/16MiBout/temp0; combinedCPUfloor1080,
readdebit1610612736B/outputreserve33554432B. Original cap/clock unchanged.

Actual service `primus-hmd-okx-v06-source-audit-20261114-r1.service` active,
MainPID3886077; host namespace independently shows primus-build waiting
locks_lock_inode_wait. Actual cgroup under primus-build.slice, CPUQuota250ms/s,
MemoryMax536870912/MemorySwapMax0/TasksMax64. Exact named Docker query empty,
launch/worker-registration absent:0/1audit starts, no original DB opened.
Old queue remains stopped/zero-start and retains all three files/499712B.
DR3 actual CID remains running/noOOM/restart0. No GET/CAS/timer/env/raw cleanup.
