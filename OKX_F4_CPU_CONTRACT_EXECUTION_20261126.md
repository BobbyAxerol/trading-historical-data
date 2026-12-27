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

## Owner-approved cache cleanup —26Nov10:56–10:59UTC

Owner replied “Duyệt hết nhé” to the explicit unused Docker build-cache
cleanup older than24hours, followed by guard/readmission within the SAME
card clocks and quotas. This supersedes the cleanup-not-authorized status
above ONLY for that exact cache scope; it does not permit image, container,
volume, raw/evidence deletion, another-project change or reserve reduction.

Executed on the verified rootful Docker builder:

```sh
sudo -n docker builder prune --force --filter until=24h
sudo -n docker builder prune --all --force --filter until=24h
```

Docker reported319.8MB and62.46MB reclaimed respectively, approximately
382.26MB total at Docker's displayed precision. The second command includes
unused internal/frontend BUILD CACHE, not Docker image/tag deletion. No
image/container/volume/data was deleted; cache is regenerable by later
builds, although the removed cache entries have no retained backup.

The former1.165GB reclaimable estimate was NOT an older-than24h physical
reclamation guarantee. After cleanup Docker reports2.344GB build cache,
845.7MB reclaimable overall; this does not prove that any further bytes
meet the approved age/reference filters. Do not prune younger cache or
images to force the reserve gate.

Actual10:59:24UTC filesystem observation:

| Filesystem | Available bytes | Available GiB |
| --- | ---: | ---: |
| `/dev/vda1` |110,824,435,712|103.2133|
| `/dev/sda` market-data volume |1,082,106,822,656|1,007.7914|

The unchanged active-volume guard still returns `BLOCKED` / filesystem
free bytes/inodes below reserve. Root free bytes remain1,918,455,808B
(1.7867GiB) below105GiB. Other host activity changed root utilization
between observations; the filesystem delta MUST NOT be described as the
cache command's reclaimed size or attributed to an unverified project.

Original F4 coordinator is still terminal:MainPID0/exit1/NRestarts0.
No stopped coordinator was restarted; no new qualification, CREATE,
provider call, publication or updater was started in this cleanup round.
Old STOP,4,278s cumulative observed wait, costs and unused starts remain
retained. No deadline or budget was refreshed. No tests were rerun because
this round changed only cache and this evidence document, not source code.

Read-only scoped image inventory finds five tagged HMD images. Four have
container references; only `phase-g-7bc78fe53718` has no matching reference
in that snapshot. Its displayed892MB size is neither sufficient to cover
the current deficit nor proof of unique reclaimable bytes. NO image was
removed or selected for deletion.

Next allowed gate: recover root headroom WITHOUT lowering the105GiB floor,
then fresh guard and an explicit append-only readmission retaining this
STOP and the original fixed clocks. Additional cleanup outside unused
build cache older than24h needs its own resolved targets and owner authority.
If root headroom does not recover before the card's latest admission,
retain the STOP; this cleanup approval does not extend that clock.

## Root guard recovered; approved fifteen-service restoration —26Nov11UTC

Owner subsequently approved unused-image cleanup. Before deleting anything,
fresh root availability recovered to120,215,109,632B (about111.96GiB) and
the unchanged guard returned `ACTIVE_BINDINGS_VERIFIED`. This improvement
was observed BEFORE any image deletion and is NOT credited to this session.
No image was deleted; reclaiming more was no longer necessary for admission.

A different gate then failed: `F4COST_FRESH_MONITOR_BEFORE_START`. The15
registered live/monitor containers repeatedly started and exited130/noOOM.
Read-only lifecycle journal identifies the actual cause: its Nov10 heartbeat
patch check rejects the already owner-approved Nov21 VN-M1-R1 maintenance
module, then its existing finally-block stops all15. The service had164
restarts by the bounded diagnostic; this is not a new F4 worker failure.

Owner explicitly replied “Cho khôi phục đúng15container live/monitor”:
same containers/image/config/checkpoints, no build/recreate/one-shot replay.
Stopped only the project lifecycle's restart loop, cleanly. Source review
confirmed the EXACT approved Nov21 deployed maintenance/helper hashes from
`VN_DAILY_RETRY_RECOVERY_20261121.md`; source in the containers was NOT
overwritten or reverted. The other maintenance container's patch is intact.

The additive lifecycle correction accepts only the exact VN-M1-R1 container,
base-image and original-patch lineage plus ALL three approved module hashes.
Unknown modules/identities/helper drift still fail closed. Original registry,
Config/HostConfig/mount/UUID checks and every other service stay unchanged.
No VN recovery grant, request quota or expired one-use cycle is renewed.

Before deployment:26 tiny lifecycle/volume-guard stdlib fixtures PASS0skip;
all15 actual IDs/images/Config/HostConfig hashes PASS against the original
root-protected registry. Registry SHA256 remains
`ba92871dbf54d128ff2736e93729cb10bd710020c39549714453f0806be3aac4`.
The actual added VN helper is independently SHA-checked from its stopped
container against the approved hash, without running it or opening secrets.
This source/preflight result is NOT yet actual service restoration or F4
qualification; those gates require fresh observations after deployment.

Installed the reviewed lifecycle correction at source commit84494c3.
Repository and root-owned installed helper SHA256 both
`0bc0503c8482140219907274399ad3dfb5974bb5a3769fe2f5956da461cf14be`;
root-protected registry SHA remains unchanged. At11:22UTC all15 existing
live/monitor containers are Running, the four old one-shots remain exited,
and the same lifecycle unit is active with no further restart. No container
code/image/config/checkpoint or consumer environment was changed.

Two old daily-source heartbeats initially remain stale because their exact
installed sleeping helper publishes every300seconds, not immediately on
startup. Both actual processes are alive/sleeping; every other expected
heartbeat passes. Wait for the real collector/monitor cycle, never write a
fake heartbeat or weaken freshness to admit F4.

## Append-only readmission preparation; same CPU-CONTRACT clock

The owner-approved re-admission uses a NEW controller directory/unit, not
the stopped coordinator. It authenticates all SIX original pre-admission
files, including STOP, committed authority, failed result and1second wait.
Every queued action adds its own wait to the original4,277+1seconds; the
14,400second cumulative cap,26Nov13UTC latest admission and16UTC PREP end
remain unchanged. The financial/source root and native132/133 remain unused
until actual fresh host/health/financial admission. No extra market start,
GET, CPU/read/output quota or reset is introduced.

Readmission source regression52tests PASS0skip,0.733s. Fresh original-ledger
mode=ro RAM-clone preflight again PASS:113financial/207shared original rows,
full old-row SHA `bde0f5b1f845c8b609f628e155cb28c8da9e434057cbc36f8682ca778986b193`,
unchanged inclusive accounting, exact6holds/linked12,000CPU-s on RAM only.
Runtime qualification/publication are NOT implied by these preflight tests.

26Nov11:29UTC actual restoration acceptance:15/15 live/monitor containers
Running, lifecycle active/running/NRestarts0; the real monitor is now PASS,
zero blocked checks, operational status `pass_with_accepted_waivers`.
The delayed daily heartbeats arrived from their actual processes; no manual
heartbeat write, freshness waiver or one-shot replay was used.

Readmission coordination retains a required source-freeze/pin boundary:
`qualify` ends after begin/freeze132, then a separate reviewed checksum Git
commit; `continue_a` runs132 and freezes133, then another separate pin
commit; `continue_b` runs133/full finite/ongoing. Every action still uses
the ordinary launcher, original plan/order/clock/accounting and unused
starts. A committed pin precheck precedes any native intent or memory wait;
the native's full frozen-source verification remains unchanged. These
neutral metadata boundaries release the slot and do not authorize a retry.

Final focused regression54tests PASS0skip (0.765s); source commit78164e4.
At11:34:33UTC monitor PASS/zero blocked checks and all15 exact registered
containers remain Running/noOOM; lifecycle NRestarts0. Independent Docker
inspection confirms IDs/images/Config unchanged and registry SHA unchanged.

New idle readmission unit
`primus-hmd-okx-f4-cpu-contract-readmission-prepare-20261126.service` is
active, waiting for the ordinary shared slot at `begin`. The existing slot
belongs to a Portal verification in `/home/bobby/portal-v16-work`; no other
session was interrupted or messaged. No financial/root activation, native,
CREATE, renewal GET, market or updater start occurred in this waiting phase.
The queued handshake retains the fixed13UTC latest-admission gate and all
old wait/debits. If admitted it stops neutrally after the first freeze for
the mandatory separate committed pin; it cannot silently skip that gate.

## Actual begin/freeze PASS; expired clock, no native start

Read-only closeout26Nov23:56VN:the ordinary slot admitted begin at19:33:49VN
and freeze132 at19:34:43VN. Both queue results are actual exit0; coordinator
terminated successfully at `NATIVE_A_PIN_COMMIT_REQUIRED`, not FAILED and
not OOM. No action retry, worker restart or market work occurred.

Financial activation appended exactly the approved PREP/CPU_SUPPLEMENT:
6pending holds, all original rows unchanged, shared ledger0pending/0newGET.
Inclusive finite274,790.367CPU-s, F4200,344.812CPU-s, whole432,101.473CPU-s
remain inside the exact approved aggregate caps. These totals INCLUDE full
pending holds; they are not measured CPU consumption or refundable credit.

Cumulative wait is8,034seconds =4,277retained+1oldfailed+3,706begin+50freeze;
6,366seconds remain under14,400, but the fixed clock is independently expired.
The source-only freeze posts60CPU-s/128MiBread/16MiBout; actual own-cgroup
CPU15.578966s, wall15.939862s. All other preparation/control/source costs
remain covered by the same full5,000CPU-s PREP, never an additional grant.

Separate factual pin record for the preserved132freeze:

| Field | Observed value |
| --- | --- |
| source commit | `b325de67dfd8c3e0d74c9357b32a2b7c4d25a853` |
| source ZIP SHA256 | `72b727644a57f4bc62ac52b197cb6ba0628b78b0ada785741490288d02749630` |
| config SHA256 | `7204bfd6bab6a88d862f90a945fa823b78eb19b72e6c092df095620f1e01ce14` |
| expected test-ID SHA256 | `b530d5370c3ce8eeb7e7b325d01a290c2ef4acc0f474acf946284ff48f5fa3ce` |
| source members |559, exact ZIP membership and EVERY member SHA verified |
| discovered tests |1692, NOT executed in this freeze |
| native/real matching starts |0/0 |

The preserved ZIP/config/authority are NOT edited or replaced by this pin
record. Atcloseout native132has no start intent; no matching/CREATE/
commission intent exists. READmanifest stays
`fa7db6b2793b30458d78245560b00002a1c11f9e8da9ab71cd153cc6dfdab41c`.
All15registered live/monitor containers remain Running, lifecycleNRestarts0,
monitorPASS/zero blocked checks and active-volume guardPASS.

Current latest admission20:00VN and PREP end23:00VN26Nov are both expired.
No resume/native/test/provider/publication/updater is started after expiry.
Recording this closeout/pin is NOT clock renewal or fresh qualification.
Any clock continuation must be explicitly approved, append-only, retain
this freeze and every debit, and still pass whole remaining FIT.
