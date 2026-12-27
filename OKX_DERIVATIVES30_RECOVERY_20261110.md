# H07 derivative30 — owner-approved recovery10Nov2026

Status: implementation/test PASS; TWO_DAILY_DEPLOYED_SAME_CONTAINER_IMAGE;
owner approved exact read pin; attempt2 RUNNING since10Nov2026 09:32:35UTC.
Owner approved the proposed finite repair/resume and requested immediate run.
No shared release R, archive fetch, raw deletion or engine integration.

## 1. Actual stop and preserved work

Attempt1 stopped09Nov2026 10:01:31UTC (17:01VN), exit1/OOM=false.
Expected-heartbeats monitor was blocked09:56:31–10:01:31UTC. The maintenance
VN daily scheduler becomes due16:35VN, emits one heartbeat then blocks on
maintenance/single_heavy; FileLock previously waited without a callback.
The monitor correctly becomes stale after20minutes. First VN daily fetch
starts at10:01:31UTC immediately after the stopped batch releases the lock.
This explains the observed cycle without blaming archive corruption/OOM.

5/60day files committed,69,583,112messages/1,147,092,451Parquet bytes:
delivery05–07Oct and options05–06Oct. Option07Oct stopped at19,972,096
messages;351,900,992-byte pending file is NOT a qualified checkpoint.
Retain it, reprocess only this uncommitted file, rehash/reuse completed days
and the2qualified Nov1pilot parts.53new normalizations remain.

Original plan7aeaf1b0db580e6f28a2cff18fd9665468bd05c5084eb7db555fa4068727d511.
Prior ledger counters:4128.431211CPU-s,4492.567400875501wall-s,
12,431,017,984expanded-read bytes. No counter reset; original packet/source
and snapshots of failed attempt/ledger are pinned in a separate grant.

## 2. Fix, tests and safe deployment

FileLock's existing default behavior stays unchanged. Maintenance opts into
nonblocking polls,30second callback,108000second timeout. Heartbeat uses
sleeping/activity=waiting_for_lock with elapsed/lock name; an existing error
is preserved. Only after acquiring the lock does it report running.
Monitor thresholds, dataset registry and source-data checks are unchanged.

52/52 offline frozen-worker/recovery/reader/monitor tests PASS, zero skipped.
13/13 actual-runtime lock/heartbeat/maintenance/B0 tests PASS for each daily.
First recovery check had2missing-contract-fixture errors, not source data
failures; retained under recovery-20261110-failed-check-1 before adding the
fixture and obtaining52/52PASS. No failed evidence was deleted.

Two old running containers have config IDs6c969586... and2dad212f...;
Docker cannot resolve these old image records for a new container. Replacing
them with the current maintenance tag would change gate/config/source;
that alternative was not executed. Preserve each EXISTING container/image,
test against its own runtime, store its original modules, stop one, copy only
the two tested modules from its hash-pinned artifact, then start it again.
Keep its original gate/argv/env/mounts/resources. Do not recreate/rebase or
build/pull any image. Source payload comes from runtime release artifacts,
never from a checkout bind mount.

Artifacts:
`/srv/primus/historical-market-data/releases/maintenance-heartbeat/20261110-container-preserving`.
Each service retains original modules, ZIP/metadata/file hashes and test log.
Patch persists in its writable layer across restart, NOT Compose recreate.
Future recreation must explicitly reapply/verify this artifact or ship a
separately reviewed image; do not silently redeploy the old unpatched image.

## 3. Finite recovery envelope and commands

| Control | Approved total / action |
|---|---|
| Scope |Same60captured UTC05Oct–03Nov2026 ETH option/delivery archives |
| CPU/RAM |2vCPU,4GiB,128PIDs,768MiBtmpfs,1normalization worker |
| CPU/wall |96000CPU-s/108000wall-s TOTAL, including attempt1 |
| Deadline |2026-11-12T12:00:00Z =12Nov2026 19:00Asia/Saigon |
| Storage |≤32GiB output including retained partials;≥105GiBfree |
| Expanded |≤512GiB cumulative streamed READ, not extracted disk |
| Gates |Same heavy locks; monitor fresh/pass, bounded300s pause, authority pin |
| Network/release |0provider requests/new archives; no shared publication/consumer install |

Original packet/source remain immutable. New recovery source differs from
the frozen ZIP only in derivative_batch.py accounting/progress plus test
code/fixture; normalizer/profile/audit/reader/dependency modules stay frozen.
Separate budget-extension-20261110.json pins original and reviewed recovery
source, old failure/log/ledger; ledger retains the ORIGINAL plan binding.

```bash
cd /srv/primus/src/historical-market-data
PRIMUS_HMD_HEARTBEAT_RECOVERY_20261110_APPROVED=approved \
  /usr/bin/python3 -I -B tools/fix_maintenance_heartbeat_wait.py --deploy
PRIMUS_HMD_DERIVATIVES30_RECOVERY_20261110_APPROVED=approved \
  PRIMUS_HMD_MANIFEST_READ_PIN_20261110_APPROVED=approved \
  /usr/bin/python3 -I -B tools/resume_okx_derivatives30_20261110.py --check
PRIMUS_HMD_DERIVATIVES30_RECOVERY_20261110_APPROVED=approved \
  PRIMUS_HMD_MANIFEST_READ_PIN_20261110_APPROVED=approved \
  /usr/bin/python3 -I -B tools/resume_okx_derivatives30_20261110.py --run
```

These are fixed one-off recovery commands, not permission for future batches.
Do not rerun check/deploy after consumption; inspect persisted evidence.
The host launcher detaches with stdin closed; the batch container holds the
global locks and continues independent of this chat/terminal.

## 4. Exit and next boundary

PASS requires60/60source-qualified files + all-group logical readback +
private bundle + actual C/P/delivery chunk/cursor/resume/BBO reader checks.
Progress must terminate as STOPPED or COMPLETE; ledger and final attempt
receipt remain authoritative. No status-only request automatically resumes.
Retain all raw and failed/partial evidence. At completion, measure actual
coverage/anomalies/disk and prepare the separately reviewed native R packet.
AutoATM±20% still requires causal index/rule history; no economic conversion,
sequence/queue or full-H05–H10 completion claim follows from native30PASS.

## 5. Actual deployment and preflight result10Nov2026

Both13-test suites passed again before deployment. Successfully patched and
stop/started ONLY maintenance-vn-daily-live and maintenance-binance-daily-live,
sequentially; each retains its original container/image/gate/argv/env/mounts.
Post-start module hashes matched its own tested artifact. No image rebase,
build/pull, Compose recreate, other-service restart or data rewrite occurred.
Original module copies and test logs are retained in the artifact root§2.

Recovery source/check:52/52PASS, zero skip/error/failure. The helper's next
--run preflight remains intentionally pinned to the old manifest; no batch
container/launcher has been started while that pin is unresolved.

An existing Binance daily schedule updated the shared manifest at
2026-11-10T01:11:47Z (08:11:47VN), BEFORE this remediation. CurrentSHA:
`37e2dcbc41aac00fda3320a6ee910d2bc27b86d9a21c6dab58faf57d8cfc3cde`.
OriginalSHA:
`7e5564278c5df24a115c5c4d3887a5eaf0f96bd4084e5d81d84949e1c311be63`.

Reconstructed the exact original from pinned prior derivative shadow manifest
by removing its private candidate entry; sorted serialization reproduces the
originalSHA. Recursive whole-document comparison finds ONLY:

- /datasets/binance_daily_matrix/audit_sha256:
  ab88750515d0000d73defdb4f6bdb375a0c33249ad7fa84d833ec3eeac47bf52 →
  c073cca5a2a59265374540932f28a517dbe868a7a1ecdb218ba0a9f7c7080439.
- /updated_at:2026-11-09T06:08:42.190405+00:00 →2026-11-10T01:11:47+00:00.

All12dataset contracts/layouts/endpoints/build/release identities unchanged.
This is not permission to silently bypass/rebind the authority guard. Asked
owner to approve capturing the CURRENT manifest hash as the resume read pin;
no shared manifest write/rollback is proposed. At that historical preflight,
5/60completed checkpoints and all raw/partial evidence were retained, ledgerSTOPPED.

## 6. Approved exact read pin and actual attempt2 —10Nov2026

Owner explicitly approved7e556427...→37e2dcbc... read pin and resume, with NO
scope/budget change. Preserve the original packet/source/budget grant,
prior-ledger/failure/log and prior52-test recovery artifacts unchanged.
New immutable artifacts live below `manifest-read-pin-20261110/`, with the
separate `manifest-read-pin-20261110.json` receipt at the batch root.
Reconstructed old manifest hash matches7e556427... exactly; comparison of
whole documents proves ONLY the two metadata differences in§5. Neither
canonical manifest nor dataset contracts were changed by this operation.

The new source ZIP starts from the accepted recovery ZIP, changes ONLY
derivative_batch.py read-pin validation and test_okx_derivative_recovery.py.
Normalizer, native profile, readers and dependency locks remain frozen.
55/55 matching-source offline tests PASS, zero skipped/error/failure, in the
same pinned existing image. Exact old/new manifest copies, bootstrap/source
hashes and original grant hash are bound in the separate read-pin receipt.
An altered/missing consumed receipt, source or manifest pin fails closed;
the worker continues comparing the exact approved live manifest hash.

- Receipt SHA256:6ee11708ea05f8e96635c2e85820b80b04d2277e82dfa0630eaa2c719ef143e1.
- New ZIP SHA256:e4a7163af771de4e890fb306bb23d4faacca2308d9314d57589454cf48f7a2cd.
- Original budget grant SHA remains008a706e14edb845a78263675ddd7010d309a2e067b3d3c3e3a1c3497c9d618d.
- Detached launcher PID1037050; started2026-11-10T09:32:35.646599+00:00.
- Exact container:`primus-hmd-okx-derivatives30-readpin-20261110-a2`.
- Container running/OOM=false; image3ebae593...;2CPU/4GiB,swap-disabled,
  networknone, same single-heavy locks and output/reserve/time ceilings.
- Ledger RUNNING/attempt2, original plan7aeaf1b0... retained; prior
  4128.431211CPU-s/4492.567400875501wall-s/12431017984bytes still charged.
- Startup progress RESUME_VERIFY,5/60committed; completion is NOT claimed.
- Subsequent log confirms ALL5completed days REUSED_HASH_VERIFIED_DAY;
  DAY_START for ETH-USD-optionchain-2026-10-07, no new startup error.
  Initial measured RAM509.2MiB/4GiB,CPU99.97%,3PIDs; monitorpass with no
  blocked checks at09:33:39UTC. Actual usage may change during normalization.

Host logs: `attempt-2.log` and `manifest-read-pin-20261110/launcher.log`;
launcher/tests/evidence receipts are colocated. The detached batch continues
after this chat. Do NOT invoke these commands again while attempt2 is active.
No provider request/new image/raw deletion/shared release/consumer install,
volume format/mount/migration or unrelated service restart was performed.
