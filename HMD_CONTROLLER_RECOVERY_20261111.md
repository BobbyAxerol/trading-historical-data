# HMD controller recovery —11Nov2026

Latest11Nov10:43UTC: **CHECKPOINT50_RECOVERED /51OF60 /R_WAIT_BATCH**.
Attempt28 clean50/60 lease was followed by600s maintenance lock timeout;
owner approved one recovery, keeping frozen source/R pins/budgets/deadline.
New activation-only config resumes existing controller, attempt29 rehashes/
reuses all50parts and commits delivery30Oct. Same R waiter reattached.
See [actual recovery and liquidity report](HMD_CHECKPOINT50_AND_LIQUIDITY_STATUS_20261111.md).

Historical08:09Asia/Saigon: **RECOVERED_RUNNING / R_WAIT_BATCH**.

## What was recovered

Owner explicitly approved controller recovery while preserving checkpoints,
budgets and deadline. Existing attempt10 had already finished its scheduled
clean lease at02:18:47VN,20/60 completed files. Its bootstrap exit1 is the
expected CheckpointLeaseYield path, not a normal final-success exit0 or OOM.
No live worker adoption, stop/signal, ledger settlement or accounting reset
was needed. Earlier controller/docker-timeout and failed-R-waiter evidence
remain intact in their journals and root-owned controls.

Actual read-only preflight verified original source, final matching receipt,
launch argv, image/user/entrypoint/mounts/security/resource limits, noOOM and
unchanged effective packet/budget. A wrapper is separately deployed; original
`/etc/primus-hmd-volume/resume.py` and worker ZIP were NOT edited.

The SAME controller unit now starts that wrapper through one narrow drop-in.
It reuses the original controller function, source/grants/heavy locks/launch
argv/lease/accounting/stop logic. Only its host-process Docker read transport
is wrapped: inspect/logs TIMEOUTS at most3tries×30seconds,1s/2s backoff,
fresh existing volume/monitor guard each try and original absolute deadline.
No retry of Docker launch/write, non-timeout error, worker failure or release.
Three read timeouts stop supervision; frozen worker guards remain independent.

## Actual verification and progress

-12/12 stdlib-only tests PASS,0skips,0.002s; one-core affinity/30CPU-s hard
  limit, no dependency install/Docker/data IO/heavy build slot.
- Covered retry success/exhaustion, deadline/health refusal, non-timeout and
  mutation/other-container rejection, clean lease and OOM/live/crash/receipt/
  source/resource/mount drift, plus original cooperative-stop tests.
- Real `--check`: CLEAN_LEASE_RECOVERY_PROOF_PASS at20/60; no writes/launch.
- Controller now active/running,Restart=no; attempt11 started from20.
- Actual logs contain20 `REUSED_HASH_VERIFIED_DAY` events and DAY_START
  ETH-USD-futureschain-2026-10-15. Completed parts rehashed/reused, not rebuilt.
-08:09:11VN current day progress:1,163,264native messages,
  161,730,560expanded bytes. This is unfinished input processing, not a newly
  accepted checkpoint or public replay-row count.
- Worker measured~88.16% of ONE CPU,769MiB/4GiB,3PIDs at one snapshot.
  Not a peak/throughput guarantee; cap remains2CPU/4GiB/no swap/128PIDs,
  768MiB tmpfs/networknone/read-only root/no capabilities.
- Host monitor freshPASS; exact active-volume/bind guardPASS. No monitor or
  other collector/project was restarted or reconfigured.

## Accounting and unchanged limits

Before attempt11, settled cumulative values (not reset):

| Item | Value |
| --- | ---: |
| Qualified committed family/day files |20/60 |
| CPU seconds |27374.413101 |
| Active wall seconds |26753.756954085948 |
| Expanded read bytes |85523904512 |

Same original totals:96000CPU-s,108000active-wall-s,512GiB cumulative expanded
reads,32GiB output INCLUDING retained partials. Deadline12Nov2026,19:00VN
(12:00UTC), not extended. Attempt11 usage is additional and settles at its
own clean boundary. Controller retains1CPU/512MiB/no swap/64tasks,Restart=no;
tested original cooperative stop helper/security envelope unchanged.

## Pins, controls and R continuation

- Original controller SHA unchanged:
  `66ffe4a98c1b6b1b89431896e9dfdddbc81a71ba0a66f81f458c3fb21db1a3ae`.
- Frozen worker ZIP unchanged:
  `8cf3823218098e540fe85da78c9f348c62a7fb60e55268e3eec7cd15a2d7bd83`.
- New separately installed helper/source SHA:
  `9937ea534cfbc83e1578fb59d1b1a7a2b13339ecf7bd171d5f1166a70585365e`.
- Root config `/etc/primus-hmd-volume/controller-recovery-20261111.json`:
  `fad72c91a09b16de11c10cf10d546a332653d09373a59f5205efb8363eb0083d`.
- Private evidence/snapshots/tests/activation/R-reactivation receipt:
  `/srv/primus/historical-market-data/state/volume_migration/20261110/controller-recovery-20261111`.
- Drop-in ONLY for `primus-hmd-derivatives30-volume-20261110.service`:
  `/etc/systemd/system/primus-hmd-derivatives30-volume-20261110.service.d/20261111-controller-recovery.conf`.

After controller acceptance, all112existing R source/reader/authority pins
verified unchanged; R activation absent. Explicitly reactivated the SAME
failed-before-invocation transient R waiter, not another publisher attempt.
It now logs WAIT_BATCH and is active,0.5CPU/1GiB/swap0/Restart=no. Queue config
remains `fbddab5b28178f7d502db17c61e07398789ae79286a494806ad94cd229ff5a7d`.
No source/authority/reader repin or environment install. Existing79R source
regressions remain exact; no need to rerun a heavy suite just to relabel them.

Canonical manifest remains12datasets, no native-derivative entry; SHA
`37e2dcbc41aac00fda3320a6ee910d2bc27b86d9a21c6dab58faf57d8cfc3cde`.
R can execute ONCE only after settled60/60, actual native acceptance, matching
successful final receipt and converter clean exit0/noOOM, with its unchanged
source/wheel/full-hash/reader/ACL/CAS/resource gates. Pin drift or any new
unclean/health/budget error stops; no latest refresh or automatic R retry.
Endpoints are NOT announced as released merely because the waiter is active.

## Capacity, cleanup and handoff

08:09VN whole-filesystem free snapshots: local234.175GiB, shared volume
1196.116GiB. Reserve policy remains305GiBvolume/105GiBlocal/100k inodes.
These are shared-host free-space measurements, not attribution of every
change to HMD. This recovery creates only small code/config/proof metadata;
normal bounded conversion of the remaining existing inputs continues.
No image/wheel build/pull, provider fetch, Parquet rewrite of completed days,
raw/partial/checkpoint/evidence deletion, Git action or consumer-env changes.
New stdlib tests leave no fixture data. Required original/failed-control
evidence is retained, not treated as redundant cleanup material.

B0 historical status: `pass_with_accepted_waivers`; current monitor independently
PASS. Next allowed gate: finish same60conversion/native acceptance, then
conditional already-approved packetR. No repeated approval of unchanged scope.

```bash
# Read-only progress; logs include source reuse/day boundaries and any errors.
sudo journalctl -u primus-hmd-derivatives30-volume-20261110.service -n30 --no-pager
sudo journalctl -u primus-hmd-okx-native-r-20261111.service -n10 --no-pager
cd /home/bobby/historical_market_data
/usr/bin/python3 -I -B tools/release_okx_derivatives30.py --check
```

Do not manually start another collector/batch, reset a ledger or reinstall a
candidate reader. Controller and waiter are already running in background.
