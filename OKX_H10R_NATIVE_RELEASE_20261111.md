# H10 packet R — native ETH options/delivery release

**Current status,11Nov2026 20:26:40VN: PUBLISHED_NATIVE_ETH_DERIVATIVES.**
Same60 accepted parts are now canonical, no payload copies.85installed tests,
all60 full hashes/schema/footer and actual Bobby/Thanhvuong C/P/delivery
endpoint/ACL checks PASS. Manifest13datasets, SHA2f899dd6b8ada84c66c57e13ca8737218dcfa95da7f69c21e9a29bad03f9cd8f.
The separately approved one-use900s finalization finished in30s/27.243CPU-s,
retaining765prior CPU-s debit against1500total. No fetch/build/raw deletion
or consumer environment change. [Public artifact, install/endpoint guide and
limits](OKX_NATIVE_ETH_CONSUMER_RELEASE_20261111.md).
See [streaming amendment, failures and actual execution](OKX_H10R_STREAMING_AMENDMENT_20261111.md).
All earlier snapshots below remain historical evidence, not current progress.

Latest11Nov10:43UTC: **CHECKPOINT50_RECOVERED /51OF60 /WAIT_SAME60**.
Controller lock timeout11Nov10:19UTC and waiter failure were retained. Owner
approved recovery; attempt29 reuses all50old parts, no frozen source/R queue/
pins/budget change, and the SAME R waiter reattached at10:40:35UTC. R has NOT
been invoked or published. [Actual latest report](HMD_CHECKPOINT50_AND_LIQUIDITY_STATUS_20261111.md).

Historical update11Nov08:09Asia/Saigon: **CONTROLLER_RECOVERED / WAIT_SAME60**.
Owner separately approved controller recovery; attempt10 finished clean20/60,
attempt11 resumed/rehashed20parts and is streaming Oct15futures. The SAME R
waiter is now active WAIT_BATCH with all112old pins/config unchanged and no
R activation.12new stdlib controller/stop tests and real recovery proof PASS.
No worker/grant/accounting/manifest changes, no repeat R invocation.
See [executed recovery](HMD_CONTROLLER_RECOVERY_20261111.md).
The02:02snapshot and failure evidence below are historical, not current status.

Status at11Nov2026,02:02Asia/Saigon: **OWNER_APPROVED / RUNNER_TESTED /
BLOCKED_CONTROLLER**. No native derivative dataset has been published.

## Outcome and actual blocker

- Bobby approved packetR. Publication authority is recorded;60/60 and actual
  acceptance gates remain mandatory, not a request to approve R again.
- Existing converter attempt10 is RUNNING at19/60 committed family/day
  files. Its twentieth file, ETH-USD-optionchain-2026-10-14, is progressing:
 17,653,760 native messages at02:01:21VN. This is not a count of public
  replay rows/unique contracts and is not yet an accepted completed part.
- Its controller `primus-hmd-derivatives30-volume-20261110.service` failed
  at01:44:03VN: `/usr/bin/docker inspect ...-a10` exceeded30seconds.
  This is a host-control timeout, not proof of corrupt data or a worker OOM.
- Actual container is still running, not paused/restarting/dead/OOMKilled;
  exact caps remain2CPU/4GiB/no swap/128PIDs. Its frozen worker independently
  checks cumulative CPU/wall/deadline/expanded/output/disk, monitor and manifest
  before bounded groups. No collector code/checkpoint/container was changed.
- The R continuation was registered, then immediately stopped CLOSED on
  `STOP_UNCLEAN_CONTROLLER_EXIT`. It never invoked R. No activation, R Docker
  worker, shadow payload, canonical entry or reader-env install was created.
- It will NOT resume itself. No controller restart/adoption, ledger settlement,
  automatic queue retry, pin refresh or new historical batch was attempted.

## Scope and implementation

Only60 previously captured ETH-USD optionchain/futureschain family/day files,
UTC2026-10-05 through2026-11-03. Existing accepted CORE30 and all12 prior
dataset entries/build/git identities remain unchanged.

| File | Responsibility |
| --- | --- |
| `collectors/okx/derivative_publish.py` | Exact wheel/schema/full-hash checks, same-volume hardlink shadow, additive manifest CAS |
| `tools/release_okx_derivatives30.py` | Fixed one-use offline R runner, caps/guards/locks, actual user checks |
| `tools/okx_derivative_release_worker.py` | Cached hash-locked deps and clean installed-reader acceptance; no network/build |
| `tools/wait_okx_derivatives30_release_20261111.py` | Finite metadata-only conditional continuation; rejects unsafe supervision |
| `tests/test_okx_derivative_publish.py` | Synthetic publication/corruption/CAS/queue/failure regressions |

The runner is read-only with `--check`; even `--run-approved` while incomplete
returns NOT_READY with0runtime writes/launches. It requires exact Bobby UID,
checkout branch, owner flag and every production gate before one-use activation.

Publication, once eligible: full60part hash/footer/exact-schema→installed-wheel
and legacy regressions→real C/P/delivery replay/cursor/observed-BBO→actual
Bobby/Thanhvuong file/dependency/ACL checks→manifest-lock additive CAS→both
actual-user endpoint smokes. Failed evidence is retained; no auto rollback.

Native contract only: CONTRACTS quantity; ETH option premium, USD delivery
price; scale9 exact integers; explicit IDs and accepted per-instrument intervals.
Observed option BBO comes from native reconstructed books. No automatic ATM
±20%, dated economic-factor conversion, verified venue sequence, fill/queue/
latency or derivative multi-leg integration claim. QuantBT follows the published
contract independently; this packet changes no QuantBT/Portal project.

## Pins and protected controls

- Prior canonical manifest remains
  `37e2dcbc41aac00fda3320a6ee910d2bc27b86d9a21c6dab58faf57d8cfc3cde`.
- Existing rc8 wheel reused,81703bytes:
  `39ea676234113d33d70ef0f421512451a372328aa94c3738934cff810ae00ab6`.
  All18Python reader modules match current source byte-for-byte; no rebuild.
- Frozen active converter ZIP unchanged:
  `8cf3823218098e540fe85da78c9f348c62a7fb60e55268e3eec7cd15a2d7bd83`.
- Active volume policy unchanged:
  `40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9`.
- Frozen R source ZIP,86files,261630bytes:
  `c3544cbeabcd45df2f113c4690f9be5e8985a52786bae766ecf001d5ae4a3fdd`.
- Root-owned private controls:
  `/srv/primus/historical-market-data/state/okx_historical/phase_h10_r_pending/20261111-r-v1`.
  Directory root:bobby0750, files0640.112fixed file pins; no mutable ledger or
  live day-progress file is pinned. Config SHA:
  `fbddab5b28178f7d502db17c61e07398789ae79286a494806ad94cd229ff5a7d`.
- Unit `primus-hmd-okx-native-r-20261111.service`: **FAILED**, Restart=no,
  UID/GID1000,0.5CPU/1GiB/swap0/128tasks. Not enabled at boot or retried.
  It had a finite original-deadline wait, not an unlimited recurring job.

No completed candidate/proposed-manifest SHA is invented while19/60. Those
must be calculated from actual COMPLETE60/60 and matching final success/
converter exit0/noOOM under the reviewed runner, not a synthetic fixture.

## Verification

-79matching-source synthetic tests PASS, zero skips, two sequential bounded
  groups:22publisher/queue tests13.396s and57reader/release/legacy tests6.815s.
  Each group1CPU/1GiB/no swap/128tasks/180s wall, no real payload scan.
- Earlier combined final run hit180s wall timeout during host CPU contention:
  load~493, only21.649CPU-seconds consumed. It was NOT counted as PASS.
  Splitting the same final source completed all79, without raising caps.
- Initial development failure exposed Arrow nested-list child naming: physical
  Parquet stores `element`, constructor uses `item`. Check now normalizes ONLY
  that physical child name; negative column/type/metadata/native-scale tests
  still reject schema drift. Synthetic CAS/tamper/EXDEV/no-copy tests PASS.
- Reader/worker embedded Python syntax PASS; protected implementation-plan
  suffix remains SHA1079944409c72e2414feb523fa3f04a34cecfc20fbd9ae7b3cb30750ba58101d.
- Active volume/bind guard PASS. Fresh operational monitor PASS, blocked_checks
  empty. This does not make the failed batch controller healthy.
- Production R installed-wheel/full-month/actual-user endpoint checks:
  **NOT_RUN**, waiting for batch acceptance and clean supervision.
- B0 historical status remains `pass_with_accepted_waivers`, not a new full B0
  certification or permission to bypass a failed current gate.

## Resource envelope and cleanup

The eligible R worker is networknone, RO source/canonical inputs, existing
image3ebae593... only,1CPU/2GiB/no swap/128PIDs/1536MiB tmpfs;
1500aggregateCPU-s/1800wall-s+5s stop margin. Hash-read budgets32GiB full parts,
64GiB reader checksums,16GiB actual-user checksums;128MiB new metadata/output
excluding accepted same-inode hardlinks. MemAvailable≥6GiB; active exact-volume
guard requires305GiB volume/105GiB local/100k free inodes and fresh monitor.

Last measured capacity: volume free1285562175488bytes(~1197.27GiB), local
free266985689088bytes(~248.65GiB). RAM available at queue preparation
23600693248bytes(~21.98GiB). These are whole-host snapshots, not this round's
disk/RAM increment. R produced no Parquet payload; only small source/control
metadata. No fetch/build/image/raw/partial/checkpoint deletion took place.
Completed fixture TemporaryDirectory data is automatically cleaned. Failed
queue/source/receipts are intentionally retained for diagnosis, not pruned.

Consumer venvs/kernels remain unchanged, including existing rc7 CORE consumers.
After successful R, the published artifact/reference supplies the exact rc8
wheel and public path; each environment owner installs it explicitly and restarts
its kernel. No consumer is directed into private operator state.

## Next decision

Historical decision, subsequently APPROVED and executed:
approve a separate **controller-recovery packet**: diagnose/re-attach supervision
to the exact already-live attempt10, tolerate bounded Docker control timeouts,
retain checkpoints/receipts/frozen worker and all original budgets/deadline;
continue only after a proven clean lease. No kill/re-download/reset or implicit
unclean retry. Once recovery is accepted, review frozen R controls before any
explicit queue reactivation. R publication itself is already approved.

Current next action: leave accepted attempt11 and conditional R continuation
running in the background. No further owner approval of this unchanged scope
is needed. Any real source/health/unclean/budget failure stops for investigation.

Read-only operator logs:

```bash
sudo journalctl -u primus-hmd-derivatives30-volume-20261110.service -n60 --no-pager
sudo journalctl -u primus-hmd-okx-native-r-20261111.service -n30 --no-pager
cd /home/bobby/historical_market_data
/usr/bin/python3 -I -B tools/release_okx_derivatives30.py --check
```
