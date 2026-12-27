# F4 PRODUCER-CONTRACT RECOVERY — actual execution

## Authority / immutable constraints

Bobby approved **Duyệt F4 PRODUCER-CONTRACT RECOVERY đúng card**.
Card at commit `3718378`, SHA256
`75e1c9162a632c98dc667063c20a760f93eaa0fef1fee80919839f8ee7401653`.
Functional source `0aa227d`: one fifth candidate, no runtime retry/hotpatch.
Original PREP/costs/failures remain; only approved supplemental offline
3,000 CPU-s/64 GiB read/zero output/GET added via original reserve API.
Clocks unchanged: PREP23Nov22:00VN, whole24Nov14:00VN. No push/merge.

## Preparation / generated regressions

80 stdlib/generated tests PASS, 0 failures/errors/skips, 3.600s:

```text
PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -B -m unittest
tests.test_okx_f4producer_contract tests.test_okx_f4cached_witness
tests.test_okx_f4prep_closeout tests.test_okx_f4_ongoing_lifetime
tests.test_okx_f4hold_join tests.test_okx_f4_daily_audit tests.test_okx_f4reschedule
```

Includes actual renewal/controller/installer CLI parsing with mocked effects,
both production argv/mount/name joins, exact old overlong-name negative,
collision refusal, immutable amendment, exact two PREP hold composition,
original reserve/settle API and zero network for supplemental token,
full original action uppers, original calendar order and live stop checks.
These are NOT real kernel/native/matching/market proofs.

Four previous cached native/matching containers actually terminal exit0/PID0,
noOOM/restart0; old separate Created container remains unstarted. Manifest
`d3dd5a1e1c31271c0d5695b5522ab744e3a9d73e97dd05aee0e6485cc36e6653`
unchanged. Read-only diagnosis initially used wrong column `stop` instead of
`stop_reason`; another diagnostic called the OLD already-used matching-name
helper. Neither wrote ledger/data or launched an action/container. Correct
schema and new explicit names are used by the candidate; no name-gate bypass.

Monitor/volume guard PASS at11:14UTC; B0 `pass_with_accepted_waivers`.
Free root145,639,018,496 B / volume1,085,683,617,792 B; guard verified UUID,
canonical bindings and inode floors. No new GET or market start in preparation.

## Bootstrap PASS / native102 frozen pins

Original-ledger bootstrap PASS: `TWO_EXACT_PREP_HOLDS_NO_MARKET`, authority
SHA256 `e4955fbac47b316fe1c6938034072f6a420d2e27615fe42309df6628be63668d`.
Original5,000 CPU PREP retained, exact offline3,000 CPU supplemental reserved;
no shared-day grant or GET/market work.

Native102/2GiB frozen, not yet run. All1,313 prior execution IDs retained,
13 new cases: **1,326 expected**,483 members. Source commit
`abee101ec1944acc136c9dc8525a523b25c06aff` (functional0aa227d plus docs).

```text
native102_config_sha256 1750b8038245bd8a8c9318cfb6000f1a8a8f0236db6fe1fa856df5fac5bb3be0
source_zip_sha256 10126c83f818f265027ea28c2384db07546e01d0134a94a9c43009eb266ac792
expected_test_ids_sha256 b815b712d20e38b447654449466c935641991203e47f0b26e46aea34addae1e2
```

## Actual native102 admission STOP — NO container start

The ONE native102 action was posted and invoked, then refused by the unchanged
`authority.host_admission(headroom=True)` gate: `N_HOST_MEMORY_FLOOR`.
This requires actual host MemAvailable >=8 GiB, independently of the normal
launcher and the container's2 GiB memory cap. The earlier preparation checked
volume/monitor but did not screen this stricter memory floor before posting
the action. That omission is ours; do not lower the gate or blame data/CPU.

No `native-start-intent.json`, launch/result/inspect exists in native102;
only config/source/system310-preflight remain. Exact Docker name102 is absent.
No native test ran in a container; **0/2 new actual native starts used**.
80 generated tests remain PASS, NOT native qualification of this new ZIP.

```text
native102_action_intent_sha256 0e86029d7e154e4142353be926c3a77a58f1f9c00426748fbc19d6dd63e951f2
native102_action_result_sha256 e2b8fd21cf4dc20560feb8e3312cb5b4a51920fb6550453c5693021ed4bf3262
freeze102_action_result_sha256 365dab1e25ef3884069971716e7eda91fe5ab7fae4a13a486c7d9dbf79f558cb
```

Status `STOP_RETAINED_NO_RETRY`, exit1/QualificationError, actual outer cgroup
CPU3.011489s / syscall rchar21,097,428 B / wall3.117612s. Retain FULL posted
315 CPU-s/2.5 GiB read/128 MiB output, not a refund based on those observations.
Freeze102 PASS: outer CPU11.817349s / rchar43,070,911 B / wall12.315249s,
full60 CPU/256 MiB/16 MiB retained. Do not overwrite either receipt.

Read-only later snapshot: MemAvailable8,552,740 KiB (~8.16 GiB), no swap;
this later recovery is NOT proof that admission had8 GiB at the failed instant
or authority to retry. No other job was stopped/capped/modified.

Both original5,000 CPU and supplemental3,000 CPU PREP remain pending, actual
NULL/GET0/response0. Shared pending0, active stop null, historical stop/ACK
retained. Stage9 absent; manifest unchanged; no native103/matching/CREATE/
renewal/market/publication/updater. F4 remains OPEN; current card has STOPPED.

Root allocation before822,931,456 →824,999,936 B, +2,068,480 B (~1.97 MiB),
mostly frozen source/config/evidence; old812,220,416 B scratch retained.
No raw/payload copied/deleted. Free root145,231,880,192 B /
volume1,085,681,541,120 B; host-wide changes are not packet allocation.

Source0aa227d and frozen ZIP/1,326 IDs remain untouched. Proposed exact
same-source pre-start re-admission requires separate authority; it is not
executed by the current failed card. B0 remains `pass_with_accepted_waivers`.
