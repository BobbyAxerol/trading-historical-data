# V03-R namespace source amendment — PROPOSED, NOT ACTIVATED

## 1. Status / action requiring approval

One successor **metadata queue and source pin**, retaining the SAME UNUSED
first V03-R capture. No worker or HTTP reservation existed in the stopped
queue. This document is a proposal, not permission to install/run it. Bobby's
“Cứ tiếp tục nhé” authorized the investigation/local repair, not substitution
of an already frozen source ZIP. Do not overwrite/restart the old queue.

## 2. Objective / defect

Correct our packaging defect before an avoidable regression failure. Frozen
ZIP omitted `primus/__init__.py` and
`primus/historical_market_data/__init__.py`, while its export test imports the
public namespace. Existing closure's LOCAL allowlist excludes `primus`;
V03's older launcher explicitly supplied both files, V03-R omitted them.
Read-only stdlib resolution proved frozen primus spec=None and host fallback
to `.venv/lib/python3.12/site-packages/primus/__init__.py`. Installed namespace
does not export CryptoOKX loaders. This is a harness/source-bundle issue,
**not corrupted market data, missing credentials, OOM or an API failure**.

## 3. Scope / exclusions

Explicitly freeze the two public namespace files, assert all three import
origins (`primus`, `primus.historical_market_data`, `data_loader`) belong to
the tested ZIP, then allow the same first capture after priority settles.
Native capture worker/transport/journal semantics and exact core5 38-day
window unchanged. No A1/N02 extension, fetch expansion, dataset publication,
image build/pull, environment change, updater or raw deletion.

## 4. Exact inputs and pins

- Original V03-R source SHA
  `d712db432a9af942df34896ebd0ad3971a604e3765c44a0cf663ba66a2a5a38f` retained.
- Pre-capture containment receipt
  `namespace-preflight-stop.json` SHA
  `fba6d5a9b2708bf86351ed5282fbaa675e0bc4b29ed2f4ab26248b117ff30df0`.
  Old queue inactive; zero workers, started fixture runs, GET/reservations.
- Proposed corrected ZIP SHA
  `36c60f6c08d13c1c62063504418c9397700d8f4ffbeaec48ad3a4bdaf8049f33`:
  100 Python members,336,491 compressed bytes; deterministic pack in memory.
  **Not written to a runtime queue or installed.**
- Original V03 result/probe/registry/manifest/policy/identity/boot pins stay as
  [approved V03-R](OKX_V03R_EXECUTION_20261113.md). All171N02 source pins match.

## 5. Plan / guide

Same [approved V03-R twelve-field card](OKX_VENUE_SOURCE_RECOVERY_20261113.md#7-v03-r-next-execution-card--proposed-not-owner-approved)
and [execution record](OKX_V03R_EXECUTION_20261113.md); additive source-pin/
preparation-cost amendment only. Preserve original proposal and all receipts.

## 6. Deliverables / reuse

Reuse existing closure without changing the N02-pinned closure helper.
Explicit namespace roots and injected fixture checks prevent ambient-wheel
fallback. Separate successor root `phase_venue_compat/20261113-v03r1-v1`,
unit `primus-hmd-okx-venue-v03r1-20261113.service`; preserve original root/unit
stopped. Old source/preparation/output charged, not erased or relabelled.

## 7. Order

Only AFTER approval: pin/recheck corrected source and stopped zero-activation
predecessor → install ONE finite successor queue → actual B2/N02 coordinator/
controller/writer terminal → ordinary shared slot fresh host/image regression
→ fresh guards/five leases → SAME unused first native capture. Busy75 waits
admission only. Started test/worker failure stops; no automatic retry.

## 8. Tests / actual evidence

9 lightweight stdlib fixtures PASS/0.028s. New tests cover namespace inclusion
using a tiny self-contained tree (works without a repo mount), explicit import
origins and distinct successor profile/old preparation charges. AST/ZIP checks
PASS; matching Arrow/Parquet/image regression **NOT RUN** during live B2.
No skip, relaxation or use of installed wheel to make an export test pass.

## 9. Numerical envelope / all old costs retained

- SAME2CPU/2GiB/noSwap/128PIDs/restart=no worker; SAME ONE45min FROM first
  activation/hard08:00VN14Nov/latest07:15 admission. Capture clock NOT started.
- SAME cumulative1000GET<=1/s/4GiBresponse/7200CPU-s/12GiBALLoutput/
  16GiBread+decode. Original16GET/3,036,747responseB remain; ≤984newGET.
- CPU:241original V03 +120spent prior V03-R preparation +≥60new preparation
  =minimum421charged; ≤6779runtime. Charge GREATER measured host/image/
  controller/queue costs, not just floor. No previous phase refunds/reset.
- Read:1,091,232,983original B +128MiBprior preparation conservative charge
  +≥64MiBnew preparation =minimum1,292,559,575B before worker reads. Greater
  actual test/process reads charged. Previous stopped queue's measured
  process-rchar5,531,034B is evidence, not a refund of preparation.
- Retain ≥4,579,328original output B PLUS old queue max(logical,allocated)
  360,448B at containment (recompute before capture), plus all new output and
  8MiB log/finalization reserve inside12GiB. No payload deleted to fit caps.
- Same finite metadata waiter0.25CPU/512MiB/≤45ownCPU-s within preparation,
  same fresh memory8GiBadmit/4GiBrun,305GiBvolume/105GiBlocal/100kinode floors.
  N/B2/R2 budgets and deadlines never borrowed or extended.

## 10. Exit

Actual first worker terminal/costs/native unique-slot and gap reports only.
V04 full offline acceptance still needs its own numerical card after final
sizes/clean exit. This amendment neither publishes data nor certifies A1.

## 11. Stop / retention

STOP changed pins/old activation or started tests/unknown reservation/slot or
resource refusal until admission/source/precision/lifecycle/revision failure.
Keep all evidence; never overwrite old ZIP, weaken tests, reset clocks/costs,
hotpatch B2/N02 or auto-resume the expired N02 coordinator.

## 12. Next gate

Approve this exact source-pin/preparation amendment to resume the UNUSED
first native capture. Approval entry is separate:
`PRIMUS_HMD_OKX_V03R1_20261113_APPROVED=approved` with controller
`--install-approved --namespace-amendment-approved`.
Do not run it while this proposal remains unapproved. V04 publication and
any N02 deadline amendment remain distinct decisions.
