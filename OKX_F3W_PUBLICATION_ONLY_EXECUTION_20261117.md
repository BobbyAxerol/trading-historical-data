# F3W — approved publication-only closeout

Bobby's **“Duyệt hết nhé”** approves the closeout card in
[F3V execution](OKX_F3V_APPROVED_EXECUTION_20261117.md#proposed-publication-only-closeout--not-approved--not-running).
Its historical proposal-only heading is not a claim that this successor was
already executed. This independent successor does not reopen V's settled lease.

## Exact twelve-field execution card

| Field | Approved implementation |
| --- | --- |
|1 Objective|Finish F3 reader-only publication and HMD-only installed default-reader checks from retained native PASS; no native rerun|
|2 Entry/source|`tools.okx_overnight.f3w_dispatch`; normal Bobby `primus-build` slot, functional source then separate `configs/okx_finish_f3w_20261117.json` commit; originals untouched|
|3 Inputs|Native CID `b15a3e5d…`, ZIP `af424e7b…`, four pinned terminal/PASS receipts; rc13 wheel `f72ffa72…`; manifest `9933bdc7…`; original core/book snapshots and all payload unchanged|
|4 Fixtures|56 generated stdlib fixtures, plus fresh offline exact frozen-source/wheel/native dependency/kernel-profile gate; actual fractional-quantile writer regression, duplicate/nonfinite/overflow refusal|
|5 Starts|ZERO new data-worker starts; ONE closeout attempt, no automatic retry or native/wheel/image build|
|6 CPU/RAM|9,750 total CPU-s: 250 prep + 9,000 sequential user finalization + 500 controller; phase 1 CPU/2 GiB, controller .25 CPU/256 MiB, no swap/network, ordinary slot and shared 3 CPU/8 GiB|
|7 IO|129 GiB read including both .5 GiB reserves; 2 GiB+40 MiB output, at most 2 GiB temp; metadata/code only, never copy payload|
|8 Aggregates|F3 read 2,288 GiB/output 21 GiB/CPU 35,000; whole F 316,000 CPU-s/5,487 GiB read/284 GiB output unchanged; retain FULL old failed/UNKNOWN debit|
|9 Clocks|One recorded approval 17Nov14:21:54 UTC =21:21:54 VN; max4h ends 17Nov18:21:54 UTC =18Nov01:21:54 VN, also before old18Nov07:05:29VN; prep/queue included, never renewed|
|10 Gates|Actual retained native/source/wheel authentication -> fresh offline fixtures -> both actual user shadows/hash/ACL -> exact two-pointer CAS -> both post probes -> exact apply_patch-only HMD pyproject/uv.lock plans -> offline/no-deps installs -> three actual installed default-import/query probes|
|11 Exclusions|No GET/build/pull/native rerun/A1 recovery/raw delete/broad uv sync/other-project edit/timer/push/merge/latest-pin adoption; F4/F5 separate|
|12 Stop|Any failed resource/clock/source/native/health/user/CAS gate retains evidence and full conservative own reservation; no retry, reset or old receipt rewrite|

Runtime physical root:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-F3W-v1`.

Immutable authority SHA256:
`f17c096e4977444aeeb20f8b6a72a5f15a2ac3d696a96e690661528ab0b64c18`.
Predecessor SQL/pin snapshot SHA256:
`2323d35198e01a82d6d6adaff07348e868bdefe65f5e0edc83c3e49f086dea4d`.
Original first prep remains `1794888433.319444`; successor approval is not
a replacement native admission instant. Prior V/F3/whole-F debits are frozen.

## Representation correction and verification before activation

Only the NEW `f_finish_f3w_projection.py` is corrected. It first validates
the exact old manifest bytes with the duplicate/nonfinite-rejecting parser,
then decodes those SAME bytes into standard writer-compatible JSON primitives.
It also refuses overflow to nonfinite float. There is no `default=str`, blanket
price Decimal conversion, schema/mask change, or edit to the old frozen helper.
The canonical writer's sorted/indented bytes determine the exact CAS hash.

56 tiny generated fixtures PASS/zero skips. Read-only dry-run against the actual
26,860-byte manifest projection succeeds, preserving existing Deribit fractional
quantile number types. Actual native clean terminal and retained wheel were
reauthenticated; all predecessor/global accounting reconciles. This is not yet
publication, environment upgrade, or full F completion. Fresh offline matching
qualification must pass after the separate config commit.

## Exact launch and same-lease environment handoff

From the physical repository, as Bobby, with the approved finite controller:

```bash
PRIMUS_HMD_FINISH_F_APPROVED=approved \
  /usr/local/bin/primus-build -- \
  /home/bobby/pool_alpha/.venv/bin/python -B -m tools.okx_overnight.f3w_dispatch
```

A busy slot is not bypassed. Any queued form uses the same fixed deadline.
The dispatcher holds the slot while exact environment plans are applied with
`apply_patch`. The agent emits `apply-patch-verified.json` only after all four
admitted file hashes match; real own-user units independently verify them before
offline/no-deps installation. No environment configuration is guessed or broadly
rewritten, and no extra worker reservation/start is created for this handoff.

B0 remains `pass_with_accepted_waivers`. Next allowed gate is this finite
publication-only closeout; F4 commissioning/F5 expansion are not activated here.
