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

## Actual terminal — STOP retained, no F3 reader publication

Functional source commit `1e8b87f`, separate config commit `d5db365`.
Frozen source ZIP `89e7a629d820894db1d4c89050c1a6a34b4e645acd757e9af0bede148bdd3621`
(250 members); config SHA256
`1e66cd254abc0c4b2797e5b1bd09f15e4072781f5acbb09432be926b4367d3d4`.

Fresh actual offline unit **56/56 PASS, zero skipped**, 25 exact retained wheel
code members authenticated; CPU0.879332s, wall0.720396s, peakRSS39,304KiB,
13,409,599rchar bytes. These are the SAME56 generated cases as preparation,
not112 distinct tests, not another native data acceptance.

The controller then prepared the existing rc13 wheel/qualification metadata,
and stopped at **17Nov14:38:04UTC /21:38:04VN** on
`ValueError: F3_USER_EXACT_PAST_CONFIRMED_REFERENCE` while validating the first
shadow parameters, BEFORE any real-user query start, CAS, or environment edit.
Actual controller terminal: failed/MainPID0; new data-worker starts0, actual
shadow/post starts0, CAS0, installed-environment writes0. Retained original
native CID remains exited0/noOOM/restart0. No automatic retry was performed.

**Cause is our host harness, not corrupt source data:** the accepted reader
defines `bar_open_ms=as_of_ms-60000`, `event_ms=as_of_ms-1` (completed minute's
last millisecond), `known_ms=as_of_ms` (modeled confirmed-close availability).
All six authentic native witnesses have that exact1ms event/knowledge gap.
The harness incorrectly required `event_ms+60000==known_ms`, confusing
bar-open with bar-close event. The same mistake occurs in selection reference
and per-instrument reference assertions; correcting only the first check would
leave two more false failures. The reader/data/lag0 model must NOT be changed
to make the faulty test pass, nor may the old frozen harness be hotpatched.

The generated probe fixtures used synthetic bar-open event timestamps and
therefore missed this mismatch. Future qualification must validate the actual
retained six witnesses AND selection/held cases before any new public writes.

Manifest remains exactly
`9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1`.
The new wheel and qualification are **unadvertised candidate metadata**, not a
published F3 release, and are preserved without deletion/rebuild. Existing
published datasets/readers are unchanged; this stop does not erase them.

Completion SHA256
`1d8205cb51eb7a8b39f0a5e30ab8a15842ad7b5a5137a31aa14efe81078420bb`;
prepared projection SHA256
`cd5ce8a9c98ae1025df2757e140876ff93bc03c9a02b4b73ff0382641f19524b`.
Actual metadata-only allocation across W and its candidate is8,933,376bytes
(8.52MiB), temp0; volume free1,089,521,487,872bytes and root filesystem
free188,590,477,312bytes at post-terminal stat. No raw/payload was removed.

Both own SQL rows are settled: PREP PASS/full250CPU/.5GiB/32MiB;
CLOSEOUT FAILED/**full9,500CPU/128.5GiB/2GiB+8MiB conservative debit**.
That is accounting, NOT9,500 measured CPU seconds or129GiB disk growth.
No settled lease, debit, source or approval clock is reopened/refunded.
Cumulative F3:18,199.234CPU-s /2,287GiBread /21,966,618,624output bytes.
Whole F:227,512.809CPU-s /5,084,805,070,848read /203,326,226,432output bytes.

F3W's one closeout attempt is consumed. Next allowed work is read-only/factual
closeout; another executable successor requires a new explicit packet. B0 is
still `pass_with_accepted_waivers`; F3 full release and F4/F5 are not complete.

## Proposed F3X recovery card — NOT approved / NOT running

| Field | Proposal |
| --- | --- |
|1 Objective|Fix the three host-harness timestamp assertions to the ALREADY accepted close-event/known-time contract, then finish F3 publication/installed readers; no data fix or weakened causal check|
|2 Source|New independent F3X context and exact functional/config commits; normal Bobby slot; never edit frozen W/V sources or reopen their SQL|
|3 Inputs|Same genuine V native PASS/CID/core/book/wheel, unchanged manifest9933bdc7…, exact W prepared projectioncd5ce8a9… and public wheel/qualification hashes; authenticate all failed W accounting once|
|4 Qualification|Use the actual six saved native reference witnesses, both selection cases, held/midnight/bootstrap/cursor content BEFORE public writes; negative future/bar-open/known-time mismatch fixtures plus fresh offline source/wheel/profile tests; no native data rerun|
|5 Attempts|ZERO data-worker starts; ONE closeout attempt/zero automatic retries|
|6 Resources|New9,750TOTALCPU=250prep+9,000finalization+500controller, sequential1CPU/2GiB and controller.25CPU/256MiB, no swap/network, normal slot/shared3CPU8GiB|
|7 IO|New129GiBread and2GiB+40MiBout including prep/controller, max2GiBtemp; reverify/reuse saved candidate, no payload copy/download/build/deletion|
|8 Amendments|F3 read2,288→2,417GiB, output21→23GiB ONLY; F3 CPU35,000 and wholeF316,000CPU/5,487GiBread/284GiBout unchanged; all W/V/older FAILED costs retained, no refunds|
|9 Clocks|If separately approved: ONE newly recorded approval instant, at most4h INCLUDING prep/queue and no later than original18Nov07:05:29VN; never renew on retry/wait|
|10 Release gates|Actual pins/profile/fixtures -> verify saved code/qualification/projection candidate -> actual shadows both users -> exact two-pointer CAS -> actual post both users -> apply_patch exact4HMD config changes -> offline/no-deps3installs/default queries|
|11 Exclusions|No native rerun/GET/build/pull/A1 recovery/raw deletion/broad sync/latest-pin adoption/timer/other-project edit/push/merge; F4/F5 separate|
|12 Stops|Any failed gate stops with evidence/full own conservative debit, no automatic retry; published candidate is never silently adopted as already released|

With the full proposed reservation, cumulative F3 would be27,949.234CPU-s /
2,416GiBread /24,156,045,312output bytes. WholeF would be237,262.809CPU-s /
5,223,317,766,144read /205,515,653,120output bytes, within unchanged whole-F
caps. These are proposed reservations, not consumption or new approval.
