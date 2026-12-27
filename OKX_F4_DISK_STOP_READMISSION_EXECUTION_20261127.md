# F4 DISK-STOP READMISSION — execution evidence

Owner approved the complete [card](OKX_F4_DISK_STOP_READMISSION_PROPOSAL_20261127.md)
with “Duyệt hết nhé”. Card commit `5872a6a`, SHA256
`052c3e70073b80d28628d8cbe6fe58a3b29130df59e08a1d7f9458e29ef821e0`.

## Preparation

Explicit successor routing/accounting preserves all old authority, reservations,
STOPs and native136/137 evidence. New pair138/139 retains all1,747 old test IDs
plus new disk/card fixtures. Resource admission screens root/volume/inodes/RAM
before GO, and refreshes mount/identity/health inside the normal build slot.
Only pre-intent resource/launcher refusal can wait in the single1,800s window;
an admitted failure is terminal, never an automatic native retry.

At this initial documentation stage: no runtime registration, container start,
GET, publication, updater or deletion. Test results and actual immutable pins
will be appended only after they exist. F4 remains OPEN.

## Verified source preparation (27Nov08UTC)

119 focused stdlib/generated-SQLite tests PASS, zero skips; the13 new-context
fixtures also PASS. One earlier diagnostic mistyped a nonexistent RAM-test
module:57 other tests passed and the loader error was retained; corrected
commands are PASS. The new fixture covers launcher75 before GO, rejects an
unrelated pre-GO exit1, and proves an admitted native failure cannot retry.

Original ledgers opened mode=ro, backed into RAM only:116financial rows,
207shared rows; original financial digest remains
`0cbde3cde09a08ee1c92013490454b6df69cef67ce0b77ac3a63d957140c8faf`.
RAM append/status/sparse mirror/full failed-parent settlement/zero-GET and
live STOP checks PASS, with8pending after the hypothetical one-PREP append.
Independent executable joins are exercised with explicitly hypothetical RAM
proof stubs, never asserted to be real native/matching/publication PASS.

All preparation and queue accounting stays inside the card's500CPU-s/4GiB/
128MiB control reserve. No refund or new market authority. Actual registration
and frozen source pins will follow in separate evidence sections.

## Actual activation and native138 freeze — separate pin boundary

Source commit `9769adc2531d955c37a3ec88d049f0946130e147` registered exactly
one new PREP. Actual authority SHA256
`47114d8c143283b4e5d82d5a08f86b728ff05312bd6c292a0c62759cbfb2d47c`.
All116 old rows are unchanged;8pending holds, zero new GET/market. Coordinator
terminal exit0/MainPID0/restarts0 at the explicit freeze-only boundary.

Freeze138 PASS:15.659120cgroupCPU-s/17.893852wall-s, full60CPU-s/128MiB/
16MiB remains posted. ALL1,747 retained test IDs plus13 new fixtures =1,760;
none removed/skipped. Config SHA256
`83598f8f36bd41f0c67c8278f5a6ede325c70b71c3deaddde2a2e7b4e30769e8`.
Source ZIP SHA256
`ae9a38485e03399478439e979ff65332d2b6f876819df95807f1a74fe4c7e643`.
Expected1,760 IDs SHA256
`520d51a51fa65e5d24b4d4622fb273e4fc7265baff47f22667fc2bdbd5a907e8`.
Actual new wait3s begin +3s freeze =6s; cumulative14,366/18,000s retained.
This pin commit is not native/matching acceptance or commissioning.

## Native138 actual PASS and native139 separate pin

Actual native138 container
`763c2349a0f93bc6d7c90807e494a06242de6b8f515e0801196c49bd2be6c927`
exited0/noOOM/restarts0 at27Nov08:15:26UTC. ALL1,760tests PASS, zero
failures/errors/skips;111.244250CPU-s/114.791679wall-s, peakRSS315,408KiB.
Full posted315CPU-s/2GiB/136MiB retained, not refunded to measured usage.

Freeze139 actual16.720256cgroupCPU-s/20.435931wall-s, full60CPU-s retained.
Source commit `a2de0fc6d7e929e598b8845b72c102639966510b`, SAME source ZIP
and1,760test-ID multiset. Config SHA256
`c2f43808d0865863b6e7f3549c43dd0350667c9479024757855d562ffe57a386`.
Source ZIP SHA256
`ae9a38485e03399478439e979ff65332d2b6f876819df95807f1a74fe4c7e643`.
Expected1,760 IDs SHA256
`520d51a51fa65e5d24b4d4622fb273e4fc7265baff47f22667fc2bdbd5a907e8`.
Controller terminal exit0/MainPID0/restarts0 at this pin boundary. New wait
49s total, cumulative14,409/18,000s; shared1,800s window NOT reset. Native139
and both matching starts remain unused. No GET, CREATE, CAS or updater yet.

## Native139 PASS; finite matching STOP — F4 remains OPEN

Actual139 container
`84f30fb6f2ab3f494e515ecf74702aa91ee7bce9caef2015b507c72b86e46cf2`
exited0/noOOM/restarts0 at08:19:55UTC. ALL1,760 tests PASS, zero failures,
errors/skips;117.667322CPU-s/120.741197wall-s, peakRSS314,792KiB. Full
315CPU-s/2GiB/136MiB retained. Both profiles qualify the SAME source only;
they do not certify full-density matching, publication or commissioning.

Finite matching actual container
`4d1e5cd96342e3865784041e49d86874d8ffdc60ce6a61c2898166cb7269963d`
exited1/noOOM/restarts0 at08:26:23UTC. Complete physical SHA scan of ALL
9,752 referenced files PASS (1,412,234,859 referenced payload bytes), but
the subsequent original `worker_old` source phase stopped inside liquidity
locator/index union: **240.053775CPU-s exceeds the unchanged240CPU-s cap**.
Its read meter3,349,656,357B remains below6GiB. This was not a disk-floor
failure, OOM, provider fault or discovered payload hash mismatch.

Phase diagnostics retain the FIRST source resource failure and subsequent
cleanup failures. Whole container measurement316.582802CPU-s/
369.061879wall-s/8,866,670,123 read-decode bytes is NOT the source-phase
allowance. Full posted630CPU-s/16GiB/376MiB remains charged despite the
smaller measured total. No failed receipt is changed to PASS or refunded.

Observed performance bottleneck: production guard quick path101,125calls,
136.013760CPU-s; its nested ledger_meta checks62.673272CPU-s. These are
aggregate/nested measurements, NOT additive independent charges. The union
stopped inside the event-copy loop; its last completed subphase was
`copy_parts_and_series`, not `copy_all_events`. No accepted union/index was produced. Correct
next engineering work is a measured hot-path/streaming optimization that
preserves live STOP/clock/ACK/lease/resource/identity checks, not declaring
the smaller fixture sufficient. Any changed executable needs qualification
under an explicitly priced successor; this card forbids an automatic retry.

Root STOP SHA256:
`7ca24ccf62bfff0d97f4746326c79f615b1b05c5e8d620af7f6f75076066a3f4`.
Full matching result SHA256:
`6ead12639c812c91c457a511fe3358c18324a2ef0eb16a111410f37a237b1784`.
Coordinator is terminal MainPID0/exit1/restarts0. Actual starts2native +
1finite =3/4; ongoing intent/start0. The unused fourth start is NOT permission
to retry the failed finite gate. No CREATE/commission intent, GET, CAS or
updater activation. Preserve all candidate scratch/checkpoints and originals.

Read-only post-STOP reconciliation:117financial rows/8pending; all116old
rows still digest
`0cbde3cde09a08ee1c92013490454b6df69cef67ce0b77ac3a63d957140c8faf`.
New PREP remains fully reserved PENDING/zeroGET/zeroresponse; do not manually
refund/settle it outside the authorized lineage protocol. Manifest remains
`f551982ef7310a036267cab10b85268dcae21605bef979373d7c8698bc3c908b`.
New wait93s; cumulative14,453/18,000s, no reset. Canonical data/reader/user
environments/old STOPs are unchanged; no deletion or image build occurred.

Pending stages: optimized full finite matching -> full ongoing matching ->
whole financial/calendar/lifetime FIT -> original unused commissioning ->
reader/user/CAS -> actual updater/timer/natural observations/heartbeat/alert.
Do not present this STOP report as F4 completion or authorization to restart.

Source-only continuation/measurements:
[metadata-proof optimization](OKX_F4_METADATA_PROOF_OPTIMIZATION_20261127.md).
This link does not amend the consumed runtime approval above.
