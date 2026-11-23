# F4 CACHED-WITNESS QUALIFICATION — execution evidence

## Frozen native 100 — not yet native PASS

Source/test commit `3be880c`; immutable qualification appended from committed
source `7814cdb6bd9c41200e29885810b2652d8d86901c` on SAME original ledger/PREP.
Qualification SHA256
`58df5e7a21ae3c2f357fbcec9cd0c4d3504e5cd79c953c3b4b97efaac30766bc`.
Status `SAME_PREP_CACHED_QUALIFICATION_NO_MARKET`; no reservation or traffic.

```text
attempt 100 / 2 GiB / 1 CPU / network none
config_sha256 58f4b4a2323474fd679f1d90db8c972247652a0dd63d613f1792071c707e95ee
source_zip_sha256 a09c4ead857fbdd2f16bfca8810fa45c8e5bcda5ca8a37999cc6e7990bca047a
expected_test_ids_sha256 1f7ca47aa5823e797414aceca025e9cd818181d6684b1af6e70f3fedda33d083
expected_tests 1313 / all 1298 earlier executions retained / 481 members
source_commit 7814cdb6bd9c41200e29885810b2652d8d86901c
deadline_epoch 1795503600
```

This separately committed pin is not permission for another source/start,
nor a claim that native or full matching has passed.

## Actual native 100 PASS / native 101 frozen

Native100 **1,313 PASS / 0 errors / 0 failures / 0 skips**; CID
`1a77901729158696d8a5da16663fa56d8c793a7a25afec45273e5119dec2272b`.
CPU 81.764664 s / worker wall 82.721181 s / read-decode 1,482,717,605 B /
RSS peak 311,604 KiB. Actual exit0/PID0/noOOM/restart0, 1 CPU/2 GiB/swap0/
PIDs128/networknone/read-only root. Memory.peak unavailable, not invented.
No market/GET/publication/updater; native fixtures are not full matching.

```text
attempt 101 / 1 GiB / 1 CPU / network none
config_sha256 a95306c98a464c40ab91e63f79b01126ba26e7e3a00b20d830d067b4dcd07194
source_zip_sha256 a09c4ead857fbdd2f16bfca8810fa45c8e5bcda5ca8a37999cc6e7990bca047a
expected_test_ids_sha256 1f7ca47aa5823e797414aceca025e9cd818181d6684b1af6e70f3fedda33d083
expected_tests 1313 / 481 members / identical ZIP and IDs to native100
source_commit 9219e5a1c00ae49ded069153d9b8c2f2b6784868
deadline_epoch 1795503600
```

101 is only frozen/pinned at this update, not native PASS yet.

## Actual native 101 PASS — same frozen source

Native101 **1,313 PASS / 0 errors / 0 failures / 0 skips**; CID
`31548e154a1aeeebc9c004c59293818a4df21446485558e7b347b3e3e1446f67`.
CPU 88.729540 s / worker wall 89.612657 s / read-decode 1,482,718,492 B /
RSS peak 310,824 KiB. Actual exit0/PID0/noOOM/restart0, 1 CPU/1 GiB/swap0/
PIDs128/networknone/read-only root. Same ZIP/IDs as native100.
Both native profiles are now qualified, not full matching/commissioning.

Next approved action is ONE fresh `finite_cached`, preserving the failed
old finite ZIP/receipts/full debit; no ongoing action before actual PASS.

## Actual full-density finite PASS

CID `15d83159be429dcc46f959d94c35446d38088f778c3feb07724ed2406d08d834`,
actual exit0/PID0/noOOM/restart0. Same source ZIP as native100/101.
Status `PASS_MATCHING_DENSITY_NOT_COMMISSIONING`, failure null / GET0.
CPU **210.155367 s**, wall **234.171976 s**, read-decode **9,026,108,728 B**,
peak RSS **265,324 KiB**. Payload authenticates 541 physical venue tails /
556 native plans / eight core profiles / 1,361,637 preserved original events.
Full scan final `ledger_meta`: 129,906 calls / 24.194814 CPU-s, compared with
the failed previous 44,670 / 428.126749. This is measured metadata cost,
not a claimed global backfill speedup. Original failed receipt/debit retained.

```text
result_sha256 288b7e0fa308de61ff293e17faa0cef31f4ecd83aac1e364f84e778b23ed40a4
inspect_sha256 c2908c0c63b6fedeede6434cec54fb5ec8d19471898068c19432262158b155b1
```

The ONE unused original ongoing matching action is now launched under this
same qualified source; no CREATE/renewal/market/publication/updater yet.

## Approval / unchanged authority

Bobby explicitly approved **Duyệt F4 CACHED-WITNESS QUALIFICATION đúng card**.
Card: `OKX_F4_CACHED_WITNESS_QUALIFICATION_PROPOSAL_20261123.md`, commit
`5461995`, SHA256
`b17737a7cc65a42364b46e1dd21ef1e91b9ac5acfb5ea69e27073c60fdffa536`.

This authorizes one fourth candidate and native 100/2 GiB → 101/1 GiB,
one additional finite measurement and the unused original ongoing action.
Same PREP token / financial witness / budget **5,000 CPU-s / 96 GiB / 4 GiB**.
All original action uppers, old failures and unknown costs stay charged.
Amended entire upper **4,880 CPU-s / 81,906,368,512 read B /
2,308,964,352 output B**. No provider/day/allocation increase or clock reset.
PREP end 23 Nov 22:00 VN; whole end 24 Nov 14:00 VN. Fresh full 10,440 s
remaining gate is mandatory; busy shared slot never extends the clock.

## Source correction and exact isolation

One 15-second / four-connection cache for authenticated immutable financial
and qualification record bytes/hash only. Changed bytes or backward monotonic
time refuse immediately; full ancestry revalidates at TTL. Mutable binding,
policy, last_ms, stop, pending, traffic, costs and live guards remain checked.

Explicit cached context maps to the SAME financial module/root/token, with
fresh native 100/101 and `full-density-cached-witness` paths/names. One
append-only qualification and additive plan; no new financial reservation.
The old exact finite failure alone is retained as authenticated history,
never retried or relabelled. Any other unresolved/failed action still stops.

Before edits actual Docker inspection proved native98/99 exit0 and prior
finite exit1; all PID0/noOOM/restart0. No running-source hotpatch.

## Tests / actual execution status

Generated stdlib tests cover cache bounds/TTL/connection identity, monotonic
regression, changed hash/bytes, mutable ledger checks, old-context retirement,
immutable amendment/no financial row change, retained failed-action exception,
unchanged complete action accounting and explicit fresh producer routing.
Initial generated run: **80 tests PASS**, including 13 duplicate imported
test executions. The unnecessary imported-class discovery was then removed;
latest distinct-run result and actual native pins must be recorded below.

Latest distinct generated run: **67 PASS / 0 errors / 0 failures / 0 skips**,
1.930 s. Generated 1,500-call hot path authenticates full ancestry once inside
TTL; TTL expiry reauthenticates and invalid bytes/clock/ledger mutations refuse.

At this document's first commit: qualification/native/matching NOT RUN.
Source/generated fixtures are not runtime qualification, market acceptance,
publication or updater commissioning PASS. No GET/manifest/user-env change.
No image build, raw/checkpoint deletion, push/merge or other-project change.
B0 remains `pass_with_accepted_waivers`.
