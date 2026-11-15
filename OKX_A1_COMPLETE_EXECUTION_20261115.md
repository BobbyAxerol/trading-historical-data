# A1-COMPLETE → RELEASE — approved execution record

## Authority and fixed clock

Bobby approved the entire twelve-field card in
[whole-pipeline proposal §6](OKX_A1_WHOLE_PIPELINE_BUDGET_AND_RELEASE_PROPOSAL_20261115.md#6-thẻ-thực-thi-đủ-12-trường--chưa-duyệt).
Automatic gated transitions are approved, not a requirement for another
micro-approval at each stage. First approved preparation was **15Nov2026
08:06:09 UTC / 15:06:09 VN**; the immutable deadline is **17Nov2026
08:06:09 UTC / 15:06:09 VN**, including prep and queue time.

## Scope, inputs and outputs

Exactly retained S1/T1: 248 T1 files / 54,187 parts / 144,853,961 source
rows plus six S1 projections / 259,206 rows. Full source population:
145,113,167. Original proven prefix: 27,876,073 rows. The private copy
must match every row, ordinal and stream digest before forward inserts.
No inference from the larger unqualified DR3 DB. All original data stays.

The additive successor uses `tools/okx_overnight/a1_complete*.py`, retains
the independently tested batched/Arrow implementation, exact checker,
VerifiedPrefix and existing native overlap/lifecycle/hash/reader primitives.
New immutable runtime: `phase_h06_acceptance/20261115-A1-COMPLETE-v1`.
Full receipt and actual container exit must qualify as COMPLETE, never a
manufactured DR3 PASS. Only `okx_nonbook_history_v1` can be added by CAS.
All other dataset entries and public endpoints remain unchanged.

## Inclusive quota and stop conditions

- Entire packet: 140,000 CPU seconds, 48h, 2TiB read/decode, 128GiB temp,
  24GiB output. Old CPU77,644.365589/read80,146,184,804/temp57,573,617,664/
  output1,112,109,056 and older703,834,662,837+UNKNOWN are retained separately.
- Aggregate amendments: CPU220,000/temp192GiB/output28GiB. Worker2CPU/4GiB,
  publication child1CPU/2GiB, controller0.25CPU/256MiB. Shared3CPU/8GiB
  unchanged. Use ordinary Bobby primus-build slot; never bypass exit75.
- Inclusive CPU reservations: prep1,200 (includes600 prior planning),
  fixture600, controller2,400, publication/corrections7,800, full128,000.
  Current implementation plans two Docker starts, fixture then ONE full;
  publication is an isolated native unit. Upper approved bound remains five
  container starts/two fixture-or-publication corrections/eight native probes.
- Controller read cap stays16GiB. Full shard hash/ACL verification is in the
  publication child, not a controller guard relaxation. Reviewer rejected an
  attempted controller-cap expansion before any execution; it was not applied.
- Manifest fixed SHA256: `754bb1421bd7b48b7f0c3a67a688ad4db94cba66fd06659f6296485108cf7284`.
  No silent repin. Monitor/mount/UUID/boot, disk305GiB volume/105GiB root,
  inode100,000, source/profile/hash/precision/revision gates remain fail-closed.
- No GET, image/wheel build/pull, venv/kernel install, timers, raw deletion,
  push/merge, V06 expansion, daily quarantine release or other-project changes.

## Sequence and actual status

Committed source → separate committed config → one finite coordinator through
the normal build slot → native matching fixture → private all248 source audit,
six verified projections and fresh prefix comparison → full reconciliation /
Parquet readback → six bounded DuckDB/cursor benchmark cases → actual clean
full settlement → isolated published-wheel regression/link/post-ACL hash →
real Bobby and Thanhvuong **shadow** query → one-dataset CAS → both real-user
post-CAS endpoint queries. No second full start. Any failure preserves receipts.

The existing manifest wheel is audited by its exact published hash and all
wheel module hashes, separately from the committed operator source closure.
No assertion that current H07 checkout equals all public reader modules.
Actual package/user dependencies must be pandas2.3.3/Arrow24/DuckDB1.5.5;
image Arrow20 fixtures are not a consumer dependency certificate.

Initial preparation checks: 57 fixtures PASS/zero skips, including new clock,
inclusive debit, no-second-full, profile and source-context boundaries. Fresh
larger native matching suite and activation status are recorded below after
actual results. At this entry: **no worker started; no manifest changed**.

Fresh matching native suite on the existing Python3.12 environment:
**101 tests PASS, zero skips, 11.885s wall** through normal primus-build.
This includes real batched/Arrow transaction fixtures. The new pinned image
fixture must still pass separately before the ONE full worker is started.

This record links the approved card; it does not declare H06–H10 complete.
V06,70 daily quarantines, causal ATM/held-leg, permanent incremental and H09A
retain their separate gates. Full-density fit remains an estimate until A1.

## Activation and observed handoff —15Nov2026 08:30 UTC

- Functional source commit `e5949b3`; separate config commit `c402794`.
  Exact committed closure186 modules; ZIP SHA256
  `c7770512eae8e8120425b732bc127450ae4dd94f3ba22864f75ad6be0307088c`.
  Existing unrelated dirty worktree changes were not included.
- Registered once at08:28:07UTC. Transient coordinator
  `primus-hmd-okx-a1-complete-20261115.service`, observed MainPID3768968,
  active/running, using ordinary Bobby primus-build slot.
- Fresh IMAGE fixture **101/101 PASS, zero skips, actual exit0/noOOM/restart0**;
  observed15.390332CPU-seconds,20.379s worker wall,77,048,884read bytes.
  Fixture CID `c0fc9936a888f829121e8c81dd8cc7a9ed6c29aa9150775c1eeb01c8ae0e8ad5`.
- Coordinator automatically started the ONLY full worker:
  `60fff3e7adf735e67d780497908a5a34140a89f86ab8d727abdd0d1ea21a6c7d`.
  Actual profile2CPU/4GiB/noSwap/networknone, noOOM/restart0. Two container
  starts used; full1/1 consumed. No manual second full run is allowed.
- Current stage `ALL248_RAW_LEDGER_PART_HASHES`, not acceptance PASS.
  At08:30:11UTC:37.862854CPU-seconds,5,359,917,806read bytes,
  current Docker memory67.89MiB. Conversion/checkpoint reconciliation and
  full-density benchmark have NOT yet completed; no release claim is made.
- Manifest remains the exact approved754bb142…7284 pin. No fetch/build,
  environment install, raw deletion, updater/timer or push/merge performed.
  Observed available physical volume1021.76GiB, root192.35GiB, above floors.

Runtime receipts and changing status, not this static note, are authoritative:

```text
/srv/primus/historical-market-data/state/okx_historical/phase_h06_acceptance/20261115-A1-COMPLETE-v1/progress.json
/srv/primus/historical-market-data/state/okx_historical/phase_h06_acceptance/20261115-A1-COMPLETE-v1/full/progress.json
/srv/primus/historical-market-data/state/okx_historical/phase_h06_acceptance/20261115-A1-COMPLETE-v1/completion.json
```

The last path is created only when the finite coordinator terminates. The
worker/controller keep running independently of this chat response; deadline,
quota and quality failures must stop and preserve all receipts. Publication
remains conditional on genuine full A1/benchmark and actual native user gates.
