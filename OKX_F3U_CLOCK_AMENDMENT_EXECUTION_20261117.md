# F3U — approved fixed-clock execution,17November2026

This is an additive execution record, not a change to immutable predecessor
approvals, receipts, manifests or settled costs. The owner approved the
deadline-only amendment at07:35:39UTC17November2026.

## Frozen authority and limits

| Item | Fixed value |
| --- | --- |
| Original first preparation |17Nov04:07:13.319444UTC /11:07:13VN; NOT reset |
| Amendment recorded once |17Nov07:35:39UTC /14:35:39VN |
| Native absolute end |17Nov15:35:39UTC /22:35:39VN |
| Whole phase absolute end |17Nov17:35:39UTC /18Nov00:35:39VN |
| Native active wall maximum |6hours from sealed worker admission, also bounded by absolute end |
| Data starts |ONE unused worker; no automatic retry |
| Native profile |1CPU,2GiB,no network,no swap,existing pinned image |
| Native/finalization/controller CPU reservation |13,500 /9,000 /500seconds |
| Read reservations |224 /128 /0.5GiB respectively |
| New finite fixture/source preparation |100CPU-s,256MiB read,8MiB output |
| Cumulative F3 caps |30,000CPU-s,1,773GiB read,16GiB output; unchanged |
| Historical F3 entering continuation |6,557.870CPU-s,1,419.6875GiB read,13,274,972,160output bytes |

These are accounting ceilings/debits, NOT actual disk growth or new downloads.
With full preparation and pipeline reservations, cumulative CPU is29,657.870s
and cumulative read is1,772.4375GiB. No old failure/UNKNOWN cost is refunded.
The approved whole-F read ceiling stays5,101GiB. Queueing and corrections do
not renew either fixed clock or any quota.

Runtime root:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-F3U-v1`.

- Clock amendment SHA256:
  `bf2519799b469dc8fcf869d0f6b63cfb37bf7385b64e480e18efb28e87cbc929`.
- Retained preflight snapshot SHA256:
  `7cd712ee69ed332daa0a697a7ff8861661f39b62afd98a19b3ee804a506ab04b`.
- Canonical read pin stays
  `9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1`.

## Source and predecessor checks

Source commitsdc3bcd9,a188bca; separately frozen configeca21b6.
Final source bundle SHA256:
`649ea6b93eec0674040d5a9b60aaff18a83df4c93941a0aaa10f72b7f71c2a38`.

The approved metadata reader fix changes only
`loaders/okx_selection.py`, from original predecessor SHA256
`f97506b76a4ef904db75d4f9f38507c51119e954a29d79c0207478da4c88d18b`
to `72ae97df99eb3f0166f5e2b34d81cf80923a27ed9b81a21c5305a241e14ed2cc`.

Recomputing an OLD predecessor execution config from the patched checkout
correctly refused. F3U now authenticates exact original committed config pins,
all original archive members, extracted A1 members and all OTHER current
checkout members. Only the exact approved selection old->new hash is allowed
in the current checkout. Old frozen source/config/archives are NOT modified
or executed. Actual exact CIDs, timely genuine F2 release, all historical
accounting, public inode witnesses and approved manifest projection still pass.
This is not acceptance of arbitrary dirty source or a manifest repin.

## Execution order and truthful state

1. Ordinary Bobby `primus-build --wait` slot. Never stop/bypass another job.
2. Fresh finite offline native fixtures:243 worker tests plus41 host tests;
   no skip; exact284 expected. PASS required before the unused worker start.
3. One native worker builds the private code-only wheel, binds it in a fresh
   process and reruns243 matching tests. Actual original payload/footer and
   replay pilot remain mandatory. Added actual late-period selection pilot
   authenticates the full30-day causal prefix without reading book payload.
4. Correct full-prefix CPU/read/wall fit (40GiB metadata reserve before2x
   uncertainty), actual host/kernel/profile/monitor/disk gates. Failure stops
   and retains original evidence. Estimates are not market-data acceptance.
5. Full native policy/held/replay acceptance. Only genuine clean terminal then
   permits both actual users' shadow/post queries and exact reader-only CAS.
6. HMD-only environment plans, exact apply_patch, no-deps/offline installation
   and actual default-import queries for Bobby's two environments and
   Thanhvuong's own environment. Publication alone is NOT environment PASS.

At07:58UTC17November, the finite controller unit
`primus-hmd-okx-f3u-control-20261117.service` is active but still waiting for the
normal slot. No fixture unit or data-worker has started. The new SQL contains
only the pending100CPU preparation; one worker permission remains unused.
The existing busy scope is left untouched. Queue registration is retained in
`queue-start-1.json` and `queue-registration-1.json`.

Follow controller:

```sh
sudo -n journalctl -u primus-hmd-okx-f3u-control-20261117.service -n 40 --no-pager
```

After admission, private progress is in
`stage-1/out/native-progress.json`, actual counters in
`stage-1/control/resource-observation.json`, and original native failures, if
any, remain in `stage-1/out/native-failure.json`.

F2 remains public. F3 has NOT passed full acceptance/publication/environment
gates yet. F4/F5 remain unstarted and need their original remaining budgets
and gates; do not infer their PASS from a queue or fixture receipt. A1 remains
BLOCKED_RETAINED. No GET, new image build/pull, raw deletion, external project
edit, timer enable, push/merge or broad dependency sync is authorized here.

## Subsequent actual terminal —17November09:17UTC

The07:58 queue state above is historical, NOT the current state. The normal
slot was admitted at09:11:39UTC. Preparation passed284 tests; the ONE native
worker then passed243 matching tests and the actual late-period30-day-prefix
query. That worker stopped at the whole-remaining CPU/read fit gate, exit1,
noOOM/restart0; controller terminal/MainPID0. Its start is CONSUMED.

No full acceptance, publication or environment upgrade happened. Original
failure is `F3_WHOLE_REMAINING_NATIVE_PIPELINE_DOES_NOT_FIT`; the outer missing
`out/result.json` is secondary. The failed estimate's complete inputs were
not saved, so CPU-vs-read attribution is UNKNOWN, not an invented estimate.

See [terminal evidence and unactivated successor proposal](OKX_F3U_TERMINAL_AND_F3V_PROPOSAL_20261117.md).
The original fixed clocks, source bundle, SQL/receipts and full conservative
read/output debit remain unchanged. An unused deadline is NOT another start.
