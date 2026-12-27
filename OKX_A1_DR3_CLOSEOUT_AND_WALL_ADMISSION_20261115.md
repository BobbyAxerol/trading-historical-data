# DR3 actual STOP; measured-wall admission preparation — 15 November 2026

1. **Status / authority:** DR3 is `STOP_RETAINED_NO_RETRY`, not accepted or
   published. The ordered auto-approved goal continues, unchanged. This is a
   factual closeout and source-only admission correction, not DR4 authority.
2. **Objective:** preserve the actual failed run/costs and prevent a future
   CPU-fit result from being mistaken for fixed-deadline feasibility. Full
   S1/T1 acceptance and native benchmark remain mandatory.
3. **Scope / non-goals:** one standalone wall-estimate component and tiny
   arithmetic regressions. No frozen controller/worker edits, new container,
   deadline/cap/start reset, provider request, DB open/replay/copy, manifest,
   user environment, timer, cleanup, push or merge.
4. **Actual input:** exact CID
   `ed0f49a5a7ab04edee506549439adc5a2ad966501abd8d5771a63f9336f5bd95`
   exited1 at **02:10:41.864827402 UTC**; no Docker error, OOM or restart.
   Original hard deadline stays02:11:37UTC. The old Docker-wait client also
   returned `1`; no observation timeout was treated as worker termination.
5. **Guide / reuse:** implementation_plan H06/H07 acceptance and H10 gates;
   [original DR3 packet](OKX_A1_DR3_PROJECTED_REUSE_ACCEPTANCE_20261114.md),
   existing `a1_resume_fit`, `a1_dr3_fit` and `a1_meter.fence`. Those frozen
   implementations remain unchanged. CPU/read/temp/output fit is still needed.
6. **Deliverables:** `tools/okx_overnight/a1_wall_fit.py` and matching
   `tests/test_okx_a1_wall_fit.py`. Neither is imported by an active controller
   or the prepared194-member P1 closure. This document is not a launcher.
7. **Order / remaining work:** close out actual receipts → source regression
   and focused commit → authenticate a recoverable prefix, without guessing
   from row counts → qualify measured remaining CPU/read/temp/output AND wall
   costs → separately freeze any successor/source packet → ordinary-slot,
   native-profile/matching-codec admission → full acceptance and benchmark.
   A queued V06 audit remains independent and must not be killed or repinned.
8. **Tests / actual results:**16generated stdlib fixtures PASS/zero skips,
   including10new wall cases and6unchanged DR3 cost cases;0.156612wall/
   0.130158processCPU seconds, VmHWM25408KiB. Before imports: one-CPU affinity,
   512MiB address-space,20CPU/40wall seconds and denied socket connects.
   This is NOT kernel network isolation, native-codec/data/profile evidence,
   measured production wall performance or a full acceptance run.
9. **Original resource settlement:** controller and worker agree on
   **74404.365589 cumulative charged CPU-seconds** and **70079855204 new
   charged read bytes**. Retain the separate703834662837B older known read
   lower bound PLUS its UNKNOWN tail, never refund/reset them. Worker elapsed
   38219.017210s; temp53144432640B/output529100800B include retained allocations.
   Original caps remain110000TOTALCPU/256GiB new reads/128GiB temp/24GiB output.
   Process peak1579652KiB is measured; cgroup memory peak is UNAVAILABLE, not0.
10. **Exit / non-acceptance:** worker `TimeoutError`, reason
    `DR3_SIGNAL_OR_HARD_GUARD`, stage`FORWARD_RECONCILIATION`, result`null`;
    controller rejects clean-exit qualification. Timing matches the original
    deadline's60s finalization fence. Exact signal number was not recorded;
    do not invent it. The measured resource caps above were not exhausted.
    No full reconciliation/canonical output/coverage/benchmark PASS exists;
    this stop is not evidence that market values are corrupt.
11. **Recovery / safety:** keep all248 original inputs, six S1 projections,
    old proofs and retained private DuckDB. The observed source244/248 at
    02:09:12UTC was only a file-descriptor/inventory witness, NOT a durable
    completed checkpoint. Existing authenticated prefix remains exactly
    27876073rows/14473groups. Appended DB rows are not automatically a new
    authenticated prefix. At stopped stat, DB is29247156224B/device2048/
    inode30420137, no WAL present; these are NOT payload hashes or resume proof.
12. **Handoff:** full objective still needs acceptance → qualified publication
    → H07 coverage/70 exclusions → actual incremental commissioning → finite
    ETH2025 expansion. Prepared P1 cannot publish this failed DR3 receipt, even
    after V06 becomes quiescent. No updater/timer or new book fetch is started.

## Exact immutable evidence

Runtime root:
`/srv/primus/historical-market-data/state/okx_historical/phase_h06_acceptance/20261114-A1-DR3-v1`.

| Receipt | SHA256 |
| --- | --- |
| `source.zip` | `4bb31d34a951291690ff2935f7a96a8af74155c6374af1307645bd81fab6092a` |
| `out/terminal.json` | `8afefcb023bf4f0d0e79a29e222a6017ee3bf92d51d9da6039c459209af80541` |
| `completion.json` | `63721d7f0624e5108a1277c69f1f88ed1badfcb50903e12b5c7ad82f4191b05c` |
| `actual-terminal.json` | `1d82873d036111c1bffaff641f5323944aa10ee6cf959347ecffcfadfe3bb75a` |
| `out/prefix-proof.json` | `7c23da40d3ca66944ca6c25761d4626d5d671c98dca37f0c291f53ef4e3340f5` |
| `out/source-hash-proof.json` | `df96809c97279671394843ada321f4fd13d22852e18ae42936a8c6bea257f440` |
| `out/fixtures.json` | `7c9c064141c1a6aaa8111367299872d7e6d78f3428780ef5aa9f0999cf1b14c5` |

The210actual image fixtures and retained source/prefix proofs remain valid for
their exact scope, never a full-period PASS. Public manifest remains
`dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8`.

## Measured-wall omission and source correction

The actual `a1_resume_fit.fit` arguments/output check CPU/read/temp/output and
spill. `a1_dr3_fit.fit` adds prefix-normalization CPU; neither receives a
current clock/deadline or estimates remaining wall time. The runtime watchdog
correctly retains the original deadline. Thus resource admission was NOT a
demonstration that all remaining sequential work fits the wall window.

The new source-only component requires six explicit remaining stages: input
verification, normalization, reconciliation/sort, canonical write/readback,
benchmark and controller settlement. Each needs a pinned actual wall
measurement and denominator. It sums sequential wall estimates with at least
2x margin and60s reserve, refuses equality/expired windows, missing/nonfinite
measurements, omitted stages or a different CPU profile. A2CPU cap NEVER
halves measured1CPU Python work. Missing historical wall facts require a new
qualified measurement, not an invented CPU-to-wall conversion.

This pure function cannot authenticate caller counts/receipts, predict full
external-sort completion, replace resource/authority guards or authorize a
successor. It remains **not wired into any runtime**. Future integration must
retain all source-value checks and prefix-proof/immutable-original protections.

## V06 handoff observation

At02:12:57UTC, DR3's build scope is actually inactive/dead. V06-R1 unit
`primus-hmd-okx-v06-source-audit-20261114-r1.service` remains active/MainPID3886077
waiting on the ordinary slot, zero audit worker starts. Its ExecStart hashes
and imports its frozen ZIPd9d92b79...; it has no live checkout-HEAD dependency.
The slot holder is another session's Bash parent with an actively running
Node child; it is NOT safe to classify as stale or kill it. No source/business
files, environment or deployment of that other project were inspected/changed.

## Before-commit frozen-source verification

All126DR3 and128R1 source-member bytes and their original ZIPs MATCH. The
actual `dr3_release_package.source_bundle` still yields194members and ZIP
`be9bd2e865110dbcda7bfcb510e5c7b526cc9a03873aca2647c94d427760365c`;
all194 bytes match committed Git objects at77710ad. New wall source/test files
are outside all three closures. Verification1.822307wall/1.788295CPU seconds,
bounded to1CPU/512MiBAS/20CPU/40wall before imports, no payload reads.

Preserve the first diagnostic failure: it mistakenly called the legacy DR1
bundle helper, which is not the194-member DR3 closure. The assertion stopped
before any runtime mutation. Correcting the diagnostic to the actual DR3
helper proved the original pin still matches; no source or authority was repinned.
