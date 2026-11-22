# F4 GUARD-COST COMPLETION — execution record

Owner explicitly approved: `Duyệt F4 GUARD-COST COMPLETION đúng card`.
Immutable card: commit13eb67b,
SHA256 df9ebab1dec96d13ab13c104380a1186f6355189449070f6ef253cd306f0bd3b.

First planning: **2026-11-22 04:45:17 UTC /11:45:17 VN**,
epoch1795322717. Fixed hard end: **07:45:17 UTC /14:45:17 VN**,
epoch1795333517. This is earlier than original whole-F hard end09:50:38UTC.
All prep/wait/test/start/closeout count; no new clock at container launch.

New inclusive4000CPU-s/64GiB read/2GiB output, scratch1GiB within output;
max2 probes/4 native/2 matching, conditional on all gates. Existing debits,
phase fences and manifest unchanged. No GET, market, publication or updater.
V2 remains terminal; nothing in this record reopens its root or unused start.

Initial checkout:feat/option-ingestion at13eb67b, ahead800. Existing dirty
unrelated source/docs preserved; only focused packet allowlist will be staged.
Admission, source optimization, oracle, probes and actual matching are not
yet certified by this initial record. Results must be appended factually.

## Pre-admission STOP — manifest drift, no execution start

Read-only preflight04:47–04:48UTC found the card's pinned manifest had changed
before this approval was acted on. Per card§11 this blocks admission; it is
not a failed matching start or permission to follow latest. No functional
source edit, source freeze, test/probe/container start, authority installation,
reservation, ledger write or provider request was performed in this turn.

Full JSON recursive comparison, not merely an OKX allowlist comparison:

- Retained original bytes at
  `state/okx_historical/phase_f_finish/20261115-F-v1/f4-source-gap-recovery-20261120-v1/read-manifest.json`:
  SHA256 `f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad`.
- Physical canonical26865bytes:
  SHA256 `c64ebe764f7e17b3a4b5e00c8a95be91e1ecbeadd4c39965d86364562ef6673b`.
- Exactly two changed leaves, no other JSON differences:
  `updated_at`:2026-11-21T01:12:11+00:00 →2026-11-22T01:12:09+00:00;
  `datasets[5].audit_sha256` for `binance_daily_matrix`:
  `aaa8964b226ed595643c6479d3153ccc3ba46fc020c15eb8b618049fdf542357` →
  `2faa1a67efa53ae03addab9600630e4f7d3d566e6edfba2857e835494c64584b`.
- Same19datasets in same order; EVERY OKX entry is JSON-identical.
- Actual `state/audits/binance_daily_matrix_phase_e.json`:4393bytes, SHA256
  exactly `2faa1a67efa53ae03addab9600630e4f7d3d566e6edfba2857e835494c64584b`,
  status=pass/errors=[]. This authenticates audit metadata, NOT a fresh full
  OKX data validation or permission to publish anything.
- Monitor04:47:11UTC:pass/pass_with_accepted_waivers/blocked_checks=[].
- Finite ledger97terminal reservations/0pending; shared0pending. New packet
  root does not exist. No allowance was borrowed or zero-cost claim made.
- Space sample:local159626186752B/75025390free inodes;
  volume1024221192192B/40660421free inodes, above original floors.

Prep actual TOTAL remains UNKNOWN, not zero. The card's conservative prep
minimum200CPU/256MiB read/8MiB output remains retained within the same4000CPU/
64GiB/2GiB grant if admission becomes authorized; do not refund, restart its
clock or create a second grant. No original ledger was mutated to claim costs
that cannot yet be admitted under the exact read pin.

## Proposed narrow READ-PIN amendment — requires owner confirmation

Keep original proposal13eb67b and ALL its quotas/phase fences/start limits,
old costs, source/manifest write prohibitions and stop conditions. Request
only permission for the NEW offline generation to read the exact authenticated
manifest `c64ebe764f7e17b3a4b5e00c8a95be91e1ecbeadd4c39965d86364562ef6673b`
instead of `f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad`.

First planning stays04:45:17UTC; hard end stays07:45:17UTC/14:45:17VN today.
No quota increase, consumed-start reset, new execution window, manifest
rewrite/rollback, old-worker repin or automatic later repin is requested.
Before admission recheck both exact bytes/diff/audit/pins, no pending/old
terminal states and whole-remaining fit. Another change remains a STOP.

Requested confirmation: **Duyệt F4 GUARD-COST READ-PIN c64ebe76 trong ngân
sách và deadline cũ**. Approval of the original card alone did not authorize
this different read pin; matching and updater remain NOT_STARTED.
