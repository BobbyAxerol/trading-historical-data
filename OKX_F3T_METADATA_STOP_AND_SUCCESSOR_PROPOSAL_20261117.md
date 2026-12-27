# F3T retained stop, read-planner fix and next gate — 17 November 2026

## Actual outcome, not full acceptance

The owner-approved ONE F3T data-worker start has been consumed. It is terminal
exit1/noOOM/restart0/PID0; its controller is FAILED/MainPID0. Nothing is still
running under that F3T controller, and this document does not restart it.

- Source/config: `0a3425d` / `0898197`; frozen source ZIP
  `c3620f5a3d996bc492914b3c2ca50be212846e037849a419a12552e8eeec920f`.
- Corrected formal preparation: 246/246 PASS, zero skips. Initial failed
  preparation remains separately retained and fully charged.
- Actual native worker: **205/205 PASS**, zero skips; original-file hashes,
  corrected full-file/lean-member footer checks, bounded group decoding and
  pilot replay/cursor/BBO checks passed. This is not full-period acceptance.
- Full policy comparison completed **7/30 days**, then failed at 12 October
  with `OkxHistoryUnavailable: SELECTION_METADATA_READ_BUDGET; narrow interval`.
  Held/replay full-period phases and publication were not completed.
- CID `0ad6237ae8450e1efa63d0a33e60656239fb63c5846b2c87594418b4501f7ce1`;
  started 05:19:32 UTC, terminal 05:24:58 UTC. Last sampled memory was about
  991 MiB. No OOM, automatic restart, download, deletion or environment change.
- The outer missing `out/result.json` exception is secondary. Preserve the
  original `out/native-failure.json`; do not replace the native reason.

## Root cause and completed source correction

The reader correctly carries native identities across UTC partitions, so its
past-presence proof reads the entire causal prefix, not only today's members.
The old default 64 MiB READ budget did not match the actual accepted indexes:

| Prefix | Required day-index bytes |
| --- | ---: |
| 5–11 October | 60,328,313 |
| 5–12 October | 68,825,119 — first over 64 MiB |
| All 30 days | 264,577,092 — 252.320 MiB |

These sizes come from the SHA-authenticated pinned catalogue and file stat;
they are not a new payload scan or full market-data certification.

Fix committed separately as **`e9f95d4`**, `loaders/okx_selection.py`:

1. Plan the exact unique past-prefix and requested held-future index sizes
   before reading day bodies. Automatic default admits the measured requirement
   under the existing maximum **512 MiB**; an explicit smaller caller limit
   still fails closed. This is READ admission, not a RAM allocation.
2. Each actual index read still verifies its original SHA/binding/schema and
   checks the admitted running byte counter. Never use future members to
   select an earlier ATM universe; future indexes serve held coverage only.
3. Keep one full day dictionary at a time, including across the held-future
   loop; retain only bounded compact presence state. No book payload cache,
   whole-month JSON retention, hash waiver or silent universe truncation.
4. Add additive planning/read-budget fields to the private reader response.
   No currently installed reader, public manifest or user environment changed.

**23/23 focused offline regressions PASS, zero skips**, normal Bobby build
slot, actual 1 CPU/1 GiB/no-network/no-swap unit, exit0. CPU 0.370s, rchar
7,919,961 bytes, peak RSS 27,260 KiB. Includes tiny actual 30-day fixture,
explicit64 rejection, explicit512 acceptance, automatic hard-cap rejection,
causal/held/expiry/hash cases. Large-size cases use arithmetic, NOT large
market-data fixtures. A freshly frozen successor still needs matching native
tests and actual full-period qualification; the stopped T bundle is immutable.

## Whole-pipeline implications, not another optimistic first-day estimate

The 151 selection/held calls do not each read only 64 MiB. With these exact
30 indexes, the four daily views + one held query/day + adjacent held indexes
and midnight query require approximately **19.383 GiB** of day-index reads,
before other catalogue/reference checks and uncertainty. The previous fixed
16 GiB metadata premise must not be reused for the corrected reader.

A successor must price this exact prefix plan, keep at least **40 GiB** metadata
headroom before the unchanged2x read uncertainty, and use both cumulative
prefix growth and bounded member-population growth in CPU forecasting. Measure
a late-period selection as well as the first-day policy and payload pilot
before bulk acceptance. Preserve actual wall/CPU-ratio and 6,300s finalization
wall reserve; if the whole pipeline does not fit, STOP before bulk work.

The 512 MiB hard bound is intentional. Multi-year expansion will need an
accepted compact immutable presence index/checkpoint, not another unbounded
increase or full-chain-in-RAM fallback. That is not implemented or published
by this source correction.

## Retained accounting and current public state

After the separate prefix-diagnostic/source-closeout reservation is fully
charged, cumulative F3 is:

- **6,307.870 CPU-seconds**;
- **1,418.6875 GiB read/decode reservation debit**;
- **13,241,417,728 output-reservation bytes**; GET/response zero.

These are conservative accounted debits, NOT measured disk growth or actual
bytes reread. Preserve every original/R/S/T SQL row and side receipt, including
failed initial prep250CPU/1GiB, corrected prep100CPU/256MiB and this diagnostic
80CPU/64MiB/4MiB. No stopped SQL is reopened and no historical charge refunded.

Canonical manifest is unchanged:
`9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1`.
F2 remains released: 12,623,268 rows/3,155 parts/five instruments, preserving
273,600 old rows; SOL remains only its older accepted window. F3 full PASS and
publication **NOT ACHIEVED**; F4 commissioning and F5 ETH-2025 **NOT STARTED**.
A1 remains `BLOCKED_RETAINED`, outside this recovery.

Read-only disk check 05:35 UTC: root available190,775,681,024 bytes; market-data
volume available1,089,974,198,272 bytes. This failure was neither a full disk
nor OOM. No image built, no canonical/raw/checkpoint/evidence deleted. Tiny
fixture temporary directories were cleaned by their test contexts.

## Proposed successor twelve-field card — NOT APPROVED / NOT ACTIVATED

1. **Scope:** complete only existing F3 full qualification, native selection
   release and HMD-only installed-reader gates. F4/F5 transition only on actual
   F3 PASS and their own original remaining authority/gates; no A1 recovery.
2. **Clock:** retain first prep11:07:13 VN and fixed worker end17:07:13 VN,
   phase end19:07:13 VN on17November. Queue/prep/corrections do not renew them.
3. **Pins:** exact9933bdc7…d31e1 manifest, authentic F2 predecessor, every
   historical failed source/config/ledger/side receipt. Drift stops, no repin.
4. **CPU:** unchanged cumulative30,000s. Inclusive new prep250 + worker13,500 +
   finalization9,000 + controller500 = **23,250 CPU-s**, within23,692.130
   remaining after this diagnostic. Whole-pipeline actual fit still required.
5. **Read:** request **+354 GiB READ/decode**, not extra disk. New inclusive
   1 + 224 + 128 +0.5 =353.5GiB; currently0.3125GiB remains. Amended F3 ceiling
   **1,773GiB**, whole-F **5,101GiB**. Other ceilings and all old costs unchanged.
6. **Resources:** existing pinned image,1CPU/2GiB/no-network/no-swap,1GiBtemp;
   finalization1CPU/2GiB, finite lightweight controller, normal Bobby build
   slot/shared3CPU8GiB and existing host/storage/health floors.
7. **Starts:** exactly ONE new data-worker, no automatic data-worker retry.
   Import all historical debit snapshots before a fresh reservation; failure
   retains data/evidence. This proposal itself grants/starts nothing.
8. **Source/test:** separately freeze corrected source then config; complete
   matching fresh native tests, including the new planner/past-prefix tests,
   footer/decode, clocks, profile, authority, env and unchanged reader checks.
9. **Fit:** authenticate/stat the full prefix, reprice metadata and cumulative
   parsing work, measure late selection plus actual original-file pilot, and
   fit remaining CPU/read/wall plus all finalization before fixed deadlines.
   No first-day-only constant64 premise, optimistic CPU-as-wall or gate waiver.
10. **Acceptance:** full30days/two separate reference grids/causal ATM and held
    legs/cross-day presence/native units/real bounded replay/cursor/BBO; actual
    exit0/noOOM/restart0. No fixture or pilot relabelled full acceptance.
11. **Release/environment:** both actual users' shadow checks, exact reader CAS,
    preserve unrelated datasets/quarantines, both post checks; only then exact
    HMD-only config edits, three offline no-deps installs, lock/default-import
    query/ACL checks in the SAME finalization reservation. No broad sync.
12. **Stop/exclusions:** deadline/cap/pin/floor/hash/schema/precision/data/OOM
    failure stops with receipts; no GET/image build/pull/raw deletion/Portal or
    QuantBT edits/global changes/automatic repin/push/merge or borrowed quota.

## Runtime evidence

Physical root:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-F3T-v1`.

- `stage-1/out/native-failure.json`: original metadata-budget exception.
- `stage-1/completion.json`: retained failure, settled reservation/no publication.
- `prefix-diagnostic-1/result.json`: authenticated catalogue/stat-only sizes.
- `prefix-diagnostic-1/test-1/result.json`:23native small-fixture results/source pins.
- `prefix-diagnostic-1/completion.json`: conservative full diagnostic debit,
  terminal checks, manifest and receipt hashes. No new data-worker authority.
