# F3S retained stop, native footer diagnosis and successor proposal

Observed 17 November 2026, 12:02 Vietnam / 05:02 UTC.
This is an evidence report and an INACTIVE successor proposal, not a retry
grant. Related scope: `OKX_F3S_APPROVED_CLOCK_RECOVERY_20261117.md`,
`OKX_FINISH_F_APPROVED_PACKET_20261115.md`, and F3/H06/H07/H10 in
`implementation_plan.md`. Do not rewrite their historical costs or outcomes.

## What actually ran

- Approved source `281d416`, config `9263fae`; 270-member frozen source ZIP
  SHA `c16900f353054f938cf33902a7887f0ab02d238798e5dff5bacf3307e19ac329`.
- Fresh preparation: **218/218 PASS**, no skips. Actual worker bootstrap and
  corrected admission-clock handshake passed; **177/177 native fixtures PASS**.
- Exactly ONE admitted worker ran, 11:47:01.799920993–11:50:18.530543909 VN.
  Container `36d2e5f69536aceb16ec523d345bc4c777fc0c06a641a135561c8336925964d6`:
  actual exit 1, OOMKilled false, restart 0, PID 0. Its controller is terminal,
  failed/MainPID 0. No further F3 worker was started.
- The original native failure is
  `F3_NATIVE_FOOTER_AND_ACCEPTED_GROUP_INVENTORY`. The controller's subsequent
  missing `out/result.json` is secondary; it does not replace the native cause.
- Full-period F3 acceptance, publication and installed default-import
  qualification did NOT pass. No new F3 endpoint, manifest update or venv change.

## Root cause: full-file versus selected-member inventory

`DerivativeBookReader` intentionally retains only a selected instrument's
groups, bounding RAM rather than keeping the full option chain in memory.
The acceptance helper incorrectly compared this lean dictionary's length
with the physical whole-file Parquet row-group count.

A bounded, offline, metadata-only diagnostic proved on the original first day:

| Check | Actual result |
| --- | --- |
| Instrument | `ETH-USD-261009-2050-C` |
| Day | 2026-10-05 |
| Physical whole-file groups | **4,018** |
| Selected instrument groups | **1** |
| Physical whole-file rows | **32,908,183** |
| Every footer group row count vs full pinned day index | MATCH |
| Old `4018 == 1` predicate | FALSE, checker defect |

The full day index was authenticated using its original SHA
`91df11e80877e58ded9ca2943432fea14e7be9c21cf0322142f8fd7a1dfad30a`.
This diagnosis did NOT rehash the full payload, scan its data or certify full
replay/period coverage. It is not evidence that every market-data gate passed.
Actual diagnostic: 8/8 tiny native Parquet regressions PASS; 0.695 process
CPU-seconds, 38,352,826 rchar bytes; unit exit 0/noOOM. Debit is conservatively
the full reserved 50 CPU-seconds/64 MiB read/4 MiB output, not measured usage.

## Corrections committed, not hotpatched

- `257cf42`: additive `f3_payload_footer.py`, `f3_payload_v2.py` and eight
  native regressions. Authenticate the full day index, preserve the original
  payload SHA check, compare ALL physical group row counts and total rows,
  then verify the exact selected-member group metadata against that index.
  Discard the full dictionary before native decode. No payload/hash gate waived.
- The helper and eight tests passed actual native qualification and the
  metadata diagnostic. The successor `inspect_public` integration has only
  syntax/diff review so far; it has NOT run in a new admitted full pipeline.
- `1b6bc0d`: prepared own-user HMD-only environment helper, INACTIVE. Syntax
  checked only; no host admission/controller or activation supplied, no installs
  performed. Actual Bobby/Thanhvuong environment qualification remains required.
- All 270 old frozen source hashes still match. The stopped bundle and original
  reader are unchanged. Neither additive module is wired into the old worker.

## Immutable accounting, including diagnostics and closeout

SQL rows remain settled/read-only, with separate immutable diagnostic and
source-closeout receipts charged in addition. NEVER omit these side receipts
when a successor snapshots history. Source-closeout reservation is charged in
full: 30 CPU-seconds/64 MiB read/4 MiB output, no data-worker start.

| F3 cumulative item | Debited including both closeout reservations | Approved cap | Remaining |
| --- | --- | --- | --- |
| CPU | **5,518.232 s** | 30,000 s | **24,481.768 s** |
| Read/decode | **1,064.875 GiB** | 1,065 GiB | **128 MiB** |
| Retained output reservation | **9,965,666,304 bytes** | 16 GiB | **7,214,202,880 bytes** |

Large read figures include conservative full reservations from stopped
attempts; they are NOT measured disk growth or a statement that all those
bytes were actually read. No failure cost was refunded or reset.

At observation: `/dev/vda1` 178 GiB available; ext4 volume `/dev/sda` mounted
at `/mnt/primus_market_data_01`, 1,016 GiB available. No raw/data was deleted.

## Other phases and consumer status

- F2 stays public and intact: 12,623,268 rows/3,155 parts/five instruments,
  preserving 273,600 previously released rows. SOL still only its old window;
  not a claim of full five-instrument source history.
- Actual canonical manifest remains exactly
  `9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1`.
  Preserve the later Binance daily audit update; do not roll it back.
- F3 full-period PASS/publication: **NOT ACHIEVED**.
- F4 integrated native commissioning/timer: **NOT STARTED**.
- F5 six-group ETH-2025 pilot: **NOT STARTED**.
- A1 remains `BLOCKED_RETAINED`; no recovery under this work.

## Proposed successor: twelve-field card — NOT APPROVED / NOT ACTIVATED

1. **Objective/scope:** finish the existing F3 qualification/publication and
   HMD-only installed-environment gates; no new market-data scope. F4/F5 may
   transition only after genuine F3 PASS and their own original remaining gates.
2. **Clock:** retain first prep 11:07:13.319444 VN and phase end
   **19:07:13.319444 VN, 17 November**. Worker hard end stays 17:07:13 VN.
   No renewal on preparation, queue wait, correction or launch.
3. **Pins:** exact manifest `9933bdc7…d31e1`, existing F2 public release and
   original failure/settlement snapshots. Any external drift stops admission;
   no implicit repin or rollback.
4. **CPU:** no increase. Proposed inclusive prep 250 + worker 14,500 +
   finalization 9,000 + controller 500 = **24,250 CPU-seconds**, within
   24,481.768 remaining. Preserve the 5,518.232 debit and all older history.
5. **Read:** request **+354 GiB read/decode allowance**, NOT extra disk.
   Proposed inclusive 1 + 224 + 128 + 0.5 = **353.5 GiB**; only 0.125 GiB
   remains now. Amended cumulative F3 ceiling would be 1,419 GiB and whole-F
   read ceiling 4,747 GiB; other ceilings unchanged. No borrowing F4/F5 quota.
6. **Resources:** pinned existing image, native worker 1 CPU/2 GiB/no-network/
   no-swap, 1 GiB temp; publication 1 CPU/2 GiB and finite controller inside
   normal Bobby build slot/shared 3 CPU/8 GiB. Preserve admission/runtime floors.
7. **Starts/retries:** exactly ONE new data-worker start, no automatic retry.
   Fresh ledger reserves before work and imports ALL settled and side-receipt
   debits. This document itself consumes no new worker start authority.
8. **Source/test gate:** finish successor wiring and host finalization admission;
   freeze functional source then config in separate commits. Fresh matching
   native regressions must include the corrected full/lean inventory path and
   unchanged codec, reader, clock, authority and actual profile checks.
9. **Whole-pipeline fit:** use actual elapsed/admission time and native decode
   measurements; must fit worker end AND all finalization before fixed phase
   end. Stop before admission if fit fails. No optimistic CPU-as-wall shortcut.
10. **Acceptance:** unchanged full 30-day, two disjoint reference grids, causal
    ATM/held-leg, cross-day presence, bounded real replay, precision, hash and
    terminal exit0/noOOM/restart0. Tiny regressions are not full-data PASS.
11. **Publication/environment:** both actual users' shadow checks before exact
    reader CAS, preserve unrelated datasets, both users' post checks; then
    HMD-only existing-venv qualification/default imports within the SAME
    inclusive reservation. No dependency-wide sync or install before gates.
12. **Stop/exclusions:** data/schema/hash/precision/OOM/floor/cap/deadline or pin
    failure retains evidence, no automatic retry. No GET, image build/pull,
    raw deletion, A1 recovery, Portal/QuantBT changes, global changes, arbitrary
    environment edits, push or merge.

## Immutable runtime receipts

Physical root:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-F3S-v1`.

- `prep/qualification-1/result.json`:
  `64fdcebf64ca9580c070120566736a37d3760b5fbcef57093752671341159a3c`.
- `stage-1/out/native-failure.json`:
  `f50f0cd41abd4ad446a09f8228cc89216dac3ea0b351b20c4024a1ae359c3b63`.
- `stage-1/completion.json`:
  `65a10f63d873ad5005b5e50d5d5906f21c1993e015eb081c6a44134f74e1a991`.
- `footer-diagnostic-1/result.json`:
  `8ba2915cd8680d59e307706c3253f95205aad4e98f6e358018bca42ca4938b2c`.
- `footer-diagnostic-1/completion.json`:
  `83f79eeb0ad8b29589f610ca0c4e7c10a7db6cc0cdedb280982a97cb78de2375`.
- `source-closeout-1/reservation.json` and its final completion retain the
  separate fully charged source/receipt-closeout cost; never reopen stopped SQL.
