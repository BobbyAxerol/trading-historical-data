# F4 METADATA-PROOF QUALIFICATION — one complete approval card

**PROPOSED, NOT ACTIVATED.** Approval phrase:
`Duyệt F4 METADATA-PROOF QUALIFICATION đúng card`.

This card requests a NEW finite offline preparation allowance and at most two
explicit qualification groups (one primary plus one conditional technical
correction). It does not reuse an unspent slot from a failed predecessor or
claim that the previous general continuation already approved these limits.

## 1. Frozen predecessor and implemented optimization

Source commit `325aa12b3c3db025c43d70b06b8f1e3d243decda` contains the
[implemented optimization and measurements](OKX_F4_METADATA_PROOF_OPTIMIZATION_20261127.md):
237 focused stdlib/generated tests PASS,10 new IDs retained in addition to all
1,760 installed predecessor IDs. Fresh native collection must include those
1,770 IDs plus any new authority/controller fixtures; remove/skip none.

Predecessor readmission card `5872a6a` remains consumed/terminal:
native138/139 PASS, finite matching FAILED at240.053775 source CPU-s;
ongoing not started. Its posted3,000CPU-s/50GiB/4GiB PREP stays fully retained.
No measurement is refunded and no old FAIL/STOP is changed to PASS.

Recheck before activation and before any original settlement:

- Exact parent disk-readmission authority SHA256
  `47114d8c143283b4e5d82d5a08f86b728ff05312bd6c292a0c62759cbfb2d47c`.
- Financial117rows/8pending, all-row SHA256
  `96877306806d99e7c2b5d7517e17675c4077da974186670f3c488e967bd57575`.
- The116older rows excluding the disk-readmission token retain
  `0cbde3cde09a08ee1c92013490454b6df69cef67ce0b77ac3a63d957140c8faf`.
- Previous root STOP SHA256
  `7ca24ccf62bfff0d97f4746326c79f615b1b05c5e8d620af7f6f75076066a3f4`;
  finite result SHA256
  `6ead12639c812c91c457a511fe3358c18324a2ef0eb16a111410f37a237b1784`.
- Read-manifest pin stays
  `f551982ef7310a036267cab10b85268dcae21605bef979373d7c8698bc3c908b`.
  Financial-manifest pin stays
  `f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52`.
- Actual138/139/finite container states and old controller are terminal;
  no ongoing/commission intent. Preserve every checkpoint/partial/receipt.

## 2. Exact requested delta — no CPU/RAM increase

One append-only successor PREP:
**6,000CPU-s,128GiB cumulative read+decode,8GiB ALL output;0 new GET/response**.
All preparation already performed for this source is inside that allowance,
not free work or a reset of previous posted preparation. Keep all original
reservations, shared costs, historical STOPs, sparse shared terms and pending
holds; failed parents may only be settled FAILED at their full posted cost
through the original settlement protocol, never manually edited or refunded.

| Profile | CPU/RAM | Maximum offline starts |
| --- | --- | ---: |
| Installed native2GiB | unchanged1CPU/2GiB/no swap | 2:primary140,conditional142 |
| Installed native1GiB | unchanged1CPU/1GiB/no swap | 2:primary141,conditional143 |
| Full finite matching | unchanged1CPU/2GiB/no swap | 2,one per source group |
| Ongoing matching, existing bounded density | unchanged1CPU/1GiB/no swap | 2,one per source group |

Maximum **8 offline starts total**, not eight retries per action. Source/config
pins in separate focused commits before each group. Each successful group must
qualify one identical source ZIP/test-ID multiset across both native profiles
and both matching profiles. No mixing finite PASS from one ZIP with ongoing
PASS from another, test subset, synthetic-only replacement or green fake guard.

Production `worker_old` phase remains cumulative **240CPU-s/6GiB**; retain its
hard timer, logical/process/cgroup accounting and512MiB codec reserve. Keep
finite600CPU-s/16GiB/1,800s and ongoing900CPU-s/24GiB/2,400s measurement caps.
Controller/worker envelopes and ordinary shared build slot remain unchanged.
An elapsed container or source guard failure is not a permission to raise caps.

## 3. Entire qualification remainder is priced, not one small test

Retain the existing FULL per-action posting, including failed/cancelled starts:

| One group action | CPU-s | Read | All output | Action wall bound |
| --- | ---: | ---: | ---: | ---: |
| Each freeze (two) | 60 | 128MiB | 16MiB | 120s |
| Each installed native (two) | 315 | 2GiB | 136MiB | 660s |
| Finite matching, guards/closeout included | 630 | 16GiB | 376MiB | 900s |
| Ongoing matching, guards/closeout included | 930 | 24GiB | 376MiB | 1,200s |

Measurement caps and action wall allocations are separate gates; do not expand
the smaller posted action wall allocation merely because the inner cap is
larger. All coordinator/queues/failed admission, source/tests, archive freezing,
RAM-ledger fixtures, pricing, accounting, joins and reports are included.
No price is based only on the previous small benchmark or refunded actual CPU.

Conservative FULL remainder = **two complete prior whole_plan envelopes**:
5,660CPU-s/104,152,956,928B read/7,885,291,520B ALL output/11,040wall-s.
This fits the requested6,000CPU/128GiB/8GiB. That bound includes up to
1,000CPU-s/8GiB/256MiB preparation/control reserves (two old reserves), with
250CPU-s/2GiB/128MiB conservatively retained for the source work up to this
proposal. Source changes/current tests are not billed again as zero.
The double whole-plan bound conservatively includes two CREATE price bounds;
it grants **at most one actual existing CREATE**, not two market starts.

New allowance is added to the exact current vectors, not substituted for them:

| Vector | New CPU-millis | New read bytes | New output bytes |
| --- | ---: | ---: | ---: |
| PRICING_PREP | 64,300,000 | 1,245,540,515,840 | 49,928,994,816 |
| FINITE_CAPS | 287,300,000 | 5,009,005,608,960 | 226,022,653,952 |
| WHOLE_CAPS | 445,300,000 | 9,069,897,187,328 | 372,051,542,016 |
| NEW | 77,754,532 | 1,451,698,946,048 | 60,666,413,056 |
| INCLUSIVE | 89,754,532 | 1,675,037,245,440 | 69,256,347,648 |
| CAPS | 288,244,899 | 5,019,213,083,956 | 217,959,104,512 |
| STAGE_CAP F4 | 213,300,000 | 3,805,341,024,256 | 157,303,177,216 |

Requests/response values in EVERY inherited vector are unchanged. No quota
borrowed from A1/V06/VN/other projects. All-RAM and real read-only original-row
reconciliations must independently prove unchanged historical costs and exact
executable/financial joins before downstream use. No source-commit inference
or automatic authority upgrade from an environment variable alone.

## 4. Fixed clocks, resources and output location

- No clock reset: admission/wait end **27Nov13:00UTC (20:00VN)**;
  PREP end **27Nov16:00UTC (23:00VN)**; original hard end remains
  **29Nov07:05:08UTC (14:05:08VN)**. Refuse a step unless the entire remaining
  permitted worst case still fits its appropriate clocks/caps.
- Existing cumulative wait **14,453/18,000s** remains; at most3,547s left.
  One explicitly NEW pre-intent RAM/disk window of at most1,800s from its first
  actual sample, shared by both native profiles, within the fixed admission
  clock and cumulative wait cap. Do not restart that window or pending timer.
- `primus-build` as Bobby, ordinary shared slot, one heavy HMD action at a
  time; no bypass75, external-session kill, host profile change or new image.
  Controller at most0.25CPU/512MiB. Include all coordinator time in control
  reserve and recheck host health/pins inside the actual slot before GO.
- Retain root-free105GiB/volume-free305GiB,100,000free inodes each and8GiB
  available host RAM pre-admission. Runtime retains its strict memory/disk,
  mount identity, boot, OOM, health, ACK, lease, progress and source gates.
- Private new root only under the verified volume's existing F4 control root:
  `f4-metadata-proof-qualification-20261127-v1`, with separate immutable
  primary/correction group artifacts. No original root reopened/overwritten.
  Scratch is included in ALL output, not an extra allowance. No deletion,
  payload copy, raw prune, migration, venv install or CI/business-code change.

## 5. Automatic sequence and the ONLY conditional correction

After owner approval, implement/test the explicit additive authority/controller
and exact old-row reconciliation; commit source and separately pin config.
Then:

1. Primary freeze -> installed2GiB -> freeze/pin1GiB -> installed1GiB.
2. Both native PASS/no skips -> full finite matching -> existing bounded ongoing matching,
   retaining the original9,752-file full SHA/source/native/user gates.
3. Any implementation/fixture/measurement hot-path defect can use **one**
   prepriced correction group only if failed workers/controllers are terminal,
   all evidence/debits are retained, source is corrected/recommitted/frozen,
   and the entire new group still fits every remaining cap/fixed clock.
   Both native profiles and both matching profiles must qualify that new ZIP
   afresh. No in-place hotpatch, relaunch of a consumed intent or third group.
4. Actual canonical hash/provenance/data-quality failure, OOM, broken mount,
   accounting mismatch or exhausted cap/deadline stops the packet retained.
   Do not classify these as an ignorable fixture problem or hide them in cache.
5. Same-source full matching PASS -> independent whole financial/calendar/
   day/lifetime FIT -> exact executable/financial joins. Reuse the ORIGINAL
   unused commissioning/publication/updater path **only under its existing
   unchanged budget, starts, GET/response/day caps, pins and hard end**.
   This card adds zero market starts/GETs and does not reset a prior worker or
   authorize another consumer release after an old one becomes invalid.
6. Eligible original canary -> scheduled cycle -> native/reader/Bobby/Thanhvuong
   checks -> CAS -> natural updater observations/heartbeat/alert -> factual F4
   closeout. Each transition must have actual independent PASS. If inherited
   eligibility or downstream whole-pipeline FIT is absent, stop and report
   precisely; qualification alone is not an F4 completion certificate.

No approval request is needed for technical corrections inside this exact
priced sequence. Anything outside it (third group, larger cap, later clock,
changed pin/scope, market retry) remains unauthorized. BTC/pre2025/ETH historical
expansion/F5/A1 recovery are not included. Existing live collectors continue
unchanged; no automatic backfill or updater is claimed by writing this card.
