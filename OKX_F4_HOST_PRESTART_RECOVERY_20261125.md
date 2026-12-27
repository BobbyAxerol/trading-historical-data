# F4 HOST-PRESTART RECOVERY — one complete proposed amendment

Status: **PROPOSED; NOT runtime authority and NOT activated.**

Owner's “Làm tiếp nhé, duyệt, đừng để bị nhầm nữa” authorizes continuing
the recovery preparation and correcting the interpreter mistake. It does
not supply the numerical increases below. Do not turn that reply into a
new GET allocation, changed clock, ledger settlement or automatic retry.

## 1. Verified checkpoint; no re-download or native/matching retry

- Source `c71771355078e270876dd03a1ccff60f05dc612f`; qualified ZIP
  `760d7bcb5cc9e9fe916b3a5bf03771be14209bbf2a49449a4052d29415c07825`.
  Native122/123:1579PASS each; finite/ongoing matching both actual PASS.
  All529 OLD ZIP members still match checkout byte-for-byte after the new
  standalone preflight. The new helper is NOT a member of that frozen ZIP.
- Unit `primus-hmd-okx-f4-cache-prefreeze-commissioning-20261125.service`:
  MainPID0, exit1, terminal25Nov13:14:14UTC. Its actual ExecStart selected
  `/usr/bin/python3`, not the already configured reader Python.
- Failure before registration/request-plan/host-cycle-intent/worker create
  or start. Docker finds only the pre-existing unstarted CREATE-only
  `primus-hmd-okx-f4-commission-stage9-canary-gap-precreate` container.
  No actual canary market GET. These are independently checked facts,
  not inferred from the low observed host CPU.
- Failure receipt SHA256:
  `463daa11b2513af920229339beadd048709f8cacce0436ad158b13330bd79c39`.
- Finite WORKER token
  `a2aa2d7b4c4120f22bd3dee78caa6ded4c04fb38594cb600279450b4341d2119`
  still PENDING; FULL10045468CPU-ms/193555977780readB/8071938048outputB,
  3110GET/1162611750responseB reserved; actual0GET/0response.
- Shared Work
  `1265fbe7f521884ca2b1d7e5cc4ffad32aa94f672d1506104fbc149101e390f8`
  still PENDING; FULL2619070CPU-ms/46246200432readB/2264924160outputB/
  8134204wall-ms, zero network. Started1795612446778;
  original deadline1795620520982 remains historical and immutable.
- All seven original PREP holds already closed at FULL posted debits.
  Original UTC renewal20GET/99349responseB is consumed, not unused.
  Keep all old renewals, the old historical STOP/ACK and every failure.
- Manifest unchanged:
  `f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52`.
  F4 remains incomplete; the new updater is not commissioned.

## 2. Interpreter correction already prepared and checked

Source/test commit `e354b2f` adds ONLY:

- `tools/check_f4_host_runtime_20261125.py`
- `tests/test_f4_host_runtime_preflight_20261125.py`

14 tiny stdlib fixtures PASS/0skip. Actual check in the installed runtime
PASS: Python3.12.13, pyarrow24.0.0, pandas2.3.3, duckdb1.5.5, all imported
from the reader venv. Decimal Parquet/Zstd round-trip and a one-thread,
no-spill/no-external-access DuckDB Decimal query PASS entirely in memory.
Actual `/usr/bin/python3` check refuses BEFORE third-party imports.

This helper is check-only, not retroactively wired into the old command,
not source qualification for a new controller and not commissioning proof.
The successor must call its check in the SAME interpreter/process before
any network, hold reservation or commissioning import. Do not check a
child Python and then execute the parent with the system Python.

Exact installed interpreter; no install/upgrade is necessary or authorized:

```bash
/home/bobby/pool_alpha/.venv-hmd-reader/bin/python -I -B \
  tools/check_f4_host_runtime_20261125.py --check
```

## 3. Why the previous allowance does not cover an immediate rerun

1. A new20GET renewal added to the COMPLETE old3190GET quote requires
   3210GET; the old new-inclusive cap is3200. Do not discount another
   unexecuted phase, reset the consumed token or call renewal twice.
2. Existing proof ends25Nov13:10UTC. Rolling100 rows minus required72
   leaves8400000ms freshness headroom. Prepare+canary is already bounded
   at8314204ms. The elapsed proof age does not fit the residual85796ms;
   do not shift its window or call it current.
3. Retaining the failed Shared Work FULL and reserving a fresh canary
   in the SAME UTC day would require at least92492400864readB and
   4529848320outputB. Ordinary day caps are68719476736readB and
   4294967296outputB. Therefore use the next UTC day, not higher RAM/CPU
   or an unapproved increase of the day envelope.
4. A simple rerun also fails the exclusive existing canary/origin paths.
   Deleting them, changing an old intent to PASS or silently clearing a
   pending hold is not recovery.

## 4. Proposed one-shot lifecycle and unchanged worker qualification

After exact approval of this amendment, implement and test the small,
separately pinned HOST successor; no executable recovery has been installed.
Reuse worker ZIP/native/matching evidence above only while every byte and
kernel/profile receipt remains exact. New host source needs its own bounded
fixtures and source/config commits; do not relabel old qualification as a
test of changed source. No new native/matching containers are requested.

Ordered steps, with one exclusive successor intent and no automatic retry:

1. Validate own process/venv, committed host source/config, actual terminal
   unit/no worker, both exact pending rows, old manifest, nine immutable
   deadline witnesses, live ACK/STOP, volume, locks and health. An active
   NEW stop or mismatch refuses before runtime mutations.
2. Authenticate an append-only pre-start recovery witness. Keep the SAME
   pending finite WORKER token/budget/source; no new financial WORKER,
   reset, reduction or implicit increase of that reservation.
3. Close ONLY the exact stopped Shared Work through the ledger's explicit
   stopped-proof path, at its FULL original resource/wall upper bounds.
   A narrowly scoped new host adapter must authenticate its terminal
   timestamp and original row/hash; it is not permission to backdate now,
   waive the UTC-day rule, settle any other token or edit SQL rows directly.
   The closed cost stays on25Nov's original UTC day. The additive PREP below
   retains that FULL failed host cost in the finite/global quote as well.
4. Preserve the exact failed private canary directory and its canonical
   origin receipt by same-filesystem rename under an exclusive, fsynced
   recovery journal; record original/new path and all metadata hashes.
   No deletion or payload copy. Preserve the old production config intact;
   any active successor config must be separately pinned and activated
   atomically with an explicit proof of its allowed fields. Only the fresh
   renewal evidence and this host-recovery witness may change; keep manifest,
   source ZIP, finite token, first clock, hard end, profiles and phase limits.
5. Wait by metadata/sleep only until the26Nov UTC day is available. Use the
   ordinary build slot, not a busy-slot exception. Inside the same correct
   Python process: preflight → ONE fresh20GET renewal → fresh COMPLETE
   price/calendar/day/freshness admission → original unused canary start.
   Original source history stays retained; new renewal has its own20GET
   allocation, never a reset of the old token. No retry on partial renewal.
6. On actual canary PASS, use the already approved remaining chain:
   scheduled cycle → real three-environment/two-user checks → CAS →
   heartbeat/alert → six exact units → three NATURAL mode observations →
   final settlement. All current native/reader/data/manifest gates remain.
   No market retry, manufactured timer observation or assumed publication.

If a step cannot satisfy these exact restrictions, stop and retain its
receipt/cost. This card does not license another plan, source bypass,
new worker generation, larger phase fence or unpriced repair.

## 5. Proposed incremental allowance, FULL failed cost included

ONE additional PREP hold, not a new worker or a refund:

| Resource | Additional maximum |
| --- | ---: |
| CPU |3600CPU-seconds |
| Cumulative read/decode |52GiB |
| Total retained output |2.5GiB |
| Fresh public OKX renewal |20GET, at most1/second;16MiB response |
| Scratch |existing4GiB, unchanged, counted with retained output |
| Native/matching/CREATE starts |0/0/0 new |
| Market starts |only the ORIGINAL unused canary/scheduled and three natural modes |

The3600CPU/52GiB/2.5GiB are NOT extra disk downloads. They include the FULL
failed Shared Work upper price, even though it stopped before market work.
All current source preparation/tests/diagnostics are included, not free prep.

| Posted component | CPU-s | Read bytes | Output bytes | Future wall upper |
| --- | ---: | ---: | ---: | ---: |
| Retained failed Shared Work |2619.070 |46246200432 |2264924160 |0; old8134.204s retained |
| Source/fixtures/preflight incl. this preparation |300 |4294967296 |134217728 |600s |
| Witness/controller/bounded metadata wait |160 |1073741824 |67108864 |2100s |
| Fresh renewal |100 |67108864 |33554432 |300s |
| Fresh COMPLETE fit/admission |60 |2147483648 |67108864 |180s |
| Settlement/docs |60 |536870912 |16777216 |180s |

Posted sum3299.070CPU-s/54366372976readB/2583691264outputB fits the proposed
hold; sum future3360wall-s includes a bounded1800s slot wait. The earlier
long clock wait is metadata-only, ≤0.25CPU/512MiB/noSwap/Restart=no,
≤30CPU-s/128MiB reads/16MiB output WITHIN the160CPU controller line.
Do not duplicate those limits per controller. If a further wait/source
change would exceed these totals, stop; no reset of the clock/hold.

### Complete quote and all affected aggregate caps

These are proposal arithmetic, not activated ledger values. Add the full
3600CPU/52GiB/2.5GiB to every affected cumulative NON-network envelope;
add20GET only to the3200/3311 planning envelopes. Global finite4000GET,
whole4500GET, all response caps and ordinary/dated day caps stay unchanged.
The16MiB renewal response fits existing response headroom.

| Envelope | CPU-ms | Read bytes | Output bytes | GET | Response bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Complete proposed price |48745468 |970945058356 |32231129088 |3210 |1246497830 |
| New-inclusive cap |50200000 |983547510784 |34896609280 |3220 |2147384184 |
| Wider inclusive cap |62200000 |1206885810176 |43486543872 |3220 |2147483648 |
| Cumulative cap incl. old costs |260690367 |4551061648692 |192189300736 |3331 |2147946541 |
| Original finite ledger cap |260700000 |4575213912064 |202400333824 |4000 |17179869184 |
| Whole-F cap |418700000 |8636105490432 |348429221888 |4500 |17179869184 |

F4 stage resource cap becomes186700000CPU-ms/3405909065728readB/
133680857088outputB. No quota is reset or silently borrowed from another
phase. Before activation verify the actual original/global charged totals
plus all remaining phases against every cap, not only the table's quote.

## 6. Clock, sequencing and stop conditions

- Original first epoch1795331851 stays unchanged.
- Proposed PREP-end ONLY:26Nov00:00UTC →26Nov01:00UTC
  (**26Nov07:00VN →26Nov08:00VN**). This one-hour extension permits a fresh
  renewal/admission AFTER the next UTC day opens; avoid a minute-before-
  midnight race. It is not launch-time+1hour or a reset of any old work lease.
- Hard end remains1795935908 =29Nov07:05:08UTC =**29Nov14:05:08VN**.
- Conservative successor forecast: canary26NovUTC, scheduled27Nov,
  venue28Nov, ETH-REST/archive/finalization29Nov before hard end. This is
  NOT admission: rerun the real dated/shared calendar before the GET/start.
- Keep1CPU/2GiB finite and1CPU/1GiB ongoing, noSwap, ordinary shared build
  envelope3CPU/8GiB, existing provider/day/GET/phase/timer limits.
- If source qualification drift, freshness, ledger, retained paths, STOP,
  health, volume or FULL remaining-day packing fails: stop, retain evidence;
  no second renewal, start, clock extension or changed manifest pin.
- No A1 recovery, F5/historical expansion, image build/pull, consumer install,
  raw/data deletion, payload rewrite, push/merge or other-project change.

Requested exact approval: **Duyệt F4 HOST-PRESTART RECOVERY đúng card**.
This requests the numerical/clock amendment once; the intent to continue
and the old native/matching PASS do not require approval again.
