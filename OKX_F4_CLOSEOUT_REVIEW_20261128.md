# F4 closeout review, 28 November 2026 UTC

F4 is awaiting qualification admission. The two offline native profiles and
finite matching passed on ZIP `1c8cb3eb734826eb958caa1d834c52e51b83d864a526d55834a47b2e232568ed`.
The runtime validator independently rechecked 574 source files against Git,
both actual Docker terminal states and all 1,786 test IDs per profile.
Finite matching verified 9,752 physical files and measured the old-data phase
at 161.433434 CPU-seconds against its 240-second cap. [Execution evidence](OKX_F4_METADATA_PROOF_QUALIFICATION_EXECUTION_20261127.md).

## What blocks the next admissible action

1. **The shared-slot wait was exhausted before GO.** The controller stopped at
   `2026-11-27T10:25:38.597725Z`, exit 1 with zero restarts. It wrote the queue
   intent and STOP, with no ongoing entry, matching action, Docker start or
   market intent. Booked wait is 14,453 + 23 + 1,958 seconds. The queue-to-STOP
   interval was 1,566.614 seconds. The queue's pre-GO failure path omitted its
   wait receipt. Carry 1,567 seconds as the conservative charge through the
   recorded STOP, or 18,001 seconds combined. Preserve both original receipts
   and append this calculation as evidence. Latest admission and PREP expired
   at 13:00 and 16:00 UTC on 27 November. The inherited hard end is
   07:05:08 UTC on 29 November.
2. **The live read pin changed during normal maintenance.** The independent
   `f4_daily_audit.compare` check passed against current source audit bytes.
   The 19-entry manifest has exactly two changed fields, `updated_at` and
   `binance_daily_matrix.audit_sha256`. All eight OKX entries are identical.
   The read pin moved from `f551982ef7310a036267cab10b85268dcae21605bef979373d7c8698bc3c908b`
   to `61e8a87d682bdb69b320932bd9058eeec929165b4af0b2665db094cda07a4a2a`.
   The 4,393-byte audit has status `pass` and SHA256
   `29595f6d5078ebed64223697494e373211f876640948797aca725c65935f5c3f`.
   The financial manifest stays `f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52`.
   The current executable pins the old read SHA, so using the live SHA needs
   a verified handoff in the executable and independent root verifier.
3. **Fresh finite CPU pricing exceeds the component ceiling.** A read-only
   estimate rebuilt the named transaction arithmetic with the current native
   receipts, retained full-old base facts, unchanged controller/wire fences,
   2× margin, and the minimum priced 240-second old-phase wall. Canary and
   scheduled sum to 5,427.724 CPU-seconds versus a 5,300 ceiling. The complete
   pipeline estimate is 10,243.676 of the 12,000 linked worker CPU-seconds.
   This estimate uses the current native evidence and remains provisional
   until ongoing matching provides its elapsed phase data.

| Measure | Current estimate | Existing linked worker cap |
| --- | ---: | ---: |
| CPU seconds | 10,243.676 | 12,000 |
| Read and decode bytes | 193,555,977,780 | 193,555,977,780 |
| Output bytes | 8,071,938,048 | 8,071,938,048 |
| GET | 3,110 | 3,110 |
| Response bytes | 1,162,611,750 | 1,162,611,750 |

At the minimum wall bound, renewal preparation plus the canary is 8,394.698
seconds against an 8,400-second source lifetime. An eligible run needs a fresh
price from both matching receipts and a strict source-lifetime pass. An
estimate with a 16:00 UTC start on 28 November packs the natural archive
observation at 03:00 UTC and finalization by 03:32 UTC on 29 November. The
18:00 UTC scenario has no complete packing under the original hard end. Use
the calendar check again with real receipts and fresh counters before CREATE.

## Host and ledger status at review

- The build slot was unoccupied at the first snapshot. Root had 112.8 GiB free,
  the data volume had 1,006.0 GiB free, and MemAvailable was 12.2 GiB.
  Both inode reserves and the volume guard passed. The HMD heartbeat was healthy.
- The shared ledger had zero pending rows, zero booked daily work and no active
  stop or rate-limit backoff. The original worker and HOST renewal were both
  pending with zero requests and response bytes. All 117 predecessor financial
  rows matched their recorded hash. Nine holds remain in the original ledger.
- All three N2 updater timers were absent. The older live HMD containers were
  running. No F4 container was running.
- The source ZIP includes the controller and its clock/pin handling. A controller
  edit would change the closure verified by `qualified_source()`. The earlier
  results are valid evidence for their original ZIP.

## One proposed continuation with conditional handoff

This is a proposal that requires an owner grant for the expired clock, changed
read pin, CPU sublimit and qualification start count.

- Admit by **14:30 UTC on 28 November**, complete PREP by **16:15 UTC on
  28 November**, and keep the original **29 November 07:05:08 UTC** hard end.
  Check the remaining whole schedule before creating the first intent and
  again before original-market admission.
- Add at most **300 seconds of pre-admission wait** to the conservative
  18,001-second historical charge. Acquire the ordinary slot before posting an
  action or creating a container. Exit on a busy slot before posting, and
  record unsuccessful pre-GO waits as well as successful ones.
- Authenticate the two-field handoff under the manifest lock and use the
  exact new read pin above. Keep the financial pin and canonical manifest.
- Reallocate the finite CPU component from **5,300 to 5,600 CPU-seconds**
  inside the existing **12,000 CPU-seconds** linked worker ceiling. Keep
  original GET, response, read/decode, output, per-day and hard-end limits.
- Allow one qualification group with **at most four additional offline
  starts**, two native and two matching profiles. Carry forward the three
  actual starts and all earlier receipts and debits. Keep profiles at
  1 CPU, 2 GiB or 1 GiB RAM as applicable, zero swap and offline. Reuse
  validated proofs through an immutable source/pin join if their contract
  permits. A different executable qualifies both native and both matching
  profiles with the full test inventory.

The existing full group upper bound is 2,830 CPU-seconds, 52,076,478,464 read
and decode bytes, 3,942,645,760 output bytes and 5,520 wall seconds including
control and CREATE. Against the 6,000 CPU-second PREP, the prior initial failed
freeze retains 60 seconds, the corrective group has posted 1,380 seconds,
and the original control allowances reserve 1,000 seconds. Adding a full
group yields a provisional 5,270 CPU-seconds. First reconcile each posted
action, metered preparation, output and both ledgers. This arithmetic does
not open a new hold or a third group under the expired card. The proposed
continuation uses that same 6,000 CPU/128 GiB read/8 GiB output hold and
has zero added provider traffic or market starts. The complete existing
production path is conditional on new real qualification, pricing and FIT.

After qualification and full FIT, take the original unused commissioning path
through source renewal, canary, scheduled cycle, actual Bobby/Thanhvuong and
installed reader checks, manifest CAS, and natural timer observations with
heartbeat and alert. F4 closes when the original ledger settles and the three
modes have recorded their real timer outcomes.

F5 starts with the approved six ETH order-book groups on 1 January 2025, then
conditionally extends through 7 January. Measure raw/Parquet/scratch allocation,
verify CRC and native replay, event sequence, quantity units, provenance,
gap/revision flags and query RSS before admitting a longer horizon. The volume
has around 701 GiB after the 305 GiB reserve today. The last measured full-2025
raw-plus-Parquet sensitivity was 785.9 GiB before scratch. [Capacity and replay gates](OKX_H09_SIX_GROUP_CAPACITY_RECHECK_20261114.md).

Verification for this review includes 32 passing tests for audit-only manifest
comparison, named transaction pricing and calendar scheduling, plus read-only
validation of the live receipts above.
