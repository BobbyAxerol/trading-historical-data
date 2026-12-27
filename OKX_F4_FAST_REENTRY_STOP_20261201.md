# F4 re-entry: retained stop and recovery boundary — 1 December 2026

## Actual run

- The 01:30 UTC systemd timer fired. The independent Binance daily audit
  passed and the read-only pin advanced to `c309c9e2fb9c…` in commit
  `af685ec`; only `updated_at` and the Binance audit hash changed.
- Docker native 146 (2 GiB) and 147 (1 GiB) each passed all 1,808 test
  occurrences on their original frozen ZIP. The actual exit was 0 for both,
  with zero restarts, no OOM and Docker networking disabled.
- Matching finite exited 1 at 01:35:46 UTC, no OOM/restart, network disabled.
  `Guard.__init__` used the inherited November 28 bridge for the December 1
  manifest and rejected it with `F4C28_EXACT_PIN_PREIMAGES`. A second issue
  found in review: on successful initialization the PREP check would have
  compared the original immutable 6,000 CPU-second hold to the 6,500
  CPU-second hold-plus-allocation, rather than checking the hold as posted.
- No inventory/payload scan was reached in finite. No ongoing matching,
  CREATE, canary, publication, waiter, updater, or backfill ran. Both original
  market/HOST reservations remain pending with 0 GET and 0 response bytes.
  The dispatcher is actually terminal and the one-shot timer is gone.

## Source correction

The manifest bridge now verifies the exact November 28, November 30 and
December 1 bytes and both allowed forward fields, while retaining the earlier
full-manifest proof. The offline guard checks the immutable original PREP
hold. Admission reuses these exact guard inputs under the manifest lock before
any offline start, using the ledger in query-only mode. A nonzero Docker exit
is reported before trying to open an absent result file.

128 focused tests passed via the normal build slot. Separately the corrected
admission and production-origin bridge passed on the actual retained manifests
and original ledger in read-only mode. These are source/read-only checks,
not a new native, matching, or commissioning PASS.

## Remaining execution boundary

The [approved re-entry card](OKX_F4_FAST_REENTRY_PROPOSAL_20261130.md#one-proposed-execution-grant)
does not allow retrying an admitted, failed action or qualifying a different
ZIP with the old native receipts. The old STOP and all debits are retained.

- The re-entry action intents posted 1,380 CPU-seconds, 21,743,271,936
  read/decode bytes and 713,031,680 output bytes. Cumulative pre-GO wait
  through this stop is 18,298 seconds.
- A new full qualification at the same posted bounds has a minimum PREP
  forecast of **7,585 CPU-seconds** (6,205 original forecast + 1,380 retained
  posts), before any extra retained controller allowance. This already
  exceeds the approved 6,500 CPU-second PREP limit. The current unallocated
  CPU headroom is 9.633 finite, 455.188 stage F4 and 698.527 whole-F seconds.
- An explicit successor would need a fresh identity and four offline starts,
  an additive PREP allocation and matching aggregate caps, and a full
  calendar/lease fit before any market GO. Keep both original market/HOST
  reservations and GET caps, the stage/chronology gates, and all originals
  unchanged. Do not start independent historical backfill as part of F4.

### Recommended successor — not admitted

Add **1,700 CPU-seconds** to PREP (6,500 → 8,200) and the finite, F4 and
whole-F CPU caps (287,300 → 289,000; 213,300 → 215,000; 445,300 → 447,000).
The retained actual dispatcher process used 4.58 CPU-seconds; keep a full
500 CPU-seconds for retained control instead of crediting only that observed
process. This brings the conservative price to 8,085 before the remaining
115 CPU-second slack. Keep PREP 128 GiB read and 8 GiB output, both worker
RAM profiles, the shared slot, cumulative wait cap, GET/response caps and
hard end unchanged. One new group, maximum four offline starts: native
2 GiB → native 1 GiB → finite → ongoing; no retries. Recompute the whole
fit before each conditional phase. Never mark fixture or matching PASS as
production commissioning.

A read-only calendar forecast with the existing 01 December UTC profile
still packed canary, scheduled, venue and ETH REST on 01 December, and
archive and finalization on 02 December. It is not a lease or guarantee:
refuse if admission before 08:00 UTC / PREP by 09:45 UTC on 01 December, or
finalization before 09:00 UTC on 02 December, no longer fits.
