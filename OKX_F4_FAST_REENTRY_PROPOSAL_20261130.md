# F4 fast re-entry — 30 November 2026 UTC

## Verified state

- At the read-only check, the ordinary build slot was free, MemAvailable
  was about 13 GiB, root free space was 116 GiB, and volume free space was
  about 1,007 GiB. Both inode floors and the physical-volume guard passed.
  The HMD heartbeat was healthy (`pass_with_accepted_waivers`).
- The [previous closeout](OKX_F4_CLOSEOUT_EXECUTION_20261128.md) stopped
  before native 145 because the host fell below the 8 GiB RAM floor.
  Native 144 actually passed 1,792/1,792 on its frozen ZIP, without skips,
  OOM, or restart. Its result and both STOP receipts are retained.
  Cumulative pre-GO wait was 18,229 seconds. The inherited hard end was
  **29 November 07:05:08 UTC**; a free slot cannot reopen it.
- The original 117 ledger rows still match their retained hash. The finite
  journal has 118 rows and nine pending holds, with the original PREP,
  HOST and linked WORKER unchanged. No pending shared-day work, new market
  intent, updater timer, publication, or backfill was found. The retained
  HOST/WORKER have used zero GET and response bytes.
- Under the manifest lock, `f4_daily_audit.compare` verified the read pin
  change from `61e8a87d682bdb69b320932bd9058eeec929165b4af0b2665db094cda07a4a2a`
  to `9fafe12beeea89a3cc0d7e5509c64ea070e35648ba4e0944f86881257cf00425`.
  Only `updated_at` and the Binance Daily Matrix `audit_sha256` changed;
  all eight OKX entries are byte-equivalent after serialization. The
  independent 4,393-byte audit passed and hashes to
  `29d058d1338dd293f32a74d49320fd63338275add5c243267c76c8638a781ae6`.
  The financial pin stays
  `f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52`.
- Focused stdlib regression: 94/94 passed. No new Docker start or runtime
  ledger change was made during this review.

## One proposed execution grant

1. **Clock.** Admit only **1 Dec 01:30–08:00 UTC**, with PREP complete by
   **1 Dec 09:45 UTC** and a fixed hard end of **2 Dec 09:00 UTC**. Refuse
   before the first intent if the remaining PREP or full pipeline does not
   fit. Before admission verify the regular 1 Dec audit under the same
   lock, from the exact verified 30 Nov baseline. Accept only that one
   forward-dated audit, timestamped 1 Dec 01:00–01:30 UTC, with both approved
   fields changed, the actual independent audit hash and PASS, and no
   other manifest diff. Freeze the observed exact SHA in the committed
   executable and immutable witness; do not read an arbitrary latest pin.
   Allow at most the regular 2 Dec audit before its natural observation,
   through the existing protected root verifier, same two-field check,
   once per UTC day and no relaxation of the existing five-total handoff
   limit. Use the new bounds only in the successor context; keep the old
   deadline/record effective in prior contexts. No canonical manifest edit
   for either read handoff. Reject any other intervening change.
2. **Host and qualification.** Use `primus-build` and its ordinary slot;
   verify RAM stability, exact physical mount, inode/free-space floors and
   current heartbeat before admission and each GO. Retain 18,229 seconds
   of wait and raise the cumulative cap from 18,301 to 18,601 seconds.
   Keep no-genesis/no-retry semantics and consume at most one new complete
   group: **four offline starts** (native 2/1 GiB, finite/ongoing matching),
   1 CPU, unchanged profile RAM and zero swap. The old proof remains valid
   for the old ZIP only. The new clock and read SHA change the executable;
   match it to the complete inventory and both real Docker terminal states.
   Freeze source/config separately, bind the original financial rows and
   exact predecessors, and post no live intent from this review.
3. **PREP allocation.** Increase the same offline PREP sublimit from 6,000
   to **6,500 CPU-seconds**, funded from existing finite/F4/whole ceilings;
   read **128 GiB** and output **8 GiB** stay unchanged. No new PREP hold or
   reset: a successor implementation must authenticate the added allocation
   while preserving all existing reservation rows and posted charges. The
   observed CPU headroom before that allocation is 509.633 finite,
   955.188 F4, and 1,198.527 whole-F CPU-seconds. This leaves 9.633 finite
   after allocation; recheck live headroom before posting. The conservative
   PREP price is 5,270 (all earlier charges and one complete new group) +
   435 (posted 28 Nov freeze/native) + 500 (retained 28 Nov control) =
   **6,205 CPU-seconds**, 89,254,789,120 read bytes and 5,251,268,608 output
   bytes. Retain any authenticated higher old charge and stop if it no
   longer fits.
4. **Existing production path.** Keep the 5,600 CPU-second finite component
   inside 12,000 linked CPU-seconds; no extra market starts, GET, response,
   read/decode or output. Use the existing dated exception profile for
   the **1 Dec UTC day only**: shared-day cap 4,000 GET, 2 GiB response,
   16,000 CPU-seconds, 12 hours wall, 256 GiB read and 12 GiB output. This
   is daily packing headroom, not new per-packet authority. All other days
   use their original ordinary limits. Retain the original HOST reservation
   (max 20 GET/16 MiB) and linked WORKER (3,110 GET, 1,162,611,750 response
   bytes, 193,555,977,780 read bytes, 8,071,938,048 output bytes). Re-price
   from both actual matching receipts, require all six dimensions and the
   actual source-lifetime bound to pass, and independently authenticate the
   immutable successor and read handoffs before any market traffic. No live
   retry. The provisional canary lifetime is 8,394.698/8,400 seconds; if
   fresh pricing exceeds it, stop rather than weakening the gate.
5. **Automatic on PASS.** Renewal → canary → scheduled → actual Bobby,
   Thanhvuong and installed-reader checks → manifest CAS/publication →
   natural venue, ETH REST and ETH archive observations → heartbeat/alert
   verification and settlement. If any gate fails, retain evidence and
   stop. Do not build an image, change user environments, delete data,
   broaden endpoint scope, or start historical backfill in this grant.

The read-only calendar forecast with the verified predecessor costs and
the original HOST bound puts 3,130 GET and 9,963.676 CPU-seconds on 1 Dec,
within the proposed day profile. Canary starts at 09:53, scheduled finishes
by 15:07, and venue/ETH REST fit that afternoon. The existing natural ETH
archive wake is **2 Dec 03:00 UTC**, with finalization estimated at
**03:32 UTC**. This is a conditional forecast, not a receipt, schedule change
or promise. Work before role-specific admission is source-only with no
transport, posts, publication, timer or resource-scope changes.
