# F4 replacement — one activation window and bounded metadata handoff

Status: PROPOSED, NOT INSTALLED. Times shown in Vietnam time (UTC+7).
This is not another request for the already-approved replacement native pair.
It changes the expired clock and the narrowly verified metadata read handoff;
it does not increase any financial, network, resource or start ceiling.

## Verified state, 25 November 2026

At13:26VN, the previously proposed PREP25Nov04:00 was already in the past.
The owner instruction `Bạn làm tiếp đi` is not treated as a clock reset or
permission to execute after that fixed end. No successor was activated.

Native116 remains exited1/Pid0/noOOM/restart0; its memory unit is terminal.
No F4 worker is running; stage9 is absent. All five original PREP holds are
PENDING/actualNULL, retainedGET40, unused renewalGET0. Shared pending0,
active stop null, backoff false; historical stop/ACK and costs are retained.
The existing authority remains
2d04147edba65f70ea08b09020d3d3eef4cd5a83c002e85c245c12f1ceebc9d6,
pinned to eca70ccf7a0463f92c0c648aeba86305210354fb. Test-only correction
f7be38d is committed but NOT native-qualified or operationally repinned.

Canonical manifest changed at25Nov08:12:37VN:

- Old:394e6077f14d1ab7ddba88cc346d256c2b7f8b6fa518c74d4d7e90219fcaa55e.
- New:f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52.

The old preimage was reconstructed IN MEMORY from its known timestamp and
Binance audit hash, and matched the exact old SHA. No saved original preimage
is claimed. The existing `f4full_manifest.compare` performed the full typed
19-entry comparison: EXACTLY updated_at and datasets[5].audit_sha256 changed.
All8OKX entries are equal. The existing six-entry authority hash remains
c6330256630f59a97109d656e3d8ba8532b1335af9047c3fde7ea49a86d3c89c.

The actual4393B Binance audit is independently statuspass and hashes to
600796b5d0d7f20dc1a0bd3715cdaebb7c631253e97dfbef28c5ce869a75222f,
matching the new dataset audit field. There was no canonical write, pin
adoption, GET, native/container start or timer change during these checks.

## One decision requested

1. A SINGLE new clock activation, not a rolling deadline. At the first
   preparation action after approval, fix and record T0 once: PREP ends
   T0+4hours and whole-chain hard end is T0+96hours. Keep historical FIRST,
   preparation-first, failed windows and costs unchanged. Queueing consumes
   this window; a failed gate/retry cannot reset T0. Bind exact UTC/VN ends
   into the immutable witness and frozen config before any native start.
2. Retain the already-approved one replacement2GiB/1GiB pair, with new unique
   numbers118/119; failed116 and unused117 remain retained/forfeited. One
   finite matching, one ongoing matching and CREATE/noSTART must PASS on the
   SAME new committed ZIP before the still-unused one20GET renewal. Keep
   cumulative ceilings27native/22matching/10CREATE/62containers; authenticate
   actual retained starts before activation and refuse if they do not fit.
   No second candidate, native retry or market retry is granted.
3. Admit the exact metadata-only read handoff above, with separate immutable
   old/new-byte/diff/audit receipts; never overwrite the ancestor authority,
   source ZIP/config, STOP, hold, historical read pin or public manifest.
   To avoid another daily maintenance pause, permit at most FIVE total such
   metadata handoffs, INCLUDING this one, within this single96hour window.
   Each is allowed ONLY at an authenticated clean pre-Work checkpoint, with
   no running worker or pending market Work, exact previous receipt linkage,
   full typed JSON comparison, unchanged dataset order/schema/contracts and
   all8OKX entries, and independently hash-matching statuspass Binance audit.
   Only the two specified leaves may differ, with monotone UTC updated_at.
   After an own F4 CAS, authenticate the exact own-CAS baseline first; this
   cannot approve another writer's OKX change. No mutable-latest selection,
   hotpatch, global authority waiver or mid-transaction pin adoption.
4. Keep every existing cap/token/profile/gate and all prior debits. The
   complete priced replacement must fit the SAME6000CPU/128GiB-read/4GiB
   additive allocation and FULL28000CPU/544GiB-read/16GiB-output composite.
   No sixth hold, refund, date-grant rollover or new GET is requested.

## Complete conservative preparation accounting

Retain the binding plan's FULL5220CPU upper, including all historical
planning, bootstrap, failed actions and waits. Add FULL failed binding freeze
60CPU, native116315CPU, consumed bootstrap100CPU and memory guard30CPU to
price their replacements without a refund; add200CPU/2GiB-read/64MiB-output
for new source preparation, and10CPU/80MiB-read/80MiB-output for up to five
bounded metadata handoffs. Earlier diagnostic/source preparation belongs
inside this source-preparation allocation; none is declared free or reset.

Computed by reusing the unchanged plan/action helpers, before any start:

| Dimension | Full retained + replacement | Existing cap |
| --- | ---: | ---: |
| CPU |5935seconds|6000seconds|
| Read/decode |78534148096B|137438953472B|
| Retained output |2252341248B|4294967296B|

Each metadata handoff is bounded by2CPU-seconds/16MiB-read/16MiB-output/
10wall-seconds; no provider requests or data scans. New source preparation
is bounded by3600wall-seconds, including code/fixtures. The unchanged full
post-planning path is7560seconds; adding all metadata time gives11210seconds,
below the14400second PREP window. No old margin or matching bound is removed.
The remaining65CPU-seconds is NOT correction/retry permission.

This is preparation arithmetic, not fresh-source FIT. Record the complete
retained/action accounting and actual start counts before activation. If any
cost, scope or full calendar cannot fit, STOP without resetting the window.

## Complete calendar, not continuous four-day processing

Read-only forecast25Nov13:33:01VN, with authenticated OLD prices and the
unchanged ordinary3000GET/1GiB-response/8000CPU/64GiB-read/4GiB-output/4h-wall
daily limits, packs the4h/96h proposal. The old24Nov dated grant is NOT moved.

| Step | Conservative start VN | Conservative end VN |
| --- | --- | --- |
| Canary |25Nov17:33|25Nov19:38|
| Scheduled |26Nov07:00|26Nov09:05|
| Natural venue |27Nov07:00|27Nov08:38|
| Natural ETH REST |28Nov07:00|28Nov08:38|
| Natural archive |28Nov10:00|28Nov10:12|
| Finalization |28Nov10:12|28Nov10:32|

Those displayed times are an EXAMPLE, not installed T0/deadlines or a promise.
Fresh full financial/calendar/lifetime FIT remains mandatory before any GET.
Actual timing is determined by qualified new prices and real day headroom.
No transaction crosses UTC midnight; no artificial timer observation. Idle
controllers sleep and release the normal build slot, not busy-poll the host.

## Unchanged execution and terminal gates

- Reuse the existing control/reader/cost/metadata modules, not a new pipeline.
  An append-only successor joins exact old witnesses and preserves financial
  binding. Never edit an immutable row or impersonate an old context.
- Keep all1460 retained test IDs, precision/dedupe/provenance, full SHA
  matching and old scope tests. Add correction/clock/metadata fixtures. Source
  then separate config commits precede actual starts; generated fixtures do
  not replace both real RAM-profile tests or actual user/CAS checks.
- Normal Bobby primus-build slot and existing memory guard;1CPU/2GiB finite,
  1CPU/1GiB ongoing, noSwap. No exception, other-session signal or global cap.
- Auto-transition only on PASS: source/tests -> native/matching/CREATE ->
  calendar/FIT -> same-PID/slot renewal/admission/canary -> scheduled -> actual
  three environments/Bobby/Thanhvuong -> CAS -> heartbeat/one alert -> six
  units -> three NATURAL mode observations -> pending0/terminal settlement.
- Source renewal is still exactly one unused20GET, before market only. No
  second renewal or market/provider retry on failure. Preserve2x pricing,
  source-page lifetime, all financial/network/growth/day caps and checkpoints.
- No A1 recovery, F5/new historical fetch, raw/evidence deletion, image
  build/pull, package/env install, push/merge or other-project mutation.

Suggested approval: `Duyệt F4 cửa sổ một lần4h/96h và metadata handoff đúng gói`.
