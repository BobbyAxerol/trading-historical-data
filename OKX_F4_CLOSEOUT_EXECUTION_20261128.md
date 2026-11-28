# F4 closeout execution — 28 November 2026 UTC

Bobby approved the [closeout card](OKX_F4_CLOSEOUT_REVIEW_20261128.md)
at commit `f3aaa37`. The original read, output, GET, response, and hard-end
limits apply. The prior 18,001 seconds of pre-GO wait remain charged. The
new immutable witness references the same PREP and linked financial WORKER;
it adds no reservations or provider requests.

The freeze and its configuration hashes are recorded in separate commits.
No runtime result below is implied by a source test or a successful freeze.

## Profile 144 — 2 GiB

- Source commit: `88d40d44d41197fdd8742fa23c81e34dd4d7794e`.
- ZIP (577 members): `7a2051ea1f73e0b85f7ed94f47bc1e04e59ea4e509e3eb058afd2b8d63da33a0`.
- Config: `0837af57acab0182606a44cd45b96a7329550e4393c44f5a07a1aba4909f1424`.
- Test IDs (1,792, retaining all 1,786 prior IDs): `de552de6e878caa62388047717ac329311042679c33d6578866d935cd81e71ad`.

Native 144 passed 1,792/1,792 (zero skips). Host time was 106.92 seconds,
test process CPU 102.09 seconds and peak process RSS 310 MiB.

## Profile 145 — 1 GiB

- Freeze commit: `f40f2f7dc2a3accd16f39e7796002b1da40fac8c`.
- Identical ZIP: `7a2051ea1f73e0b85f7ed94f47bc1e04e59ea4e509e3eb058afd2b8d63da33a0`.
- Config: `bfcff78dd38325190d73ee0b0a2cf4e1440db47041ad82c6c234b3a5006cb37a`.
- Identical test IDs: `de552de6e878caa62388047717ac329311042679c33d6578866d935cd81e71ad`.

The separate renewal config binds this same ZIP to the original unused
20-request HOST hold and the audited read pin. No transport occurs at freeze.

## Retained PRE-GO stop — 13:00:42 UTC

The controller acquired the ordinary slot for admission and freeze. The
exact handoff passed under the original manifest lock. Appended authority
`a4c35232eb8d93f9c8748484ff46e1c5dd7e7abc303b236dadbec658ee69e361`
left both reservation inventories unchanged. A RAM-only SQLite clone
independently exercised the join and settlement path; this was not live
commissioning. The focused source regression was 82/82 PASS.

Native 144 actually exited 0 with zero OOM and zero restart. At 12:57:47 UTC
the pre-GO resource check for native 145 refused. Host MemAvailable was
observed at 7.55 GiB after the refusal, below the 8 GiB floor. At 12:59:56
UTC it recovered to 9.20 GiB. A bounded re-sample retained the first STOP
byte for byte and charged the elapsed wait; the next sample failed before
GO at 13:00:42 UTC. At 13:01:06 UTC MemAvailable measured 6.22 GiB and the
ordinary slot was occupied. Root and volume had 113 GiB and 1,007 GiB free.

- First retained refusal SHA256: `46c595b9f27cd13595b63f50e7e58cafed9f26179f674871eaed1af2a822a38f`.
- Current STOP SHA256: `33c928c683a7d9368bd21dac4d4ca12892a7216af1391cd843f4cab83434f872`.
- New posted wait: 228 of 300 seconds; historical 18,001 seconds unchanged.
- New offline starts: 1 of 4. Native 145 never posted a GO or action intent;
  no matching, CREATE, HOST renewal or commissioning intent exists.
- Both original PREP holds and the original WORKER remain pending at zero
  GET and response bytes. The shared ledger has zero pending and zero
  booked current-day work. Read manifest remains `61e8a87d…`; no timer
  was enabled, and there was no publication or historical backfill.

Keep native 144 and both refusal receipts. The next safe continuation
needs a fresh resource admission window with the ordinary slot and stable
8 GiB MemAvailable. Resume at native 145 only if the authenticated ZIP,
source closure, test inventory, ledger and read pin remain acceptable.
The remaining matching and full live FIT still precede all transport.
