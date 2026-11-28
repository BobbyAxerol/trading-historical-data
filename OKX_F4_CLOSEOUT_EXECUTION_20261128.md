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
