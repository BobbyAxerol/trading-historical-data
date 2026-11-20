# F4 PIN-CONTRACT FINAL — frozen native qualification cards

Owner-approved original card `ac8de2355aa47b6eef705732a63eb8662de65979`,
plus clock-only amendment `7a9f5a1a7421a53bf8157f724b7472b08233f221`.
Fixed PREP end: 20 November 2026 17:30 UTC / 21 November 00:30 VN.
Same single PREP/quota/old costs and unused stage7; no market retry.

## Native 50 — 1 CPU / 2 GiB / offline

- Source commit: `af77ffab844e5d28dfb5270d8e52ac7ba708f2ff`.
- Source ZIP SHA-256: `19eb883fc55da85fee393351af213f0f949ee7567cdc4242ee19e0e3ab143f16`.
- Configuration SHA-256: `43dde5b398a782173c378df3ffe57bd24f5b86f827fa31356acf17ad029c14fb`.
- Execution-ID multiset SHA-256: `3d232ddd9ee7fd724a94a4993750492143d33c8de8756a1ca96051c148963347`.
- Exact inventory: **1,011 executions / 416 source members**, retaining all
  1,000 predecessor executions and adding 11 pin-contract regressions.
- Frozen root: `f4-pin-contract-final-20261120-v1/native-50-2g` under the
  existing physical phase-F control root. Freeze is not execution or PASS.
- Original native limits remain 255 CPU-seconds / 600 wall-seconds /
  2 GiB read, no network, read-only, swap zero, PIDs 128, existing image only.

The 1 GiB counterpart requires actual clean PASS of native50, an identical
source ZIP/inventory, and its own separately committed configuration hash.
Fresh same-source density matching and whole-pipeline FIT are still required
after both profiles PASS; fixture qualification is not commissioning.

## Native 51 — 1 CPU / 1 GiB / offline

Native50 actually passed all 1,011 executions, zero failures/errors/skips;
container `7340417ac403ea455fd080e809e9e56a6224599d1c9aa1e178eeebba79b68dd2`
exited 0, no OOM, restart count zero. Reported CPU 71.643708 seconds,
wall 72.244493 seconds, peak RSS 311,024 KiB. This is not market acceptance.

- Source commit: `f43cc8d71b0b65e7f3ad1bc04a04fb71b94143d5`.
- Identical source ZIP: `19eb883fc55da85fee393351af213f0f949ee7567cdc4242ee19e0e3ab143f16`.
- Configuration SHA-256: `9342a6892ce4a5e365cb32e1a918b87e302e77c3130469ef6d351f1344f08f4a`.
- Identical 1,011-execution multiset: `3d232ddd9ee7fd724a94a4993750492143d33c8de8756a1ca96051c148963347`.
- Same 416 source members and original native caps; only memory is 1 GiB.
- Frozen root `f4-pin-contract-final-20261120-v1/native-51-1g`.

Native51 subsequently passed all 1,011 executions, zero failures/errors/skips;
container `9944dc6af0975f7e57fe3d3c64e00b121898e4d53940162a871c83ac6125b439`
actually exited 0, no OOM, restart count zero. Reported CPU 76.776027 seconds,
wall 77.079978 seconds, peak RSS 313,164 KiB. Both profiles retain the exact
same frozen ZIP and inventory. Fresh matching/FIT/commissioning remain distinct.
