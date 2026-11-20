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
