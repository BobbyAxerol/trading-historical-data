# F3Y — approved installed-environment certification only

Owner approved the exact twelve-field F3Y card in
`OKX_F3X_EXECUTION_20261117.md:127`.

Fixed approval: 17 November 2026 22:15:16 Vietnam / 15:15:16 UTC.
Hard end: 17 November 2026 **23:45:16 Vietnam / 16:45:16 UTC**,
including preparation/queue. No renewal or predecessor budget reopening.

Independent runtime `20261117-F3Y-v1`; authority
`0bd1bb440efda8881086e00894d55515f05ffe6d651c75aded1980e70d30fa7d`;
settled-X snapshot `52bf15484ed7c54376c25e97b5418cd055b27ea620ca8ecdafed6ce6464118b5`.

Total inclusive caps: **1,200 CPU-seconds / 50 GiB read / 128 MiB output**.
Preparation: 150 CPU-seconds / 1 GiB / 32 MiB; certification: 1,050
CPU-seconds / 49 GiB / 96 MiB, including 150 CPU-seconds controller and
900 sequential user-phase. Temp/cache <=128 MiB; controller .25 CPU/256 MiB,
real-user phase 1 CPU/2 GiB, no network/swap, normal shared Bobby build slot.
Only cumulative amendment: F3 reads 2,466 GiB; F3 35,000 CPU-seconds,
23 GiB output and whole-F caps unchanged. Failed X/V/W/older costs retained.

Preparation admits ONE explicitly diagnostic captured lock subprocess per
user (40 CPU-seconds/120 seconds each). Diagnostic nonzero exit is evidence,
not certification or a retry of X. Use its retained stderr to design the
least-writable-cache/interpreter/offline harness, then fresh matching fixtures.

ONE final certification attempt: both actual unchanged-config offline locks,
then three installed-default reference/ATM/held/cursor queries. No retry,
reinstall, manifest/CAS, native acceptance, GET/build/pull, broad sync, raw
deletion, timer, F4/F5, other-project changes, push or merge.

Canonical manifest stays exactly `de00e259266aad585976da006b6cb4220c33f9378b75ed7fc02394d289739c86`.
Wheel rc13 and all four existing consumer config hashes stay unchanged.
Any final failed gate stops retained with captured evidence and full debit.
