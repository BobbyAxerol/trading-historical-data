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

## Actual diagnostic and source correction

Diagnostic source commit `6b2b7e4`, separate config `a7f5e4c`; exact ZIP
`ec9f982efd33c7e62129ba8c7055926e684c77e7c8beb86e943384aeeb8cebb0`.
Both actual own-user diagnostics completed once under 1 CPU/2 GiB,
no-network/no-swap/read-only HOME; both uv subprocesses returned exit 2:
`Could not acquire lock -> Could not create temporary file -> Read-only
file system (os error 30)` in the user's `.cache/uv/.tmp…`.
This establishes the cache-mount failure; it is not a data or wheel error.
Original four configs stayed unchanged. Diagnostic phase used 0.472 CPU-s;
controller 7.023 CPU-s and 34,704,727 read bytes. No diagnostic rerun.

The certification source does NOT widen shared cache or HOME permissions.
It uses `--no-cache` with a per-unit **64 MiB tmpfs** at `/tmp/f3y_uv`,
an explicit own installed interpreter, `--offline`, `--no-build` and
`--no-python-downloads`. All project/lockfile/venv paths remain read-only.
The check retains the original registry configuration: `--no-index` is
not used for a lock graph that declares PyPI registry sources. Requests
remain forbidden both by `--offline` and the actual private-network kernel
profile. This is a check, never a resolve/write/sync/install authorization.

Fresh matching fixtures include an actual offline uv check against a tiny
synthetic registry-lock metadata fixture, with cache bypass and exact
before/after file equality, under the same bounded isolated profile.
The original cache/dependency payloads are never scanned or copied.
Each actual final gate retains stderr before returning a failure, and checks
the installed inventories against all three successful X installation proofs.

Five new pure certification fixtures passed before source freeze; the full
matching-source/profile suite and real-user final gates are NOT yet run.
All frozen diagnostic/X/W/V source and settled predecessor pins still match.
