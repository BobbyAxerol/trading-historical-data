# F4 PREP-ACCOUNTING CLOSEOUT — execution evidence

## Current immutable qualification pins

Bootstrap PASS: `METERED_PREP_RESERVED_NO_MARKET`; old PREP FULL/FAILED,
one new PREP pending; no provider/market start. Freeze 98 completed once:

```text
source_commit e6fe403584f4ea89f472d9a8c078d4d39e1f6faa
source_zip_sha256 fbd06620cb14e7caae32bc51cba63f9fc6ed10f5fb09e7c430455bea73a2fd82
native98_config_sha256 0088c0c57748fa561f77fc51d197806b4467ea4db1f6a36c9fdf7878a8daafa8
native99_config_sha256 adda8e9d35ae48ed1dfcdb5e58a7daf095ca3e3d77ba759de5f84a0131cb6168
expected_test_ids_sha256 32ced51b241a2e255a92e8f0a7f32299e96454a328bb4c7f8a0330a14a56ed14
expected_tests 1298
members 479
```

All earlier 1,278 IDs retained as a multiset; 20 additional executions.
Freeze is not qualification PASS; native 98/99 must run against these pins.

Native 98 actually PASS: 1,298 executions, errors/failures/skips 0;
CID `a985a3e774decc3490245835d517350bf5ec8aa79b1d5ec67b23cf72bc5f42b8`,
CPU 83.768662 s, worker wall 84.627243 s, read/decode 1,478,743,691 B,
RSS peak 310,452 KiB. Actual exit 0 / PID 0 / OOM false / restart 0,
kernel 1 CPU / 2 GiB / swap 0 / PIDs 128 / no network / read-only root.
Kernel memory.peak is unavailable, not invented from RSS.
Native 99 frozen with SAME ZIP, all 479 members and 1,298 ordered IDs.

Native 99 actually PASS: 1,298 executions, errors/failures/skips 0;
CID `0086f30c1e4a4f18814e0114eecaa742bdbb037fd6bdb715a632ff264023bbc9`,
CPU 85.090881 s, worker wall 86.067968 s, read/decode 1,478,734,222 B,
RSS peak 313,124 KiB. Actual exit 0 / PID 0 / OOM false / restart 0,
kernel 1 CPU / 1 GiB / swap 0 / PIDs 128 / no network / read-only root.
Memory.peak remains unavailable. Qualification is NOT commissioning PASS.
The one new finite full-density matching action was launched once. Its actual
terminal is **STOP_RETAINED_NO_RETRY**, not PASS (details below).

## Actual matching STOP — 23 Nov approximately 09:57 UTC

CID `0b918f08f137821a841a39e254b6b35db82238e1b4ef3c706fcdfe694dfd2ba8`
is actually exited 1 / PID 0 / OOM false / restart 0. No ongoing matching,
CREATE, renewal, market or updater was started after this failure.

Full physical SHA scan completed: **9,752 files / 1,412,234,859 referenced B**.
This is input hash proof, NOT full data acceptance or commissioned release.
The worker then stopped in the unchanged resource/finalization-reserve gate:
570.027417 CPU-s / 614.666348 wall-s / 7,443,492,030 read-decode B;
peak RSS 153,008 KiB. It did not exceed 600 CPU-s or fail for lack of RAM.

The new `f4prep_closeout.authenticated_deadline()` revalidates the complete
immutable witness/ancestry on each live `_meta` call, unlike the bounded
15-second immutable-proof cache in original RESCHEDULE. This implementation
regression was introduced by our new recovery code, not market-data errors.
Actual finite `ledger_meta`: 44,670 calls / 428.126749 CPU-s. Previous
qualified finite: 130,011 calls / 44.470632 CPU-s. Correct native fixtures
did not establish full-density cost qualification.

Immutable failure pins:

```text
result_sha256 9d2f7326a0f0e3780fd1446b9358ef4159fe9a4690f5fd868e5891012d31fd88
terminal_sha256 44ffbdf9f7093993ecadb4a5f5230f2b1a0b6796ad7dee035b1d413538f1fda6
inspect_sha256 d4b6d73cade8a48b394f0fb5ebaecdb547b008a40a2b7d73407a5fc0f3a3db61
action_result_sha256 2ef16e2d722388f9e620583a88079a06a00e689550dc3d42a2277a9fd8c1ac8c
```

The original measurement failure receipt retains 630 CPU-s / 16 GiB read /
392 MiB output. The new outer action receipt conservatively retains the
LARGER full posted **630 CPU-s / (16 GiB + 64 MiB) read / 392 MiB output**,
including parent work. It measured host cgroup CPU 5.084665 s and host rchar
48,555,470 B separately; missing logical counters are not refunded.

Read-only final snapshot: only SAME new PREP token
`0a57333c12912b3aac5d5e5d8ff266a86cb185ec762d9065b54e34d3ab4d994f`
pending / actual GET 0 / response 0; finite active stop null. Shared pending 0 /
active stop null / original historical ACK true. Stage 9 absent. Reserved
requests are not reported as performed requests. Finite charged totals retain
215,490.367 CPU-s / 3,670,593,353,012 read B / 161,587,658,752 output B,
including every full historical debit and the full pending new PREP.

New preparation root allocation: 143,155,200 B, including retained scratch
138,780,672 B; no cleanup/deletion. Free-space snapshot: root 146,993,205,248 B,
volume 1,086,363,586,560 B. Those host-wide free values are not attributed as
this packet's writes. Canonical manifest remains exactly
`d3dd5a1e1c31271c0d5695b5522ab744e3a9d73e97dd05aee0e6485cc36e6653`.

No retry or source hotpatch. A fourth candidate and extra source qualification
starts require separate approval; the new proposal does not itself grant it:
[Cached-witness qualification](OKX_F4_CACHED_WITNESS_QUALIFICATION_PROPOSAL_20261123.md).

## Authority and boundaries

Bobby approved: **Duyệt F4 PREP-ACCOUNTING CLOSEOUT đúng card**.
[Controlling card](OKX_F4_PREP_ACCOUNTING_CLOSEOUT_PROPOSAL_20261123.md),
commit `39986a4`, SHA256
`63b2eb679b9ed301d75d3320e194fddec77a4467179da08c2cc75e220d7a57c5`.

Keep original first `1795331851`, PREP end **23 Nov 22:00 VN**, whole end
**24 Nov 14:00 VN**. Additional non-network authority is exactly 5,000 CPU-s /
96 GiB read / 4 GiB output. All older costs, full old UNKNOWN debit, failed
workers and clocks remain. No added GET/day/start quota or resource profile.

## Source and generated regression

Functional source/test commit: `cb785ca`. Recovery appends one flat immutable
witness on the original finite ledger; original settlement/reservation APIs
alone close the old PREP FULL/FAILED and reserve the new exact token. Partial
or ambiguous activation fails closed. Operational old contexts are retired;
their immutable witnesses remain verifiable as history without selecting them.

The original shared-day witness/quotas are reused unchanged. New native pair
98/2 GiB → 99/1 GiB must use one identical ZIP and retain every earlier 1,278
execution ID. Previous source/native/finite results are not relabelled.

Tiny generated stdlib suite:

```bash
PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -B -m unittest \
  tests.test_okx_f4prep_closeout \
  tests.test_okx_f4_ongoing_lifetime \
  tests.test_okx_f4hold_join \
  tests.test_okx_f4_daily_audit \
  tests.test_okx_f4reschedule
```

Latest result: **52 PASS / 0 failures / 0 errors / 0 skips**, 1.392 s.
The first generated fixture run had seven errors due to a placeholder count
in the new in-memory ledger fixture; corrected before source freeze, runtime
activation or any new container. That result is not claimed as a native PASS.

## Preposted whole-PREP accounting

The immutable action plan conservatively debits planning **300 CPU-s / 2 GiB /
64 MiB**, plus every source/config/freeze/native/matching/CREATE/renewal/FIT
upper. Sum: **3,500 CPU-s / 58,753,810,432 read B / 1,595,932,672 output B**,
inside the new 5,000 CPU-s / 96 GiB / 4 GiB. Scratch is included, not extra.

Each executable action posts its full upper before execution in the SAME
normal-launcher PID. Kernel host CPU, syscall counters, physical allocation
and original worker receipts are retained separately. Missing read/decode
counters retain the full posted upper, never zero or device-IO substitutions.
An unresolved/failed action blocks successors; no error retry is allowed.

## Actual progress

Before activation: original RESCHEDULE and HOLD hashes verified read-only;
only old PREP pending, GET 0 / response 0; new root and stage 9 absent.
No native 98/99, new matching, CREATE, renewal, market, publication or updater
has run at this document's initial commit. Later receipts must establish
actual progress; this document itself is not runtime or commissioning PASS.

B0 remains `pass_with_accepted_waivers`. No raw/checkpoint deletion,
dependency/image/environment/schema/other-project change, push or merge.
