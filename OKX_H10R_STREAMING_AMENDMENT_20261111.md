# H10-R streaming amendment — owner approved 11 November 2026

**Current outcome: PUBLISHED_NATIVE_ETH_DERIVATIVES at20:26:40VN.**
Native ETH60/60 canonical and actual Bobby/Thanhvuong endpoint/ACL PASS.
See [public artifact and consumer guide](OKX_NATIVE_ETH_CONSUMER_RELEASE_20261111.md).
Historical failed attempts and consumed grants below remain unchanged evidence.

## 1. Status / authority

Bobby approved the complete five-step continuation, explicitly including the
R streaming fix, actual-sized limits, regression, new source pins and publication.
This is a new source amendment, not a restart or automatic repin of the failed
`20261111-r-optimization-v3` queue. Preserve its 124 pins/config
`8474aad4bba5a33292f45a27beb08236844495c683ec37c5df47e4f18dbf3051`.
The old waiter failed before activation on `aggregate metadata read cap`.

## 2. Goal

Publish the accepted existing native ETH option/delivery snapshot without
materializing monthly metadata in Python RAM or redownloading/re-encoding data.

## 3. Exact scope

Same 60 family/day files, UTC 2026-10-05 through 2026-11-03. Preserve full
chain, native CONTRACTS, existing rc8 wheel and explicit-ID ABI. No new market
requests, image/wheel build, consumer installs, raw/partial/checkpoint deletion,
economic conversion, automatic ATM or QuantBT changes in this sub-packet.

## 4. Prerequisites / measured evidence

At 19:15 Asia/Saigon: COMPLETE60/60, final attempt33 exit0/noOOM,
`PRIVATE_NATIVE_ETH_DERIVATIVES30_PASS`; 2,649 instruments, 24,091 member-days,
1,158,071,239 messages and 19,376,768,541 Parquet bytes. Original accounting
remains 63,669.673398 CPU seconds spent, not reset by this offline release.
Actual 186 JSON inputs total 617,152,305 bytes; largest 9,446,285 bytes.
Public day indexes approximately 261 MiB. Legacy 64 MiB aggregate and
128 MiB total output cannot fit these measured inputs.

## 5. Guide links

[Detailed R contract and original evidence](OKX_H10R_NATIVE_RELEASE_20261111.md),
[H10-R phase](implementation_plan.md#okx-h10r-native-derivative-release-20261111),
unified detailed guide sections 28.11, 40 and 44.

## 6. Artifacts / exact pins

New source ZIP/plan/packet/acceptance record every actual hash at execution.
Prior manifest stays exactly
`a8c8ab8efda86c767728eafb8429aa40f8bffba9a46a88c25893f41013588c49`.
Reader stays `39ea676234113d33d70ef0f421512451a372328aa94c3738934cff810ae00ab6`.
Converter source stays `15379ada8f0f316ee1831d2ae5c49b509ecc9f1e52b337b95eb7f5688f194fcf`.
No old grant, receipt, queue or source capsule is overwritten.

## 7. Execution order

Regression through primus-build → bounded actual metadata-only plan → freeze
amended source/pins → one finite R invocation with existing locks/guards →
stream one pinned day at a time into same-volume hardlink shadow → installed
rc8 tests, all60 hashes/footers/schema, C/P/delivery/chunk/cursor/BBO → actual
Linux reader ACL/deny checks → exact additive CAS → actual-user endpoint checks.

## 8. Tests

Added streamed-vs-inline byte/hash equivalence, scaled legacy aggregate limit,
separate streaming/per-document caps, original/recipe/staged metadata mutation,
guard callbacks, end-to-end hardlink/footer/unchanged-reader/CAS roundtrip.
Run results are appended only after measured execution. A fixture is not proof
of real monthly acceptance. Existing reader still has per-instrument metadata
discovery costs; this amendment does not advertise constant-memory arbitrary
full-chain/long-range SDK discovery or auto-ATM support.

Executed final local regression: **85 tests PASS, zero skips,16.096s** via
`primus-build`, including old loader/package contracts. One earlier development
run had a test-only error-message assertion mismatch; corrected and rerun,
not counted as a passing production attempt.

Actual metadata-only COMPLETE60 check PASS in22.480s:617,213,058 input bytes
(includes final control rechecks),275,515,464 public bytes,60lazy day recipes,
2inline control documents,6,816,857serialized plan bytes, peak RSS161,980KiB
(158.18MiB). No runtime write, payload read or manifest change. This binds
the planner-size fix, not later full-hash/installed-reader acceptance.

## 9. Finite resources

Only size-driven changes: planning evidence read <=1 GiB; public metadata
<=384 MiB; all new release output <=512 MiB, excluding verified same-inode
Parquet links. Individual JSON <=16 MiB remains unchanged. Plans retain only
60 tiny day recipes plus bundle/proof; staging/footer verification resolves
one day at a time. Smoke selection retains counts/times, not month-wide groups.

Keep worker1CPU/2GiB/noSwap/128PIDs/1536MiBtmpfs, aggregate host+worker
CPU1500s, wall1800s (including planning), hash caps32GiB+64GiB+16GiB.
Host controller <=1CPU/1GiB/noSwap/128tasks; no unconstrained metadata planner.
The worker and host have separately enforced memory ceilings; this is not a
claim that their sum is only2GiB. Actual metadata-only preparation is limited
to300wall/240CPU seconds through the shared build envelope, no runtime writes.
Volume/local floors305/105GiB,100k inodes, MemAvailable>=6GiB, healthy monitor.

## 10. Exit gate

Actual `PUBLISHED_NATIVE_ETH_DERIVATIVES`, unchanged prior12 entries/build
identities, actual Bobby/Thanhvuong public read/deny PASS, recorded immutable
source, artifact and resulting manifest hashes. Not declared complete in advance.

## 11. Stop / recovery

Any hash/authority/health/resource/size/schema/ACL/CAS drift stops. Retain all
inputs and failures. No automatic retry, latest repin, rollback or cleanup of
unreferenced immutable payloads. Original converter deadline/budgets unchanged.

## 12. Handoff and next approved steps

After R settles, packet L publishes immutable RFQ/Nitro index + SDK, then
H06/H07 causal reference/ATM work, H10 incremental operations and H09 all-six
capacity/finite ETH2025 batches. BTC/pre2025 remain deferred. These are approved
implementation directions, not evidence that all acceptance gates have passed.
B0 remains historical `pass_with_accepted_waivers`.

## Approved same-budget harness recovery

Commit7b393ce's actual R run19:33:57–19:35:36VN stopped before full payload
acceptance/CAS. Worker exited1, noOOM:85tests ran,9ERROR (not a pass). Eight
temporary legacy fixtures lacked their own manifest while production gate was
ON; source-capsule test assumed the absolute host checkout existed in Docker.
These were not schema/data/checksum errors; manifest stayed a8c8ab8e... .
Retained packet e6da48aa..., plan51d81a17..., source, worker logs and shadow.

Owner explicitly answered **“Duyệt tiếp trong ngân sách/deadline cũ”**.
One-use tools/resume_okx_native_r_streaming_20261111.py admits ONLY the two
reviewed test-file changes and the exact exited container/old packet/plan.
Fixtures now create accepted TEST manifests (production enforcement unchanged),
and capsule test scopes its own fixture root.85tests PASS15.847s with the
production-root environment ON;4pure recovery-gate tests PASS0skips.

Reuse the same60 hardlinks and existing staged metadata; no rebuilding shadow,
new market data, image/wheel build, activation reset or old evidence overwrite.
Debit FULL135CPU-s upper bound (old host<100s plus worker<30s plus5s margin),
leaving <=1365CPU-s including the new host/children and worker. Deadline stays
**2026-11-11T13:03:57Z (20:03:57VN)**, never a new1800s window. Combined old+
new metadata output still <=512MiB. New fixed recovery directory is exclusive;
another failure stops, never an automatic retry. Publication remains conditional
on installed-wheel regression/full60hash/footer/readers/actual identities/CAS.

## Actual acceptance and bind-namespace finalization

Recovery worker finished19:49:37VN exit0/noOOM: **85installed tests PASS**,
zero skips16.951s; **all60 full SHA/footer/schema PASS**,19,376,768,541hashed
bytes,1,158,071,239rows,141,396row groups. Installed C/P/delivery replay,
chunk/resume/observed BBO and tiny actual legacy reads PASS. Reader checksums
7,096,406,618bytes; acceptance215.750s, peak RSS567,824KiB (554.52MiB),
worker170.808018CPU-s. Acceptance SHA
`be3fce72acd4b40c2c4faa25900d1ff025488374ac7292ea187b18d679ab20ce`.

Host stopped before CAS at `os.rename`: ext4 device identity is the same,
but state and storage have separate VFS bind mounts, so rename returns EXDEV.
No manifest change or published native entry. Scoped ACLs ran first and
legitimately changed ctime; retaining old stat signatures alone is insufficient.

Prepared exact physical-namespace finalizer with5tiny pure gate tests PASS,
zero skips. It proves both backing root/inode identities, uses same-mount
rename (no copy fallback), rehashes all60 and pins fresh stats before CAS.
Requires the separately requested owner mount-finalization approval; no
execution is claimed in advance. Proposed total full-hash cap64GiB instead
of32GiB covers the second19.38GB pass. Conservative prior CPU debit605s
(135first run+240entire host lifetime+230entire successful worker lifetime),
leaving895s. Deadline20:03:57VN/total1500CPU/RAM and output bounds unchanged.
New exclusive finalization receipt directory retains both earlier attempts.

### Mount finalizer actual result and report-composition fix

Owner approved the mount finalization and64GiB total full-hash cap. The
one-use v6 service ran20:00:01–20:02:37VN, exited1 without OOM, consuming
107.925CPU-s. It successfully rehashed ALL60 exact parts and rechecked all
footers/schemas:19,376,768,541bytes/1,158,071,239rows/141,396row groups.
Fresh receipt SHA is
`6b9f36d53e7dd705e7dfb863bcb6ca69aa07be264126754841f9707a9cb5fad0`.

The finalizer then failed BEFORE rename/CAS: `dict(installed, **fresh)`
overwrote the installed acceptance status with the integrity-only status.
This is an implementation defect in the helper, NOT a failed data integrity
check. Manifest remains exactlya8c8ab8e...; no native release was published.
Both immutable acceptance receipts and the existing shadow are retained.

New pure `tools/okx_r_acceptance_report.py` keeps installed and fresh verdicts
separate, requires both to pass and binds all payload identities/fresh60stats.
Seven tiny stdlib regression tests PASS0skips0.001s, including the exact
status-overwrite failure and refusal to treat a full hash as installed tests.
One-use `tools/finalize_okx_native_r_acceptance_20261111.py` is PREPARED,
NOT_EXECUTED: reuse fresh hashes ONLY if every current stat/inode still binds,
no payload rehash. Debit765CPU-s conservatively (605prior+160entire v6 lifetime),
retain1500total/64GiB cap/1CPU2GiB/metadata512MiB and exact authority pin.
It requires the newly requested20:15VN deadline extension and distinct explicit
approval. The expired20:03:57VN grant is not reused or silently extended.

### Executed finalization — one approved900s window

The20:15VN fixed deadline expired before execution. Owner subsequently
explicitly approved ONE15-minute window measured from the next run's start,
not a new CPU/hash/output budget. Commit e7ff21f records that amendment and
eight pure stdlib tests PASS0skips0.003s, including finite900s deadline bounds.
Unit primus-hmd-okx-native-r-acceptance-finalize-20261111-v7.service ran
20:26:11–20:26:40VN, exit0, no OOM,27.243cgroupCPU-s. Receipt process/child
CPU27.211379s plus765conservative prior debit stays below1500total. Both
wall/monotonic clocks and service900s ceiling enforce the single window.

Reused exact installed acceptance be3fce72... and fresh60hash6b9f36d5... ONLY
after all current stat/inode identities matched. No extra all60-payload rehash,
payload copy, fetch/build/pull/install or data deletion. Public same-mount
rename, GID996 ACL/read-deny checks, exact additive CAS and actual endpoints
all PASS. Native C/P/delivery tests run under UID1000/1001 using pinned rc8
wheel without editing either venv. Source capsule/old receipts stay retained.

Result manifest2f899dd6b8ada84c66c57e13ca8737218dcfa95da7f69c21e9a29bad03f9cd8f,
13datasets; only okx_eth_coin_derivatives_v1 added, old12/build identities
preserved. Post-CAS read-only audit PASS exact proposed manifest and all60
canonical/candidate same-inode bindings. Actual evidence directory:
state/okx_historical/phase_h10_derivative_release/20261111-acceptance-finalization-v7.
Public consumer instructions/coverage/limits are in the linked release guide.
v7 wrote only30368bytes of new evidence in5files. Actual-user check_val
still performs selected-part integrity reads within the original16GiB
actual-user envelope; zero new full60hash is NOT zero endpoint payload IO.
