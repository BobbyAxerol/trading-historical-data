# Packet N — execution ledger,13Nov2026

## Authority and clocks

Owner approved the entire [five-stage packet](OKX_OVERNIGHT_AUTONOMY_PACKET_20261113.md):
“Duyệt toàn bộ gói N và bắt đầu goal; tự thực hiện trong phạm vi, quota và điều kiện dừng đã ghi.”
Original proposal bytes remain unchanged: commit`a9ddfde`,
SHA256`9e36d3da1a7593b001f8a8e259a193a074c0ab1dcdd5c392c057cc8f785ee0dd`.
Its proposal-status wording is historical, superseded by this explicit approval.

- Actual goal activation:13Nov2026 **08:24:33 Asia/Saigon**/01:24:33UTC,
  epoch1794533073. N01 phase clock starts there, including preparation/queue.
- N01 absolute deadline:16:24:33VN; global deadline:22:00VN13Nov.
- Durable activation SHA256`56bb9310943d89f89a68a7eaeed1b5067a89a21ca82334ed1a93eee729a1a195`.
- Private evidence root:
  `/srv/primus/historical-market-data/state/okx_historical/phase_n_overnight/20261113-N-v1`.
  Five phase ledgers and exact approved proposal are stored there. No resets.

## Settled predecessor and admission

Exact R4 CID`88087f553fae9a059764115fa239ef0ebe457d09debaa42c7691996c5d0c38e4`
exited1 at12Nov19:11:48UTC, on`T1_WALL_FINALIZATION_RESERVE`, noOOM,
no restart/forced kill. Ordered168/248 committed,169 raw captured; partials kept.
Measured capture total16478.423125999998CPU-s; conservative prior debit16480s,
PLUS all N01 preparation/tests/controller costs. Network177attempts,
375836283charged response bytes,8REST crosschecks, original binding retained.

Metadata/journal-only preflight PASS; complete-prefix payload verification is
still mandatory inside the frozen worker, ONCE within64GiB read cap. Existing
completed inputs may not be downloaded/converted again. Raw169 is reused.

Read-manifest projection independently verified:
baseline`185e9d173ff7c6d411f142ef39bcb108595dcdeef281bcf609d12e362c96064a`
→`4210fd8c4291b134a312be7135e0501ee9fbf971c3e3692f687d47b1c2b641a8`.
Only Binance daily`audit_sha256` and top-level`updated_at` differ; current
audit SHA`e61ab55566913f0086d2081d948b63e3e6cb33054ff8463757ff1dfb12780ba9`
matches actual passing audit. Both manifest versions/audit retained; no CAS.

Actual admission: MemAvailable20323061760bytes, bulk free1240921067520bytes,
local free246883627008bytes; reserves305+208GiB bulk/105GiB local passed,
inodes passed, active exact-volume guard and fresh passing monitor passed.
These are timestamped observations, not a guarantee of future availability.

## N01 source and tests

- New explicit N01 ledger profile: on-disk1GiB ledger (below approved2GiB),
 32MiB bounded SQLite cache, per-file aggregate≤4GiB. Existing/default
 precision, parsing semantics, SQLite/default output caps remain unchanged.
- Frozen source via existing pinned image,2CPU/2GiB/noSwap/128PIDs,
 read-only root/cap-dropALL/no-new-privileges; no image build/pull/source bind.
- Watchdog checks authority/host floors≤10s; output metadata walk≤30s and
 exact remaining per-file allocation, not a full-tree walk every row group.
- Tiny stdlib authority/control suite:10PASS before nanosecond timestamp
 regression was added. This is NOT market-data acceptance.
- Normal full regression queued behind occupied shared slot; only packet N's
 own confirmed lock-waiting child was cancelled, before acquiring the slot.
 No holder/other session was signalled. Its durable failed-admission receipt
 and CPU charge remain. New approved finite test exception1 completed.
- Full matching regression: **365PASS/zero skips**,26.616s tests,
 27.805s isolated harness; systemd reported22.677CPU-s, conservative phase
 debit24CPU-s. Actual1CPU/2GiB/noSwap/no-network within shared3CPU/8GiB.
 Optional memory.peak is unavailable; do not report an invented observed RAM
 peak. Mandatory cgroup resource/security checks passed. Exceptions used1/4.
- Frozen ZIP and actual worker launch: **PENDING** until factual evidence below.

## Stage disposition

|Stage|Actual disposition|
|---|---|
|N01|Activated; frozen successor being tested; still168/248|
|N02|WAIT N01 actual248+clean exit; no acceptance scan/clock yet|
|N03|WAIT real A1 PASS; no publication/wheel/user-env mutation|
|N04|WAIT release/canary; no new timer installed or enabled|
|N05|WAIT commissioning; no Jan2025 archive capture|

No original raw/failed evidence/canonical data removed;0bytes reclaimed.
No endpoint or manifest publication, environment install, Docker build/pull,
Git push/merge or other-project change. B0 remains`pass_with_accepted_waivers`.
