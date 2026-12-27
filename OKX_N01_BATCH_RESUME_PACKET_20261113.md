# N01-B1 — batch converter, mixed A1 và resume183/248

## 1. Status, approval, permitted action

**SOURCE_IMPLEMENTED / HOST_REGRESSION_PASS / RUNTIME_PROPOSED_NOT_APPROVED.**
Bobby yêu cầu hoàn thiện converter/A1 và chốt gói resume; đồng thời nói rõ
N01 cũ đã hết hạn, không tự restart hoặc mượn quota V03. Card này không phải
activation, lệnh chạy hay bằng chứng248clean. R2→V03 tiếp tục tự chuyển giao
theo approval riêng, không cần duyệt lại và không bị dừng để nhường N01.

## 2. Mục tiêu

Tiếp tục đúng65file còn thiếu từ committed183/248; dùng batch writer để không
lặp lỗi4096part/file. Chỉ khi ordered248/248 và actual clean exit mới đủ điều
kiện chốt input A1; không nhận converter fixtures là acceptance toàn kỳ.

183file hiện có102,097,838rows/52,837parts. Không GET/convert lại chúng;
hash/reuse đúng receipt. Giữ mọi failed partial của file184 và các lượt cũ.

## 3. Scope và exclusions

- Same original248-file T1 inventory, tám nhóm/31source buckets; không thêm
  ngày, symbol, archive/orderbook, REST proof ngoài original scope/quota.
- Legacy183 không rewrite;65file mới dùng private batch transport versioned,
  không đổi public schema/reader bounds hay endpoint đang được công bố.
- Không V03/R2 quota, image build/pull, raw/partial deletion, manifest CAS,
  environment/kernel install, updater, push/merge hoặc project khác.
- Gói resume B1 chỉ capture; không cấp lại CPU/read/output A1 hoặc tự gia hạn
  mọi phase N còn lại. Deadline global22:00VN của N02–N05 vẫn giữ nguyên.

## 4. Exact prerequisites và inputs

Metadata đọc13Nov2026; không full183 payload audit trong lúc R2 ghi.

| Input | Identity/SHA256 |
| --- | --- |
| Old N01 CID | `2fe2f35b5472f5e4332e13afd5f3230c54b5b1a2419dbc9c67d25d3c961d199e` |
| Old N01 source ZIP | `d53aecc0c61faf02d7e22ede803683a653a0e8f4dea1f6521d5770667ae700f8` |
| Old N01 registration | `d7c21ed33f45a71c6ee560b9890ccd8065813ea9e6a2ece2d19a444748ce91b0` |
| Final failure | `dc928244bd455cc5becb102eea73bc2c36fab469adfa6927df4cc2769d439ae5` |
| Final183 checkpoint | `274e51ac7b08fb7082c60625430a015c7149f8a44575f1a04d65d53a581301bb` |
| Final progress | `a0bf0730b8497263b99d791eef4611693eff30735c0e1af25f6d35fe463d2fb3` |
| Settled download journal | `9d648aeb2de16a5908fd0bcc14ea8773f19bc7f84e3666a20be0f9bd9b82cfe8` |
| Eight-pilot qualification | `e53e5e0533c3f4162ffd39e4ef01db0a4245521a1dda6f2b6091be4addef53d6` |
| Original T1 registration | `763c2d620c92a4d99f7bea7b630d71d99d327b3726d7803d0a401f35ffed8baf` |
| Same248 inventory | `adfbe58ac7f50c94573436778e9d89d453ab533663cec8f1c33eed7d7159fdeb` |
| Read manifest | `4210fd8c4291b134a312be7135e0501ee9fbf971c3e3692f687d47b1c2b641a8` |
| Volume policy | `40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9` |

Terminal: exited1 at14:17:49VN, `NONBOOK_PART_CAP`, noOOM/restart0; old
deadline16:24:33VN expired. Do not allow other errors under this amendment.
Actual192GET/687,610,927charged response bytes/8REST;184raw CAPTURED,
64PENDING. No source-history EOF claim follows from that journal state.

First incomplete184: key
`79f369c3f4ec74e3c2213ab7f0ede526f54edf7835bdc243dc0604bb17fd2143`,
`ETH-USDT-SWAP-trades-2026-10-30.zip`, raw SHA
`656b081d50b87c26b99aa4c4989c5ca8abf8ce7f99e83023dba90ccc21004cf9`.
Central-directory-only observation:50,190,210compressed/528,771,268declared
expanded bytes,1member; within unchanged256MiB/2GiB caps. Not CRC/EOF proof.

Before activation require same image/boot/volume identity, fresh manifest/
policy/monitor health, five leases, host memory/disk/inode floors; recheck every
terminal pin. Never use a progress count as clean exit or stale latest data.

## 5. Guides và traceability

- [Original N01/N02 gates](OKX_OVERNIGHT_AUTONOMY_PACKET_20261113.md#n01).
- [Measured prototype and compatibility work](OKX_NONBOOK_CONVERTER_OPTIMIZATION_20261113.md).
- [A1 exact acceptance/benchmark](OKX_S1_T1_ACCEPTANCE_BENCHMARK_PACKET_20261112.md#9-separate-numerical-envelope--owner_approved-not_activated).
- [Unified guide§22 physical/query contract,§26 bounded memory/cursor,§28.13 cards](QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI%281%29.md#2813-mandatory-phase-structure-và-approval-packet).
- [Execution ledger](OKX_PACKET_N_EXECUTION_20261113.md).

## 6. Deliverables và reused modules

Implemented source: `collectors/okx/nonbook_batch.py` reuses exact parser,
BatchLedger/Arrow group batching; `collectors/okx/nonbook_input.py` validates
explicit legacy/API/batched version and bounded row groups. A1 exact/inventory/
pipeline/hash verifier accept mixed inputs; canonical parts remain≤4096rows.
`tools/okx_overnight/n01_batch.py` reviews183 and continues65, no CLI/grant.

New capture outputs, ONLY after a separate grant and frozen worker:
`numeric-n01-b1/<logical-file-key>/...` and `n01-b1-checkpoint.json` under the
original T1 runtime. New B1 source/amendment/registration/launch/progress/result
belong under the existing dedicated N runtime, exclusive create, no overwrite.
Old `n01-a1-*`, old partials, old source ZIPs and download binding stay intact.

**Not yet delivered/activated:** new exact B1 worker/controller registration
and matching-image regression. Must bind/test/freeze after approval, before
real capture. Old N02 waiter correctly rejects old failure; do not restart it
unchanged or delete that failure. A future A1 registration must bind B1's
actual clean CID/result/checkpoint and mixed source, not pretend old A1 exited0.

## 7. Ordered execution after an exact B1 approval

1. Persist a new amendment linking these terminal/old-cost pins; no reset.
2. Finish exact finite worker/controller binding and fresh normal-slot host+
   existing-image offline regression, debit preparation within§9.
3. Wait for approved R2→V03 sequence to release the five heavy leases. No
   stop/kill/steal lock, hotpatch or changing its frozen sources/priority.
4. Fresh guards + exclusive one-use B1 registration + immutable source ZIP.
5. Hash/reuse all183 receipts/raw/ledgers/Parquet ONCE inside remaining read
   cap. Metadata estimates are not a substitute for this verification.
6. `recover()` exact sealed raw184, never `capture()`/GET for that first file.
   Re-encode only incomplete184 into the new namespace; keep old partials.
7. Continue remaining64original tasks, preserving cumulative transport journal;
   commit file/cursor only after full ZIP CRC/EOF and no unresolved conflict.
8. Actual248 + worker clean exit0/noOOM/restarts, settled costs/hashes before
   A1 admission. A1 phase/global clocks and new-generation binding still apply.

## 8. Tests: actual and required

Actual source regression via normal `primus-build --wait`:
**502PASS/0skip/34.173s**, matching final source. Focused65PASS/10.489s before
the final raw/output guard tightening. Decimal/large trade IDs/native units,
cross-file duplicate/conflicting revision, EOF/crash, wrong/disguised transport,
full footer before decode, oversized counts, multi-group streaming, immutable
legacy receipts, exact group pilot, no183GET/conversion and no budget reset.

Initial new fixture failed comparing tuple-bearing return report to its JSON
list representation; corrected comparison then PASS. No codec tolerance added.
Tests' mock gap/status stdout is not live coverage evidence. New frozen-image
matching suite, full184, full248/A1/benchmark remain **NOT_RUN**, not PASS.

## 9. Proposed runtime authority and exact remaining budgets

**Needs explicit approval; NOT ACTIVE.** One new B1 attempt only:
2CPU/2GiB/noSwap/128PIDs/restart=no; existing pinned image, read-only root,
cap-dropALL/no-new-privileges. Proposed maximum **4hours FROM actual B1
activation, hard latest14Nov2026 08:00 Asia/Saigon**; admission only if at
least15minutes remain before that ceiling. Queue/preparation/failed work is
accounted, never treated as a new allowance. This supersedes expired N01/
global clock **only for B1 capture**, not N02–N05 or R2/V03. The ceiling is
not an ETA and does not guarantee all65files fit.

| Resource | Same cumulative cap | Debit / remaining at this proposal |
| --- | ---: | --- |
| Capture CPU |60,000CPU-s|30,511old settled incl five probes + **1,000new preparation reserve** =31,511debit;≤28,489remaining, terminal reserve included |
| Transport GET |600total|192used/≤408remaining;≤1/s, includes failures |
| REST crosschecks |24total|8used/≤16remaining; no unnecessary requalification |
| Responses |2,147,483,648B|687,610,927used/≤1,459,872,721remaining |
| Charged prefix/source reads |68,719,476,736B|7,675,328,573old prefix +5GiB old probes +**1GiB new preparation** =14,117,779,517debit;≤54,601,697,219remaining |
| All capture/probe output |51,539,607,552B|measured allocation18,552,786,944B;≤32,986,820,608remaining BEFORE new artifacts |

1,000CPU/1GiBread are conservative proposed debits covering ALL current and
forthcoming preparation, host/image tests/controller and failures, not another
grant or invented actual CPU measurement. If actual cost exceeds either,
charge the larger value and shrink the remainder; never lower past charges.
Network costs remain durable original-journal facts, no recreated binding.
Output sums whole T1+N namespaces, including old failed partials/probes; use
max(logical,allocated), all new attempts/temp/source/evidence/logs included.

Metadata estimates from183receipts: raw620,643,493B + ledger8,553,402,368B +
Parquet6,423,919,086B; one rehash review incl3receipt reads≈15,636,977,703B.
This fits the remaining read ceiling on paper, but is **not a payload audit
or CPU/output forecast for65new files**. No full-data speed/ETA promise.

Batch keeps1GiB disk ledger below old approved2GiB/file ceiling; total4GiB/file
incl ledger/journal/Parquet, compressed256MiB/expanded2GiB/source10Mrows,
≤4096parts, group≤4096rows/8MiB, retained Arrow≤32MiB, shard≤65536rows/
128groups/16MiB. Do not silently lift another cap if the large file hits it.

Host admission≥8GiB available, running floor4GiB; free volume≥305GiB,
local≥105GiB/inodes≥100k AFTER reserved output; normal build slot for tests,
five market-writer leases for capture. Watchdog/cumulative process-tree CPU,
logical+actual reads and full output must enforce the above;≥60wall/CPU-s
and64MiB output remain for terminal reporting. No runnable B1 command yet:
do not substitute the consumed N01 launcher or invent a --force option.

## 10. Exit criteria

Exact original ordered248 including immutable183prefix; durable full-EOF
receipts for65new batch candidates; no unresolved revision; noOOM/restart/
forced kill; actual exit0 and costs below all caps, all source/manifest pins
unchanged. This is capture completion, not public consumer acceptance.

A1 retains its approved separate2CPU/4GiB/3h/15,000CPU-s/256GiBread/
64GiBtemp/24GiBoutput; clock not yet started. Full-period reconciliation,
native source/overlap proofs, DuckDB/RAM benchmark and real user publication
gates are not replaced by502synthetic tests. If old N global22:00VN expires,
the other phases need their own explicit time amendment, not a silent renewal.

## 11. Stop and safe recovery

Any unapproved deadline/attempt/cap, unknown codec/unit/precision/schema,
hash/CRC/source/policy/manifest drift, conflict, OOM, bad exit, stale monitor,
missing locks/floors/accounting stops forward work. Retain all receipts/raw/
partials/costs and most recent committed B1 checkpoint. No implicit second B1,
auto cap increase, data fill, source filtering, deletion to fit or quota loan.

## 12. Evidence, disk and next decision

Observation13Nov: T1logical18,393,406,028B/allocated18,523,328,512B;
Nnamespace logical27,959,839B/allocated29,458,432B; includes prior evidence.
Volume available1,231,361,937,408B, local222,983,520,256B. Timestamped free
space only, not guaranteed future admission or forecast of retained history.
No new capture/publication/raw deletion in this source round; reclaimed0B.

Next decision: approve **only the one-use N01-B1 attempt/clock and unchanged
cumulative-budget accounting in§9**, after which source binding/regression/
freeze/admission can proceed. R2→V03 needs no new approval; after their
capture, verify coverage/gap/source proof before any venue publication.
