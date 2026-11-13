# OKX non-book — tối ưu converter, 13/11/2026

Trạng thái hiện tại: BATCH_V1 đã dùng trong B1 và dừng183/248 do read guard;
ARCHIVE_EOF_MODE mới là **SOURCE_ONLY / NOT_DEPLOYED**, xem§7.
Owner đã yêu cầu tối ưu trên mẫu hữu hạn, giữ checkpoint/precision/provenance.
Đây không phải bằng chứng đủ248file hoặc quyền bỏ gate A1.

## 1. Trạng thái thật, thay nhận định “vẫn chạy” trước đó

- N01 dừng14:17:49VN13Nov2026 tại **183/248**, reason `NONBOOK_PART_CAP`:
  file184 `ETH-USDT-SWAP-trades-2026-10-30.zip` vượt4096part trung gian.
  Exit1, OOM=false, restart0; không kill/stop/rollback. Không phải lỗi API.
- 183file committed:102,097,838rows/52,837parts. Duplicate và conflicting
  revisions trong các receipt hoàn tất đều0; full cross-file acceptance chưa chạy.
- CID `2fe2f35b5472f5e4332e13afd5f3230c54b5b1a2419dbc9c67d25d3c961d199e`.
  FailureSHA `dc928244bd455cc5becb102eea73bc2c36fab469adfa6927df4cc2769d439ae5`.
- Còn65file; giữ183checkpoint, ZIP đã tải của184 và mọi partial. Không GET hay
  convert lại183file. N02 waiter đã **dừng** với `N02_CLEAN_WRITER_EXIT_REQUIRED`,
  không chạy acceptance/khởi động clock A1. N03–N05 vẫn chờ.

## 2. Thay đổi kỹ thuật

`collectors/okx/nonbook_batch.py` là prototype riêng, không sửa converter đã
đóng băng của N01 hoặc153pin nguồn của N02/coordinator.

- Tái dùng nguyên `normalize_record`, exact numeric V2, key/digest/provenance;
  đọc streaming một lần, không sửa giá/volume, không drop duplicate/revision.
- Gom SQLite theo group≤4096, staging rồi join theo key; giữ đúng chuyển trạng
  thái tuần tự, kể cả A→B→A. DELETE journal/FULL sync không bị hạ.
- Arrow group≤4096rows/8MiB, giữ expected Arrow≤32MiB; gom nhiều group vào
  shard≤65536rows/16MiB. Roll file sớm theo số byte thật, giữ max4096files.
- Đóng file→fsync→exact readback TỪNG row group→rename→directory fsync→ledger
  commit. Chỉ emit candidate sau ZIP EOF/CRC, source rehash và toàn bộ guard.
- Giữ line/multiline record cap64KiB, bounded ZIP expansion/member/row/output/
  SQLite limits. Lỗi giữ partial, không tự adopt destination hay đánh dấu EOF.

**Transport mới** `HMD_NONBOOK_BATCHED_PRIVATE_V1` cố ý chưa được old A1 nhận.
Old A1 yêu cầu đúng1rowgroup/file và≤4096rows/file. Không đổi status giả thành
legacy để lách gate; cần adapter/registration rõ version và regression tương
đương trước khi dùng output này trong capture/release.

## 3. Kết quả đo thật

Normal-slot `/usr/local/bin/primus-build`, không phải test-slot exception.
Probe độc lập1CPU/2GiB/noSwap/no-network, shared aggregate3CPU/8GiB;
≤300wall/240CPU-s, read1GiB, retained64MiB mỗi lượt, debit trong N01 cũ.

Nguồn mẫu: first32768physical CSVlines của file184; ZIP gốc
`656b081d50b87c26b99aa4c4989c5ca8abf8ce7f99e83023dba90ccc21004cf9`.
So sánh legacy rồi batched, không drop caches; **không gọi là cold-cache hoặc
toàn-file acceptance**. CRC/EOF của ZIP mẫu có kiểm, EOF ZIP gốc chưa kiểm.

| Mẫu32,768rows | Legacy | Batched |
| --- | ---: | ---: |
| Wall |4.047978s|3.187032s|
| Process CPU |3.483611s|3.108582s|
| Parquet files |17|1|
| Parquet bytes |2,047,616|2,071,164|
| SQLite bytes |2,674,688|2,646,016|
| Process write_bytes delta |48,111,616|7,200,768|

Mọi trường của32768rows và events/revisions ledger so sánh chính xác: PASS.
File giảm17×; wall nhanh1.270× trên mẫu; **Parquet tăng~1.15%**, không tuyên bố
giảm disk Parquet. Write_bytes là process IO đo trên filesystem/cache hiện có,
không phải tổng vật lý trên thiết bị hay forecast toàn kỳ. Không ngoại suy ETA.

Full matching source suite **375PASS/0skip** tại probe3 và probe4. Final focused
converter/telemetry **12PASS/0skip/2.325s**; unit5exit0/12.558wall/11.332CPU-s.
Kernel không có `memory.peak`: exact cgroup peak UNKNOWN; sampled cgroup
151,101,440B, process ru_maxrss205,475,840B. Cgroup memory.max2GiB/swap0 vẫn
bắt buộc, không dùng thiếu telemetry để bỏ cap.

Giữ đủ lỗi trước đó: probe1 thiếu dynamic roots, probe2 thiếu legacy top-level
import, probe3 guard quét metadata mỗi dòng làm hết CPU, probe4 lỗi report
`memory.peak` sau differential. Không biến các unit thất bại thành exit0.
Lượt5 chỉ chạy focused fixtures; không nhận đó là full375test chạy mới.

## 4. Evidence và accounting

Runtime root:
`/srv/primus/historical-market-data/state/okx_historical/phase_n_overnight/20261113-N-v1`.

- `converter-probe-{1..5}` giữ authority/source ZIP/log/result/partial.
- Probe5sourceZIP SHA `55a23dacb5b6fd8262825136e78d3941a8430bf466c1c35c035d68e300cf25b2`.
- Measurement SHA `33b1a04b9fdb2a659473944345b4d3361b8ce41f46f0131dc54a367988dde07a`.
- Result SHA `a299fdf1c7fa3b95b6eb840db16c8dee1b3cec5bcc04927b51eae821c1a658e4`.
- Terminal capture charge29237CPU-s; four failed probes300each; final74:
  **30511/60000CPU-s charged**, không reset. Mỗi probe conservatively debit1GiB
  read; old network journal và48GiB all-output cap vẫn giữ nguyên.
- Chỉ1`test-exception-1` của packet N đã dùng; năm probe đi slot THƯỜNG.
  Lượt5 ban đầu bị safety reviewer hiểu nhầm cap4exception; sau kiểm chứng
  normal-slot FD/cgroup và marker thực tế, đúng lệnh được chấp nhận lại.
- Không sửa original N packet, N01/N02 pins, manifest, venv/kernel, image,
  raw hay deadline16:24:33VN/global22VN. Không capture restart. Reclaimed0B.

## 5. Card tiếp nối — phải đạt trước runtime recovery

1. **Status/approval/action:** optimization source/probe được owner yêu cầu;
   deployment/recovery mới chưa chạy. Gói N hard-stop không tự thành PASS.
2. **Mục tiêu:** giảm file nhỏ/SQLite overhead, xử lý đúng file184, giữ183prefix.
3. **Scope/non-goals:** chỉ incomplete65file gốc; không network/date/universe
   mới, hash cũ thành latest, raw prune hoặc reader publication sớm.
4. **Inputs:** exact terminal/183checkpoint/failed raw/old costs và prototype
   source/probe pins ở trên; actual health, source/mount/locks phải còn hợp lệ.
5. **Guide:** [N01/N02](OKX_OVERNIGHT_AUTONOMY_PACKET_20261113.md),
   [A1](OKX_S1_T1_ACCEPTANCE_BENCHMARK_PACKET_20261112.md), unified guide§§22/26/28.
6. **Deliverables:** version-aware A1 input adapter + mixed legacy/batched
   fixtures; frozen amendment/registration mới, không sửa receipts cũ.
7. **Order:** adapter/fixture→bounded codec/image compatibility→fit check→
   review authority của exact PART_CAP stop→registration mới nếu được phép→
   hash/reuse183→file184→các file còn lại→248clean mới A1.
8. **Tests:** exact values/units/provenance across groups, conflict/revision,
   EOF/CRC/crash, prefix reuse/no reset, negative legacy transport admission.
9. **Runtime/resources:** không cap/deadline/quota tự tăng; footprint gồm cả
   probe và failed partial. Không ngầm mượn ngân sách A1 hay venue OHLCV mới.
10. **Exit:** prefix benchmark không phải full-file/248pass; cần actual clean
    terminal và complete ordered248, sau đó A1 toàn kỳ riêng.
11. **Stop/recovery:** hard quality/source/resource/authority failure giữ bằng
    chứng; nếu không đủ clock/CPU/output hay retry authority thì xin một exact
    amendment, không chạy lại old launcher hoặc force checkpoint.
12. **Evidence/next:** [execution log hiện tại](OKX_PACKET_N_EXECUTION_20261113.md).
    New OHLCV/metrics venue là scope riêng, không sửa các điều kiện trên.

## 6. Version-aware A1 +183-prefix integration —13Nov2026

Owner yêu cầu hoàn thiện source và chốt gói resume; **không cấp lại lượt N01
đã hết hạn**. Source mới vẫn UNDEPLOYED, không sửa các frozen ZIP/receipts cũ.

- `collectors/okx/nonbook_input.py` phân biệt legacy/API/batched PRIVATE
  transport rõ version; không đổi status batch thành legacy để lách gate.
  Shard batch≤65536rows/128groups/16MiB, từng group≤4096rows/8MiB. Kiểm
  toàn bộ footer trước allocation, đọc từng group, không đọc cả shard vào RAM.
- Converter ghi `row_group_rows` và roll ở128groups; A1 exact checker,
  inventory, prefix hash verifier và DuckDB reconciler nhận cả hai version.
  Canonical output/reader vẫn≤4096rows/part; không nâng public memory bounds.
- Pilot chọn đúng group của shard lớn qua `(receipt_sha,path,row_group)`,
  giữ tổng≤16physical parts/65536rows. Không rewrite original EOF receipt.
- `tools/okx_overnight/n01_batch.py` là helper **không CLI/launcher/grant**:
  hash/reuse đúng183, recover sealed raw184 bằng pin cụ thể không GET, chỉ
  encode65file còn lại vào namespace/checkpoint mới. Kiểm output trước IO,
  EOF/conflict trước advance; lỗi giữ checkpoint183/partials, không retry.
- Normal-slot source regression: focused65PASS/0skip/10.489s; toàn bộ
  matching502PASS/0skip/33.396s, chốt sau siết raw/output guard:
  **502PASS/0skip/34.173s**. Các JSON gap/status trong stdout là fixture giả,
  không phải báo cáo gap của dữ liệu thật. Một test mới ban đầu so report
  tuple với JSON list bị FAIL; sửa phép so JSON tương đương, không nới codec.
- Đây là host-codec fixture PASS, không phải full183 payload rehash, full184
  conversion, matching-image regression mới hay A1 toàn kỳ. Exact frozen-image
  test/registration vẫn là prerequisite của recovery mới, không tái dùng375
  test lịch sử làm bằng chứng matching mới.

Đã recheck N01/R2/V03 frozen ZIP lần lượt `d53aecc0…`/`a43dd9d5…`/`550fb0fd…`
không đổi; R2 đang chạy/noOOM/restart0, V03 queue active. Manifest4210fd8c…,
policy40da865d… không đổi. Không fetch mới, capture resume, activation A1,
publication, cài môi trường, raw prune hay thu hồi payload; reclaimed0B.
Gói runtime tiếp nối được mô tả riêng trong
[N01-B1 resume packet](OKX_N01_BATCH_RESUME_PACKET_20261113.md).

## 7. Large-file IO regression / explicit archive transaction —13Nov2026

B1 actually stopped18:57:37VN with `B1_ALL_READ_RESERVE`, exit1/noOOM/
restart0, still183/248. FailureSHA
`4111d15ac098cfe77937da0bfddf128b28bda01033e3124dbee8337464701dc6`.
Cumulative32398.434111CPU-s/68660906906readB, peak process RSS230440KiB;
not a claim of whole-cgroup peak. The read charge includes previous work,
prefix hashing and repeated process reads, NOT64GiB of new stored data.

The earlier32768-row benchmark produced a2.65MB ledger, below32MiB SQLite
cache. It did NOT exercise the cache-pressure/rollback-journal regime of the
real large archive. Its1.27x result cannot certify whole-file performance.
Source inspection shows random SHA-key updates,32MiB cache and a FULL ledger
commit per shard. At11:50UTC process rchar33.8GB/wchar26.6GB versus a much
smaller retained ledger/Parquet footprint support SQLite read/write
amplification as the bottleneck; this is not a block-device trace attributing
every byte. EXPLAIN on the same empty schema confirms scan incoming + PK
lookup events, not an accidental full events-table scan per incoming batch.

Additive SOURCE_ONLY/NOT_DEPLOYED option:
`encode_zip(..., ledger_commit_mode='archive_eof')`. Default remains `part`;
neither the running/final B1 ZIP nor any old registration is changed.

- Reuse identical parser/numeric schema/key/digest/BatchLedger semantics.
- Bound SQLite cache at512MiB, still requiring a separately admitted2GiB
  worker; no mmap, journal OFF, synchronous downgrade or telemetry exemption.
- Keep each shard's fsync, exact EVERY-group readback, rename/directory fsync
  and hash. Only ledger COMMIT moves to full archive CRC/EOF + final raw hash.
- Keep one FULL-synchronous archive transaction. A crash before its commit
  rolls it back; shards/raw remain private and are never adopted as a file
  checkpoint. A crash after commit but before candidate also cannot advance.
- New private receipt explicitly records ledger mode/cache/EOF commits;
  public schema, memory/chunk bounds and endpoints remain unchanged.

Final normal-slot source regression across batch/V03/B1 modules:111PASS,
zero skips/7.236s test-runner;7.403291s measured enclosing wall,7.196937CPU-s,
process peak RSS204132KiB, process rchar delta44572540B/write_bytes34775040B.
48 tests in that suite cover batch/input/prefix/new transaction; new fixtures
exercise cross-shard A→B→A, exact values, rollback/no candidate/no adoption,
native option/spot/inverse swap/delivery and zero bars. Earlier source-only
runs47PASS and55PASS are retained as separate measurements, not additional
market acceptance. No new live-store conversion, full-file benchmark or fresh
matching-image recovery test has been executed for archive mode.

Next measurement MUST complete original file184, not another cache-fitting
32768-row prefix, under a separately approved finite envelope before any
bulk continuation. See [IO recovery card](OKX_B1_IO_RECOVERY_20261113.md).
