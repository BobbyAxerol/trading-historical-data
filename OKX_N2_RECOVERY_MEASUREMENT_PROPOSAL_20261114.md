# N2-R1 — đo lại A1 và kiểm chứng profile N204, chưa phải full completion

Status: **PROPOSED — cần chốt ngân sách mới trước khi chạy container.**

Bobby nói “Duyệt hết nhé” để tiếp tục xử lý blocker. Phần source được chuẩn
bị ngay; không diễn giải câu này thành quyền reset clock/quota cũ hoặc worker
thứ ba. Hai lượt N201/N204 cũ vẫn đã tiêu; giữ tất cả ledger/receipts/failures.
Gói hữu hạn này là bước đo/kiểm chứng tiếp theo, không cấp toàn bộ backfill.

## 0 Thẻ recovery theo 12 trường

1. **Status:** proposal ngân sách mới; source prepared, runtime NOT STARTED.
2. **Goal:** có số đo A1 đúng thành phần chi phí và fixture profile chuẩn.
3. **Scope:** source/test offline + cùng16 selectors; không full acceptance.
4. **Prerequisites:** approved exact packet/source, old receipts và fresh guards.
5. **Guide:** N2§3–6, full audit và các điều kiện cụ thể bên dưới.
6. **Artifacts:** source commit `10fd1eceb3c1fc74751efccc4fdf2489ce8e63bf`,
   matching fixture report, frozen input selectors, measurements, actual inspect.
7. **Order:** fixture → actual exit0/noOOM → measurement → fit report → stop.
8. **Tests:** exact/promote/overflow/revision/profile/meter; zero skipped.
9. **Resources:** bảng§3, cộng dồn, không reset budget/clock.
10. **Exit:** eight-group fit/STOP report; không data/publication PASS.
11. **Stop/recovery:**§4; tối đa2starts/0retry, giữ mọi failed evidence.
12. **Evidence/handoff:** source/test hashes, old/new debits, selector/read
    accounting, measured fit và finite scope cho quyết định full A1 sau đó.

## 1 Baseline và mục tiêu

- Giữ 248 input hoàn tất, A1 fit STOP và toàn bộ 8 pilot gốc.
- Giữ 3 venue datasets public; manifest predecessor
  `c90db937643c344d084f6cff6f48ab7e0fa1233072f3238385268e3b34727b89`.
- Giữ N204 execution-profile FAIL. Không đổi launcher đã withdrawn thành
  enabled, không sửa receipt cũ thành PASS và không gọi replay là live canary.
- Không đụng data/project khác, raw, image, user venv/kernel hoặc host policy.

Kiểm đọc mới lúc10:15VN14Nov: không container N2 đang chạy, public manifest
hiện SHA `dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8`.
Đối chiếu exact retained N203 shadow cho đúng hai đổi: `updated_at` và
`binance_daily_matrix.audit_sha256`. Cả19dataset entries/ba OKX entries giữ
nguyên ngoài field Binance nói trên, đúng ngoại lệ drift của N2. Activation
mới vẫn phải ghi receipt cho hai bản; không âm thầm sửa pin/manifest gốc.
Disk available thực: volume1.223.778.787.328B, root209.720.152.064B. Không xoá
data/cache hoặc khởi động worker trong lượt kiểm này.

## 2 Hai bước có thứ tự, một heavy job tại một thời điểm

1. Fixture đúng pinned-image codecs: exact Arrow promotion, row-by-row native
   checks, revision/ordering, model hash-shard và actual execution profile.
2. Chỉ khi fixture PASS: đo full-pipeline A1 trên **cùng** tám nhóm và selector
   tối đa 16 shard/65.536 dòng. Hash cả shard theo receipt, decode một group
   hữu hạn; không chạy full 144.853.961 dòng hoặc tự nâng cap nếu không fit.

N204 trong gói này chỉ chuẩn bị/test argv và actual-profile validator với
fixture offline. Không commission service, không gọi GET hoặc tự cấp một live
canary mới. Cần một qualified live canary riêng sau khi source được kiểm chứng.

## 3 Ngân sách cần Bobby chốt cho đúng gói này

| Giới hạn cộng dồn cả prep/test/đo/report | Trần |
| --- | ---: |
| CPU/RAM worker | 2 CPU / 4 GiB; test/profile hẹp hơn được phép |
| Tổng wall | 45 phút từ activation mới, không renew khi đổi bước |
| Tổng CPU | 1.200 CPU-giây |
| Read/decode/hash | 16 GiB |
| Temp peak | 2 GiB |
| Toàn output, kể cả failed generation | 1 GiB |
| GET / response | **0 / 0** |
| Container starts | Tối đa 2: một fixture, một measurement; không retry |

Đây là ngân sách **mới, riêng** để Bobby quyết, không lấy phần còn lại N2 hay
đổi tên worker cũ. Ghi old cumulative debits làm predecessor và report cả số
đã tiêu trước lẫn số tiêu mới; không hoàn lại chi phí lượt sai. Prep/test mới
đều trừ trong 1.200 CPU-giây. Mỗi bước chừa 60 giây wall/CPU để đóng receipt.

## 4 Admission/profile/stop giữ chuẩn hiện tại

- Bobby qua `primus-build`, slot bận thì chờ trong clock mới; không bypass.
- Existing image `sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45`,
  `--pull never`, network none, root read-only, cap-drop ALL,
  no-new-privileges, user1000:1000, noSwap, pids128, restart=no.
- Kiểm actual Docker config **và** namespace/kernel facts; mock socket không
  thay no-network. Không gọi bounded native scope là container qualification.
- Volume/policy/identity/boot/five leases/monitor giữ nguyên N2. Giữ volume
  free305GiB +208GiB admission reserve; root105GiB,100k inode, admission RAM8GiB,
  running4GiB. Bulk/temp/log chỉ trong runtime vật lý trên volume.
- Hard stop khi OOM/restart/unclean exit, pin/profile/monitor/floor drift,
  thiếu accounting hoặc chạm cap/deadline. Giữ partial và receipt lỗi.

## 5 Đầu ra và giới hạn kết luận

- Fresh fixture report zero skips và actual isolated-container proof.
- Tám group measurements: CPU/wall, fixed whole-shard read, residual pipeline
  read, temp/output/RAM; giữ multiplier2 và mọi actual/prior debit.
- So sánh với measurement gốc SHA
  `6dcac1d74e86d4a6625b0178aa9d31eddf6be332addecfb2b20567e81b75e9e6`.
- Báo fit CPU/IO/temp/output cho full acceptance, **không** đổi A1 cap hoặc
  biến pilot PASS thành full acceptance. Chưa có fresh numbers thì không hứa
  tốc độ hay thời điểm hoàn tất.
- Không CAS/publish, bật timer, fetch N205, xoá raw, build/pull/prune image,
  push/merge hoặc cài dependency. Full A1/live N204 là authority kế tiếp dựa
  trên số đo này, không được tự kích hoạt từ proposal này.

## 6 Source đã chuẩn bị trước activation

- `a1_pipeline.promote_checked_table`: V2 reuse Arrow buffers sau exact check
  từng dòng; legacy safe decimal cast, refuse overflow/profile/metadata lạ.
- `source_part_read_bytes`: ghi phần charged read theo full shard; pilot
  row-group không nhân khoản fixed này theo số dòng của cả lịch sử.
- `fit_estimate`: model mới chỉ nhận đủ tám measurement components hợp lệ;
  retained report thiếu components vẫn dùng model cũ, không sửa lịch sử.
- `n204_offline_profile`: pure validator cho actual Docker config + kernel
  facts; không có launcher/authority, không dùng để re-certify canary cũ.
- 21 tiny stdlib fixtures đã PASS trước activation (lượt mới0,241 giây runner
  wall; lượt16test trước0,192 giây; không payload IO/GET). Charge tối thiểu2
  CPU-giây prep nếu gói được duyệt, cộng source/controller prep thực tế.
  Actual-codec fixtures/measurement mới: **NOT RUN** ở lúc viết proposal.

Links: [N2 full audit](OKX_N2_COMPLETION_AUDIT_20261114.md),
[original N2 approval](OKX_NIGHT_N2_APPROVAL_PACKET_20261114.md),
[N204 correction](OKX_N204_CANARY_STATUS_20261114.md).
