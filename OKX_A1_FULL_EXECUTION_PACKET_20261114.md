# Full A1 — gói thực thi offline đã duyệt và trạng thái thực tế

## Trạng thái hiện tại

### Cập nhật09:37UTC /16:37VN14Nov2026 — RECOVERY PREFLIGHT, CHƯA RESTART

Owner đã duyệt conditional recovery sau `c9fadc4`: kiểm checkpoint/settle →
ONE extra start nếu proof/qualified-controller/remaining-fit PASS, giữ tổng
caps/deadline. Approval này supersede design-only của snapshot09:13 bên dưới.
`968b51b`:82tiny tests PASS; actual metadata audit8,07s xác minh248receipt
hash/54.187part size/device, raw-ledger signatures nguyên. Không mở DB/raw/
Parquet, không tải lại hoặc tiêu extra worker start. Final read tail không
còn log/cgroup/receipt để settle; admission **BLOCKED** trong quota cũ.
Đủ file không phải proof DB prefix hoặc payload acceptance. [Actual recovery
receipt/costs, disk và gate còn thiếu](OKX_A1_RECOVERY_PREFLIGHT_20261114.md).

### Cập nhật 09:13 UTC /16:13 VN14Nov2026 — STOPPED, GIỮ DỮ LIỆU

A1 đã dừng08:57:01.778UTC, exact full CID `a2d2f372...`, exit137,
**OOM=false/restart0**. Completion controller ghi
`FULL_A1_CONTROLLER_RESERVED_CPU_READ_CLOCK`:538036277readB vượt trần riêng
512MiB1165365B. Không có final acceptance/benchmark. Controller unit failed;
không còn live worker để gắn supervisor, không chạy lại A1 trong lượt này.

Owner vừa duyệt riêng THIẾT KẾ/KIỂM CHỨNG điều phối, không tăng tổng quota,
không A1 retry. [Thẻ thiết kế, kiểm chứng và dữ liệu giữ lại](OKX_A1_CONTROLLER_COORDINATION_20261114.md).
Giữ immutable248inputs/ZIP/registrations/receipts; scratch DB+WAL chưa được
chứng nhận là resume checkpoint. Overshoot bổ sung làm read ít nhất
223617322906B; final worker-tail chưa settle, không lấy `within_caps:true`
của completion cũ làm PASS hoặc start authority. Hai container starts đã dùng.

Prototype exact-ID read-only transport đã test, chưa triển khai controller
thay thế. V06 vẫn độc lập chạy; manifest/pins không đổi. Snapshot RUNNING
08:52 dưới đây là lịch sử, không phải trạng thái hiện tại.

### Cập nhật 08:52 UTC /15:52 VN14Nov2026 — FULL A1 ĐANG CHẠY

**RUNNING_PRIVATE_A1 / CROSS_FILE_EXACT_RECONCILIATION**, không phải chờ slot.
Receipt và actual Docker xác nhận fixture đã chạy06:50:27–06:50:46UTC,
**108 tests PASS/0skip**, exit0/noOOM/restart0; full worker bắt đầu
**06:50:52UTC/13:50:52VN**. Container full
`a2d2f3723e67dba4c8343dc2fcf80cce8b65c4d6b43df600a372fc512b2780c1`,
source commit3020329/ZIP
`f26d55e13679157c9c45184ecd7a7c04e143a40bb65904e0e2cfa570625fb16b`.
Giữ nguyên registration/source/checkpoint,2starts đã dùng,0retry.

Progress08:52:07UTC:10551.143627CPU-s đã charge (trong110000),
223448406367B read đã charge (trong256GiB),5718458368B temp,
188723200B output. Đây là progress/ước lượng allocation theo heartbeat,
không phải acceptance/benchmark hoàn tất. Mẫu Docker RAM1.67/4GiB,
~98.59% của một CPU, khôngOOM/restart0; metadata/manifest không đổi.

**Cảnh báo:** controller PID3955964 đã đọc518754060/536870912B
(còn18116852B trong512MiB quota riêng). Đây là trần controller, KHÁC trần
256GiB của worker/toàn lineage. Guard có thể dừng container nếu controller
chạm trần trước khi worker xong. Chưa reset/nới quota, sửa nóng source,
pause/kill/thay controller hoặc restart worker. Báo rủi ro này cho owner;
không coi CPU/RAM còn dư là quyền bỏ guard.

Đính chính báo cáo V06 trước: suy luận “service active, không có child PID
=> A1 chờ slot” là sai. `/usr/local/bin/primus-build` dùng exec nên cùng PID
3955964 đã là controller; Docker worker không phải child trực tiếp. Chỉ
`full-launch.json` + exact Docker inspect + progress/terminal receipts xác
nhận lifecycle. Controller đang GIỮ slot, không còn đợi slot từ06:50:23UTC.

Checker chỉ đọc mới: `python3 -B -m tools.check_okx_background_20261114`.
Không SQLite/payload scan, network, runtime write, start/retry hoặc grant.
9fixtures mới/48matching regressions PASS/0skip,1.335s; actual probe chỉ đọc
35908B metadata và frozen source hashes; V06/A1 cùng running/monitor PASS.
Các snapshot cũ dưới đây được giữ làm lịch sử, không phải trạng thái hiện tại.

### Snapshot lịch sử —12:50:40 VN14Nov2026

**OWNER_APPROVED / BACKGROUND_WAITING_FOR_SHARED_BUILD_SLOT. Chưa khởi chạy fixture/full A1.**

Kiểm chứng lúc **12:50:40 VN 14/11/2026**: source đã commit `63d46f7`,
32 tiny tests PASS/0 skip. Controller hữu hạn
`primus-hmd-okx-a1-full-20261114.service` được khởi chạy **12:45:55 VN** bằng
Bobby qua `/usr/local/bin/primus-build --wait -- ...`; PID3955964 còn chờ
shared build slot do PID3826729 giữ. Không dừng/chỉnh phiên đang giữ slot,
không bypass wrapper. Runtime generation chưa được tạo và **0/2 container
starts đã dùng**; service `active` ở đây KHÔNG có nghĩa full A1 đã bắt đầu.

Khi lấy được slot, controller tự kiểm live admission/pins/năm leases, chạy
actual-codec fixture rồi chỉ khi PASS mới khởi chạy full worker. Không cần
duyệt lại chuyển bước; clock preparation/deadline và toàn bộ prior debits giữ
nguyên. Nếu gate fail thì giữ evidence và không tự retry. Progress/result
khi thực sự chạy nằm ở volume vật lý:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_h06_acceptance/20261114-A1-full-v1/`.

Theo dõi controller: `sudo journalctl -u primus-hmd-okx-a1-full-20261114.service -n 50 --no-pager`.
Các marker `fixture-launch.json`, `full-launch.json`,
`n02-a1-progress.json`, `completion.json` mới là bằng chứng chuyển bước;
không suy diễn acceptance PASS từ launcher/service đang Up.

Bobby đã duyệt nguyên gói tại commit `f8e2b75`, proposal SHA
`78133d55ac6c273be6fb003aafb335d88fae5b1201cb419897cde4f3459c3cfd`, với câu
"Thế duyệt nhé, bạn làm nhanh đi, có cái đấy thôi mà làm mãi k xong nữa".
Approval mới supersede trạng thái proposal bên dưới, không sửa old receipts.
Clock cố định bắt đầu preparation **12:30:40 VN 14/11/2026**, epoch1794634240;
deadline **00:30:40 VN 16/11/2026**, epoch1794763840. Toàn bộ prep/test/chờ
slot/worker/report tính trong36giờ này; không renew khi chuyển bước.

Phần giải thích/quota proposal gốc bên dưới giữ làm lịch sử quyết định.

Bobby yêu cầu tiếp tục cho xong và giữ bốn giới hạn: không tải thêm, không
publish, không xoá raw, không đổi endpoint. Yêu cầu này cho phép rà soát và
chuẩn bị công việc; không tự đổi trần 15.000 CPU-giây/64 GiB temp đã duyệt.
R2 đã dùng đủ hai container starts và hết hạn 12:13:48 VN ngày 14/11/2026.
Không dùng quota dư R2, đổi tên worker, hay bỏ fit gate để chạy toàn kỳ.

Hướng đề xuất là **một lượt full audit có ngân sách đủ**, không thêm một
vòng tải lại hay vòng pilot chỉ để đo lại cùng bộ mẫu. Chưa có bằng chứng
đường code hiện tại giảm CPU hơn sáu lần để lọt trần cũ. Không cam kết thời
gian hoàn tất từ số CPU-giây, không hạ kiểm định precision/source/revision.

## 1. Những gì đã có và còn thiếu

| Nhánh | Đã hoàn tất / bằng chứng | Còn thiếu |
| --- | --- | --- |
| T1 capture | 248/248 file, metadata 144.853.961 dòng, 54.187 Parquet part | Full-period A1; số metadata không thay payload acceptance |
| S1/reference | Có dữ liệu REST và reference đã giữ; worker A1 đã chuẩn bị projection sáu series 1m | Audit S1/T1 hợp nhất, coverage và causal reference probe toàn gói |
| N201 core5 V04 | Nhánh 1m core5 độc lập đã PASS 273.600 dòng | Không dùng kết quả này chứng nhận T1 trades/options |
| N202 | Accepted subset daily/metrics/funding đã kiểm định | 70 series bị loại vẫn chưa được chứng nhận |
| N203 | Ba dataset venue đã public, rc12 và hai-user ACL/endpoint đã PASS | Non-book history chưa được public; gói này cũng không publish |
| N204 | Retained canary có 3.500 dòng/45 overlap khớp | Execution-qualified live commissioning chưa đạt; chưa bật timer |
| N205 | Chưa chạy | Chỉ xét sau các prerequisite; không fetch năm 2025 trong gói này |
| R2 | 76 actual-codec tests PASS, 0 skip; 8 nhóm/16 selector/28.956 dòng PASS | Đây chỉ là measurement, không phải full A1 |

Chi tiết lịch sử giữ nguyên tại [completion audit](OKX_N2_COMPLETION_AUDIT_20261114.md),
[R2 thực tế](OKX_N2_R2_EXECUTION_20261114.md) và
[consumer guide](OKX_N2_VENUE_CONSUMER_GUIDE_20261114.md).
Không gọi N2/goal hoàn tất chỉ vì R2 đã xong.

## 2. Số đo và kiểm tra trong lượt tiếp tục này

Full-A1 estimate từ R2, multiplier 2, giữ prior debits:

| Tài nguyên | Ước lượng full, không phải đã tiêu | Trần cũ | Kết luận |
| --- | ---: | ---: | --- |
| CPU | 94.025,555 CPU-giây | 15.000 | Không fit |
| Read/decode/hash | 245.616.186.318 byte / 228,748 GiB | 256 GiB | Fit dự kiến |
| Temp | 93.235.704.224 byte / 86,833 GiB | 64 GiB | Không fit |
| Output | 23.415.479.797 byte / 21,807 GiB | 24 GiB | Fit dự kiến |

Đây không phải dự báo chắc chắn: sort spill, actual rchar và toàn kỳ có thể
khác phép ngoại suy mẫu. Read đã tách fixed whole-shard hashing khỏi phần
row-scaled residual; không coi việc sửa estimate là CPU speedup thực tế.

Kiểm đọc mới ngày 14/11/2026, không mở payload hoặc chạy container mới:

- Root `/dev/vda1`: available 208.656.527.360 byte / **194,327 GiB**.
- Volume `/dev/sda`: available 1.223.762.718.720 byte / **1.139,718 GiB**.
  Đo filesystem thật, không cộng kích thước symlink. Không thêm data/raw.
- Public manifest vẫn SHA
  `dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8`.
- R2 final audit vẫn SHA
  `340871b7a2d46da300b9cf0ed92c9e01488bb69e40f5041710bf31bd5676eb40`.
- Docker ps của project không có worker A1/R2 đang chạy. Đây không phải
  kiểm định health toàn bộ collector chỉ từ trạng thái Up.
- Monitor probe healthy, operational status `pass_with_accepted_waivers`,
  reasons rỗng; cả năm leases FREE tại lần probe. Không dùng snapshot này
  thay live admission checks ở thời điểm chạy về sau.
- 25 tiny stdlib tests PASS/0 skip trong 0,196 giây: exact checker,
  n02 readiness/fit, R2 memory admission, A1 meter. Không cần heavy slot;
  không chạy thêm fixture container hay tiêu quyền container thứ ba R2.
- Diagnostic cProfile chỉ 256 dòng synthetic, khoảng 0,086 CPU-giây,
  chỉ ra normalization/JSON/digest là phần lặp đáng kể. Không dùng phép đo
  synthetic có profiling để thay R2, ngoại suy ETA hoặc công bố speedup.

## 3. Thẻ thực thi đủ 12 trường — chỉ sau approval ngân sách cụ thể

1. **Status:** OWNER_APPROVED / BACKGROUND_WAITING_FOR_SHARED_BUILD_SLOT; không phải extension ngầm của N2/R2.
2. **Goal:** full S1/T1 acceptance và benchmark; báo PASS/FAIL có bằng chứng.
3. **Scope:** đúng 248 retained T1 candidates, sáu S1 fixed-revision 1m
   projections, lifecycle/overlap/reference hiện có. Tối đa **145.113.167
   input rows** trước dedupe: 144.853.961 + 6 × 43.201. Không thêm ngày,
   symbol, nguồn hoặc data scope. Không tạo kho ATM/full-chain khác.
4. **Prerequisites:** source/tests đã commit, frozen input inventory/receipts,
   writer dừng sạch, ordinary Bobby build slot và năm leases, active volume
   guard, đúng boot/identity/policy, fresh monitor healthy và đủ host floors.
5. **Guide:** reuse `n02_worker`, `a1_inventory`, `a1_exact`, `a1_pipeline`,
   `a1_benchmark`, `a1_meter`, `a1_queries`, N2 §§3–6 và unified guide.
   Không viết lại collector, loader, public contract hoặc code QuantBT.
   Chi tiết: [acceptance/reader/operations](OKX_S1_T1_ACCEPTANCE_READER_OPERATIONS_20261112.md),
   [N2 §§3–6](OKX_NIGHT_N2_APPROVAL_PACKET_20261114.md),
   [yêu cầu unified](<QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md>).
6. **Artifacts:** immutable activation/source ZIP/registration, actual
   inspect+kernel facts, progress, source-proof report, private shadow/index,
   acceptance+benchmark report hoặc retained failure; không release manifest.
7. **Order:** prepare explicit finite context → matching offline fixture →
   actual profile/exit PASS → bind exact inventory and old costs → full audit
   → benchmark → final report. Không đo lại 8-group pilot nếu code pipeline
   không thay đổi; nếu đổi thuật toán ảnh hưởng R2, dừng để đo/chốt lại scope.
8. **Tests:** exact decimal/overflow, cross-file duplicate/revision, sort/key
   order, schema/units/provenance, bounds/cursor, cancellation, accounting,
   scope/clock/generation, actual Docker+kernel isolation; zero skipped.
9. **Resources:** bảng §4, mọi prep/test/controller/hash/failed cost đều tính;
   không vay quota stage khác hoặc reset prior conservative debits.
10. **Exit:** chỉ PASS khi đủ source proof, every original row checked,
    cross-file reconciliation, declared continuity/causality, index integrity
    và bounded-query benchmark; actual exit0/noOOM/restart0. Private candidate
    không phải public endpoint. Coverage không suy diễn trade-minute liên tục.
11. **Stop/recovery:** profile/pin/monitor/floor/accounting/precision/revision
    drift, OOM/restart, cap/deadline hoặc fixture FAIL thì stop; giữ evidence,
    không tự mở thêm start/retry hay biến partial thành checkpoint accepted.
12. **Handoff:** rows/range/series/units/source, missing/duplicate/revision,
    source/index hashes, measured CPU/wall/read/temp/output/RSS, actual disk
    delta và finite next gate. Không đánh dấu toàn N2 complete sau A1 PASS.

## 4. Ngân sách đề xuất duyệt một lần

| Giới hạn | Đề xuất |
| --- | --- |
| Worker / shared host | **2 CPU / 4 GiB**; shared **3 CPU / 8 GiB giữ nguyên** |
| Tổng wall | **36 giờ từ preparation/activation mới**, gồm chờ slot/test/finalize; không renew theo bước |
| Tổng CPU cộng dồn lineage A1/R1/R2/lượt mới | **110.000 CPU-giây**, không phải thêm 110.000 |
| Read/decode/hash cộng dồn cùng lineage | **256 GiB**, giữ trần byte cũ |
| Temp peak | **128 GiB**, gồm retained A1/R1/R2 scratch và spill mới |
| Toàn output | **24 GiB**, gồm failed/pilot/source/metadata, giữ trần cũ |
| Controller | Tối đa 0,25 CPU / 256 MiB, vẫn trong parent và tổng quota |
| Container starts | **2**: một fixture → một full worker; **0 retry** |
| GET / response / publication / raw deletion | **0 / 0 / 0 / 0** |

Known predecessor charges tối thiểu, không refund:

| Khoản | CPU-giây | Read byte |
| --- | ---: | ---: |
| A1 cũ | 1.045,792168 | 1.700.795.412 |
| R1 conservative missing-accounting charge | 1.201,574152 | 17.193.823.812 |
| R2 final, gồm report reservation | 187,760072 | 263.093.270 |
| **Tổng đã debit** | **2.435,126392** | **19.157.712.494** |

Activation phải bind các receipts gốc và mọi chi phí phát sinh sau các tổng
trên. Không cộng hai lần cùng receipt, không bỏ chi phí prep mới. Output/temp
phải đo tất cả namespace thuộc lineage bằng unique physical inode; giữ cả
failed scratch, không chỉ đo generation thành công. Nếu reconcile cost hoặc
fit không đủ trong trần mới thì dừng trước full, không tự nới read/output.

36 giờ là **hard limit đề xuất, không phải ETA**. CPU pipeline phần lớn Python
không được hứa chạy nhanh gấp đôi chỉ vì cấp 2 CPU. 110k có khoảng dự phòng
so với estimate 94k; 128 GiB temp có dự phòng so với estimate 86,83 GiB.

## 5. Cách thực hiện sau khi duyệt, không bypass architecture

- Viết adapter/context hữu hạn mới cho worker và meter, cùng caps/clock dùng
  một nguồn sự thật. Không monkeypatch caps/deadline của `authority.py`, không
  sửa registration/receipt/source ZIP cũ và không chạy thẳng worker đã hết hạn.
  Adapter chưa implement hoặc chưa test không được quảng cáo là CLI sẵn chạy.
- Freeze committed source closure, đúng image SHA
  `3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45`;
  pull never/network none/root ro/cap-drop ALL/nnp/UID1000/noSwap/pids128/
  restart=no. Kiểm actual Docker **và** own kernel namespaces/cgroups.
- Launcher `/usr/local/bin/primus-build -- ...` bằng Bobby, không sudo launcher,
  không bypass slot bận; một heavy HMD job. Reuse R2 clean-cache admission
  đã test, giữ slab/dirty/mapped/shmem charges và extra safety, không drop cache.
- Giữ admission RAM8GiB/running4GiB, root105GiB free, volume305GiB floor +
  208GiB admission reserve, 100k inodes; không tự tăng worker/parent RAM/CPU.
- Chỉ source ZIP/metadata nhỏ ở root; shadow/DB/spill/output ở volume vật lý
  trong namespace A1 mới. Bounded Arrow groups, disk-first DuckDB, exact
  decimal, per-series sorted shards và public-style private index được giữ.
- Hash lại raw/ledger/Parquet theo receipt, giữ ý nghĩa CRC/EOF từ receipt đã
  hash-verified; không gọi đó là fresh unzip/CRC nếu không thực sự unzip lại.
  Mọi row vẫn re-normalize exact; cross-file conflicts phải stop, không silently
  last-write-wins. API đóng phút và historical known-time flags giữ nguyên.
- Sticky cancellation/watchdog phải interrupt DuckDB, chừa tối thiểu
  60 wall/CPU-giây và 8MiB report để đóng lỗi sạch. Không fake memory.peak khi
  kernel không cung cấp; báo RSS/current và telemetry unavailable riêng.
- Chốt source proof/coverage/precision trước dense+sparse 5m/1h/24h benchmark,
  cursor/chunk/peak-RAM/read/temp measurements. Không đọc full period vào RAM.
- Không tạo image, cài venv/kernel, push/merge, sửa service/updater/ACL/mount,
  rollback/CAS manifest, xoá raw hoặc đụng project khác. Thả RAM/tmpfs/leases
  khi xong; giữ payload/checkpoint/failure/provenance, không broad cleanup.

## 6. Điểm cần Bobby chốt

**Đã duyệt đúng gói, không hỏi lại các bước trong phạm vi.** Nội dung dưới là
câu phê duyệt đề xuất đã được chấp thuận, không phải một gate đang chờ mới.

Quyền chuẩn bị/kiểm tra đã có và đã thực hiện. Cần duyệt **đúng ngân sách ở
§4**, thay vì lặp một lời duyệt chung không có trần CPU/temp/wall:

> Duyệt full A1 offline theo gói này: 2 CPU/4 GiB, tối đa 36 giờ gồm prep/test,
> tổng CPU cộng dồn 110.000 giây, temp 128 GiB; giữ read 256 GiB/output 24 GiB,
> tối đa 2 starts/0 retry. Trừ đủ A1/R1/R2 cũ. Không tải thêm, publish, xoá raw,
> đổi endpoint hay bật updater.

Sau approval này, các bước prepare/fixture/full/benchmark/report trong đúng
phạm vi tự chuyển tiếp; không xin lại từng lệnh. Nếu hết cap/start/deadline hoặc
gate fail, dừng và báo đúng bằng chứng, không tự cấp lại quyền thực thi.

## 7. Implementation trước start

- `a1_full`: explicit immutable clock/caps/old receipts và retained-R2 fit gate.
- `a1_full_control`: ordinary-slot controller, frozen committed source,
  actual-image fixture -> one full worker, actual inspect/kernel/mount proof,
  cumulative costs, stop/final receipts. Không đổi loader hoặc public manifest.
- `a1_full_worker`: hai named modes duy nhất, reuse actual-codec fixture và
  `n02_worker`; full worker tự giữ năm leases để tránh controller deadlock.
- `a1_meter`: additive finite-cap argument và unique-inode accounting nhiều
  retained namespace; default old15kCPU/64GiBtemp không đổi.
- `n02_worker`: explicit context dùng caps mới, reuse pinned R2 khi pipeline/
  inputs không đổi. Exact normalization/reconciliation/materialization không
  sửa; old contexts vẫn dùng old caps và included-pilot behavior.
- 32 tiny stdlib contract/meter/source-proof/fit/cache fixtures PASS/0skip,
  0,029s. Frozen dependency closure95files/881127expanded bytes trước final
  formatting. Actual-codec fixture và full audit vẫn NOT_RUN ở thời điểm prep.
