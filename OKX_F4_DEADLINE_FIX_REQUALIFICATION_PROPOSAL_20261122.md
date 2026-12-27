# F4 DEADLINE-FIX REQUALIFICATION — một gói chốt các bước còn lại

**PROPOSED / CHƯA DUYỆT, CHƯA KÍCH HOẠT.** Chỉ chuẩn bị tài liệu này; không
đổi quyền runtime, ledger, clock, pin, container hay updater khi chưa có xác
nhận cụ thể. Câu duyệt đề nghị: **“Duyệt F4 DEADLINE-FIX REQUALIFICATION đúng
card: matching tổng3, container tổng12, PREP đến21:00VN22/11; giữ ngân sách và
hard end14:00VN23/11.”**

## 1. Vấn đề đã xác định và đã sửa

Candidate source `19b0f23ee40721567194c191b32fe2bdd0b415af` sửa lỗi gọi đệ quy
toàn bộ historical authority trong mỗi lần kiểm guard. 100focused regression
PASS/0skip; original-DB read-only benchmark10000hot calls0.489458715CPU-s,
SQLite total_changes=0. Không giảm tần suất clock/stop/ACK/lease/IO/OOM/growth;
full ancestry được xác thực lần đầu và tối đa15s/lần, immutable record được
đối chiếu mỗi lần. Benchmark này không thay thế qualification/commissioning.

Trước sửa, native86/87 đều1200PASS/0skip, exit0/noOOM/restart0, nhưng finite
matching dừng ở CPU forward fence:570.037794CPU-s,630.210456wall-s. Giữ nguyên
terminal `STOP_RETAINED_NO_RETRY`, không đổi thành PASS hay tái dùng receipt
đó cho candidate mới. Stage8 FAILED giữ nguyên; stage9 chưa reserve/start.

## 2. Vì sao cần xác nhận cụ thể lần này

Owner đã yêu cầu tiếp tục và “duyệt hết”, nhưng auto-review từ chối patch vì
card gốc chỉ cho2matching/11actual container và cấm matching retry. Patch bị
từ chối toàn bộ; **không có thay đổi source/runtime nào được áp dụng từ nó**.
Không dùng launcher/context/đường dẫn khác để vượt chặn.

Read-only22Nov08:59:13UTC: PREP cũ còn4697s, trong khi hai native và hai
matching/control cần tối đa5880s. Không thể chỉ chạy bước đầu và giả định
toàn pipeline vừa clock. Card này gộp cả số lượt và clock vào một xác nhận.

## 3. Chính xác những gì xin thay đổi

| Mục | Hiện được duyệt | Đề nghị |
| --- | --- | --- |
| Native actual starts |4tổng; đã dùng2 |Giữ4; thêm đúng88/89,2GiB→1GiB |
| Matching actual starts |2tổng; đã dùng1failedfinite |3tổng; thêm1finite+1ongoing, không retry nữa |
| Toàn pipeline actual container starts |11 |12; chỉ thêm1matching so với trần cũ |
| PREP end22Nov |10:17:31UTC/17:17:31VN |14:00UTC/21:00VN, một hard clock cố định |
| Whole end23Nov |07:00UTC/14:00VN |Giữ nguyên |

Giữ first07:17:31UTC22Nov; **không khởi tính lại từ lúc duyệt**. Hạch toán
toàn bộ planning/failure/test/queue từ first cũ. Native84 pre-start receipts,
native86/87PASS và matchingfiniteFAILED được giữ bất biến. Context/ZIP/folder
và container mới phải riêng, không overwrite, không mượn PASS của ZIP cũ.
Mọi thay đổi authority chỉ append-only; không sửa body/card/row cũ.

Số lượt downstream giữ nguyên:1CREATE-only/không start;2finite market
canary→scheduled cách nhau≥600s;3natural installed observations. Stage9 token
vẫn chỉ dùng một lần. Không market retry, reset stop/ACK hay đổi manifest pin.

## 4. Ngân sách và giới hạn KHÔNG xin tăng

Giữ original inclusive16000CPU-s/256GiB read+decode/12GiB retained output,
scratch4GiB nằm trong tổng,3200publicGET/2GiBresponse. PREP vẫn chỉ
4500CPU-s/64GiBread/2GiBout/20GET/16MiBresponse, charge full một lần qua
original pending obligation, không lập grant mới/refund/falsify actual.

Giữ nguyên mọi finite/stage/whole/shared-day caps, nguồn/symbol/ngày,
≤1GET/s, profile1CPU2GiB/nativefinite và1CPU1GiB/ongoing, swap0/PIDs128,
image pin, host floors, original OLD240CPU/6GiB, matchingfinite600CPU/
16GiB/1800s vàongoing900CPU/24GiB/2400s. Không thu nhỏ gate để vừa clock.

Full retained native CPU167.835042s plus conservative120s parent, failed
matching630CPU-s/16GiBread, fresh native2*315CPU-s/4GiBread, matching630+930
CPU-s/40GiBread và control410CPU-s tạo upper3517.835042CPU-s trước planning.
Còn982.164958CPU-s cho planning/prep khác; retained native read2932060509B
để lại1362906787B trong64GiB sau các envelope trên. Đây là **allowance**, không
phải actual planning đã đo; UNKNOWN giữ nguyên, không báo0 hay tự discount.
Không gọi admission PASS từ phép tính này; phải đối chiếu các debit thực tế/
conservative một lần và dừng nếu thiếu toàn bộ remaining envelope.

Đo metadata root08:59UTC:44files,144859136allocatedB, trong đó138780672B
scratch; output cap phải tính cả scratch và mọi failed generation. Không xoá
scratch/raw/checkpoint để làm đẹp capacity. Giữ32GiB cumulative growth stop.

Giá thị trường cũ đã pin, gồm2x, cộng fullPREP:14115.844CPU-s,
260933277236readB,9095348224outputB,3130GET và1179388966responseB. Đây là
forecast, không phải actual hay giá candidate mới. Sau matching mới phải
tính lại đủ14terms, cả finite+installed+final, rồi FIT từng component và tổng.
Nếu không FIT: STOP, giữ dữ liệu/chi phí; không tự tăng tài nguyên hoặc retry.

## 5. Tự chuyển toàn pipeline sau một lần duyệt

1. Xác thực authority gốc/PENDING PREP, terminal receipts và unusedstage9;
   append-only correction; kiểm remaining cost/clock cho TOÀN bộ chặng.
2. Freeze candidate mới; giữ tất cả1173retained test executions và fixtures
   mới; pin config/ZIP bằng commit; chạy88/89 đúng normal build slot.
3. Cả hai native PASS mới chạy finite+ongoing matching mới, cùngZIP. Mỗi
   lượt một lần; mọi failure giữ terminal evidence, không tiếp tục market.
4. PASS mới CREATE-only, một renewal20GET đã duyệt, fresh full14term/2x
   pricing, whole calendar và mọi headroom FIT. Không replay60old probes.
5. Một stage9 canary→scheduled, source precision/provenance/full-original
   union/gap/revision, reader quyền ba môi trường, ownCAS, heartbeat/alert,
   certificate. Không sửa environment/loader schema/QuantBT/Portal.
6. Chỉ PASS mới install đúng6units đã duyệt; quan sát3NATURALcycles,
   settle actual network/non-network đúng original APIs; báo cáo zero pending.

Coding/fixtures được hoàn thiện trước các starts; không sửa nóng worker.
Chờ slot bằng cơ chế chuẩn, không bypass/kill job khác; waiter nhẹ≤0.25CPU/
512MiB, ngủ30–60s khi idle, không giữ build slot. Source closure thay đổi thì
không gán PASS/price cũ cho closure mới. Không mở rộng source/GET/no-new-start
ngoài các số trên nếu gate thất bại.

## 6. Whole-calendar đã tính lại, chưa phải quyền chạy

Read-only22Nov09:01UTC, dùng giá cũ SHA
`36b312571088e279f3ebcda4e5befc09a569bdc8a08dffb5fbe75947ed14128f`,
original shared ledger thật0charged hôm22Nov/0pending, dated caps20779/20780,
thứ tự venue→REST→archive, giữ toàn PREP đến14UTC:

| Chặng | Forecast upper, giờ Việt Nam |
| --- | --- |
| Canary |22Nov21:00–23:05:25 |
| Scheduled |22Nov23:15:25–23Nov01:20:51 |
| Natural venue |23Nov01:30–03:08:25 |
| Natural ETH-rest |23Nov03:15–04:53:11 |
| Natural archive guarded-idle |23Nov10:00–10:12 |
| Finalization |23Nov10:12–10:32 |

`FORECAST_PACKABLE_NOT_ADMISSION`, không ETA/cam kết; fresh candidate pricing,
actual shared use/GET, source health/pin/mount/slot và calendar phải FIT lại.
Renewal100CPU/64MiBread/32MiBout/20GET/16MiBresponse bổ sung vào ngày thực
tế và vẫn còn trong trần cũ. Không coi current-day0charged là historical0cost.

## 7. Trạng thái và điều kiện dừng giữ nguyên

Manifest vẫn `c64ebe764f7e17b3a4b5e00c8a95be91e1ecbeadd4c39965d86364562ef6673b`;
không auto-repin external drift. Health pass/no blockedchecks,
B0`pass_with_accepted_waivers`. Stage9 chưa chạy, updater chưa commissioning.
Mục tiêu cuối chỉ `COMMISSIONED_INCREMENTAL_WITH_DOCUMENTED_HISTORICAL_GAPS`.
A1 vẫnBLOCKED_RETAINED, archiveguarded-idle, khôngF5/ETH2025/fullhistorical.

Hard STOP khi quota/clock/terminal/pin/health/source/schema/reader/ACL/lease/
CAS/OOM/authority lỗi; bảo toàn primary error, mọi receipt/data và olddebit.
Không rollback/reset/refund row cũ. Không fetch lại phần đã hoàn tất, xoá raw,
build/pull image, mở nguồn khác, thay host/project khác hoặc tự retry market.
