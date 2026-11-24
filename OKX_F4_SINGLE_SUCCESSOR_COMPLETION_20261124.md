# F4 — SINGLE-SUCCESSOR COMPLETION

Status: **PROPOSED — chưa kích hoạt**. Ngày 24/11/2026, giờ Việt Nam.
Đây là một gói cho toàn bộ phần commissioning còn lại, không phải backfill
lịch sử dài hạn. Cần duyệt các thay đổi số lượng/cửa sổ dưới đây một lần;
không coi câu “tiếp nhé” là quyền tự gia hạn các trần đã hết hiệu lực.

## 1. Trạng thái đã đối soát

- HEAD khi chuẩn bị: `11f035fde0d4e425989bb68f0a733597ac4c5f00`.
- Native110/111, hai matching và CREATE/noSTART đã PASS cho ZIP cũ
  `b03bf1b632a5c6bd6c5051847bb32c5b395e3fada2a680accdd19e91272a10ef`.
  Không dùng kết quả này để chứng nhận ZIP mới.
- Ba binding `time`, `json`, `NATIVE` đã có bản sửa host-only, 37 fixture PASS.
  Admission chưa chạy: source window cũ đã stale; PREP cũ hết 24/11 18:00.
- Bốn PREP hold vẫn PENDING; counters lần lượt 20/99325B, 0/0, 0/0,
  20/99425B. Giữ đầy đủ mọi debit/failed intent/STOP và partial report.
- Shared ledger: pending0, active stop=null, backoff=false; historical stop
  `N04_WORK_CROSSED_UTC_DAY_ACCOUNTING_STOP` và ACK vẫn giữ nguyên.
- Stage9 chưa tồn tại; waiter F4 not-found/inactive, MainPID0. Không có F4
  commissioning worker hay updater nền để “resume” ở thời điểm kiểm tra này.
- Manifest giữ nguyên
  `394e6077f14d1ab7ddba88cc346d256c2b7f8b6fa518c74d4d7e90219fcaa55e`.
- Đĩa trống thực: vda1 149824172032B; volume 1084314374144B. Đây là `df`
  trên filesystem thật, không phải cộng dung lượng symlink.

Các kết quả trên là trạng thái thực đã đọc; chưa phải commissioning DONE.
Chi tiết trước đó: [execution cũ](OKX_F4_CALENDAR_WINDOW_EXECUTION_20261124.md).

## 2. Quyền mới đề xuất — duyệt cả gói một lần

1. Một successor/context/root **mới, đặt tên tường minh**, cùng ledger gốc và
   cùng generation/token WORKER stage9 chưa dùng. Không sửa root/STOP cũ,
   không tạo “latest green”, không monkeypatch authority hay clock khi import.
2. PREP mới kết thúc **25/11/2026 00:00 VN**, epoch1795539600. Chỉ nhận gói
   trước **24/11 20:00 VN**, epoch1795525200, và khi toàn đường đi còn FIT.
   Giữ FIRST gốc1795331851; không reset thời điểm chuẩn bị khi launch/retry.
   Giữ hạn hoàn tất tài chính/auto **25/11 11:00 VN**, epoch1795579200.
3. Thêm đúng **6000 CPU-giây /128 GiB đọc /4 GiB tổng output**, scratch tối
   đa4 GiB. Bao gồm code/prep/fixture, hai envelope qualification tối đa,
   parent/control/closeout và một renewal. Không dùng lại khoản đã posted.
4. Đúng **một renewal mới: 20 public GET, tối đa16 MiB response**, cùng
   CORE5 BTC/ETH/SOL/BNB/DOGE, bốn native metrics/5m/latest100. Token/intent/
   proof mới riêng; hai renewal cũ giữ nguyên cả40GET và mọi byte đã charge.
   Không tăng inclusive GET3180 hay response2147384184B.
5. Cho phép **một quan sát eth-rest đã nằm trong commissioning** diễn ra
   ngày25/11 UTC nếu cần đóng gói qua nửa đêm. Đây không phải thêm cycle,
   backfill hay tăng quota ngày. Venue vẫn phải hoàn tất trong ngày24/11 UTC;
   ngày25 dùng đúng ordinary caps, không kéo dated grant hôm trước sang.
6. Tự chuyển code/test → qualification → CREATE/noSTART → calendar/FIT →
   renewal → admission → canary → scheduled → users/CAS → operations →
   ba quan sát natural timer → closeout, khi mọi gate PASS. Cho phép sửa lỗi
   kỹ thuật trước market trong hai envelope dưới đây, không xin lại từng
   import/pin/result hash nằm trong cùng gói. Không retry market/provider.

## 3. Qualification và tổng chi phí — tính đủ hai envelope

Tối đa candidate11 và12: initial + một correction trước bất kỳ GET mới nào.
Mỗi candidate gồm native2GiB, native1GiB, finite matching2GiB, ongoing
matching1GiB và một CREATE/inspect/noSTART. Tối đa thêm4 native (112–115),
4 matching,2 CREATE: trần cộng dồn27native/22matching/10CREATE/62containers.
Các start cũ không được xoá hay tính lại. Không tăng profile CPU/RAM.

Kế thừa đầy đủ từng CPU/read/output/wall upper của `f4calendar_window.plan()`
tại commit11f035f, với đúng **hai** thay đổi wall cho MỖI candidate:

| Phép kiểm | Wall upper mới | Đo thật gần nhất để đối chiếu |
| --- | ---: | ---: |
| Finite matching | 900 giây | 255,160405 giây |
| Ongoing matching | 1200 giây | 376,515365 giây |

Đây là giới hạn mới đề xuất, không sửa receipt cũ. Giữ CPU upper630/930,
read16GiB+64MiB /24GiB+64MiB và output392MiB mỗi matching. Chạm cap thì
dừng, không tăng tài nguyên hay bỏ kiểm định. Native vẫn315CPU/660wall mỗi
profile; CREATE20CPU/128MiB absolute-read/4MiB-output/60wall.

Tổng **tất cả** action upper của hai candidate và các action planning,
bootstrap, renewal-config, renewal, whole-FIT, calendar, host-wait, closeout:

- 5970 CPU-giây;109722992640B đọc;2650800128B output — nằm trong6000/128GiB/4GiB.
- Tổng wall upper13200giây = **3 giờ40 phút**, gồm cả correction và wait
  đã kê; không chỉ dùng thời gian đo nhanh để hứa hoàn thành.
- Queue của launcher cũng ăn đồng hồ. Khi thiếu full remaining bound hoặc
  không pack được lịch, không tiêu renewal/start. Không bypass slot bận.

| Trần tài chính | Cũ | Sau khi duyệt |
| --- | --- | --- |
| Composite PREP, giữ mọi khoản cũ | 22000CPU /416GiB /12GiB | 28000CPU /544GiB /16GiB |
| Remaining-inclusive price cap | 33500CPU /608GiB /22GiB | 39500CPU /736GiB /26GiB |
| Finite aggregate | 244000CPU /3953GiB /178GiB | 250000CPU /4081GiB /182GiB |
| F4 stage | 170000CPU /2864GiB /114GiB | 176000CPU /2992GiB /118GiB |
| Whole-F aggregate | 402000CPU /7735GiB /314GiB | 408000CPU /7863GiB /318GiB |

Mỗi hàng tăng đúng6000CPU/128GiB/4GiB; không reset hoặc chuyển quota từ A1,
V06 hay project khác. Các network/global/daily/growth caps khác giữ nguyên.
Full PREP network allowances trở thành60GET/48MiB, nhưng requests thực của
hai hold cũ vẫn20/20; không ghi lại chúng thành0 hay settle lần thứ hai.

Theo giá qualified cũ cộng FULL allowance mới, forecast là37624,564CPU /
776362907188B đọc /24127733760B output /3170GET /1212943398B response.
Đây chỉ là forecast, **không** chứng nhận giá ZIP mới. Giá mới lớn hơn/unknown
phải từ chối trước renewal/admission; không tự nới trần.

## 4. Chặn lỗi đã gặp trước khi dùng mạng

- Tích hợp ba binding đã sửa vào entrypoint thực trong closure mới; không
  giữ adapter live hỏng rồi chỉ test helper. Static global/import/symtable và
  fixture phải đi qua nhánh prepare thực đến trước ranh giới ghi/reserve.
- Fixture xử lý retained partial cost report, shared settlement đã có,
  conservative wall receipt22096ms/ledger22098ms, không double-settle,
  append-only authority/intent, clock hết hạn, stale window và slot refusal.
- Closure mới chứa toàn bộ test1374 cũ,37 host fixture hiện có và regression
  mới; lập exact ordered IDs, không bỏ test/skip để đạt xanh. Source và config
  commit riêng trước start. Chạy hai profile thực trên đúng ZIP mới.
- Auth cả bốn hold cũ và nguồn gốc của chúng bằng readonly witness; thêm hold
  thứ năm tường minh. Giữ full old cost và lỗi cũ, không giả làm context cũ
  để kéo dài PREP/đổi token. Cần auth thời hạn mới ở cả host và worker.
- Dùng lại module reader/cost/chunk/cursor/schema/quyền hiện có; không viết
  lại pipeline, không giảm precision/provenance hoặc bỏ full SHA matching.
- Trước renewal phải đủ native + matching + actual CREATE + metadata pin +
  full calendar/FIT. Giữ cùng slot thật cho **renewal → full admission →
  canary entry**, không thả slot rồi xếp hàng lần nữa. Writer vẫn chỉ có một.
- Gate freshness giữ nguyên100 vs72bar, bound prepare+canary <8400000ms;
  kiểm lại sau slot, trước Work/GET. Không dịch grid cũ, không cho renewal
  thứ hai nếu đầu ra/market fail. Khi bound mới không fit: STOP trước GET.
- Calendar dùng ordinary `n04_budget.CAPS` làm mặc định và exact dated
  grant cho ngày24/11; không áp `DAY_CAPS` cao cho mọi ngày tương lai.

## 5. Đóng gói lịch đã kiểm bằng phép tính thuần, chưa cấp authority

Đối soát hypothetical sau đây dùng giá qualified cũ, snapshot shared thật,
cộng thêm FULL100CPU/64MiB-read/32MiB-output/20GET/16MiB-response/300wall
cho renewal mới. Không ghi ledger, không GET, không container start.

Nếu admission/canary sẵn sàng muộn nhất25/11 00:00 VN:

| Bước | Bắt đầu VN25/11 | Kết thúc upper VN25/11 |
| --- | --- | --- |
| Canary | 00:00:00 | 02:05:16 |
| Scheduled độc lập | 02:15:16 | 04:20:32 |
| Venue natural timer | 04:30:00 | 06:08:23 |
| Eth-rest natural timer | 07:00:00 | 08:38:07 |
| Eth-archive natural timer | 10:00:00 | 10:12:00 |
| Closeout | 10:12:00 | 10:32:00 |

Ngày25/11 UTC riêng:2607,822CPU /49651290530B đọc /1853882368B output /
164GET /273154212B response /7807946ms wall; **FIT ordinary**8000CPU /
64GiB /4GiB /3000GET /1GiB response /4h wall. Không cross-midnight Work.
Archive là guarded idle observation, không phải tải thêm historical archive.
Hạn10:00VN không fit vì còn observation/closeout; giữ hard end11:00VN.

Phép kiểm thuần đã PASS: thứ tự sáu bước, mỗi transaction trong một UTC-day,
ordinary next-day fit, reject end10:00VN, tổng mọi action upper và năm trần
remaining-inclusive. Không gọi đây là full acceptance hay new-source FIT.

## 6. Điều kiện DONE và dừng

Chỉ DONE sau actual canary/scheduled exit0/noOOM/restart0, acceptance và
hash/reconciliation, ba môi trường + Bobby/Thanhvuong ACL, CAS đúng manifest
preimage, heartbeat/alert, sáu existing unit và ba quan sát timer tự nhiên,
settlement/pending0 cùng terminal report. Không chạy canary thủ công rồi để
waiter chạy thêm canary thứ hai. Idle controller sleep60s, không giữ build slot.

Heavy work chỉ qua Bobby `primus-build`, aggregate3CPU/8GiB; profile riêng
giữ nguyên, no-swap/restart=no. Source/functional commits theo nhóm; không
push/merge. Không build/pull image, cài môi trường, xoá raw/checkpoint/STOP,
sửa project khác, phục hồi A1, mở F5/ETH2025/BTC/pre2025 hay backfill dài hạn.

Provider/market/data/ACL/CAS failure, unknown cost, active stop/backoff, drift
pin, thiếu quota/disk hoặc quá clock: STOP giữ bằng chứng; không che lỗi hay
tự restart. Khi pin đổi ngoài exact handoff đã duyệt, báo diff trước khi làm.
Nếu chủ sở hữu duyệt muộn đến mức không còn FIT cửa sổ này, không tự chọn
ngày khác. Mọi thời gian trong card là mốc cố định, không “tính lại từ đầu”.

**Câu duyệt đề xuất:** `Duyệt F4 SINGLE-SUCCESSOR COMPLETION đúng card`.
Sau duyệt không hỏi lại cho chuyển bước/sửa kỹ thuật/pin kết quả nằm trong
hai envelope, quota và cửa sổ này; thay đổi ngoài card vẫn phải được chốt.
