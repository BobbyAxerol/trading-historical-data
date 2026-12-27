# F4 UTC-TRANSACTION COMPLETE — một gói thực thi đến commissioning

Trạng thái: **PROPOSED, CHƯA CẤP QUYỀN CHẠY**. Giờ VN = UTC+7.
Source repair đã commit `6a18366`; đây không phải native qualification mới.
Approval hiện tại đã dùng để sửa source, regression và định giá đầy đủ.
Không tái dùng quyền renewal/native đã tiêu của card trước.

## 1. Đã sửa và kiểm chứng

- V2 tách kiểm định tài chính toàn pipeline khỏi packing từng giao dịch theo
  ngày UTC. V1 và các adapter lịch sử giữ hành vi fail-closed cũ.
- Giữ đủ14 term, bốn OLD scans, hai chu kỳ, ba môi trường pre/post,
  mọi chi phí đã dùng và margin2x. Không chia đôi một tổng không có attribution.
- Có bảng phase riêng: watermark chỉ canary; queue/heartbeat/alert chỉ
  scheduled; các phase lặp được gán riêng cho từng chu kỳ. Chưa chứng minh
  được lifetime nhỏ hơn thì FULL placement/finalization envelope được giữ
  trong MỖI chu kỳ, không giảm giá để ép FIT.
- Forecast, admission, Work lease, queue/waiter và source-lifetime dùng
  cùng bảng phase. Trước worker vẫn kiểm ledger thật; forecast ngày sau
  không phải quyền bắt đầu Work hôm nay, không chuyển pending qua nửa đêm.
- Cả hai native profiles mới phải chứa source mới VÀ thực sự chạy các ID
  regression attribution/UTC; ZIP118/119 không đủ điều kiện cho bản sửa.
- Bộ19 module liên quan: **283 tests PASS**, qua Bobby `primus-build`.
  Bao gồm regression giá85,05GiB qua hai ngày, mọi chiều quota, charges đã
  dùng, midnight/closeout, forged report, JSON roundtrip, financial cap,
  asymmetric lifetime, protocol version và source/test-ID qualification.
  Những lần regression lỗi trước đó không bị xóa hay gọi là PASS; adapter
  parity và legacy lifetime predicate đã được sửa, rồi toàn bộ bộ này PASS.

## 2. Trạng thái runtime được giữ nguyên

Root cũ `f4-replacement-window-20261125-v1` giữ `STOP_RETAINED`.
Native118/119 và matching cũ giữ PASS cho CHÍNH ZIP cũ; không relabel chúng.
Renewal cũ đã dùng20GET/99432responseB, không được gọi lại dưới quyền cũ.
Shared pending0, stop hiện hành null; historical STOP/ACK giữ nguyên.
Shared charged20GET/99432responseB/100000CPU-ms/22528wall-ms/
67108864readB/33554432outputB. Stage9 chưa tồn tại; không có canary mới,
CAS, timer, updater hoặc historical fetch mới từ lượt sửa source này.

Manifest vẫn `f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52`.
Không copy payload, build image, sửa venv, xóa raw/data/checkpoint hay push.
Volume vật lý `/dev/sda`, ext4 tại `/mnt/primus_market_data_01`; mẫu kiểm
25Nov có1083628036096B available. Đây là free filesystem, không phải estimate
dung lượng riêng HMD và cũng không phải dữ liệu mới được tải trong lượt này.

## 3. Phạm vi xin duyệt một lần

1. Hoàn thiện adapter authority/controller append-only cho gói này; giữ mọi
   witness/STOP/ZIP/config/hold cũ. Cho phép đúng MỘT PREP hold mới; cả năm
   hold cũ vẫn phải được hạch toán đầy đủ, không đổi pending thành free budget.
2. Một source candidate mới, native1202GiB →1211GiB cùng ZIP và suite.
   Giữ đầy đủ1473 ID cũ, thêm đúng regression mới; ghi exact source members,
   test IDs/hash/count trước mọi start. Source/config commit riêng, không hotpatch.
3. Một finite matching + một ongoing matching + một CREATE/noSTART trên
   đúng ZIP đó. Không dùng PASS cũ để chứng nhận code đã đổi.
4. Tính lại COMPLETE financial/calendar/lifetime với bằng chứng mới. PASS
   mới cho phép đúng MỘT renewal mới20GET/max16MiB response, rồi admission
   → canary trong cùng PID/normal slot; không gọi lại20GET cũ.
5. Tự chuyển khi PASS: scheduled cycle → reader/quyền ba môi trường, gồm
   Bobby/Thanhvuong → publication/CAS → heartbeat/một alert đã thiết kế →
   install/enable sáu unit → ba quan sát NATURAL venue/ETH REST/archive →
   pending0/settlement/terminal closeout. Không force timer để giả quan sát.

Giữ1CPU/2GiB finite và1CPU/1GiB ongoing, noSwap, `primus-build` slot chuẩn,
trần chung3CPU/8GiB và scratch4GiB. Chỉ source/test có thể sửa trong phần
PREP còn lại trước khi freeze/start; **không retry native/matching/market**.
Không A1 recovery, F5/historical extension, image build/pull hay đổi dự án khác.

Các quyền metadata handoff cũ vẫn chỉ đúng hai Binance leaves, hash/audit
độc lập, clean pre-Work checkpoint, tối đa5 trên toàn lineage tính cả đã dùng.
Không thay đổi bất kỳ OKX dataset entry nào bằng handoff này.

## 4. PREP mới: tính đủ từng action, không vay quota cũ

Calculator thuần, chưa có entrypoint thực thi:
`tools/okx_overnight/f4_utc_recovery_plan.py` và6 regression đi kèm.

| Khoản | CPU-giây | Read/decode | Output | Wall tối đa |
| --- | ---: | ---: | ---: | ---: |
| Source/regression, gồm lượt sửa hiện tại |600|4GiB|128MiB|3600s|
| Bootstrap |100|1GiB|32MiB|180s|
| Hai freeze |120|512MiB|32MiB|360s|
| Native120/121 |630|5GiB|256MiB|1320s|
| Finite matching |630|16GiB+64MiB|392MiB|900s|
| Ongoing matching |930|24GiB+64MiB|392MiB|1200s|
| CREATE/noSTART |20|128MiB|4MiB|60s|
| Complete calendar |60|1GiB|32MiB|180s|
| Renewal config |60|512MiB|16MiB|180s|
| Một renewal mới |100|64MiB|32MiB|300s|
| Whole admission/prepare |60|2GiB|64MiB|180s|
| Memory/slot wait hữu hạn |30|128MiB|8MiB|1800s|
| Metadata handoff upper |10|80MiB|80MiB|50s|
| Closeout/controller/source/config |300|2GiB|64MiB|900s|
| FULL posted upper |**3650**|**60683190272B**|**1606418432B**|**11210s**|
| PREP cap đề nghị |**3800**|**64GiB**|**2GiB**|theo cutoff dưới|

New PREP cấp riêng20GET/max16MiB response. Đây là allocation mới được đếm
cộng dồn, không reset60GET hay28000CPU PREP cũ. Composite PREP thành
31800CPU/608GiB-read/18GiB-output/80GET/64MiB-response.
Các upper vẫn charge FULL; chạy nhanh hơn không tạo quyền retry.

## 5. Toàn pipeline còn lại và thay đổi cap cụ thể

Forecast bên dưới dùng snapshot giá đã xác thực cho SOURCE CŨ, cộng
attribution source mới. **Chưa phải qualification cho source mới**; fresh
native/matching và toàn bộ financial/day/lifetime gates phải kiểm lại.

| Chặng | CPU-ms | Read B | Output B | GET | Wall-ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Canary |2619116|46246200432|2264924160|1350|8118258|
| Scheduled |2629116|46380418160|2271215616|1350|9918258|
| Cả hai, không bỏ margin |5248232|92626618592|4536139776|2700|18036516|

Mỗi chu kỳ nhỏ hơn nguyên trần ngày hiện hành:8000CPU/64GiB-read/
4GiB-output/3000GET/1GiB-response/4h-wall. Không nâng trần ngày.
Canary+180s prepare =8298258ms <8400000ms source-page headroom; phải
kiểm lại theo bootstrap_end thật ngay trước Work, không chỉ dựa forecast.

Full remaining sau phần chuẩn bị: cả hai chu kỳ + ba natural modes +
finalization =10045,808CPU/193555977780readB/8071938048outputB/
3110GET/1162611750responseB. Cộng new PREP là13845,808CPU/
262275454516readB/10219421696outputB/3130GET/1179388966responseB.

Quote giữ THÊM toàn bộ PREP cũ, không chỉ so một subset nhẹ:
41845,808CPU/846391006772readB/27399290880outputB/
3190GET/1229720614responseB. Quote này FIT các allocation đề nghị dưới đây;
cộng RETAINED cũ cũng FIT cumulative CAPS mới, không xóa chi phí thất bại.

Các cap sau chỉ là **đề nghị**, chưa install vào ledger:

- NEW remaining allocation:43300CPU/800GiB-read/28GiB-output;
  GET3180→3200, response2147384184B giữ nguyên. Allocation20GET mới nằm
  trong inclusive3200GET hiện hành, không tăng global provider cap.
- Inclusive allocation:55300CPU/1008GiB-read/36GiB-output;
  inclusive3200GET/2GiB-response giữ nguyên.
- Cumulative quoted CAPS:253790367CPU-ms/4426507597108readB/
  187357462528outputB/3311GET/2147946541responseB, gồm toàn RETAINED cũ.
- Finite ledger effective cap:253800CPU/4450659860480readB/
  197568495616outputB;4000GET/16GiB-response không đổi.
- Whole-F effective cap:411800CPU/8511551438848readB/
  343597383680outputB;4500GET/16GiB-response không đổi.
- Stage F4:179800CPU/3281355014144readB/128849018880outputB.
  Đây là cộng3800CPU/64GiB/2GiB cho PREP, không giảm old charged.
- Finite component riêng đổi5000→5300CPU và3,5→4,5GiB output;
  88GiB-read/2700GET/1GiB-response giữ nguyên. Lý do là giữ FULL host
  phase envelopes thay vì chia nhỏ thiếu bằng chứng. Installed component
  4900CPU/100GiB-read/6GiB-output/410GET/512MiB-response không đổi.

Container registry thực đã kiểm:21native/13matching/4CREATE/38containers.
Giữ nguyên cumulative ceilings27/22/10/62, không tăng. Gói dùng thêm tối đa
hai native, hai matching, một CREATE, hai finite market và ba natural mode
observations; fresh registry gate phải xác nhận trước activation/start.

## 6. Clock, tự chuyển và điều kiện dừng

PREP cutoff đề nghị là **07:00VN26/11/2026 =00:00UTC26/11**.
Giữ nguyên hard end **14:05:08VN29/11 =07:05:08UTC29/11**; không tạo T0+96h
mới, không reset FIRST/old preparation clocks. Mọi wait tiêu cửa sổ này.
Không activation nếu FULL11210s còn lại và complete calendar không còn FIT.

Nếu khởi đầu đủ sớm25Nov, forecast hiện pack: canary25Nov → scheduled26Nov
→ venue27Nov → ETH REST/archive/finalization28Nov, kết thúc khoảng10:32VN28Nov.
Nếu phải chờ sang26Nov, phải pack lại trước mọi activation; không hứa xong
trước khi có đủ ba quan sát tự nhiên. Các mốc là upper forecast, không phải
job đang chạy hoặc cam kết hoàn tất. Khi idle: sleep, nhả build slot.

STOP và giữ bằng chứng nếu source/pin/test/profile/health/precision/coverage/
CAS/ACL/ledger/lifetime/deadline không PASS, hoặc vượt bất kỳ cap nào. Không
tự thêm GET/start, đổi manifest pin ngoài handoff đã nêu, nâng RAM/CPU,
giảm margin/term, retry market hay xóa dữ liệu để ép qua gate.

Một câu duyệt cho toàn gói thực thi và các chuyển bước có điều kiện:
**`Duyệt F4 UTC-TRANSACTION COMPLETE đúng card`**.
