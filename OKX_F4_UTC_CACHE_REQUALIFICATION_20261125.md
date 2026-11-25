# F4 UTC-CACHE REQUALIFICATION → commissioning hiện có

Trạng thái: **PROPOSED_NOT_AUTHORIZED**. Chưa install authority/hold, freeze,
chạy container hay đổi runtime từ card này. Giờ VN = UTC+7.

## 1. Vì sao cần một gói bổ sung, không chạy lại lượt cũ

Lượt finite UTC đã dừng thật ở resource guard, exit1/noOOM/restart0.
33.758 lần kiểm ledger tốn474,286CPU-s; đây không phải thiếu dữ liệu hay
OOM. STOP, intent, receipts và FULL posted cost630CPU/17246978048readB/
411041792outputB của lượt lỗi được giữ nguyên, không hoàn lại.

Card cũ commit `6ae903e`, SHA256
`a63caa8f1f5002c73e24e185ef5ceae4f86a117b872b823487627d0d09599a0b`
cấm retry sau gate failure. Native120/121 chỉ PASS cho ZIP cũ; không chứng
nhận source đã sửa và không được đổi nhãn thành candidate mới.

Đã sửa source tại `2de8e99`: re-read/hash bảy witness mỗi lần, deep ancestry
initial/15s, connection/context/clock/pin fail-closed; không cache STOP,
lease, ACK hay counter sống. Host1546 lượt test PASS; fixture cùng process
giảm5,498x CPU/call. **Không coi fixture là real matching PASS hay hạ giá**.
Chi tiết: [execution log](OKX_F4_UTC_TRANSACTION_EXECUTION_20261125.md#owner-requested-source-fix-25nov2026).

Kiểm read-only25Nov: shared pending0/active stopnull, stage9 chưa tồn tại;
UTC renewal giữ0GET/0response, cả sáu PREP hold còn PENDING. Không renewal,
canary, scheduled hay CREATE/ongoing mới từ candidate lỗi.

## 2. Phạm vi duyệt một lần và tự chuyển có điều kiện

1. Chuẩn bị thin successor adapter/controller append-only, ghi đúng source,
   card và failure pins; context riêng, không giả context UTC cũ. Cho phép
   **một PREP hold thứ bảy, offline**, hạch toán đủ sáu hold cũ, giữ nguyên
   mọi counter/STOP/authority row cũ. Source/test/config commit riêng trước
   freeze; không sửa source ZIP đã đóng băng hoặc worker đang chạy.
2. Một candidate mới: **native122 (2 GiB) → native123 (1 GiB)**, cùng ZIP/suite. Giữ đủ
   1531 execution cũ, kể cả selector lặp; thêm15 cache regression,7 calculator
   regression mới và toàn bộ adapter/controller regression mới. Pin final
   member list/test-ID hash/count trước start; không skip hoặc bỏ ID để FIT.
3. PASS cả hai profile mới chạy **một finite matching + một ongoing matching
   + một CREATE/noSTART**. Giá posted giữ nguyên, không áp dụng hệ số5,498x.
   Registry/source/pin/profile/live guard phải khớp; không retry nếu fail.
4. Kiểm lại COMPLETE financial/calendar/lifetime bằng matching mới, gồm mọi
   chi phí cũ, margin và các phase hiện có. PASS mới tiếp tục nhánh còn lại
   của card UTC, bằng **đúng allocation20GET/max16MiB UTC còn chưa dùng**.
   Không cấp thêm GET/response, không gọi lại ba renewal đã tiêu60GET.
5. Nhánh còn lại tự chuyển: renewal một lần → admission/canary cùng PID và
   slot chuẩn → scheduled → ba môi trường/reader/quyền Bobby–Thanhvuong →
   CAS/publication → heartbeat/một alert theo thiết kế → install/enable sáu
   unit → ba quan sát NATURAL venue/ETH REST/archive → pending0/settlement/
   terminal closeout. Chỉ chuyển nếu từng gate PASS; không force timer.

Successor phải xác minh UTC authority cũ SHA256
`04f272c9f87ea7b7fe2d9bc331c0d97cf59403d82aab8d70d61a120aa9a7925e`,
STOP SHA256
`87f26489fda42240470e70d35f2a2ae6fb649b809fc75569992574c1a1de6985`
và toàn bộ failure evidence trong execution log. Không xóa/clear STOP cũ;
candidate/intent mới dùng root riêng `f4-utc-cache-correction-20261125-v1`.
Unused20GET phải giữ token/counter gốc và được xác thực chung cùng cả bảy
hold; không tạo một allocation mạng thứ hai hay coi pending là free budget.

Giữ1CPU/2GiB finite,1CPU/1GiB ongoing, noSwap, scratch4GiB, slot Bobby
`primus-build` chuẩn và envelope chung3CPU/8GiB. Không build/pull image,
đổi venv, copy payload, xóa raw/data/checkpoint, push/merge, A1 recovery,
F5/historical extension hay sửa dự án khác. Handoff metadata vẫn chỉ hai
Binance leaves, clean pre-Work, audit/hash độc lập, tối đa5 toàn lineage;
không sửa OKX entry qua đường handoff này.

## 3. Ngân sách corrective mới, không reset hoặc vay quota cũ

**Bổ sung3300CPU-giây/64GiB đọc-giải mã/2GiB output;0GET/0response mới.**
Một hold mới, tính FULL posted; không refund nếu chạy nhanh hơn.

| Action mới | CPU-s | Read/decode | Output | Wall upper |
| --- | ---: | ---: | ---: | ---: |
| Source/regression, gồm repair và lập gói này |600|8GiB|256MiB|1800s|
| Bootstrap |100|1GiB|32MiB|180s|
| Hai freeze |120|512MiB|32MiB|360s|
| Native122/123 |630|5GiB|256MiB|1320s|
| Finite matching |630|16GiB+64MiB|392MiB|900s|
| Ongoing matching |930|24GiB+64MiB|392MiB|1200s|
| CREATE/noSTART |20|128MiB|4MiB|60s|
| Memory/slot wait |30|128MiB|8MiB|1800s|
| Corrective controller/config/closeout |100|1GiB|64MiB|300s|
| FULL posted upper |**3160**|**59995324416B**|**1505755136B**|**7920s**|

Source600CPU/8GiB là conservative upper, bao gồm fixture/repair trước đó;
không giả rằng read counter cũ chưa đo bằng0. Toàn bộ old allocation vẫn
được giữ, dù có overlap conservative; không net trừ old failure hoặc lấy
chi phí thực thấp hơn để tạo quyền chạy mới. Các bước downstream còn lại
dùng allocation card UTC đã giữ, chỉ được successor tiếp tục sau gate mới.

Calculator thuần:
`tools/okx_overnight/f4_utc_cache_requalification_plan.py`.
Source/test đã commit riêng `a861831`.
Không có entrypoint execution hoặc quyền install/start từ việc import/plan.
7 regression mới +6 calculator UTC cũ **13PASS**,0skip, qua slot chuẩn.
Đây chỉ là kiểm số học gói đề nghị, không phải native/matching qualification.

### Các cap thay đổi sau khi duyệt và install, hiện CHƯA hiệu lực

Mọi mức dưới cộng ĐÚNG3300CPU/64GiB-read/2GiB-output vào cap UTC hiện có;
requests/response giữ nguyên. Finite/installed component, trần ngày và
start ceilings không tăng.

| Envelope | CPU-ms | Read B | Output B | GET | Response B |
| --- | ---: | ---: | ---: | ---: | ---: |
| NEW allocation |46600000|927712935936|32212254720|3200|2147384184|
| Inclusive |58600000|1151051235328|40802189312|3200|2147483648|
| Cumulative quoted CAPS |257090367|4495227073844|189504946176|3311|2147946541|
| Finite ledger |257100000|4519379337216|199715979264|4000|17179869184|
| Whole-F ledger |415100000|8580270915584|345744867328|4500|17179869184|
| Stage F4 |183100000|3350074490880|130996502528|không đổi|không đổi|
| Composite bảy PREP |35100000|721554505728|21474836480|80|67108864|

Full preserved pipeline quote cũ41845,808CPU/846391006772readB/
27399290880outputB/3190GET/1229720614responseB cộng FULL3300CPU/64GiB/2GiB
thành **45145,808CPU/915110483508readB/29546774528outputB/3190GET/
1229720614responseB**. Đây là forecast giữ đủ allocation cũ, không phải số
đã tiêu hay proof cho source mới. Native/matching thực phải định giá lại;
không FIT thì STOP, không nâng cap tự động hoặc giảm margin để ép qua.

Trần ngày giữ8000CPU/64GiB-read/4GiB-output/3000GET/1GiB-response/4h-wall.
Registry đã quan sát23native/14matching/4CREATE/41containers. Tính ĐỦ hai
native, hai matching, một CREATE, hai finite market và ba natural modes:
projected25/16/5/51 ≤ ceilings27/22/10/62. Phải kiểm lại registry thật trước
activation/start; card không tạo thêm start nếu phiên khác đã dùng headroom.

## 4. Clock cố định, không tạo cửa sổ mới

PREP end **07:00VN26Nov =00:00UTC26Nov2026** và hard end
**14:05:08VN29Nov =07:05:08UTC29Nov2026** giữ nguyên. Không reset FIRST,
PREPARATION_FIRST, T0 hay deadline; không lấy giờ duyệt làm T0 mới.

Correction có7920s wall upper, gồm slot/memory wait, và phải hoàn tất trong
cutoff trên. Để không bỏ chi phí điều phối, bootstrap dùng upper bảo thủ
**19130s = toàn11210s PREP card UTC +7920s corrective**; kiểm cửa sổ còn lại
trước activation, rồi COMPLETE calendar/lifetime trước Work thật. Không
activation sau **18:41:10UTC25Nov (01:41:10VN26Nov)** theo upper bảo thủ này.
Đây là latest admission, không phải yêu cầu chờ đến giờ đó hay hứa hoàn tất.

Khi job nền chạy: nhả slot nếu không cần giữ lease; sleep/check metadata
định kỳ, không busy-poll. Không hứa F4 xong trong một giờ: ba quan sát tự
nhiên vẫn bắt buộc theo calendar, không đổi chúng thành quan sát ép chạy.

## 5. Dừng và bàn giao

Dừng, giữ toàn bộ evidence/checkpoint khi bất kỳ source/hash/pin/profile/
health/precision/coverage/ACL/CAS/clock/ledger/whole-pipeline gate fail,
vượt resource cap hoặc không còn FIT trước cutoff. Không retry container,
matching, renewal hoặc market; không dùng generic auto-approval để nới cap.
Không cập nhật manifest pin ngoài handoff đã quy định.

Manifest giữ
`f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52`.
F4 CHƯA hoàn tất; updater mới chưa commissioning. Runtime cũ và dữ liệu
không đổi trong lúc chuẩn bị card. Sau khi duyệt, sửa lỗi source/fixture
trước freeze được tự thực hiện trong source upper; fail sau start phải STOP.

Câu duyệt cho toàn bộ gói và các chuyển bước có điều kiện:
**`Duyệt F4 UTC-CACHE REQUALIFICATION đúng card`**.
