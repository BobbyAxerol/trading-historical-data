# F4 SOURCE-GAP RECOVERY — một gói cho phần pipeline còn lại

**PROPOSED — chưa được duyệt chạy.** Bobby trả lời “ok tiếp nhé” cho việc
lập gói phục hồi theo hướng tách gap cũ khỏi incremental mới. Câu này không
cấp thêm market start, quota, deadline, quyền đổi manifest hay bật updater.
Lượt này chỉ đọc source/metadata, đối soát số và viết card; không sửa worker.

## 1. Mục tiêu và liên kết kế hoạch

Hoàn tất commissioning F4 cho các scope OKX đã được phát hành, không bắt
incremental mới phải lấp xong một khoảng lịch sử mà nguồn hiện trả rỗng.
Không đổi mục tiêu thành “đủ toàn bộ lịch sử”. H09/F5/ETH2025 vẫn chưa mở.

Thứ tự tự chuyển sau **một lần duyệt toàn card**: probe nguồn hữu hạn →
sửa/qualification → FIT đủ pipeline → một recovery canary và một scheduled
successor → reader/quyền/publication → commissioning timer thật → closeout.
Không xin lại từng bước nằm trong card khi đủ gate; failure phải dừng.

Bám [plan F4](implementation_plan.md), [runbook](PRIMUS_NEW_VPS_CLEAN_REBUILD_AND_PACKAGE_RUNBOOK.md),
[guide OKX, đặc biệt coverage theo accepted interval và H10](QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI%281%29.md),
và [kết quả lượt vừa đóng](OKX_F4_PIN_CONTRACT_FINAL_EXECUTION_20261120.md#actual-source-failure-and-conservative-closeout--20-november-2118-vn).
Đây là recovery của F4, không thêm một phase dữ liệu mới hay phục hồi A1.

## 2. Baseline đã kiểm thực và giữ bất biến

Kiểm tra chỉ đọc tối20/11/2026 VN: không live F4 container; hai host unit
failed/MainPID0/restart0. Finite/shared pending đều0. Manifest vẫn chính xác
`bed43ab1eec7f7297093e529ba833823f86946a0f702cdb7141f745b382add5e`.

Stage7 vẫn FAILED, không đổi tên thành PASS, reset token hoặc start lại.
Closeout SHA `911036735cc75c5d2e31e6e7199914f40785119a00a218aba6957d64245c2003`.
Source cũ `19eb883fc55da85fee393351af213f0f949ee7567cdc4242ee19e0e3ab143f16`;
hai native1011/1011, density và FIT cũ PASS chỉ có giá trị cho source đó.
Giữ nguyên mọi raw/Parquet/index/partial/checkpoint/receipt/chi phí trước đây.

Lỗi thật: bốn native metrics BNB 5m trả HTTP200/code0/data rỗng trong cửa sổ
13/11; source journal giữ SOURCE_EMPTY_UNRESOLVED. Không suy ra EOF hay BNB
không được hỗ trợ. Writer hiện chỉ nối cạnh frontier, nên đổi mỗi ngày bắt
đầu sẽ sai contract overlap/index. Cần một bootstrap khoảng riêng có kiểm chứng.

## 3. Chính sách gap cần duyệt rõ

Cho phép **incremental vận hành với gap lịch sử được công bố**, không cho
phép coi gap là dữ liệu đạt chuẩn. Đây là thay đổi chính sách vận hành so với
transaction liền mạch trước, không phải quyền bỏ kiểm định của từng khoảng.

- Giữ các accepted interval và frontier liên tục cũ. Không dùng MAX(time)
  để tuyên bố coverage liên tục từ đầu lịch sử tới hiện tại.
- Với metrics core5 BTC/ETH/SOL/BNB/DOGE và đủ bốn feature native hiện có,
  ưu tiên nối liên tục nếu nguồn chứng minh được. Nếu không, cho phép một
  khoảng bootstrap mới ở **sáu giờ 5m đã đóng gần thời điểm capture**, tối đa
  72 bucket/instrument/feature; closed-bar lag ít nhất hai phút. Kế hoạch cụ
  thể phải freeze trước GET, không chọn lại khoảng đẹp sau khi thấy kết quả.
  Probe xác định watermark native chung trước khi freeze; end không vượt
  watermark đó hoặc eligible local đã trừ lag. Watermark cũ quá30phút hay
  không có chứng cứ mới thì STOP, không dùng clock local để giả source đã
  xuất bản đủ bucket. Revalidate freshness khi bắt đầu market sau thời gian chờ.
- Khoảng mới phải đủ grid, schema/precision/units/provenance và cả bốn
  feature; không bỏ BNB, không dùng population Binance, không đổi 5m→1H,
  không fill/ffill/interpolate/ghi zero hay dùng một feature thay feature khác.
- Gap giữa hai khoảng giữ trạng thái SOURCE_UNRESOLVED, bằng chứng và biên
  [start,end) cụ thể. Không gắn nhãn “hết retention vĩnh viễn” khi chưa chứng
  minh. Nếu source hồi phục, repair là một task có quota riêng, không lặp vô hạn.
- Canary thứ hai phải đối chiếu overlap thật với khoảng mới đã kiểm định.
  Bootstrap không giả một overlap với khoảng cũ cách xa vài ngày.
  Tối đa một bootstrap mới cho mỗi core5 instrument trong gói; không tự tạo
  thêm các đảo dữ liệu liên tiếp mỗi khi gặp missing bucket hoặc restart.
- Chỉ chứng nhận từng khoảng hoàn chỉnh. Operations cuối có thể là
  COMMISSIONED_INCREMENTAL_WITH_DOCUMENTED_HISTORICAL_GAPS; lịch sử vẫn
  source_history_complete=false và có cảnh báo. Không báo global data PASS.

OHLCV/daily/RFQ/Nitro/core reference vẫn dùng contract/cadence riêng đang có;
không áp quy tắc dense-grid metrics cho event thưa, và không thay đổi quy tắc
replay orderbook/ATM/held-leg để né lỗi source.

## 4. Probe để xác minh nguồn, không mặc định retention

Tối đa64 public GET OKX, gồm tối đa40 phép đối chứng cùng feature/instrument
ở khoảng mới và khoảng cũ, tối đa20 kiểm begin/end/boundary theo tài liệu,
còn4 dự phòng cho transport/backoff đã tính vào tổng. Chỉ bốn endpoint
Rubik contract metrics đã dùng, năm USDT perpetual core5; không private API.
Giữ≤1GET/s, wire fsync/hash, dual ledger và Retry-After. HTTP attempt thất
bại/UNKNOWN vẫn tính; không có retry worker để làm mới64GET.
Probe phải có source/config commit, fixture scoped PASS và normal-slot
admission trước GET; không chạy một client nháp chỉ vì đây là bước chẩn đoán.

Tối đa15phút/300CPU-s/2GiB read/128MiB output/32MiB response,
1CPU/1GiB/swap0. Đây là phần trong ngân sách§8, không pool cộng ngoài.
Probe hỗ trợ source proof, không phải coverage acceptance hay CAS.

[OKX chính thức](https://www.okx.com/docs-v5/en/#trading-statistics-rest-api-get-contract-open-interest-history)
ghi giới hạn1.440 entry, có tham số phân trang và ngày lịch sử bắt đầu.
Vì thế không hard-code “5ngày retention” chỉ từ1440×5m hoặc một response
rỗng. Lưu nguyên request/response/observed_at; phân biệt query sai, phạm vi
không khả dụng và availability chưa rõ. Không có nguồn mới đạt chứng cứ thì
dừng trước market commissioning, không tự giảm universe/feature.

## 5. Thiết kế tái sử dụng, endpoint và phạm vi file

Sửa ở nhánh hiện tại, không workflow song song ngoài authority. Reuse native
Request/parser/journal, dual wire/ledger, bounded Arrow/Parquet writer,
TailIndex/coverage table, immutable snapshot, user checks và atomic CAS.

Thay đổi cần có: planner tách historical repair khỏi recent bootstrap;
bootstrap writer kiểm source độc lập và append accepted interval không
chồng lấn; overlap/revision áp dụng thật từ lần tiếp theo; per-series gap
catalogue/heartbeat/alert. Clone metadata index, không copy/rewrite kho market.
Reuse pause registry; economic revision/corruption vẫn là hard stop.

Phạm vi dự kiến: `tools/okx_overnight/f_finish_f4_{venue,stage,venue_group,
venue_candidate,index,public,cycle,pauses}.py`, host controller/cost/authority
đang có, regression tương ứng và docs. Có thể thêm helper nhỏ cho primitive
chưa có; không tạo một collector/framework thay thế. Source và config/card
commit riêng trước freeze. Không sửa các dirty edits không thuộc gói.

Giữ import, tên class, schema, decimal, units, native symbol, .load(),
.load_resampled(), .page()/iter_batches() và snapshot-bound cursor. Reader
venue hiện đã trả coverage.intervals, continuous_between_intervals=false,
source_history_complete/source_disposition. Kiểm điều này bằng đúng wheel
đang cài trong ba môi trường trước publication; không chỉ test source tree.

Không giả rằng page/load V1 đang mặc định từ chối query băng qua gap: hiện
nó trả những row thực có, coverage/quality là contract để consumer kiểm.
Guide phải đưa ví dụ kiểm coverage rồi chọn một accepted interval trước
backtest cần liên tục; không concatenate hai khoảng và coi là tape liền.
Không làm yếu fail-cross-gap của book replay. Không đổi default/signature
reader V1 hoặc cài wheel/env trong gói này. Nếu reader đang cài không biểu
diễn chính xác hai khoảng/gap/quality, dừng publication, không âm thầm đổi API.

## 6. Qualification, start count và gate chuyển bước

Các receipt/hash cũ giữ nguyên. Source mới cần:

1. Fixture/source tests cho old contiguous path và disjoint bootstrap; chứng
   minh old rows/index không mất/đổi, gap không được lấp bằng metadata;
   empty/new missing feature/revision không PASS; cursor/query/expiry/grid/
   Decimal/units/old-reader coverage/rollback pointer và all14-term price.
2. Full native cùng source: pair54/2GiB→55/1GiB, giữ đủ1011 execution-ID cũ
   và thêm regression mới. Một correction **trước market** nếu cần dùng
   pair56/2GiB→57/1GiB. Tối đa4 native và4 matching starts, không lượt thứ ba.
   Các cap mỗi lượt giữ như card PIN cũ; tổng prep§8 là trần đồng thời.
3. Mỗi pair thắng cần matching finite/ongoing trên mật độ OLD thật, source
   pin mới. Không gọi test fixture là full-density receipt. Một CREATE/inspect
   NO START cho source thắng. Không build/pull image.
4. Authenticate đúng sáu pin/all14 term/fixed2x; tính lại cả finite cycles,
   ba installed modes, old costs, day/calendar/CPU/read/output/scratch/floors.
   Reference price cũ§9 không phải FIT/admission cho source mới.
5. Đúng một recovery market generation: một canary transaction và một
   scheduled successor thật, cách ít nhất600s, mỗi stage tối đa một start.
   Giữ tất cả gate writer terminal/noOOM/restart0/source/reader/user/CAS
   hiện có ở mỗi transaction. Không hotpatch sau market, không retry start.
6. PASS mới install đúng sáu descriptors qua root/mount guard hiện có; kiểm
   Bobby/Thanhvuong và cả ba môi trường, Discord thật, CAS pre/post probes,
   rồi quan sát timer thật đủ venue/eth-rest/eth-archive. Archive guarded-idle
   giữ A1 BLOCKED; không tải archive hay gọi tay giả scheduled.
   Commissioning chỉ một invocation/mode, không retry sau fault. Sau đủ
   acceptance/settlement, cho phép giữ updater định kỳ theo steady-day caps
   hiện có; không tự mở historical repair, tạo thêm bootstrap hay backfill dài.

New runtime root chỉ sau approval: dưới control F hiện có,
`f4-source-gap-recovery-20261120-v1`. Original finite/shared DB và binding vẫn
giữ; chỉ append authority và token generation **mới được card này cấp**.
Không reuse stage7, correction52/53 hay quyền market cũ đã tiêu. Ngân sách
ngày/whole vẫn hạch toán cùng hệ, không mở DB khác để có quota mới.

## 7. Đồng hồ cố định và điều phối

PREP/probe/qualification hard end đề xuất **21/11/2026 10:00 VN /
03:00UTC, epoch1795230000**. Không chạy chuẩn bị quá hạn hay khởi tính lại.
Mọi planning/source/test/freeze trước activation phải tính vào PREP mới,
không lấy PREP3500 đã settled làm lượt chi mới.

Pipeline hard end đề xuất **22/11/2026 14:00 VN /07:00UTC,
epoch1795330800**: cần duyệt gia hạn riêng4giờ so với03:00UTC cũ. Whole-F
hard end22/11/2026 09:50:38UTC vẫn nguyên. Deadline không phải ETA bảo đảm.

Archive giữ03:00UTC/10:00VN, Persistent=false; lần22/11 phải còn cửa sổ thật
để quan sát và closeout trước14:00VN. FIT phải chốt latest safe installation
và full calendar slack; quá cutoff thì STOP, không gọi tay/bỏ observation.

Normal Bobby primus-build, aggregate3CPU/8GiB; controller≤0,25CPU/512MiB,
finite1CPU/2GiB, venue/REST1CPU/1GiB, archive2CPU/2GiB, swap0/PIDs128. Busy75
thì chờ ngoài slot trong deadline; không kill phiên khác hoặc exception slot.
Khi chờ worker/calendar chỉ sleep/check metadata30–60giây, không giữ slot.

Giữ commissioning-day4000GET/2GiB response/16000CPU-s/256GiBread/16GiBout/
57600wall-s, steady-day3000GET/1GiB/8000CPU/64GiBread/4GiBout/14400wall-s.
Không reset chi phí qua ngày hoặc chuyển GET sang ngày giả. Day packing phải
tính CPU/read/output của host+worker và pending, không chỉ network/CPU.

Một packing bảo thủ khả thi về cap (chưa admission): market hai cycle tối
đa192GiBread +probe2GiB +venue56GiB =250GiB trong một UTC day sạch; eth-rest
96GiB và archive/finalization8GiB ở ngày kế. Nếu shared day đã có chi phí,
controller phải chờ ngày tự nhiên hoặc STOP khi không còn calendar fit.
Được chạy sớm hơn khi fresh full packing chứng minh fit, không bắt buộc chờ.

## 8. Một ngân sách mới bao trọn pipeline

**NEW maximum24.000CPU-s /512GiB logical read+decode /16GiB retained output /
4GiB peak scratch /3.200GET /2GiB response.** Các con số là trần điều kiện,
không phải actual usage, ETA hay quyền lấy hết quota ngày. Bao gồm cả
planning/source/controller/test/native/probe/hash/SDK/user/CAS/install/alert/
timer observation và closeout. Không cộng thêm parent hoặc bookkeeping sau.

| Chặng | CPU-s tối đa | Read GiB | Output GiB | GET | Wall execution cap |
| --- | ---: | ---: | ---: | ---: | --- |
| Probe nguồn§4 |300|2|0,125|64|15phút|
| PREP/source/test/qualification/FIT |7.000|128|2|0|đến hard end PREP|
| Recovery canary +scheduled transaction |8.000|192|6|2.700|5giờ cộng dồn|
| Installed modes +settlement/report |6.000|160|6|410|5giờ cộng dồn|
| Dự phòng trong cùng card, không thêm start |2.700|30|1,875|26|không qua hard end|
| **Tổng** |**24.000**|**512**|**16**|**3.200**|fixed pipeline end|

Response allocation: probe≤32MiB, finite≤1GiB, installed≤512MiB; còn≤480MiB
chung trong2GiB cho overhead/attempt hữu hạn, không nhân theo từng source.
Installed read phân bổ venue≤56GiB, eth-rest≤96GiB, archive≤4GiB và final≤4GiB
trong160GiB; CPU/read execution thật vẫn phải fit worker/transaction profiles.
Không dùng dự phòng để vượt một profile/day/cap chặng hoặc tạo lượt retry.

## 9. Trần cộng dồn, không hoàn tiền chi phí lỗi

Baseline finite vừa đọc lại khớp closeout:160.821,323CPU-s /
2.671.351.076.656readB /127.645.253.632outB /11GET /191.668responseB.
F4 stage86.375,768CPU-s /1.463.827.732.272readB /68.197.285.888outB.
Whole-F318.132,429CPU-s /6.722.847.414.064readB /273.662.607.360outB.
Whole tính theo authority gốc +delta finite, không cộng chồng hai ledger.

| Trần cần đổi sau approval | Hiện tại | Đề xuất |
| --- | ---: | ---: |
| Finite CPU-s |180.000|186.000|
| Finite read GiB |2.497|3.009|
| F4 stage CPU-s/readGiB/outputGiB |88.000 /1.408 /66|112.000 /1.920 /82|
| Whole-F CPU-s |320.000|344.000|
| Whole-F read B |6.742.024.912.896|7.291.780.726.784|
| COMPLETE inclusive CPU-s/readGiB/outputGiB |74.300 /1.216 /52|98.300 /1.728 /68|

Giữ finite output160GiB/4000GET/16GiB response; whole output304.942.678.016B/
4500GET/16GiB response. NEW3.200GET là phần trong headroom này, không cộng
vào trần4500. Giữ mọi debit/FAILED/UNKNOWN cũ; không lấy actual CPU nhỏ của
lượt lỗi để refund full conservative closeout hoặc chạy lại cùng token.

Sau maximum NEW, đã kiểm số nguyên chỉ đọc:

| Ledger | CPU-s | Read B | Output B |
| --- | ---: | ---: | ---: |
| Finite |184.821,323|3.221.106.890.544|144.825.122.816|
| F4 |110.375,768|2.013.583.546.160|85.377.155.072|
| Whole-F |342.132,429|7.272.603.227.952|290.842.476.544|

Cả ba fit các **trần đề xuất**, không fit trần hiện hành. Financial FIT này
không phải quyền chạy. Các14term cũ và mode bounds đã giữ chỉ là reference
để không quên chi phí; source thay đổi phải đo/price và chứng minh lại.

## 10. Storage/query, quyền và tiêu chí acceptance

Chỉ metadata index +delta Parquet numeric/Zstd trong layout hiện tại;
không duplicate full chain, không load toàn lịch sử vào RAM hoặc gom toàn
tháng để sort. Dùng index-pruned Arrow batches, cursor theo snapshot và
DuckDB bounded/profile cũ. Gap catalogue và certificate cũng có cap/hash.

Giữ volume free reserve305GiB, local free105GiB/inode100k, growth32GiB
cộng dồn từ baseline cũ và scratch4GiB; output card16GiB không được nhân
thành nhiều bản vật lý. Đo alloc thật, dedupe hardlink khi tính incremental,
không diễn giải logical-read512GiB thành nhu cầu thêm512GiB disk.
Snapshot tối20/11: volume còn1.083.223.015.424B; root còn164.170.182.656B.

PASS cần: cả20 recent metrics native streams đủ grid +join đúng; old shards
và accepted intervals nguyên; new interval không overlap; gap còn explicit;
snapshot/part/provenance/hash/readback; exact overlap/revision ở cycle sau;
reader cursor/chunk/quality/coverage trên ba môi trường, quyền Bobby và
Thanhvuong; actual noOOM/restart0; atomic CAS không external pin drift;
Discord/heartbeat/gap alert thật; timer thật ba mode; accounting settled và
ordinary caps được restore đúng, không tuyên bố F4 xong bằng unit-active.

## 11. Điều kiện dừng và những việc không được làm

Không đủ chứng cứ source mới, missing native feature, schema/precision/
revision/source-join/hash/reader/ACL/CAS/resource/accounting/deadline failure
thì STOP có bằng chứng, conservatively settle, không market retry. Historical
SOURCE_UNRESOLVED đã ghi nhận được giữ làm gap, không biến thành data PASS.
Đối với EMPTY bất ngờ trong một recent interval bắt buộc, không công bố
interval đó và không coi commissioning trọn scope là PASS.

Không image build/pull/prune, raw/Parquet/partial/evidence deletion, venv/
wheel/kernel/dependency install, shell/SSH/host-wide/other-project change,
push/merge, auto latest-repin, old-cost reset, A1 retry/publication, ETH2025/
BTC/pre2025 book hay quarantine clearing. CAS chỉ đúng allowlist hiện có
với candidate đã PASS và các pointer kế tiếp do chính transaction ghi nhận.

## 12. Câu duyệt một lần và handoff

Đề xuất Bobby xác nhận **“Duyệt toàn bộ F4 SOURCE-GAP RECOVERY đúng card”**.
Khi đó tự thực hiện đầy đủ§1–11 trong quota/deadline/start và dừng đúng lỗi,
không xin lại từng source fix nhỏ trước market trong cặp correction đã tính.
Approval gồm rõ chính sách interval-gap§3 và các trần/clock mới§7–9;
không diễn giải “ok tiếp” lập card thành đã duyệt các mục này.

Handoff cuối phải nêu actual stage/data/consumer/operations riêng biệt,
rows/intervals/gaps còn lại, GET/CPU/read/output/disk measured và financial
debit phân biệt, hashes/commits/test results, timer/alert/user evidence,
cleanup disposition và next gate. Nếu STOP thì ghi rõ không commissioned,
giữ công sức cũ, không báo data đầy đủ hay hứa hoàn tất bất chấp nguồn.
