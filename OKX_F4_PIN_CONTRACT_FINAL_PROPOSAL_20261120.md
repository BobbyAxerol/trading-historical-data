# F4 PIN-CONTRACT FINAL — đề xuất sửa và chốt pipeline còn lại

**CHƯA ĐƯỢC DUYỆT THỰC THI.** Bobby cho phép chuẩn bị gói này; yêu cầu hoàn
tất trong một giờ không tự cấp thêm quota/start hoặc cho phép bỏ gate.
Chỉ đọc metadata để tính bên dưới; chưa sửa source, ledger, pin, manifest,
timer hay môi trường. Gói cũ đã kết thúc, không được chạy lại gói đó.

## 1. Mốc một giờ và điều có thể cam kết

Mốc kiểm tra: **20/11/2026 06:44:34 UTC = 13:44:34 Việt Nam**.
Mốc một giờ: **20/11/2026 07:44:34 UTC = 14:44:34 Việt Nam**.

Đề xuất dùng mốc này làm **hard end PREP**, gồm sửa contract, regression,
qualification, FIT hoặc báo cáo STOP và closeout. Không khởi tính lại từ lúc
duyệt, không chờ slot quá hạn, không hứa PASS khi còn lỗi. Sau giờ này không
được thêm correction/native/measurement; mọi child phải dừng/đóng sổ an toàn.
Chỉ khởi chạy bước khi toàn bộ giới hạn của bước và closeout còn fit.

**Không thể cam kết toàn bộ F4 hoàn tất trong một giờ với các gate hiện tại.**
`n2_services.timer()` giữ `Persistent=false`, archive chạy03:00 UTC/10:00 VN;
lượt thật kế tiếp là **21/11/2026 10:00 VN**, rồi mới có thể chốt quan sát đủ
ba mode. Không đổi lịch, gọi tay giả scheduled, hoặc gọi descriptor là PASS.
Hai-cycle canary/scheduled, kiểm ba môi trường và publication cũng chưa chạy.

Giữ deadline pipeline đã duyệt **22/11/2026 03:00 UTC =10:00 VN**, whole-F
22/11/2026 09:50:38 UTC. PREP end cũ không được kéo dài; gói này thay bằng
PREP end sớm hơn nêu trên. Tự chuyển các bước sau PREP khi đủ gate, không
cần xin lại từng bước bên trong. Không bảo đảm kết quả bất chấp lỗi/slot/API.

## 2. Blocker chính xác và phạm vi sửa

Source hiện tại4e87208. Source qualification694b017; ZIP59c6593e61f23301068fb843978e8b8b725eb609fdb2a6682b9f701cf1820ed1.
Native48/49 đều1000/1000 PASS; matching finite/ongoing đều PASS; CREATE-only
PASS. Lượt cũ STOP trước admission: `F4_FIT_EXACT_PINS`.

`f4_production18_costs.build` thêm `matching_full_density_sha256`, nhưng
`f_finish_f4_whole_fit._pins` chỉ nhận chính xác năm pin legacy. Đây là lỗi
composition của mình, không phải data corruption, OOM hay lỗi API. Không
được bỏ pin thứ sáu, cho phép extra tùy ý hoặc gán PASS cũ sang ZIP mới.

Sửa tối thiểu, giữ kiến trúc hiện tại:

1. Pure FIT nhận đúng hai contract đóng: năm pin legacy hoặc chính sáu pin
   FULL, kiểm digest/type của từng pin; thiếu/thừa/sai tên/sai kiểu phải fail.
   Legacy vẫn giữ semantics và test cũ. Pure FIT vẫn không tự xác thực IO.
2. Host FULL bắt buộc sáu pin và xác thực matching pair cho đúng ZIP/context/
   manifest/inventory/profile. Áp dụng ở cả `control.prepare` và runtime
   re-FIT trước admission/CAS; không để FULL rơi về contract năm pin.
3. Regression kiểm actual builder→FIT→persisted strict-JSON→`require_fit`
   và runtime re-FIT; giữ đủ14 term, fixed2x margin, scope/OLD fences và
   test mutation của matching pin. Dùng bytes receipt đã giữ làm fixture,
   không gọi fixture là actual commissioning hay admission.
4. Giữ nguyên collector/union/native SDK/schema/consumer endpoint, stage7
   token chưa dùng, allowlist publication, root/mount/user/alert gates.
   Chỉ bổ sung bookkeeping chính xác cho authority mới trong ledger cũ;
   không tạo workflow khác, stage8 hay cơ chế bypass/refund/reset.

## 3. Qualification mới và một correction dự phòng

Sau source commit, riêng một config/hash-card commit trước mỗi lần freeze.
Giữ toàn bộ1000 execution-ID multiset, thêm regression mới, không giảm suite.

- Pair chính **50/2GiB →51/1GiB**, cùng ZIP; một matching pair mới cho ZIP đó.
- Nếu lỗi kỹ thuật trước market: cho phép đúng **một correction** trong cùng
  phạm vi/quota/deadline, pair **52/2GiB →53/1GiB** và một matching pair mới.
  Giữ đầy đủ lỗi/receipts/chi phí pair trước. Không có pair thứ ba.
- Tối đa **4 native starts +4 matching starts**; không lặp ID, không relabel
  receipt48/49, không tái dùng matching cũ làm bằng chứng cho source mới.
- Một CREATE/inspect/**NO START** cho source thắng; không chạy payload ở bước
  này. Existing image only, không build/pull hoặc sửa Docker toàn host.

Native giữ1CPU/offline/RO/swap0/PIDs128/capdrop/NNP, CPU255s/wall600s/read2GiB;
parent60CPU/8MiB output. Matching finite1CPU/2GiB, ongoing1CPU/1GiB; mỗi lượt
300CPU/1800wall/read12GiB/durable384MiB/scratch1GiB, parent30CPU/8MiB output.
CREATE-only10CPU/60wall/32MiBread/2MiBout. Mọi clock còn bị giới hạn bởi
hard PREP end; không khởi chạy nếu không còn đủ thời gian đóng sổ.

Actual previous durations: native khoảng72s mỗi lượt, matching101s và121s;
đây là quan sát, không phải bảo đảm thời gian hoặc quyền giảm các cap.

## 4. Một ngân sách bao trọn phần còn lại

**PREP bổ sung tối đa3.500 CPU-s/64GiB logical read/2GiB retained output**,
peak scratch chung4GiB. Bao gồm cả planning, source/tests/freeze, cả pair dự
phòng, Docker parent, accounting/report/closeout. CPU upper4×315+4×330+10+
650=3.240s; giữ260s dự phòng trong3.500, không cộng ngoài. Read4×2+4×12+8=64GiB.
Output4×392MiB matching +4×8MiB native +2MiB CREATE +446MiB khác=2GiB.

Old FULL PREP3.500/64GiB/2GiB và receipt PREP1.600/32GiB/1GiB đã FAILED với
FULL debit; giữ nguyên **5.100 CPU/96GiBread/3GiBout**. Không dùng chi phí
quan sát nhỏ hơn để hoàn tiền. Gói này có PREP riêng, không đóng sổ cũ lần nữa.

Giữ maximum pipeline chưa chạy của FULL: **8.500 CPU/144GiBread/7GiBout**,
không tạo pool market mới. Vì vậy từ snapshot hiện tại, trần phần còn lại là
**12.000 CPU/208GiBread/9GiBout**, bao gồm cả PREP mới và toàn bộ pipeline.

ENTIRE original FULL + receipt + gói này: **17.100 CPU/304GiBread/12GiBout**,
trong đó PREP cộng dồn8.600CPU/160GiBread/5GiBout đã tính cả hai PREP cũ.
Đây là maximum có điều kiện, không phải tài nguyên đã tiêu hoặc một hold
mới17.100CPU chồng lên các khoản đã hạch toán.

| Trần authority | Hiện tại | Đề xuất |
| --- | ---: | ---: |
| Finite logical read |2.433GiB|**2.497GiB =2.681.133.334.528B**|
| Whole-F CPU |316.000s|**320.000s**|
| Whole-F logical read |6.673.305.436.160B|**6.742.024.912.896B (+64GiB)**|
| COMPLETE inclusive CPU/read/output |70.800s/1.152GiB/50GiB|**74.300s/1.216GiB/52GiB**|
| Finite CPU/output/GET/response |180.000s/160GiB/4.000/16GiB|giữ nguyên|
| F4 stage CPU/read/output |88.000s/1.408GiB/66GiB|giữ nguyên|
| Whole-F output/GET/response |304.942.678.016B/4.500/16GiB|giữ nguyên|

Snapshot read-only20/11: finite/shared pending0, stage7 chưa có financial row
hay folder; không có live F4 container, updater chưa cài. Canonical giữ exact
bed43ab1eec7f7297093e529ba833823f86946a0f702cdb7141f745b382add5e.

| Ledger | Đã charged CPU-s/readB/outputB | Sau maximum phần còn lại |
| --- | --- | --- |
| Finite |150.047,961 /2.457.047.628.076 /118.549.905.408|162.047,961 /2.680.385.927.468 /128.213.581.824|
| F4 |75.602,406 /1.249.524.283.692 /59.101.937.664|87.602,406 /1.472.862.583.084 /68.765.614.080|
| Whole-F |307.359,067 /6.508.543.965.484 /264.567.259.136|319.359,067 /6.731.882.264.876 /274.230.935.552|

Sau maximum còn whole CPU640,933s, read10.142.648.020B; finite read còn
747.407.060B. Headroom hẹp nên phải kiểm lại từ ledger thật trước mọi
activation/admission; thiếu/unknown thì STOP, không mượn quota phase khác.

## 5. Đã tính cả pipeline, không chỉ thêm test

Forecast read-only từ đúng receipt ZIP59c6593e…; authenticated native/OLD
proof6.386.857B, cost-observation SHA
b6287133aa6ef75809e35d53f8f36ac769c19d565168d884926ed66112748519.
Không gọi lại `prepare`, không tạo FIT PASS/admission, không quét lại payload.

| Đường đã nhân fixed2x margin | CPU-s | Logical readB | OutputB | GET |
| --- | ---: | ---: | ---: | ---: |
| Finite canary +scheduled đủ14 term |3.676,166|67.969.526.984|3.412.066.304|2.700|
| Installed venue transaction |1.601,782|39.620.611.494|1.681.915.904|246|
| Installed ETH REST transaction |1.639,290|33.631.757.206|1.681.915.904|164|
| Archive guarded-idle transaction |140|2.214.592.512|37.748.736|0|
| Finalization |240|2.147.483.648|134.217.728|0|
| Tổng chưa gồm PREP mới |**7.297,238**|**145.583.971.844**|**6.947.864.576**|**3.110**|

Forecast response1.162.611.750B, summed scratch bound3.841.982.464B<4GiB,
aggregate service wall26.525,646s (~7h22), chưa gồm chờ calendar/slot.
Đây là conservative bound, không phải elapsed đã chạy hay ETA7h22.
Nằm trong original remaining maximum8.500CPU/144GiBread/7GiBout.
Thêm maximum PREP mới vẫn fit maximum12.000/208GiB/9GiB bên trên.
Source mới phải tính lại toàn bộ14 term/modes và FIT; không dùng forecast
source cũ làm qualification source mới hoặc ép số cho fit.

Shared day hiện charged0/pending0, acknowledged historical stop giữ nguyên.
Giữ commissioning day4000GET/2GiB response/16000CPU/256GiBread/16GiBout/
57600wall, spacing/backoff/reservations cũ; không thêm/reset network pool.
Giữ ordinary day sau commissioning3000GET/1GiB/8000CPU/64GiBread/4GiBout/
14400wall, giữ spent. Shared/finite/whole là các trần đồng thời, không cộng
chúng thành nhiều ngân sách độc lập.

## 6. Tự chuyển có điều kiện và điều kiện dừng

Quiescence +append exact authority trong ledger cũ → source/regression →
native/matching/CREATE → exact six-pin builder/FIT +full price/calendar/day/
resource/source/user/root FIT → một stage7 canary → genuine scheduled
successor sau ít nhất600s → ba existing environments/ACL/CAS → actual
mount/root/Discord → đúng sáu descriptors → quan sát timer thật đủ ba mode →
settlement/ordinary restoration/report. Không install quá muộn để còn quan
sát archive và closeout trước deadline; calendar phải chừa thời gian thật.

Giữ profiles finite1CPU/2GiB; venue/REST1CPU/1GiB; archive2CPU/2GiB;
controller0,25CPU/512MiB/swap0. Aggregate3CPU/8GiB, Bobby dùng normal
`primus-build` slot; busy75 chờ, không bypass/kill phiên khác. Khi chờ chỉ
sleep/check metadata định kỳ, không giữ build slot và không busy-poll.
Giữ mount guard,105GiB free/100k inodes, growth32GiB, peak scratch4GiB,
active305GiB volume reserve. Logical read cap không phải cấp thêm disk vật lý.

New root chỉ khi đã duyệt: `f4-pin-contract-final-20261120-v1`; giữ stage7
identity/token cũ. Tất cả root/receipts/holds/costs/stops cũ giữ bất biến.
Giữ read pin bed43ab1… và metadata-only two-leaf exception cũ; drift khác
STOP. Giữ source/config commits riêng. Không image build/pull, env/wheel/
venv/kernel install, A1 retry/publication, F5/ETH2025, BTC/pre2025, quarantine
clearing, QuantBT/Portal, raw/payload/image deletion hoặc Git push/merge.

Sau một correction trước market vẫn FAIL, hoặc market/source/quality/CAS/
pin/OOM/quota/deadline/accounting fault: STOP, bảo toàn data/checkpoint,
conservative closeout, báo rõ phần chưa xong. **Không market retry**, không
stage8, không tuyên bố updater commissioned chỉ vì test/descriptor đã PASS.

## 7. Xác nhận thực thi đề xuất

> Duyệt F4 PIN-CONTRACT FINAL đúng card: thêm PREP3.500CPU/64GiBread/2GiBout;
> whole CPU320.000, whole read6.742.024.912.896B, finite read2.497GiB,
> COMPLETE74.300CPU/1.216GiB/52GiB; giữ mọi chi phí cũ và các trần còn lại;
> tối đa hai native/matching pair50→51 và52→53, một CREATE-only, không retry
> market; PREP hard end14:44:34 ngày20/11 VN, pipeline end10:00 ngày22/11 VN.
> Tự chuyển toàn pipeline khi PASS; hiểu rằng gate timer thật khiến toàn bộ
> F4 không thể được cam kết hoàn tất trong một giờ.
