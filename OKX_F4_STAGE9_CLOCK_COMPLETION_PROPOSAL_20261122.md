# F4 STAGE9 CLOCK COMPLETION — proposal only

**CHƯA DUYỆT.** Tài liệu này không kích hoạt quota, context, reservation,
container, GET, publication hoặc updater. Đây là một successor PREP mới,
không phải retry/đổi nhãn lượt PIN-JOIN đã FAILED.

## 1. Bằng chứng và sửa source đã hoàn tất

Theo [execution record](OKX_F4_PIN_JOIN_EXECUTION_20261122.md), native90 có
1224executions:1222PASS/2errors, exit1/noOOM/restart0/PID0. Hai lỗi do fixture
dùng đồng hồ thật với FINISH cũ22Nov09:50:38UTC. Rà đường chạy thật còn thấy
consumer/worker/supervisor giữ clock cũ và host-cycle chỉ nhận stages1–3.
Không chỉ mock fixture để che lỗi đường thật.

Source31d96a6 đã sửa composition clock/path trong explicit stage9 context;
legacy policy, originalfirst, hardend và mọi native/lease/DB/CID/CAS gate
giữ nguyên. ActualUsers xác thực authority+pending worker trước khi chiếu
clock sang probe chỉ-đọc và kiểm lại ngay trước launch từng user. Các user
không được cấp quyền private state.83fixturePASS/0skip,0.888s, gồm12fixture
mới; đây KHÔNG phải qualification container hay commissioning.

Hai PREP cũ FAILED/full debit một lần:4500CPU/64GiB/2GiB và
2500CPU/48GiB/2GiB. Actual network cũ20GET/99464B; native90 không GET.
Giữ đủ7000CPU/112GiB/4GiB đã hạch toán, không refund/reset. Finite và shared
đều pending0; stage9 worker chưa reserve/start. Closeout PIN-JOIN SHA
fe688ba848894ea5bfca3d777e8bf1006339bd5b342cb90b9abb59c4c82c4f15.

## 2. Gói thực hiện một lần, có tối đa một correction trước market

1. Append authority/ledger witness successor mới; giữ toàn bộ old rows,
   stop/ACK, failed receipts, source/config ZIP và data. Không tự đổi pin.
2. Hoàn thiện source/controller thuộc gói này, test integration clock/path/
   lease/pin/cost, commit rồi freeze. Native92/93:2GiB→1GiB; hai matching
   finite→ongoing trên CÙNG ZIP mới. Không dùng qualification ZIP cũ.
3. Chỉ khi PREP gặp lỗi source fixture/import/path/typed-metadata/report/
   controller hoặc composition clock đã có trong phạm vi: được tối đa
   MỘT correction. Giữ kết quả cũ, commit/freeze candidate mới, dùng cặp
   native94/95 và cặp matching mới. Không chạy lại tên/CID/receipt cũ.
   Source đổi phải qualification lại đủ hai profile trên cùng ZIP; PASS
   của candidate cũ không được gán sang candidate mới.
4. Tối đa2CREATE-only mới/không start, mỗi candidate tối đa1; kiểm fresh
   actual CID/image/argv/mount/namespace/cgroup. Không build/pull image.
5. Chỉ sau qualification/CREATE và các phép nối producer→pin→validator đã
   PASS mới dùng tối đa một renewal20GET/16MiB nếu old freshness gate yêu
   cầu. Không cherrypick/retry/giảm age; giữ nguyên old20GET/99464B. Nếu sau
   correction proof không còn fresh và đã dùng renewal thì dừng, không gọi
   thêm hoặc tự repin.
6. Fresh14terms/fourOLDfreezes/2x/component/aggregate/shared-day/calendar
   FIT mới reserve unused stage9. Canary→scheduled cách ít nhất600s,
   full-original-union/source checks, ba môi trường, CAS/heartbeat và đúng
   một DiscordPOST. Hai market starts tối đa, KHÔNG market retry.
7. PASS mới install đúng6unit venue/eth-rest/eth-archive cũ; quan sát đủ
   3natural timer cycles, không ép timer. Chốt actual network/non-network
   qua API gốc, mọi pending0. Không tuyên bố xong chỉ dựa trên config.

Không auto-correct OOM/137, hash/data corruption, manifest drift bên ngoài,
mount/host health/floor, accounting mismatch/overrun, stop/ACK, deadline hoặc
lỗi market/provider. Gặp các gate này phải dừng sạch, giữ bằng chứng và
settle theo API gốc; không tăng quota/deadline trong lúc thực thi.

## 3. Ngân sách tổng thể — tăng rõ, không reset chi phí

Successor PREP mới tối đa **5000CPU-s/96GiBread/4GiBout**. Scratch nằm trong
output. Đây là trần bảo thủ cho cả hai candidate, không phải tài nguyên đã
tiêu hoặc5000CPU cho mỗi candidate. Planning UNKNOWN được tính trong trần,
không gán0. PREP được settle full một lần theo cách hạch toán hiện hành.

CPU upper:4nativeparent×315=1260;2finite-matching×630=1260;
2ongoing-matching×930=1860;2control×310=620; tổng5000s.
Read upper:8native+32finite+48ongoing+8control=96GiB.
Output4GiB giữ đủ source/log/receipt/scratch của cả hai candidate, không xoá
candidate thất bại để giấu dung lượng hoặc hạ chi phí.

| Trần cộng dồn | Card PIN-JOIN | Gói đề nghị |
| --- | --- | --- |
| Native actual starts |6, đã dùng5 |9; tối đa4mới; native91 chưa dùng bị đóng quyền |
| Matching actual starts |5, đã dùng3 |7; tối đa4mới |
| Actual container starts |16 |21:8retained+8offline+2market+3natural |
| CREATE-only, không start |2, đã dùng1 |3; tối đa2mới |
| Inclusive CPU từ ORIGINALfirst |18500s |23500s |
| Inclusive read/decode |304GiB |400GiB |
| Inclusive retained output |14GiB |18GiB |

Tăng đúng5000CPU/96GiB/4GiB. Sau hai PREP cũ7000CPU/112GiB/4GiB, remaining
grant mới là16500CPU/288GiB/14GiB,3180GET/2147384184responseB.
Không mượn quota N/A1/V06/F5 hay project khác. Các corresponding caps:

- Finite222000000CPU-ms/3797824831488readB/178241142784outB.
- F4148000000CPU-ms/2628519985152readB/109521666048outB.
- Whole-F380000000CPU-ms/7858716409856readB/324270030848outB.

Giữ3200GET/2GiB response inclusive từ ORIGINALfirst:20GET cũ + tối đa20GET
successorPREP + finite2700 + installed410 + contingency50. Không tăng GET,
không reset links; conditional successor20GET dùng phần contingency đã
chuyển trong card PIN-JOIN, không tạo thêm lượt renewal. ≤1GET/s/backoff,
dated shared caps và mộtDiscordPOST không đổi.

Giữ finite upper5000CPU/88GiB/3.5GiB/2700GET; installed upper4900CPU/
100GiB/6GiB/410GET; finalization240CPU/2GiB/128MiB. Tất cả phải reprice từ
đúng ZIP/profile matching mới trước admission; đây không phải cam kết PASS
hay cho phép nâng upper khi đo không FIT.

## 4. Clock, tài nguyên và forecast toàn pipeline

Originalfirst **22Nov07:17:31UTC** không đổi. Đề nghị nâng RIÊNG PREP hardend
từ22Nov14UTC/21VN thành **22Nov16UTC/23VN** để chứa cả correction pool.
Whole hardend vẫn **23Nov07UTC/14VN**, không nâng/reset.

Full maximum PREP wall envelope11760s (4×660native +2×1830finite +
2×2430ongoing +600control) phải còn FIT trước start đầu. Sau mọi actual
transition phải tính lại phần còn lại; không khởi chạy chặng cuối khi chỉ
chặng đầu vừa deadline. Candidate PASS sớm thì chuyển sớm, không chờ hết
PREP clock. Correction không tự kéo dài clock.

Read-only forecast dùng retained qualified price36b31257… (KHÔNG phải new
source qualification), giá toàn remaining pipeline gồm cả full5000CPU PREP:
14615844CPU-ms/295293015604readB/11242831872outB/3130GET/1179388966responseB.
FIT trong remaining16500CPU/288GiB/14GiB. Calendar pack bảo thủ bắt đầu
market SAU PREP16UTC, giữ scheduled≥600s và thứ tự venue→eth-rest→archive,
đã tính shared current-day original20GET cùng full renewal20GET bound:
forecast kết thúc **23Nov03:32UTC/10:32VN**, trước hardend14VN.
Đây là forecast/không admission, không hứa ETA. Fresh qualification, actual
leases và shared/calendar/headrooms có quyền dừng nếu điều kiện thay đổi.

Giữ1CPU2GiB/nativefinite,1CPU1GiB/lowerongoing,swap0/PIDs128,pinnedimage
3ebae593…; normal `primus-build` slot và aggregate3CPU/8GiB. Slot bận thì
chờ, không bypass/dừng phiên khác. Rootfloor105GiB/volumefloor305GiB và
mọi mount/health/memory/lease guard giữ nguyên. Không thay shared host cap.

Không imagebuild/pull, đổi venv/schema, xoá raw/checkpoint, project khác,
external-auto-repin, A1BLOCKED_RETAINED hoặc F5/ETH2025. Initial manifest
c64ebe764f7e17b3a4b5e00c8a95be91e1ecbeadd4c39965d86364562ef6673b giữ nguyên;
chỉ own accepted CAS successor được nối tiếp. Đích cuối vẫn chỉ
COMMISSIONED_INCREMENTAL_WITH_DOCUMENTED_HISTORICAL_GAPS, không full backfill.

## 5. Câu duyệt gói một lần

**“Duyệt F4 STAGE9 CLOCK COMPLETION đúng card: thêm5000CPU/96GiBđọc/
4GiBoutput; native tổng9, matching7, container21, CREATE-only3; tối đa một
correction PREP, không retry market; PREP23:00VN22/11, giữ hardend14:00VN23/11.”**

Chỉ sau xác nhận card mới append runtime authority/reservation và chạy;
không sửa hoặc dùng lại PREP FAILED, không dùng lời duyệt card cũ làm grant
cho các trần/deadline/lượt chạy mới này.
