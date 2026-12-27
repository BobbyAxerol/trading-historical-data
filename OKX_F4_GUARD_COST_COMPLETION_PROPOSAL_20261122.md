# F4 GUARD-COST COMPLETION — đề xuất, CHƯA kích hoạt

## 1. Mục tiêu và ranh giới

Một gói offline trọn chặng: xác định chi phí guard → tối ưu tương đương →
regression/native hai mức RAM → matching finite/ongoing thật → định giá đủ
14 thành phần còn lại → đóng sổ/báo cáo. Tự chuyển bước khi PASS trong cùng
gói; không xin lại cho từng chỉnh sửa source/fixture trước matching.

Đây KHÔNG phải quyền bật updater, market/canary/scheduled, publication hay
backfill. PASS chỉ cung cấp bằng chứng offline và giá pipeline thực tế để
chốt quyền vận hành tiếp theo. Không hứa F4 đã xong khi mới test PASS.

## 2. Tiền nhiệm và lỗi đã đo

V2 đã terminal `STOP_RETAINED_NO_RETRY`, commit kết quả `0051752`; không
mở lại, dùng lượt thứ tư còn bỏ trống hay sửa ZIP/receipt của V2.

- Native76/77: mỗi lượt 1.143 execution PASS, 0 skip; cùng ZIP/multiset.
- Matching finite: full SHA 9.752 file PASS; exit1/noOOM/restart0.
- `worker_old`: 92,686762 CPU-giây, chạm trần cũ 92,677285; read vẫn fit.
- Toàn worker: 67.900 quick checks/44,617755 CPU-giây; resource checks
  9,205984; allocation 6,831475. Đây là tổng toàn worker, KHÔNG phải phép
  tách chi phí riêng bên trong `worker_old` hay chứng minh đã tìm đủ lỗi.
- Union chưa hoàn tất, ongoing/pricing chưa chạy. SQLite incident lịch sử
  vẫn UNKNOWN; không đổi tên thành CPU lỗi để giả lập đã giải quyết.

## 3. Thay đổi source được phép, giữ nguyên semantics

Đo riêng ledger/meta, xác thực historical-stop, ACK path/JSON, cgroup/proc IO
và allocation, không chỉ đo một tổng quick. Dùng cùng code guard với finite,
ongoing và matching; không tạo một guard nhẹ hơn chỉ dành cho benchmark.

Hướng ưu tiên từ đọc source (chưa benchmark, chưa kết luận tốc độ):

1. Tránh dựng lại/parse/hash các chứng cứ lịch sử bất biến mỗi callback.
   `f4r_stop.acknowledged()` hiện đọc/hash/parse/validate authority và các
   old rows trên mỗi lần gọi; `f_finish_budget._meta()` dựng policy hash lại.
2. Có thể gộp truy vấn/loại bỏ decode lặp. Nếu memoize chứng cứ đã xác thực,
   phải gắn với đúng connection, snapshot/version/schema và nội dung/pin;
   chứng minh invalidation với external commit, same-connection mutation,
   rollback, replacement/reopen và thay stop/authority/old row. Không dùng
   thời gian cache hay mặc định mount read-only nghĩa là dữ liệu bất biến.
3. Chỉ tối ưu ACK path bằng cơ chế tương đương nếu chứng minh được physical
   parent/path/mount identity, atomic replace và bảo vệ FD. Không đổi sang
   đọc theo symlink hoặc giữ một ACK xanh từ lượt trước.

Mỗi invocation vẫn kiểm lease/state/revocation, clock/deadline, OOM,
resource/read/growth và một ACK mới; lấy thời gian xác thực sau khi đọc ACK.
Giữ nguyên fail-closed, SQLite original-cause transport, allocation cadence
0,5s và host pins/progress 15s, forced fences trước IO/network/terminal.
Không giảm tần suất callback, bỏ guard, tăng OLD phase cap hoặc loại CPU
guard khỏi số đo. Tối ưu không chứng minh tương đương thì không áp dụng.

## 4. Oracle, đo hữu hạn và điều kiện freeze

- Fixture-generated state, không sửa ledger/canonical thật: so sánh old/new
  kết quả, exception/reason và chuỗi transition. Bao phủ stale/future ACK,
  sai CID/pin/profile, atomic replacement/unlink, in-place change/hardlink/
  FIFO/symlink, lease bị thu hồi, extra overrun, growth/OOM/clock/resource
  stop; SQLite interrupt giữ nguyên nguyên nhân đầu tiên.
- Tối đa hai probe container offline trên fixture, gồm baseline/candidate
  và đo lại sau source correction; không replay kho thật trong probe.
  Ghi CPU/wall/read/allocation cùng số call và phân bố sub-cost; không lấy
  microbenchmark thay cho actual matching hoặc suy ra union đã PASS.
- Chỉ freeze candidate có oracle PASS và whole quick+resource CPU giảm
  ít nhất 25% trên cùng workload/số callback có đủ các kiểm tra live. Đây
  là gate tối ưu, KHÔNG bảo đảm actual `worker_old`/ongoing sẽ fit.
- Giữ nguyên đầy đủ multiset 1.143 execution V2, cộng tests mới. Không
  đổi tên/xoá/mất duplicate execution, skip hay giảm inventory để PASS.

## 5. Ngân sách mới trọn pipeline

Mới **4.000 CPU-giây / 64 GiB read+decode / 2 GiB tổng output vật lý**;
scratch peak **1 GiB**, tính trong output, không cộng ngoài. GET/response=0.
Bao gồm planning/source/config/fixture, admission/controller, queue wait,
mọi probe/native/matching, hash, pricing, terminal inspection và closeout.

| Thành phần (trần tổng, không nhân theo agent) | CPU-giây | Read+decode GiB |
|---|---:|---:|
| Prep/source/fixture/admission và báo cáo/closeout | 1.200 | 8 |
| Tối đa hai probe, kể cả parent | 400 | 8 |
| Tối đa bốn native, mỗi lượt 255 worker + 60 parent | 1.260 | 12 |
| Matching finite + ongoing, mỗi lượt 300 worker + 30 parent | 660 | 24 |
| Pricing đủ 14-term và xác thực headroom | 180 | 4 |
| Dự phòng trong cùng tổng | 300 | 8 |
| **Tổng** | **4.000** | **64** |

Planning/read-only của lần chuẩn bị đề xuất này có actual tổng UNKNOWN,
không ghi bằng 0; bao gồm conservative tối thiểu 200 CPU/256 MiB read/8 MiB
output trong dòng PREP ở trên, KHÔNG thêm một allowance ngoài tổng.
Chưa có reservation hay ledger write cho đề xuất này. Giữ mọi debit cũ,
kể cả full V1 retrospective và full V2; không refund phần chưa dùng.
Nếu actual vượt conservative thì ghi đúng actual/STOP, không che overrun.

## 6. Chính xác các trần cộng dồn cần duyệt

Read-only đối soát 21/11 UTC sau V2: 97 terminal reservation, 0 pending,
finite stop_reason=null; số charge vẫn khớp báo cáo V2. Các số sau là
accounting, KHÔNG phải dự báo tăng disk vật lý bằng 64 GiB.

| Phạm vi | CPU đã charge | CPU cap cũ → mới | Read cap cũ → mới (bytes) |
|---|---:|---:|---:|
| Finite F | 189.990,367 | 190.000 → 194.000 | 3.230.889.148.416 → 3.299.608.625.152 |
| Stage F4 | 115.544,812 | 116.000 → 120.000 | 2.061.584.302.080 → 2.130.303.778.816 |
| Whole F | 347.301,473 | 348.000 → 352.000 | 7.291.780.726.784 → 7.360.500.203.520 |

Mỗi read cap chỉ tăng 64 GiB, mỗi CPU cap tăng 4.000 giây. Cần tăng read
cap vì headroom finite hiện 22,494 GiB và whole F 31,244 GiB, không đủ
cho gói này. Không thể chỉ sửa CPU rồi reserve dưới read cap cũ.

Nếu full debit mới: finite193.990,367CPU/read3.275.456.361.780B/
output146.555.273.216B; F4119.544,812CPU/read2.067.933.017.396B/
output87.107.305.472B; whole351.301,473CPU/read7.326.952.699.188B/
output292.572.626.944B. Output caps giữ nguyên:160GiB/82GiB/
304.942.678.016B tương ứng. Sau full debit F4 còn 0,875GiB output;
không dùng headroom này làm allowance thêm.

Xác thực append-only authority/caps/headroom thực tế trước reservation.
Nếu charge/cap khác bảng, không âm thầm đổi số hoặc mượn quota packet khác.

## 7. Thời gian và whole-remaining fit

Cửa sổ mới **3 giờ từ first planning sau exact approval**, nhưng không
qua deadline whole F gốc **22/11/2026 09:50:38 UTC / 16:50:38 VN**.
Ghi first/deadline một lần trước source edit thực thi; không gia hạn khi
đợi slot, source correction hay đổi native candidate.

Worst remaining đã tính cả tối đa hai probe/hai native pairs:
1.800s prep +2×240s probe +4×660s native +2×1.830s matching +300s pricing/
closeout = **8.880s (148 phút)**; phần còn lại tối đa32 phút cho queue/slack.
Kiểm fit tất cả bước chưa chạy trước admission và mỗi start; không chỉ
kiểm đủ thời gian cho worker kế tiếp. Queue lâu không cấp quyền bypass.

## 8. CPU/RAM/isolation và tài nguyên host

Giữ1CPU; native finite2GiB → lower/ongoing1GiB; swap0/PIDs128,
networknone/rootRO; canonical và retained RO, chỉ root output riêng RW.
Whole-worker matching giữ300CPU/12GiB read mỗi profile; OLD phase giữ
**92,677285CPU/3.528.086.653B**, daily/source phases và2×pricing margin
không đổi. Không đổi chỉ số để khiến pipeline không fit trở thành fit.

Existing image duy nhất:
`sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45`.
Không build/pull. Bobby `/usr/local/bin/primus-build -- ...`, không sudo
launcher, không ngoại lệ slot; shared3CPU/8GiB không đổi. Disk floor local
105GiB/volume305GiB/inode100.000, monitor healthy trước mọi start.

## 9. Identity, counters và source freeze

New context/root đề xuất `f4-guard-cost-completion-20261122-v1`; không
ghi đè root, counters, pins hoặc receipt cũ. Tối đa **8 container starts**:
hai probe + native78/79, nếu cần chỉ một corrective native80/81 + một
finite và một ongoing. Không bật agent song song hay nhân quota.

Corrective pair chỉ trước matching, sau khi cặp đầu terminal và đã ghi
đủ failure/cost. Trong một pair phải cùng ZIP/module map/full test multiset;
không lấy2GiB từ candidate cũ ghép1GiB từ candidate mới. Candidate cuối
PASS cả2GiB/1GiB mới matching. Freeze source/config bằng focused commits,
không hotpatch container. Tối đa hai pair, không retry pair thứ ba.

Giữ manifest
`f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad`,
9.752 input hashes,541tails/556plans/8core và toàn1.361.637-event union/
daily finalizer. Matching finite failure thì KHÔNG chạy ongoing; mỗi profile
chỉ một start, không retry matching. Toàn bộ8starts là ceiling, không phải
yêu cầu dùng đủ hoặc quyền chuyển start chưa dùng sang market.

## 10. Trình tự tự chuyển trong một approval

Xác thực V2 terminal/no pending/old debits/pins/monitor/mount/headroom
→ append authority mới/reserve tổng → code/sub-cost/oracle/probe
→ freeze candidate → matching native pair (một corrective pair nếu cần,
trong quota/deadline, trước actual matching) → actual finite → actual
ongoing → đủ14-term pricing/all-mode fit → inspect actual exit/noOOM/
restart0 → bảo toàn chứng cứ/settlement/báo cáo. Mọi gate phải có artifact
thật, không dùng fixture hay finite PASS thay ongoing/pricing PASS.

## 11. Điều kiện dừng và phần không được làm

STOP nếu budget/wall/whole-remaining không fit, monitor/pin/path/mount drift,
OOM/forced kill/reboot, data/hash/precision/authority mismatch; không mở
native corrective pair cho hard failure. Mọi actual matching failure/UNKNOWN
chặn successors, không tự sửa/rerun actual matching. Không im lặng nới trần.

Giữ source/failed outputs/scratch/stopped containers/receipts, báo số disk
riêng packet và free host/volume; không coi shared-host delta là do packet.
Không xoá/copy/rename raw/canonical, GET/freshness renewal, VN operation,
market/canary/scheduled/publication/install/timer/updater/backfill/A1/F5,
đổi manifest/venv/ACL/global/other project hay push/merge. B0 vẫn là
pass_with_accepted_waivers; không tuyên bố đã rerun B0.

## 12. Xác nhận cần thiết

**Duyệt F4 GUARD-COST COMPLETION đúng card**: gói offline4.000CPU/
64GiB read/2GiB output/1GiB scratch/3giờ, tối đa8starts với điều kiện trên,
bao gồm chính xác các CPU/read cap mới mục6; giữ mọi chi phí cũ.

Chỉ xác nhận này mới kích hoạt execution grant; “tiếp nhé” vừa rồi được
dùng để rà source/đối soát/chuẩn bị đề xuất, không làm sống lại V2.
