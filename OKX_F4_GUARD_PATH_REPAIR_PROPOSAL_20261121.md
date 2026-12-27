# F4 — sửa lệch đường đo và guard production

**PROPOSAL ONLY — chưa cấp lượt chạy hay quota mới.** Yêu cầu “Bạn tiếp tục
nhé, đến bước nào rồi” được dùng để kiểm tra trạng thái, phân tích source và
chuẩn bị gói này; không coi là quyền retry canary đã FAILED.

## 1. Mục tiêu và vị trí trong kế hoạch

Đang ở **F4: commissioning incremental**, sau qualification/FIT nhưng trước
canary acceptance, publication và bật updater. Gói này chỉ sửa và kiểm chứng
offline đường guard để không lặp lại một phép đo không đại diện production.
Không phục hồi A1, không mở F5/ETH2025, không chạy market.

Bám [plan](implementation_plan.md), [runbook](PRIMUS_NEW_VPS_CLEAN_REBUILD_AND_PACKAGE_RUNBOOK.md),
[guide OKX](QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI%281%29.md),
[card vừa thực thi](OKX_F4_FIT_ACCOUNTING_FINAL_PROPOSAL_20261121.md) và
[báo cáo thực tế](OKX_F4_FIT_ACCOUNTING_FINAL_EXECUTION_20261121.md).

## 2. Baseline kiểm thực, không reset

Kiểm lại21Nov2026: waiter và host supervisor failed/MainPID0/restart0;
canary `9468c31cb26f…` exited1/noOOM/restart0. Không có job F4 chạy nền.
Hai ledger0pending; closeout SHA
`1838d44990aaadf727be4a3a21a93857f08115df2434a3b0c3c2de5b8a7cd63d`.
Manifest vẫn `f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad`.
Source canary cũ `c666dff9ab1e6f3a2878528569699f6f27a7acd07624ab364ca50d64dec8ab60`
và mọi receipt/ZIP/source-window/debit trước đó giữ nguyên.

Finite hiện177390.367CPU-s; còn8609.633CPU-s trong trần186000.
Đây là **conservative charged**, không phải CPU đo thực hoặc quyền chạy mới.
F4 hiện102944.812CPU-s; whole-F và mọi giới hạn khác vẫn giữ nguyên.

## 3. Chẩn đoán source và số đo đã có

`Session.charge_decode()` tại `f_finish_f4_worker.py:327` tăng logical bytes
rồi gọi `guard(force=True)` **mỗi lần charge**. Vì `force=True`, cả throttle
0.5giây và15giây bị bỏ qua: walk mọi retained F4 generation, kiểm finite/
shared lease, kernel/ACK/pins/mount/floor và fsync progress đều có thể lặp lại.
`Cycle.charge()` dùng chính đường này cho cả read và decode; một tail có nhiều
lần charge. Không thể coi0.5giây comment trong Cycle là tần suất thực tế.

Ngược lại, `f4full_measure.inside().charge()` gọi guard không force, walk chỉ
thư mục output phép đo và dùng stdout/emit thay cho progress JSON production.
Cùng planner/SDK/541tails **không đồng nghĩa cùng chi phí guard**.

Kết quả cũ vẫn đúng cho đường nó đã đo: finite freeze37.886CPU-s; tổng OLD
freeze+allocator+union72.293374CPU-s, read3507124874B. Worker thật đã ghi
93.280087CPU-s/read3003848391B khi mới513/541tails, vượt phase CPU92.677285s;
không vượt read3528086653B. Matching OLD read chỉ còn20961779B headroom,
nên sửa guard cũng phải đo read, không chỉ CPU.

Chẩn đoán stdlib nhỏ trên chính AST method không sửa:100read charges→
100forced guard callbacks. Đây là tái hiện control flow, **không** phải
benchmark production hay chứng minh mọi CPU dư đều đến từ guard. Chưa quét
lại payload, sửa worker, mở original DB ghi, gọi GET hoặc khởi chạy container.

## 4. Phạm vi sửa source đề xuất

Tách **kiểm nhanh bắt buộc** khỏi **kiểm metadata tốn chi phí** bằng helper
dùng chung production và phép đo. Mỗi charge vẫn cộng đủ bytes trước đọc/
decode, kiểm trần đọc/time/lease/CPU phù hợp; không đổi logical/rchar semantics,
giảm accounting, cache PASS vô hạn hay bỏ ACK/security/source checks.

Walk allocation và progress phải có cadence hữu hạn như thiết kế gốc;
mọi reserve output/provider IO, force/terminal check vẫn dùng đường đầy đủ.
Không đổi cap `worker_old`92.677285s/3528086653B để làm test xanh. Giữ đầy đủ
schema/Decimal/hash/accepted interval/overlap/reader/source-provenance.

Phép đo mới phải chạy cùng helper, cùng retained-generation metadata basis,
ACK/progress cadence và fsync semantics; đo tách cheap checks, allocation,
pin/progress, planner, allocator và union. Không inject guard luôn xanh vào
production; shadow/generated sessions chỉ là fixture, không nhận quyền GET.

## 5. Qualification và số lượt hữu hạn

Giữ đủ multiset1097execution cũ, thêm regression: repeated read charges,
immediate read/decode stop, expired lease/stale ACK, changed pin/mount,
output/network force, allocation highwater, fsync/progress cadence và
exception/terminal path. Source commit trước config/hash commit.

Native64/2GiB→65/1GiB; nếu lỗi kỹ thuật fixture/source trước matching thì cho
phép đúng một cặp sửa66/2GiB→67/1GiB, trong cùng quota/clock. Giữ cả lỗi và
full debit, không relabel pair cũ. Tối đa4native starts mới. Sau pair PASS mới
hai matching starts finite2GiB→ongoing1GiB, cùng ZIP; không retry matching.
Tổng tối đa6container starts mới, restart=no, không CREATE-only hay market.

Matching phải giữ541tails/556plans/8core/9752physical SHA, liquidity allocator/
union và complete-daily finalizer như cũ; thêm guard production-equivalent.
Phải PASS cả CPU lẫn read phase fences, không chỉ tổng budget.

## 6. Ngân sách mới đề xuất, không vay quota cũ

**2500CPU-s /40GiB logical read /1GiB retained output /1GiB scratch peak**,
bao gồm planning, sửa source, fixture, parent/controller, mọi start và closeout.
Phân bổ worst-case CPU:320source/tests +4×315native +2×330matching +260closeout
=2500s. Read8GiB native +24GiB matching +8GiB còn lại =40GiB. Output32MiB
native +784MiB matching +208MiB còn lại =1GiB. Không cộng pool phụ.

Host/matching1CPU, finite2GiB→ongoing1GiB, swap0/128PIDs/no-network/read-only
canonical; chỉ existing pinned image, không build/pull. Parent included,
normal `primus-build` slot/shared3CPU8GiB; busy75 chờ, không bypass.
Không chiếm slot khi chỉ đợi. Theo dõi bằng sleep30–60giây.

## 7. Clock và deadline

Tối đa120phút kể từ activation, nhưng **hard end21Nov11:00UTC/18:00VN**;
không activate sau09:00UTC. Đây là trần, không phải ETA: worst-case gồm
4×660giây native+parent,2×1830giây matching+parent,320giây source/tests và
260giây closeout =6880giây, nhỏ hơn7200giây. Phải FIT lại phần còn lại trước
mỗi start; không cấp lại thời gian sau khi chờ slot.
Planning/read-only diagnosis của lượt này cũng
tính trong quota, không lấy PREP cũ đã settled. Ghi clock thực trước sửa
source đầu tiên; không tự gia hạn hay đặt lại clock sau lỗi fixture/slot bận.
Deadline whole-F22Nov09:50:38UTC giữ nguyên; đây không phải cam kết chạy
được các calendar commissioning sau đó trong headroom còn lại.

## 8. Original ledgers và bảo toàn chi phí

Sau duyệt mới tạo một PREP successor token/append-only authority riêng trong
original finite DB; read-only matching không được mượn market token cũ.
Không rewrite authority/debit cũ hoặc fabricate shared network/work lease.
Full2500CPU/40GiB/1GiB debit bảo thủ, actual0GET/0response; không refund theo
test chạy nhanh hơn. Nếu cap hiện tại không fit thì STOP trước reservation.

Giữ nguyên finite186000CPU/F4stage112000CPU/whole344000CPU và tất cả trần
read/output/network đã có. Riêng CPU full debit sẽ đưa finite179890.367,
F4stage105444.812; chưa có giá mới cho pipeline market. Không coi headroom
còn lại là đã đủ để commissioning hay cho phép tăng trần sau này.

## 9. Storage, pin và phạm vi ghi

Chỉ checkout HMD và một private root mới trong CONTROL trên volume đã mount;
không sao chép canonical, không mở write cho consumer. Rehash/reuse index/
Parquet hiện có, canonical bind read-only; scratch/output kể cả failures giữ
trong cap. Local free105GiB/volume305GiB/inodes100k và original growth baseline
không đổi. Đo disk thật trước/sau, phân biệt read I/O với disk chiếm thêm.

## 10. Tự chuyển gate sau một lần duyệt

Authenticate card/predecessor/manifest/terminal/ledgers/floors → reservePREP →
sửa chung guard+matching → tiny fixtures → source/config freeze → native
pair (tối đa một corrective pair nếu cần) → hai matching có cùng production
guard semantics → kiểm đúng OLD phase caps + tính lại toàn pipeline → chốt
PASS/FAIL và số đo/quota/disk. Không hỏi lại các bước trong phạm vi này.

## 11. Điều kiện dừng và loại trừ

STOP khi không fit/clock/slot/floor/pin/security/source/schema/native/matching
gate lỗi hoặc UNKNOWN; giữ toàn bộ evidence và debit. Cho phép một lần
FAILED/BLOCKED settlement PREP qua original API sau khi terminal; không live
force-settle, reset start hay xóa dữ liệu. Ngoài corrective pair ở§5 không retry.

**0GET, không canary/scheduled, không manifest CAS/publication/install/timer,
không source renewal hoặc dùng proof cũ như fresh.** Không image build/pull/
prune, venv/dependency/kernel, raw/partial/evidence cleanup, A1/F5/backfill,
other-project/global-host, push/merge. Canary stage8 đã FAILED giữ nguyên.

## 12. Kết quả và câu duyệt

Đầu ra là source/tests và số đo guard đúng đường production; không phải
commissioning thành công. Khi PASS mới lập một gói market/release/updater
với original headroom, source freshness và calendar thực, không xin retry
trên token đã consumed hay che thiếu budget bằng cách bỏ2×margin.

Đề nghị duyệt: **“Duyệt F4 GUARD-PATH REPAIR offline đúng card.”**
Card này chưa được activate; chưa sửa functional source hoặc tạo grant mới.
