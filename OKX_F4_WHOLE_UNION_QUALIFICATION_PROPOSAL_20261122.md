# F4 WHOLE-UNION QUALIFICATION — đề xuất, CHƯA kích hoạt

## 1. Kết quả cần đạt và phạm vi

Một gói **offline trọn chặng**: sửa bảo toàn nguyên nhân lỗi → regression/
native hai mức RAM → đo đủ finite và ongoing với guard thật → định giá đủ
14 thành phần còn lại → đối soát headroom/đóng sổ/báo cáo. Các bước tự chuyển
khi PASS; không xin lại từng chỉnh sửa source/fixture trong phạm vi bên dưới.

Đây chưa phải công bố dữ liệu, bật updater hay tải thêm lịch sử. Mục đích là
chấm dứt việc lặp lại cùng phép đo với trần OLD đã chứng minh không đủ.
Không cam kết thời gian hoàn tất F4 từ kết quả test hoặc một phép đo chưa xong.

## 2. Bằng chứng, nguyên nhân và phần còn UNKNOWN

Tiền nhiệm `f4-guard-cost-completion-20261122-v1` đã đóng
`STOP_RETAINED_NO_RETRY`, 0 pending; không mở lại hay lấy lượt ongoing chưa
dùng làm retry finite. Báo cáo/commit: `OKX_F4_GUARD_COST_RUN_20261122.md`,
`507bc48`. Completion SHA:
`ed4d556f103cc292ce92220e666b59c5942a3b92470a81a7c0dc1e2b1a1a52d8`.

- Native78/79: cùng source, mỗi lượt 1.160 execution PASS/0 skip, noOOM.
- Probe cùng workload: guard giảm 35,26448% CPU; không lấy tỷ lệ này để suy
  ra tốc độ toàn union. Actual finite hash đủ 9.752 file PASS.
- OLD cộng dồn chạm 92,700572 CPU-s > 92,677285; union chưa hoàn tất. Chênh
  0,023287 giây **không phải** phần CPU cần thêm để hoàn thành.
- Cap OLD hiện gắn với benchmark gốc trước guard mới, đồng thời được dùng
  trong production phase, matching receipts và pricing. Chỉ nới worker tổng
  hoặc sửa một hằng số để PASS sẽ không giải quyết đúng cả ba nơi.
- `_locator` xác thực/đối soát toàn chỉ mục trong allocator, union đầu vào
  và union đầu ra. Giữ nguyên các lượt kiểm này trong gói này; không giả
  định chúng miễn phí, không dùng cache xanh để bỏ đối soát.
- `SourcePhase.scope()` gọi `close()` trong `finally`; close có thể ném lỗi
  latched stop thay lỗi đang truyền. Generator `_stream` còn có thể đóng
  cursor sau database đã đóng. Đây là hạn chế chẩn đoán cần sửa/test, không
  đủ bằng chứng kết luận nguyên nhân SQLite lịch sử đã được giải quyết.

Chi phí hoàn tất union/ongoing dưới source và guard hiện tại vẫn UNKNOWN.
Các trần mới dưới đây là **giới hạn thí nghiệm**, không phải estimate đã
được chứng nhận hay quyền công bố khi chạm trần.

## 3. Source được sửa và những kiểm tra phải giữ

1. Bảo toàn exception đầu tiên qua SourcePhase cleanup, SQLite progress
   interrupt, rollback và đóng generator/cursor. Cleanup vẫn phải chạy;
   lỗi cleanup thứ cấp phải có phân loại/bằng chứng an toàn, không nuốt lỗi
   khi cleanup là lỗi duy nhất. Không ghi exception text, locals hay secrets.
2. Ghi riêng CPU/wall/read, guard subcost và checkpoint của freeze, allocator,
   validate/copy/reindex/reconcile/hash union. Không dùng log PASS thiếu dữ liệu
   hoặc phần union dang dở làm chứng nhận hoàn tất.
3. Thêm **context mới tường minh** cho phase/matching/pricing; giữ nguyên
   CAPS/OLD_CPU/OLD_READ và receipt lịch sử. Context cũ phải giữ hành vi cũ.
   Không monkeypatch toàn cục hay đổi nhãn benchmark cũ thành đo source mới.
4. Pricing phải lấy đúng bound đang cưỡng chế của context mới, đủ bốn OLD
   freezes cho hai cycle và đầy đủ source/daily/user/controller/placement/
   scheduled terms. Giữ **2× uncertainty margin**; không trừ CPU guard,
   giảm scope hoặc dùng cap mới như bằng chứng đã PASS.

Không viết lại thuật toán union/đổi schema trong lượt này. Giữ 128-row batch,
SQL progress cadence, fresh ACK mỗi invocation, lease/revocation/clock/OOM/
read/growth, allocation 0,5s, host-pin/progress 15s và forced IO/terminal fences.
Không gộp dữ liệu vào RAM hoặc giảm tần suất kiểm để vừa trần.

## 4. Chính xác phase/worker bounds mới đề nghị

Chỉ context mới, cùng code trong matching và future production path; không
kích hoạt cho worker/deployment cũ. Read gồm đúng logical/decode/proc IO như
quy tắc hiện tại, không coi page cache là zero IO.

| Phạm vi | CPU-s cũ → mới | Read+decode | Wall/parent |
|---|---:|---:|---:|
| OLD cộng dồn freeze + allocator + một union | 92,677285 → **240** | 3.528.086.653 B → **6 GiB** | trong enclosing worker; không reset mỗi scope |
| Matching finite, toàn worker gồm hash | 300 → **600** | 12 → **16 GiB** | 1.800s worker + 30s parent |
| Matching ongoing gồm hai mode + daily | 300 → **900** | 12 → **24 GiB** | 2.400s worker + 30s parent |

Native mỗi lượt vẫn 255 CPU-s worker +60 parent/660s toàn lượt. Matching
parent mỗi lượt tối đa 30 CPU-s. Giữ daily_finalizer 92,677285 CPU-s/
3.528.086.653 B/120s, RFQ90CPU/256MiB, Nitro30CPU/64MiB, metrics10CPU/
16MiB/90s; không gia hạn các phase này khi OLD được tăng.

Ongoing phải đo cả `venue`, `eth-rest`, daily finalizer và archive guarded-idle;
không dùng finite PASS hoặc một mode làm bằng chứng thay phần còn lại.
Nếu hard phase/worker/daily bound vẫn không đủ: STOP, không thêm retry.

## 5. Ngân sách mới bao gồm toàn chặng

**4.500 CPU-s /64 GiB read+decode /2 GiB tổng output vật lý**;
scratch peak **1 GiB nằm trong 2 GiB**, GET/response/market=0.

| Thành phần, tổng không nhân theo agent | CPU-s | Read+decode GiB |
|---|---:|---:|
| Planning/source/config/fixture/admission/controller/report/closeout | 1.200 | 8 |
| Tối đa hai native pairs, kể cả parent: 4×315 | 1.260 | 8 |
| Matching finite: 600 worker +30 parent | 630 | 16 |
| Matching ongoing: 900 worker +30 parent | 930 | 24 |
| Định giá 14-term, xác thực bounds/headroom | 180 | 4 |
| Dự phòng trong cùng tổng, không phải retry | 300 | 4 |
| **Tổng** | **4.500** | **64** |

Tất cả source/prep/test/queue/hash/đo/settlement nằm trong ngân sách này.
Planning/read-only trước approval có actual tổng UNKNOWN, không báo 0;
bao gồm conservative tối thiểu 200 CPU-s/256 MiB read/8 MiB output trong
dòng PREP. Không ghi ledger/reserve hay mở execution clock khi mới đề xuất.
Khi kích hoạt, full grant được debit một lần kể cả dừng sớm; không refund
các lượt chưa dùng, giữ mọi debit/UNKNOWN cũ. Actual overrun phải ghi thật.

## 6. Cumulative caps và số charge phải bảo toàn

Basis là closeout tiền nhiệm, **không phải fresh authority**. Reauthenticate
ledger append-only trước admission; khác số phải STOP, không âm thầm repin.

| Phạm vi | Đã charge CPU-s | CPU cap cũ → mới | Read cap cũ → mới, bytes |
|---|---:|---:|---:|
| Finite F | 193.990,367 | 194.000 → **198.500** | 3.299.608.625.152 → **3.368.328.101.888** |
| Stage F4 | 119.544,812 | 120.000 → **124.500** | 2.130.303.778.816 → **2.199.023.255.552** |
| Whole F | 351.301,473 | 352.000 → **356.500** | 7.360.500.203.520 → **7.429.219.680.256** |

F4 output cap **82→84 GiB** (88.046.829.568→90.194.313.216 B) vì headroom
cũ chỉ 0,875 GiB, không đủ reserve 2 GiB. Finite output160GiB và whole
output304.942.678.016B giữ nguyên, còn fit. GET/response/temp/market counters
không tăng. Không mượn quota N/V03/VN hay reset toàn F.

Sau full debit mới, charge phải là:

| Phạm vi | CPU-s | Read B | Output B |
|---|---:|---:|---:|
| Finite F | 198.490,367 | 3.344.175.838.516 | 148.702.756.864 |
| Stage F4 | 124.044,812 | 2.136.652.494.132 | 89.254.789.120 |
| Whole F | 355.801,473 | 7.395.672.175.924 | 294.720.110.592 |

Các giá trị này là conservative accounting, KHÔNG phải disk/CPU đo thực.

## 7. Clock gồm chuẩn bị và toàn phần việc còn lại

Đề nghị cửa sổ **3 giờ từ first planning sau exact approval**, nhưng kết
thúc không muộn hơn **22:00 ngày 22/11/2026, giờ Việt Nam**. Ghi first/end
một lần trước source edit thực thi. Không gia hạn khi chờ slot/sửa fixture.

Trần whole-F gốc **16:50:38 ngày 22/11/2026 VN** được xin ngoại lệ **chỉ
cho gói offline này** đến hard end trên. Không mở lại clock tiền nhiệm,
không gia hạn quyền market/canary/publication/updater/backfill cũ.

Whole remaining upper: 1.800s prep +4×660s native +1.830s finite +2.430s
ongoing +300s pricing/closeout = **9.000s/150 phút**; tối đa30 phút queue/
slack trong 3 giờ. Kiểm toàn phần chưa chạy trước admission/mỗi start;
không khởi chạy nếu chỉ còn đủ bước tiếp theo. Có thể kết thúc sớm nếu chỉ
dùng một pair, nhưng không hứa 1 giờ hay deadline dựa trên thời gian trung bình.

## 8. Tài nguyên, isolation và disk

Giữ **1 CPU**; native/finite2GiB, native lower/ongoing1GiB, swap0/PIDs128,
networknone/rootRO/canonical+retainedRO; chỉ output mới RW. RAM thực finite
tiền nhiệm khoảng160MiB nên không có bằng chứng cần tăng RAM hay CPU concurrency.
Không nới shared envelope3CPU/8GiB, không thêm agent/slot exception.

Chạy Bobby `/usr/local/bin/primus-build -- ...`, không sudo launcher; slot
bận thì chờ trong clock, không chạy cùng heavy command ngoài wrapper.
Image cũ duy nhất:
`sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45`.
Không build/pull. Giữ disk floors local105GiB/volume305GiB/inodes100.000,
fresh monitor healthy và mount guard trước mọi start.

Read-only lúc chuẩn bị: manifest vẫn đúng pin mục9; root còn159.231.127.552B,
volume1.019.876.368.384B. Root tiền nhiệm145.702.912B (~139MiB) được giữ nguyên;
không coi shared-host delta là packet disk. Đây không thay fresh admission check.

## 9. Identity, source freeze và start counters

New root dự kiến `f4-whole-union-qualification-20261122-v1`, không ghi đè
authority/ZIP/receipt/root cũ. Canonical manifest giữ chính xác:
`c64ebe764f7e17b3a4b5e00c8a95be91e1ecbeadd4c39965d86364562ef6673b`.
Không auto-adopt manifest mới, không sửa/rollback manifest.

Giữ9.752 physical hashes/541tails/556plans/8core/toàn1.361.637-event union,
daily finalizer và full1.160 execution multiset tiền nhiệm, cộng tests mới.
Source/config focused commits riêng trước freeze/start; cùng ZIP/test IDs
trong mỗi pair. Test/native cũ không được đổi nhãn thành source mới đã PASS.

Tối đa **6 container starts**: pair2GiB→1GiB, chỉ một corrective pair trước
matching nếu lỗi source/fixture có thể sửa trong scope/quota/clock, rồi một
finite và một ongoing. Không thêm probe container, retry matching hay third
native pair. Không dùng lượt dư cho market. Hard data/pin/authority/OOM stop
không được dùng corrective pair để bypass.

## 10. Chuyển bước tự động và điều kiện PASS

Exact approval → authenticate predecessor terminal/zero pending/costs/pins/
monitor/remaining fit → append authority/reserve full grant → sửa diagnosis/
context/pricing + fixtures → freeze candidate + native pair (corrective pair
nếu được phép) → actual finite → actual ongoing → full14-term/all-mode price
→ current-headroom/shortage report → actual terminal/noOOM/restart0 → đóng sổ.

PASS cần kết quả thật hai profile/cùng source, mọi part/row/ID/precision/
ordering/provenance checks, fresh guard semantics và full union hoàn tất.
Giá phải chỉ rõ allowance còn thiếu cho commissioning sau khi debit toàn PREP.
Nếu shortage: báo BLOCKED, không giảm2×margin hay giả làm fit để bật updater.

## 11. Điều kiện dừng và exclusions

STOP khi gate/fit/clock/monitor/pin/path/mount/lease sai, budget vượt, OOM/
forced kill/reboot, data/schema/hash/precision mismatch hoặc kết quả UNKNOWN.
Actual finite failure chặn ongoing; mọi matching failure chặn pricing-success
và successor, không retry. Bảo toàn evidence/first error/chi phí, đóng sổ
đầy đủ; nếu bị kernel kill không có cause thì ghi UNKNOWN, không suy đoán PASS.

Không GET/freshness renewal, market/canary/scheduled/publication/install/
timer/updater, backfill/A1/F5/VN operation, xoá/copy/rename raw/canonical,
đổi manifest/venv/ACL/global/other project, image build/pull hoặc push/merge.
Không hứa F4 commissioning hoàn tất chỉ vì gói offline PASS. Phần vận hành
tiếp theo phải dựa trên giá pipeline đo được và quyền còn hiệu lực.

## 12. Xác nhận yêu cầu

**Duyệt F4 WHOLE-UNION QUALIFICATION đúng card**: toàn chặng offline4.500CPU/
64GiBread/2GiBoutput/1GiBscratch/3giờ/tối đa6starts, các phase/worker bounds
mục4, cumulative CPU/read/F4-output caps mục6 và deadline exception mục7.

“Tiếp tục nhé” hiện tại chỉ dùng để chẩn đoán/chuẩn bị card này, không tăng
quota, sửa production, reopen tiền nhiệm hay tự chạy worker.
