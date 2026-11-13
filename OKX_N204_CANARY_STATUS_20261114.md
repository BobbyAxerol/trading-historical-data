# N204 — data checks PASS, execution profile chưa qualified

## Audit correction — 02:33 giờ Việt Nam, 14/11/2026

Mình đã dùng Python native trong build scope thay vì container image đã pin.
Đây là sai lệch triển khai so với N2 §4/§6: CPU/RAM/noSwap/PIDs đúng không
thay thế read-only root, cap-drop ALL, no-new-privileges và image identity.
Fixture chặn `socket.connect` cũng không chứng minh kernel no-network.
Vì vậy **rút nhãn canary đạt gate**: chỉ giữ kết quả kiểm dữ liệu private,
**không dùng làm bằng chứng commissioning**. Launcher native đã khóa cả hai
entry point trước mọi side effect. Không chạy worker thứ ba để sửa sai lệch.

Receipt bổ sung `incremental/execution-profile-audit.json` ghi rõ qualification
FAIL, giữ nguyên SHA/result/completion gốc bên dưới. N203 không phụ thuộc
worker này; manifest, public data và quyền hai user không đổi. Không tuyên bố
dữ liệu bị hỏng chỉ vì execution profile chưa đạt.

Audit metadata đã settle lúc02:39VN trong cùng cap/clock: tổng charged mới
**304,693 CPU-giây/376.363.808 byte read/71.999.488 byte output**, 25 GET và
236.401 byte response giữ nguyên, pending0. Phần tăng là reservation audit
bảo thủ; không phải worker, GET hay ngân sách mới. Receipt
`../completion-audit.json` và progress hiện trỏ qualification NOT_QUALIFIED;
không sửa result/completion cũ để che sai lệch.

## Kết quả thực tế — 02:21 giờ Việt Nam, 14/11/2026

**PASS kiểm dữ liệu private; không PASS canary gate hay toàn N204.** Không thay manifest hoặc
snapshot đang phục vụ consumer. Ba endpoint N203 vẫn dùng release rc12 đã
công bố; hướng dẫn tại [consumer guide](OKX_N2_VENUE_CONSUMER_GUIDE_20261114.md).

| Hạng mục | Thực tế |
| --- | --- |
| Universe | BTC/ETH/SOL/BNB/DOGE, đúng native `*-USDT-SWAP` |
| 1m | 5 series × 300 dòng = 1.500 dòng |
| Metrics 5m | 5 IDs × 4 họ × 100 dòng = 2.000 dòng feature native |
| REST | 25 GET, 236.401 byte response; spacing tối thiểu 1,02 giây |
| Overlap | 45 dòng khớp giá trị và đơn vị với snapshot public |
| Coverage trong cửa sổ canary | đủ grid, không duplicate, gap hay revision |
| Regression trên frozen source | 74 tests PASS, 0 failure/error/skip; mock socket, chưa chứng minh no-network namespace |
| Tiến trình | actual exec exit 0; guard cuối xác nhận `oom_kill=0` |
| Kernel envelope | scope riêng 1 CPU/2 GiB, swap 0, 128 PIDs; normal build slot |
| Execution profile N2 | **NOT QUALIFIED**: native worker, không phải required pinned container |
| Peak RSS tiến trình | 174.256 KiB; không gọi sample memory.current là peak cgroup |
| Snapshot/timer | manifest không đổi; cả ba timer N2 `not-found/inactive` |

Cửa sổ **UTC, hai đầu dưới đây inclusive**:

- 1m: `2026-11-11 23:55` → `2026-11-12 04:54`, trên mỗi ID. Năm phút đầu
  overlap; 295 phút tiếp theo là phần tiến mới trong staging private.
- Từng họ metrics: `2026-11-13 08:35` → `2026-11-13 16:50`. Bucket đầu
  overlap; 99 bucket tiếp theo tiến mới. Có OI, account long/short,
  top-account long/short, top-position long/short; không tạo taker ratio giả.

Đây là 3.500 **native rows**, không phải thêm 3.500 dòng vào endpoint public.
Không claim đã bù toàn backlog. Cửa sổ tiếp theo vẫn bắt đầu từ boundary cũ
đã kiểm định, không nhảy cursor đến hiện tại và không coi empty/page cap là EOF.

## Kiến trúc, precision và accounting

Tái sử dụng `DailyLedger` → `JsonWire` → `NativeMinuteJournal`/`VenueJournal`:
reservation trước GET, raw + receipt fsync, native Decimal Parquet ZSTD6,
exact readback rồi transaction cursor. Audit lại **mọi** dòng vừa ghi và so
sánh overlap qua public reader, không cấp consumer quyền đọc private state.
Không đổi population/units giữa OKX và Binance. Cả ba service tương lai phải
dùng **một** ledger; policy mới có binding riêng, không reset ledger pilot cũ.

Raw/part/journal/source/failed evidence được giữ dưới:
`/srv/primus/historical-market-data/state/okx_historical/phase_n2_overnight/20261114-N2-v1/incremental`.
Kết quả data checks ở `canary-r2/`; đây không phải đường import của researcher.

Clock bắt đầu từ preparation **02:05:16 VN**, deadline cứng **02:50:16 VN**.
Trước closeout: 184,693 CPU-giây charged (gồm debit preparation bảo thủ 180),
175.037.216 byte read, 21.667.840 byte output charged; temp 0. Physical retained
allocation tại cuối worker khoảng 4,9 MB, khác output charged đã cộng dự phòng.
Ledger đã settle đủ 25 GET, không pending khi worker đóng.

Metadata closeout đã settle reservation riêng **trong cùng cap N204 và cùng
ledger**: 60 CPU-giây/128 MiB read/32 MiB output/600 giây, không thêm worker/GET.
Tổng charged sau closeout **244,693 CPU-giây/309.254.944 byte read/55.222.272
byte output**, 25 GET/236.401 byte response; **0 pending reservation**.
Đây gồm dự phòng bảo thủ, không gọi toàn bộ là CPU/IO đo thực. CPU/RAM và
shared parent 3 CPU/8 GiB của host không được tăng.

Đo trên đường vật lý sau closeout: incremental khoảng **3,28 MB** retained,
toàn N2 **327,14 MB** tính unique inodes (gồm 9,80 MB A1 temp giữ làm evidence).
Growth ledger vẫn giữ highwater 4.902.912 byte, không reset khi journal đóng.
Vda1 còn **209,85 GB**, volume còn **1.223,78 GB**. Không đo lặp symlink hay
quy phần disk thay đổi của phiên khác thành dung lượng N2 đã thu hồi.

## Provenance, failure và source pin

- Commit nguồn ban đầu: `08fbd33`; sửa namespace có kiểm chứng: `b095054`.
- Lượt 1 dừng ở 8 lỗi namespace fixture, **0 GET**, chưa mở daily ledger.
  Giữ nguyên `source.zip`, `tests.json`, `failure.json`, log và clock lượt đó.
- Lượt 2 duy nhất trong quyền corrective N2: source ZIP
  `f6c783fb66412ca2b49d90ca87d1f6b30db69bc1a211cf020e20464eb0dc122f`.
- Result SHA256:
  `e3107695db95571e5b837d74d0ebe3ebadd695f704ed448878aaf54115dd62d0`.
- Completion SHA256:
  `620eae84a7aeacab02cbd60ac0699b578664aaa1401b6c663b65bc91eb261ccf`.
- Manifest vẫn:
  `c90db937643c344d084f6cff6f48ab7e0fa1233072f3238385268e3b34727b89`.
- Closeout giữ cả lỗi formatting stdout sau khi reservation đã durable;
  không lặp reservation, chỉ settle token đã có. Không có worker thứ ba.

Không image build/pull, cài venv/kernel, tải book, thêm symbol, đổi source,
xoá raw/failed evidence, push/merge hay chỉnh project khác. Reclaimed **0 byte**:
các file hiện còn phục vụ checkpoint/audit; bộ nhớ batch đã trả khi process exit.

## Còn thiếu và điều kiện dừng

1. **N201 non-book A1 vẫn `A1_PILOT_ESTIMATE_DOES_NOT_FIT_STOP`.** 248 input
   được giữ, full acceptance chưa PASS; không có `okx_nonbook_history_v1`
   accepted entry. Không chạy lại A1 chỉ để biến fit refusal thành PASS.
2. **N204 chưa commissioning toàn scope:** còn offline pending/liquidity,
   accepted REST/non-book branches, BETH-trade archive canary, accepted revision
   projection/CAS, full daily/funding scope, backlog/rate simulation, actual
   alert + hai-user smoke của cycle và enabled-state. Canary core5 này không
   thay thế các gate đó. Không bật timer; execution profile của canary chưa đạt.
3. **N205 chưa bắt đầu:** yêu cầu N201–N204 declared-scope PASS; không GET
   catalogue hoặc sáu book files 01/01/2025 khi prerequisites chưa đạt.
4. N201/N204 đã tiêu quyền corrective tương ứng. Theo packet N2, dừng stage
   và báo remaining; **không worker thứ ba, tự tăng quota hoặc đổi deadline**.
   Ba reader N203 đã release vẫn được giữ nguyên và dùng được độc lập.

Hướng tiếp sau báo cáo: tối ưu/đo lại A1 theo một packet kế tiếp có ngân sách
và quyền chạy rõ ràng, tái sử dụng 248 input cùng toàn bộ checkpoint. Chưa có
quyền chạy thêm trong báo cáo này; không tải/convert lại input đã hoàn tất.
