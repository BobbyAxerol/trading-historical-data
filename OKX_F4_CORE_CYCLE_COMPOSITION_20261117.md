# F4 core-history, Nitro 1m và frozen plan — 17/11/2026

## Kết quả thực tế

**PASS source/offline; chưa commissioning updater.** Source `8dc5ca2`, hardening
`653c63f`, final matching harness `dd4b6da`; fixture correction `1c3ca06`.
330 test stdlib mới nhất và 74 test native cuối cùng PASS, không skip/error.
Native dùng image hiện có, 1 CPU/2 GiB/no swap/read-only root/no network;
chỉ mount ZIP source, không mount kho thị trường thật. Không build/pull image.

Native cuối: 8,369 giây wall / 8,711 CPU-giây, RSS đỉnh 149.148 KiB,
58.603.518 B đọc. Kernel không cung cấp `memory.peak`: ghi
`UNAVAILABLE_NOT_INVENTED`, không thay bằng số giả. Actual container exit 0,
PID 0, không OOM, restart 0; đây không phải actual provider/canary proof.

## Phần đã nối và kiểm chứng

1. `f_finish_f4_core_candidate.prepare`: gọi original class source auditor,
   tự đọc overlap qua `PublicHistory`/original SDK đã pin; không nhận bộ row
   caller tự gắn nhãn xanh. Kiểm financial/causal fields và exact old keys.
2. Dùng original `project_snapshot` để chỉ ghi **đuôi mới**, exact Decimal và
   full readback. Không viết materializer thứ hai; không rewrite part cũ.
   Một capture tối đa 300 phút/1.200 row, projector read cap 32 MiB, output
   64 MiB. Charge trước full read bound, kể cả projection lỗi; outer process
   IO/allocation vẫn là floor bắt buộc của worker.
3. `CoreBundle` ghép patch vào một private bundle. Giữ nguyên profile cũ,
   part refs, acquisition của overlap và qualification reference tiền nhiệm.
   Hai khoảng index 2025/2026 không nối qua gap; chỉ interval mới nhất của
   cùng role được nối đuôi. Qualification cũ không được relabel thành fresh
   all-history audit cho dữ liệu mới. Private bundle/SDK PASS không phải CAS.
4. Funding/borrow/trades giữ nhãn observed events, không suy lịch/calendar
   continuity từ timestamp lớn nhất. Same-ms trade IDs giữ riêng; all-overlap
   không ghi output, không tiến frontier. Thiếu/revision/source sai thì STOP.
5. Bổ sung Nitro **1m** vào original bridge/writer thay vì bỏ sót khi chỉ có
   nhánh daily. Minute tối đa 8 phút, daily tối đa 2 ngày; khác cursor namespace,
   binding, raw kind. Giữ nguyên nhánh daily cũ; ký hiệu giá âm và decimal exact
   vẫn theo original normalizer. Kiểm toàn bộ grid, không dùng min/max để lấp gap.
6. `Session.wire` đóng băng `core_windows` cùng request plan. Transport kiểm
   đúng identity/range/native params trước GET; giữ shared revision pause và
   chặn fallback core/A1 không nằm trong plan. Không đổi public loader/schema.

Generated integration đã chạy source capture → original native audit → pinned
public overlap → delta-only Parquet → private bundle → original SDK. Query cho
thấy overlap giữ acquisition cũ, đuôi dùng source observation mới; economic
revision/mất source part/gap phút phải từ chối. Đây là fixture, không được
diễn giải thành kiểm định lại toàn kho hay nguồn provider đang hoạt động.

## Authority, failures và accounting

Trong original F đã duyệt; PREP12 bắt đầu cố định 17/11 18:02:18,717 UTC,
deadline 20:02:18,717 UTC. Full conservative reservation **600 CPU-giây /
4 GiB đọc / 64 MiB output / 128 MiB temp**, không có GET/CAS/env/timer.
Token `91392725a3d881e71e53f1f36d1753e3ff661cfa2772326878618828bbf40c55`.
Không gia hạn hay tái sử dụng các PREP đã settlement, không reset debit cũ.

Ban đầu slot busy trả 75, không tạo container; dùng `primus-build --wait`
đúng slot, không bypass/đụng phiên khác. Native initial: 70/71 PASS, 1 lỗi
fixture dùng `index` thay vì canonical `INDEX`; giữ đủ log và charge. Sau sửa,
r1 71/71 PASS. Bổ sung frozen-window hardening rồi chạy fresh 330 stdlib và
r2 74/74 PASS. Ba container thực tế đã terminal; dọn đúng ba ID, không force,
sau khi lưu ZIP/config/log/inspect. Không xoá raw, ảnh hay container collector.

Final source ZIP 167 committed members, SHA
`55752c229a166b8bb6acf0abb1a1c88e86049b99f85089c3c00c6f2dd86d354f`.
Runtime evidence:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1/f4-prep12-core-cycle-20261117/`.
Terminal `terminal-core-cycle-audit.json`, SHA
`1823c648ca5571c80cec347d94bbb923881de972ba5d42beee54c3104de08041`.

Settled ONCE PASS tại full reservation, không dùng measured CPU thấp để refund.
F4 cộng dồn 7.740 CPU-giây / 35.165.044.736 B đọc / 452.984.832 B output;
còn **7.260 CPU-giây**, **0/3 market-worker starts đã dùng**.
Original F ledger: 82.185,555 CPU-giây / 1.242.688.389.120 B đọc /
59.900.952.576 B output. Whole F gồm successor: 239.496,661 CPU-giây /
5.294.184.726.528 B đọc / 205.918.306.304 B output. Pending 0, stop reason null;
whole CPU cap 316.000 và original F expiry 22/11 09:50:38 UTC giữ nguyên.

Evidence allocated 2.224.128 B trước terminal; free vật lý lúc chốt:
root 185.906.900.992 B, volume 1.089.484.406.784 B. Biến động free toàn host
không được quy toàn bộ cho prep này. Manifest vẫn `de00e259…`; không fetch,
CAS, cài môi trường, timer hay F5. A1 `BLOCKED_RETAINED`, 70 daily quarantine
vẫn giữ, không ngầm gỡ gate.

## Chưa xong và bước kế tiếp trong F

- Ghép controller/cycle thực sự, không chỉ gọi helper: venue/core/RFQ/Nitro,
  nguồn/overlap/candidate/locator union và actual stopped-worker settlement.
- Chốt toàn bộ remaining-work fit (capture, acceptance, readers, user ACL,
  publication, scheduled cycle, heartbeat/alert) với uncertainty/reserves;
  không dùng quota còn lại làm bằng chứng rằng pipeline tự nhiên đủ.
- Dùng actual pinned public rows cho RFQ/Nitro trước delta union; giữ mọi leg
  mixed-underlying và allocator watermark, không cho các Store tái dùng ID.
- Actual canary + two-user/native/readback/CAS/scheduled/alert gates PASS mới
  cấp ongoing certificate và bật timer; F5 chỉ sau operations/capacity PASS.

Hiện không có market worker F4/controller/timer/F5 mới chạy nền. Không cần
xin duyệt lại các bước nằm trong original F; mọi thay đổi ngoài scope/caps,
drift identity/hash hoặc gate thất bại vẫn phải dừng và giữ bằng chứng.
