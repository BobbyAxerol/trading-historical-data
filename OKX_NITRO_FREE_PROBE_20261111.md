# OKX / Tardis Nitro — finite free-source qualification, 11 Nov 2026

## Owner request and exact gate

Bobby requested actual public-source tests, available historical dates, measured
disk usage and an explicit finite resource allowance before deciding acquisition.
This is a private qualification packet, not HMD consumer publication or backfill.

Exact no-argument command, as Bobby from the HMD checkout:

```bash
/usr/bin/python3 -I -B tools/probe_okx_nitro_free_20261111.py
```

- Only unauthenticated HTTPS GET to www.okx.com, api.tardis.dev and
  datasets.tardis.dev. At most 96 requests including redirects, 1 request/second,
  no automatic retries, 12-second individual timeout and 600-second wall cap.
- At most 64 MiB downloaded, 16 MiB per response, 128 MiB decompressed and
  128 MiB total private output; one CPU affinity, 120 CPU-seconds and 512 MiB
  address space. Existing active-volume, capacity and fresh health guards apply.
- Runtime: one new private directory under
  `/srv/primus/historical-market-data/state/okx_historical/phase_rfq_nitro_probe/`.
  Retain request/response hashes, source pin, raw samples and measured receipts.
- No key/account/trial activation/purchase. No canonical data, manifest, existing
  checkpoint, running converter/controller/R waiter or pinned source edits.
  No images/builds/pulls/installs, other-project changes or raw-data deletion.

## Checks

1. OKX ETH live/expired spread catalog, current native book and public prints.
2. Historical archive catalog: valid SPOT positive control and unsupported SPREAD
   negative control. A rejection is not proof that every possible free archive
   route has been exhaustively searched.
3. Native spread 1m/daily candle existence search, bracketed to one UTC day;
   an HTTP/API failure is inconclusive, never interpreted as empty history.
   An expired inverse contract sample is separate from a perpetual spread.
   Neither candles nor prints are historical executable order books.
4. Tardis public catalog and entire free Nov 1 daily L2 files for up to 32 ETH
   spreads active on that date; Jan 1 2024/2025 representative files, native
   BBO/trade controls and exactly one Nov 2 unauthenticated entitlement control.
5. Gzip CRC, available MD5, CSV schema, symbol/day identity, row counts, local
   timestamp ordering and actual compressed/expanded bytes. Empty gzip is not
   continuity proof. Negative spread prices are valid.
   After the first 62 GET complete, the SAME unused packet may additionally
   inspect at most 30 older-cursor RFQ pages and two native Nitro controls via
   `tools/probe_okx_rfq_history_20261111.py`. Its receipts continue at 63,
   share the original 600-second absolute deadline, 64 MiB and 96 GET caps,
   refuse repeated execution and do not overwrite the original report. RFQ
   cursor exhaustion, request-cap exhaustion and API errors remain distinct.
6. If the installed, already-pinned maintenance image is available, a separate
   finite offline numeric Parquet/query measurement may use at most 0.5 CPU,
   512 MiB RAM/no swap, 128 PIDs, 120 wall/60 CPU-seconds and 32 MiB output
   within the same 128 MiB aggregate output cap. No network/build/install and no
   eager full-history load. Do not contend for the existing heavy-worker slot;
   use a genuinely small sample or report the measurement unavailable.

## Interpretation and next decision

The output is evidence, not a released loader or a guarantee of global history.
Tardis first-of-month samples must not be stitched into a claimed continuous
history. Its collected Nitro book depth must be taken from the captured channel,
not inferred from the generic `incremental_book_L2` filename. Extrapolations must
be labeled scenarios, separated from actual measured bytes and retained samples.

Official sources:

- [OKX API v5](https://www.okx.com/docs-v5/en/)
- [Tardis Nitro coverage](https://docs.tardis.dev/historical-data-details/okex-spreads)
- [Tardis CSV API](https://docs.tardis.dev/downloadable-csv-files/api)
- [Tardis free samples/trial](https://docs.tardis.dev/faq/billing-and-subscriptions)

## Kết quả thực thi — 11/11/2026, 15:03 giờ Việt Nam

**Nguồn miễn phí có dữ liệu thật, nhưng không đồng nghĩa đã có historical
Nitro L100 hoặc lịch sử RFQ quote để mô phỏng fill.** Không mua/đăng ký Tardis,
không đọc secret, không mở endpoint mới và không can thiệp batch hiện tại.

### 1. Bằng chứng và mức tiêu thụ

Evidence riêng:

```text
/srv/primus/historical-market-data/state/okx_historical/phase_rfq_nitro_probe/20261111T075532Z/
  packet.json
  report.json
  catalog-summary.json
  001-request.json ... 094-receipt.json
  *-body
  rfq-extension-packet.json
  rfq-extension-report.json
```

- Tổng **94/96 GET**, **4.113.776 byte = 3,923 MiB** tải về.
- Kết thúc phần HTTP ở giây **472/600**, tính cả khoảng chuẩn bị/chờ offline;
  92 HTTP 200, một HTTP 400 đối chứng SPREAD, một timeout ngày Tardis không free.
- Network probe đầu tiêu thụ 4,81 CPU-giây. Chẩn đoán numeric stdlib chỉ đọc
  thêm 3,73 CPU-giây, peak RSS 12.452 KiB; không chạy vòng ngoài phép đo Parquet
  bị launcher từ chối. Tổng lượt giải nén hai lần 76.061.602 byte, dưới 128 MiB.
- 286 file, tổng nội dung 6.131.277 byte; **disk allocated thực 7.122.944 byte
  = 6,793 MiB** theo `du -s -B1` trên chính volume.
- Mount guard cuối: `ACTIVE_BINDINGS_VERIFIED`. Volume còn
  1.267.587.051.520 byte = **1.180,53 GiB**, còn **875,53 GiB** sau reserve
  305 GiB; filesystem local còn 232,62 GiB. Đây là số đo tại thời điểm chốt,
  không quy toàn bộ biến động `df` cho probe vì các job khác vẫn chạy.
- Không tạo image/container nào: cả hai lần thử không chờ trả 75 vì slot bận;
  lượt chờ hữu hạn 90 giây hết hạn ngay trong `flock`, chưa khởi chạy command.
  Đã xoá đúng thư mục Parquet rỗng do lượt thử tạo, giữ raw/evidence cần thiết.

### 2. OKX native: lấy được gì và xa tới đâu?

| Capability | Kiểm tra thật | Kết luận giới hạn |
|---|---|---|
| ETH spread catalogue | 22 live, 58 expired, HTTP 200/code 0 | Có metadata leg, đơn vị, tick/lot, listing/expiry; không phải book history |
| Nitro REST book hiện tại | `sprd/books`, `sz=5` và `sz=400`, HTTP 200/code 0; mẫu có 1 bid + 1 ask | Có nguồn public hiện tại; `sz=400` là giới hạn request, không đảm bảo 400 mức đang có thanh khoản |
| Nitro historical book download | Catalogue `module=4, instType=SPREAD` trả HTTP 400/code 51000 `Parameter instType error`; control SPOT thành công | Route archive chính thức này không phục vụ SPREAD; chưa tìm được free full historical Nitro book, không kết luận mọi route tưởng tượng đều không tồn tại |
| Nitro candle 1m / 1D UTC, ETH-USDT_ETH-USDT-SWAP | Binary-search ngày: trước 25/04/2024 UTC rỗng, trước 26/04 đã có dữ liệu; daily trả bar 25/04 | Mốc ngày đầu quan sát được là **25/04/2024** cho spread/bar đã thử; không phải chứng nhận continuity hay mốc chung của mọi spread |
| Mẫu candle 1m ngày đầu | 100 dòng từ 22:20–23:59 UTC ngày 25/04/2024 | 22:20 là dòng sớm nhất trong page mẫu, **không phải khẳng định phút đầu lịch sử** |
| Một expired inverse spread năm 2025 | `ETH-USD-SWAP_ETH-USD-250328` trả code 51001 không tồn tại; live inverse control trả code 0 | Không hứa full historical từng expired spread chỉ từ việc live API hoạt động |
| Nitro public trades | HTTP 200/code 0, 500 executions | Docs route public chỉ có `sprdId`, không có older cursor; 500 prints không thay cho full-history tape |
| RFQ public executions | 30 trang × 100, **3.000 package unique**, **1.010 có leg ETH**, khoảng **21/09/2026 08:58:58.692Z → 11/11/2026 07:40:17.216Z** | Older cursor hoạt động và đã vượt 30 ngày. Dừng do packet cap, **chưa EOF**, chưa biết giới hạn xa nhất |

RFQ 30 page chỉ 810.868 byte JSON response (~0,773 MiB). Đây là executed
packages + legs, không phải toàn bộ RFQ requests, quotes chưa khớp, eligibility,
thời gian quote còn hiệu lực hay giá mà strategy bất kỳ chắc chắn thực hiện được.

Theo [OKX API v5](https://www.okx.com/docs-v5/en/), catalogue historical liệt kê
SPOT/FUTURES/SWAP/OPTION; Nitro có public REST book và các public WebSocket
channels riêng. Có thể thiết kế capture native từ lúc bật về sau, nhưng probe
này **không bật live recorder**, không suy từ live thành lịch sử đã có sẵn.

### 3. Tardis: miễn phí thực tế thế nào?

- [Catalogue Nitro chính thức](https://docs.tardis.dev/historical-data-details/okex-spreads)
  và catalog JSON thực trả coverage bắt đầu **22/12/2023**, 2.977 spread IDs
  toàn sàn. Đây là coverage của sản phẩm, không phải mọi ID đều sống từ ngày đó.
- [Ngày 01 mỗi tháng](https://docs.tardis.dev/downloadable-csv-files/api) được
  tải CSV và raw replay không key. Đã tải thành công file toàn ngày 01/01/2024,
  01/01/2025 và 01/11/2026; không chỉ kiểm tra HEAD/Content-Length.
  Đó là các ngày mẫu rời rạc, không phải free liên tục từ 2023 đến nay.
- [Trial](https://docs.tardis.dev/faq/billing-and-subscriptions): cần tài khoản
  và Data API key; không yêu cầu payment, không tự chuyển paid. Quyền dùng một
  tháng, chỉ dữ liệu **ngày 1–10 của tháng UTC trước**, 20 GB transfer.
  Nếu bắt đầu trong tháng 11/2026 thì là 01–10/10/2026, không được tự chọn
  30 ngày hoặc cả năm. Probe không đăng ký trial hay tạo tài khoản/key.
- Đối chứng ngày 02/11 không key timeout 12 giây. **Không gọi đây là HTTP
  401/403**; hạn chế free-day ở trên dựa trên policy chính thức, không dựa
  trên diễn giải timeout thành từ chối auth.
- [Depth chính thức](https://docs.tardis.dev/faq/order-books): Nitro là
  `sprd-books5`, **L5 snapshots, 100 ms**, không phải L100/400. Trả tiền cũng
  không làm archive L5 tự có thêm level vốn không được ghi nhận.

### 4. Disk và kiểm định mẫu

| Mẫu incremental_book_L2 | Rows | gzip tải về (byte) | CSV sau giải nén (byte) |
|---|---:|---:|---:|
| Tất cả 22 ETH spreads active trong catalog ngày 01/11/2026 | 210.470 | 1.177.366 | 20.113.311 |
| ETH-USDT_ETH-USDT-SWAP, 01/01/2025 | 198.141 | 848.204 | 17.507.136 |
| ETH-USDT_ETH-USDT-SWAP, 01/01/2024 | 3.785 | 19.121 | 332.697 |
| Tổng 24 file L2 | 412.396 | 2.044.691 | 37.953.144 |

Trong 22 file ngày 01/11, **17 có rows, 5 gzip rỗng** (20 byte/file). Không
coi file rỗng là đủ dữ liệu, cũng không tự kết luận là lỗi collector. Mẫu
book_ticker có 1.663 dòng/16.860 byte gzip; mẫu trades của spread linear ngày
đó rỗng. Không biến im lặng thành bằng chứng book/trade continuity.

Kiểm tra đã chạy:

- Source script parse/syntax và ba synthetic cursor/error cases pass.
- Cả 26 response file CSV/gzip ngày free có MD5 khớp và gzip EOF/CRC pass,
  gồm cả các gzip rỗng; kiểm tra schema, symbol, UTC local-day identity,
  local timestamp không lùi trên những file có rows.
- Chẩn đoán stdlib chỉ đọc 19 L2 file không rỗng: **412.396 rows**, số finite,
  quantity không âm, scale9 signed i64 chuyển chính xác; không mất precision.
- Atomic snapshot grouping theo local_timestamp, physical source order:
  không thấy crossed book trong mẫu; max 5 bid và 5 ask. Giá spread âm là
  hợp lệ, không xoá/clip. Tất cả rows L2 mẫu là snapshots, không giả làm
  incremental native sequence feed.
- Chưa chứng nhận disconnect/sequence completeness: normalized CSV không có
  disconnect events. Numeric pass không phải chứng nhận mô phỏng queue/fill.

**Chưa có số đo Parquet/DuckDB mới.** Code đo offline đã chuẩn bị, nhưng launcher
từ chối vì slot đang được dùng; không chạy ngoài wrapper và không dựng image
khác. Không báo `PASS`, tỷ lệ nén hoặc query timing khi chưa thực thi.
Parquet thường nhỏ hơn CSV plain nhưng **không được mặc định nhỏ hơn gzip**;
phải đo lại sau khi có slot. Metadata báo MD5 của toàn file gzip, không phải
checksum của dữ liệu canonical đã chuyển đổi.

Disk forecast chỉ là sensitivity, chưa phải capacity gate:

- Nếu nguyên universe/day đều giống ngày 01/11, 679 ngày 01/01/2025 đến
  10/11/2026 sẽ ~**0,745 GiB gzip**; hoạt động 10× là 7,45 GiB, 50× là
  37,23 GiB. **Không gọi đây là range đã chứng minh hoặc upper bound.**
- Chỉ riêng linear ngày 01/01/2025 đã nặng gấp ~40,6 lần linear 01/11/2026;
  universe/số level/thanh khoản thay đổi mạnh. Không nhân ngày yên ắng làm
  cam kết disk full history, và chưa cộng Parquet, evidence/working set.
- Với 1.180 GiB free hiện tại, vấn đề chốt trước là **quyền historical và
  depth/semantics**, chưa có bằng chứng Nitro là nút thắt disk.

### 5. Đề xuất tiếp theo — chưa tự mở scope

1. Khi slot rảnh, chạy đúng offline Parquet measurement đã chuẩn bị trên 19
   file không rỗng hiện có, không tải thêm. Numeric typed scale9, microsecond
   timestamps, source-row identity, Zstd6; kiểm tra readback digest, row groups,
   projection/range và fetchmany(512), đo RSS/disk/query thực. Nếu quá cap hoặc
   chưa pass thì giữ mẫu và fail closed, chưa publish.
2. Ưu tiên packet free RFQ executions: older-cursor đến EOF hoặc finite budget
   được duyệt, checkpoint raw receipt trước cursor, dedupe package/leg, không
   synthetic quote. Không khẳng định API có từ 2023 khi chưa đi tới đó.
3. Dùng **01/11/2026**, nằm trong CORE30 hiện có, để pilot so sánh CLOB legs
   và native Nitro L5 miễn phí; RFQ executed packages cùng ngày là diagnostic
   bổ sung, không phải executable RFQ quote history. Contract phải tách rõ
   native atomic spread và synthetic legs, đơn vị, event/local time, depth,
   missing/disconnect và known coverage. Không cần mua dữ liệu để làm pilot này.
4. Free Nitro forward capture là một packet riêng sau khi xác minh channel/
   quyền/sequence/đơn vị, có retention/quota và backpressure; không backdate
   recorder thành historical. Full continuous old Nitro history vẫn cần một
   nguồn archive có quyền, hoặc chấp nhận phạm vi rời rạc. Nếu bắt buộc L100,
   Tardis Nitro L5 hiện tại không đáp ứng dù có paid plan.

Batch conversion cũ vẫn chạy không can thiệp: tại 15:03 VN tiến độ **39/60**,
`RUNNING`, checkpoint `ETH-USD-futureschain-2026-10-24`. Không sửa pin R,
không sửa manifest, không cài reader, không đẩy Git hoặc mở thêm backfill.
