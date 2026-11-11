# RFQ / Nitro — contract và reader chuẩn bị offline

Trạng thái: **PRIVATE CANDIDATE đã pass kiểm chứng hữu hạn, chưa công bố endpoint dùng chung**.
Owner duyệt chuẩn bị song song với khôi phục FULL30 ngày11/11/2026, không
duyệt tự sửa `data_loader`, wheel, manifest, môi trường user hoặc bật daemon.

Nguồn chuẩn: guide OKX thống nhất§8.5/§9/§44–45 và
[pilot/evidence](OKX_ETH_LIQUIDITY_PILOT_20261111.md).
Contract máy đọc: [reader_candidate.v1.json](configs/liquidity_pilot/reader_candidate.v1.json).

## Capabilities thực tế

| Loại | Dùng được cho nghiên cứu | Không được suy diễn |
| --- | --- | --- |
| RFQ package + toàn bộ legs | Giá thực thi package/leg, quy mô native, cấu trúc chiến lược; so sánh với CLOB có kiểm soát thời gian/units | Firm quotes, quotes tài khoản thực sự nhận được, eligibility, quote validity/revoke, guaranteed fill |
| Nitro daily/1m candles | Spread/basis OHLCV native và lịch sử signed price; chỉ candle đã confirm | Lịch sử bid/ask/depth, giá luôn có thể giao dịch, volume mặc định là ETH |
| Nitro L5 native mới capture | BBO/depth tới5level mỗi phía khi thực sự quan sát được; giữ snapshot/cadence/gap | Full historical book từ2024, L100, queue/latency/fill hoặc dữ liệu trong đoạn mất kết nối |
| Nitro native trades | Dùng các trade thực sự thu được, không lấy candle thay thế | Subscription ACK là bằng chứng đã có trade history; hiện snapshot báo cáo chưa có trade |
| Catalogue metadata | Mapping spread/legs/size currency/listing/expiry theo lần quan sát | Rules/tick/lot vintage đã biết ở mọi thời điểm lịch sử |
| Mẫu Nitro free01/11 | Forensic candidate41.384rows, raw giữ nguyên | Replay đã qualified: hiện duplicate/out-of-order boundary vẫn block |

RFQ public executions có mô hình availability **execution+15phút**, không phải
timestamp publication đã quan sát. Không cho strategy dùng print tại execution
time như một quote đã biết. Timestamp event, received, ingested, modeled
availability và provenance/quality nằm trong schema/payload; không thay thế
cho nhau. Khi so sánh với CLOB phải tách venue/product/coin-vs-contract units,
package ratios và cùng knowledge-time policy. Không convert kinh tế bằng một
hệ số hiện tại áp ngược lịch sử. Public prints chỉ hỗ trợ diagnostics, không
chứng minh exact RFQ execution alternative.

## API candidate đã viết, chưa phải API public

[reader_candidate.py](collectors/okx/liquidity_pilot/reader_candidate.py) có
`PrivateLiquidityParquetReader.page(...)`, chỉ đọc. Nó dùng SQLite private
như range/receipt index; **giá/quantity trả về từ Parquet typed đã kiểm hash**.
Không gọi `Store`, không tạo root/DB, không network, không rewrite dữ liệu.

- Bắt buộc dataset, instrument và UTC `[start_ms,end_ms)`; candles bắt buộc
  `bar='1m'` hoặc `'1Dutc'`, không trộn timeframe.
- Sort `(event_ts_ms,row_id)`, khác ingest order của backfill đi lùi. Revisions
  vẫn riêng, không silently last-wins.
- Mặc định512rows/1MiB output; tối đa4096rows/8MiB. Xử lý lần lượt các part,
  không concat toàn bộ datetime range vào RAM. Full-part checksum tối đa
  128MiB/page, input file32MiB, Arrow part16MiB, time guard cooperative10s.
- Cursor gắn query/collection, keyset cuối và **hai watermark**: max record ID
  cùng max materialized-part rowid. Các record mới hoặc row cũ mới chuyển sang
  Parquet không chèn vào giữa một lượt pagination; mở query mới để thấy chúng.
- Kiểm full SHA256/size/exact schema/footer/receipt trước khi trả dữ liệu;
  signed prices và Decimal128(38,18) giữ nguyên. Không có arbitrary SQL input.
- Chỉ đọc phần đã materialize trong snapshot. Không gọi pending SQLite rows
  là mất dữ liệu, nhưng cũng không âm thầm coi chúng đã có trong Parquet.
- Không đưa mẫu Tardis đang block vào danh sách dataset hỗ trợ.

Ví dụ dưới chỉ cho **operator ở source checkout**, không hướng dẫn Thanhvuong
đi vào private state. Đây là candidate đã pass kiểm chứng hữu hạn, không phải snippet
`from data_loader import ...` đã được công bố:

```python
from collectors.okx.liquidity_pilot.reader_candidate import PrivateLiquidityParquetReader

reader = PrivateLiquidityParquetReader(
    '/srv/primus/historical-market-data/state/okx_historical/'
    'phase_eth_liquidity/20261111-v1'
)
page = reader.page(
    dataset='rfq_leg', instrument='ETH-USDT',
    start_ms=1654819200000, end_ms=1654905600000,
    max_rows=128, max_bytes=1024*1024,
)
table = page['table']  # Arrow, Decimal chính xác; xử lý và giải phóng từng page.
# Trang sau: giữ dataset/instrument/range/bar, truyền cursor=page['cursor'].
# cursor=None trong response nghĩa là hết snapshot của query, không phải source EOF.
```

Private helper cũ `iter_private` vẫn có và đã được test trước, nhưng keyset
theo ingest row ID/SQLite payload. Không mô tả nó như reader Parquet theo event
time. Prototype mới bổ sung hướng chuẩn bị cho việc đọc typed Parquet.

## Kiểm thử và giới hạn release

- AST source PASS.13fixture codec tests đã viết: exact decimals, schema so với
  writer hiện tại, chronological/tied-time/half-open queries, cursor binding,
  new older backfill, late materialization, corruption/byte bounds, candle
  timeframe, unsupported sample, không tạo root và không sửa accounting.
- Lần chuẩn bị trước: shared slot trả75, finite waits hết hạn124; khi đó
  codec tests thực sự NOT_RUN. Sau đó Bobby duyệt riêng ngoại lệ MỘT LẦN,
  không thay đổi launcher/chính sách chung hay dừng lệnh Git của phiên khác.
- **13/13 codec fixtures PASS, zero skips**,1.366s;5query Parquet thật PASS
  ngày11/11/2026 lúc18:42:20VN.163rows/12pages được đối chiếu với source
  index/payload, exact Decimal và native bid/ask levels.83.374s end-to-end,
  10.688CPU-s,131366912bytes peak process RSS (~125.28MiB), Arrow24.0.0.
  Job UID Bobby,1CPU/1GiB/120s nằm dưới tổng primus-build.slice3CPU/8GiB,
  network riêng bị cô lập, runtime read-only; kết thúc thành công, không retry.
  Đây là **private bounded reader acceptance**, không phải full-history audit,
  public endpoint acceptance hoặc quyền tự công bố/cài wheel/bật updater.
  [Báo cáo kiểm chứng](OKX_RFQ_NITRO_READER_ACCEPTANCE_20261111.md).
-9stdlib checkpoint-recovery tests PASS; chúng không thay thế13codec tests.
 37source/overlap tests và actual3751part backlog audit trước đó là bằng chứng
 collector, không tự chứng nhận reader prototype mới.

Lệnh khi slot trống, chạy với Bobby, không sudo:

```bash
cd /home/bobby/historical_market_data
/usr/local/bin/primus-build -- /home/bobby/pool_alpha/.venv/bin/python -B \
  -m unittest tests.liquidity_pilot.test_reader_candidate
```

Public release tiếp theo phải có immutable **public read index** + receipts/
capabilities/coverage, kiểm schema/actual query/chunk/cursor/memory, rồi thêm
dataset vào manifest dưới lock/CAS và xuất SDK/wheel additive. Không cấp ACL
đọc operator SQLite cho researcher để bypass bước này. Tên class public sẽ
chốt trong release contract; hiện chưa có `OkxRfq*`/`OkxNitro*` được export trong
`data_loader`. Endpoint cũ giữ nguyên.

[Dự thảo packet công bố riêng](OKX_RFQ_NITRO_RELEASE_PACKET_20261111.md)
mô tả phạm vi, index tối ưu, gate và giới hạn cần duyệt. Chưa có quyền thực
thi packet đó; không tự động dùng lại pin/approval của native derivatives R.

Incremental dài hạn là packet operations riêng: cadence/backoff/rate quota,
checkpoint overlap/no-reset, fresh data/connection-gap heartbeat, finite disk
retention và reconnect evidence. Pilot hiện tại chỉ có deadline hữu hạn, không
được trình bày là service cập nhật vĩnh viễn đã bật.
