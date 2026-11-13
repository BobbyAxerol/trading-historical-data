# V03 — OKX 1m song song Binance: nguồn, backfill và checkpoint

13/11/2026, giờ Việt Nam. Đây là nhánh **OHLCV 1m**, không phải job daily V02,
không thay Binance và không dùng lại quota V02/R2/N/S1/T1. Code được chuẩn bị
song song; writer mới chỉ được kích hoạt sau R2 thực sự dừng và đủ năm lease.

## 1. Chốt scope, không thu hẹp thành daily/metrics

Ưu tiên 1: `BTC-USDT-SWAP`, `ETH-USDT-SWAP`, `SOL-USDT-SWAP`,
`BNB-USDT-SWAP`, `DOGE-USDT-SWAP`, native **1m**. Khi query mới resample;
không lưu nhân bản mọi timeframe. Sau core5, trong quota còn lại: BTC/ETH spot
và từng BTC/ETH delivery có ID/expiry bằng chứng. Không tự thêm broad-universe
1m, BETH/inverse swap, orderbook, options hay nguồn trả phí vào packet này.

Khoảng archive đích hữu hạn: **01/07/2023 00:00 UTC → 12/11/2026 00:00 UTC
(end exclusive)**, nghĩa là tới hết ngày UTC 11/11 nếu nguồn thực sự có.
Đây không phải bằng chứng earliest EOF: phần REST cũ hơn archive cần source
probe/coverage riêng; không gắn nhãn “full historical” chỉ vì tới floor này.

## 2. Đã kiểm gì, chưa kiểm gì

Read-only V01 registry rehash ở
`state/okx_historical/phase_venue_compat/20261113-probe-v1`, không GET mới:

| Input | SHA256 | Bytes |
| --- | --- | ---: |
| response-01 / SPOT | `9b15b066ac25aa68c51be1b63ccaa66a82cf5555740e4372c8a98cfb94214abc` | 1.331.747 |
| response-02 / SWAP | `bfd686400b46c83f58bd072595eb0676a62305fc479d850a4a09e6ed81ce734e` | 583.112 |
| response-03 / FUTURES | `82d2c2104eade35954644f500ff7da5eee7a58760ba06d0a1bac8bf2da4e224e` | 321.971 |

Core5 và BTC/ETH spot đều có native ID trong registry giữ lại. Delivery hiện
thấy sáu expiry cho mỗi BTC/ETH USD: 261127, 261225, 270326, 270625, 270924,
271231. **12 current ID không chứng minh toàn bộ delivery đã đáo hạn**.

Catalogue S1 giữ lại có 31 ngày-file/module2 cho ETH-USDT spot, BETH-ETH,
ETH-USDT swap, ETH-USD swap, ETH-USD delivery/options. Đây là **listing**, không
phải payload proof mới cho BTC/SOL/BNB/DOGE và không phải receipt accepted.
Planner không tự bỏ qua dữ liệu chỉ vì một job T1 đang/đã ghi chúng.

## 3. Nguồn chính thức và cách hiểu

- [Historical market data](https://www.okx.com/historical-data) công bố lịch sử
  nến từ tháng 07/2023; không bảo đảm từng instrument đều đủ toàn kỳ.
- [Catalogue API](https://www.okx.com/docs-v5/en/#order-book-trading-public-data-get-historical-market-data):
  module `2` là 1m; daily/monthly, tối đa 10 bucket mỗi request; source mô tả
  availability biến đổi và lịch T+2. Catalogue không chứng nhận nội dung ZIP.
- [Hướng dẫn tải nến](https://www.okx.com/en-gb/help/candlestick-faqs-and-settings)
  mô tả ngày-file 16:00 UTC hôm trước tới 15:59 UTC ngày ghi trên file.
- [History candles REST](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-get-candlesticks-history):
  native nine-field candle gồm ba volume, confirm và pagination timestamp.
  Dùng chính native amounts, không nhân giá close để dựng quote volume.

Hệ quả: file-day 11/11 chỉ kết thúc 11/11 16:00 UTC. Muốn đủ ngày UTC 11/11
còn cần phần ngày-file 12/11 hoặc nguồn REST được kiểm riêng. Nếu source chưa
phát hành, ghi gap chính xác; không dịch boundary để tạo PASS. Monthly archive
của tháng đang chạy cũng không mặc định đã sẵn: dùng completed months trước,
daily cho tháng cuối. Tất cả timestamp từ `open_time` là Unix ms; UTC+8 chỉ là
ranh bucket nguồn, **không cộng thêm tám giờ vào timestamp dữ liệu**.

## 4. Kiến trúc code bổ sung

`collectors/okx/venue_minute_plan.py` là pure planner, không IO/network:

1. `minute_scope`: native ID cụ thể, không tạo synthetic delivery theo lịch.
2. `capture_catalog_requests`: completed-month monthly + partial-month daily,
   reuse grammar `catalog.validate_catalog_request`.
3. `plan_backfill`: re-decode raw catalogue bằng decoder hiện hữu; gộp một file
   family cho nhiều delivery selection, không download cùng file nhiều lần.
4. Trừ `AcceptedInterval` đã pin receipt/snapshot/native-unit/exact/coverage
   audit. Chỉ min/max timestamp, pending hoặc draft không đủ để skip.
5. Core5 trước; fair theo tháng cũ→mới, rồi thứ tự core. Spot/delivery sau.
   Tối đa 512 task/file, vẫn bị giới hạn **600 GET tổng** của execution packet.
6. Catalogue thiếu hoặc cap còn lại thành `unresolved_intervals`, không EOF.

`collectors/okx/venue_minute_capture.py` nhận ZIP đã được caller tải và debit:

```python
receipt = convert_archive(
    retained_zip, catalog_item, new_candidate_dir,
    instruments=reviewed_instruments,
    selections=task["selections"],
    observed_ms=observed_ms,
    raw_sha256=pinned_raw_sha256,
    guard=guard,  # callable không tham số; caller throttle kiểm tra metadata
)
```

Converter không transport, không tự launch/retry. Header lấy đúng profile T1
đã quan sát, không strip/đoán alias:

```text
instrument_name,open,high,low,close,vol,vol_ccy,vol_quote,open_time,confirm
```

`normalize_archive_minute` tái dùng `normalize_candle`: spot base=`vol`;
derivatives base=`vol_ccy`, native=`vol` CONTRACTS; quote=`vol_quote`.
Không dùng ctVal hiện tại, không invent trade count/taker volume. Canonical
candidate typed Decimal128(price18/amount24), Zstd6; overflow/scale mất giá trị
phải dừng, không float/round. Public reader acceptance dùng contract riêng;
private staging không tự trở thành endpoint đã công bố.

Một file nguồn → một Parquet nhiều row-group, mặc định 8.192 rows/group và
hard cap 65.536 rows/8 MiB Arrow mỗi group. Khi group vượt byte cap thì chia
trước ghi. Không tạo một file/page, không rewrite toàn tháng mỗi nến. SQLite
on-disk kiểm selected duplicate; identical ghi nhận/dedupe, conflicting value
dừng giữ bằng chứng. Full ZIP CRC/EOF, từng group exact readback, fsync/rename
phải xong **trước receipt**. Gap minutes đếm chính xác bằng iterator SQLite,
chỉ 32 ví dụ đầu trong report; không materialize cả timestamp set vào RAM.

Unknown expired delivery trong family archive: kiểm native shape/OHLC/time,
giữ raw và report ID chưa qualified; không đoán expiry/listing để công bố.
Cross-file revision reconciliation và historical membership là gate acceptance
sau writer dừng, không được đánh đồng với capture thành công.

## 5. Execution card — đủ 12 mục

1. **Status/approval/action:** owner đã duyệt packet runtime V03 riêng. Các
   helper ở đây không tự kích hoạt; launcher của main-agent quản lý frozen
   source, one-use registration và guards.
2. **Goal:** core5 1m, native base/quote volumes, reuse và coverage minh bạch.
3. **Scope:** cửa sổ §1, core5 trước, BTC/ETH spot/concrete delivery sau trong
   phần quota còn lại; không orderbook/options/broad minute universe.
4. **Inputs/pins:** V01 registry/source catalogue mới, raw ZIP SHA, exact ID/
   expiry, accepted interval receipts; current manifest chỉ đọc.
5. **Guide:** [venue guide V03](OKX_OHLCV_METRICS_UNIVERSE_V1_20261113.md#v03),
   unified guide §§5/8/9/22/26; nguồn tại §3.
6. **Deliverables:** raw retained, per-file Parquet, exact receipt/hash,
   native overlap tối đa3rows/selectedID (≤64IDs/file, hard cap256samples),
   per-ID gaps/unavailable ledger. Mỗi ID có rows phải có REST proof riêng;
   sample của contract đầu tiên không đủ qualify toàn family file.
7. **Order:** full matching tests → R2 actual exit/free leases → fresh guards
   → freeze source/one-use registration → catalogue → bounded capture/convert
   → exact REST overlap → settled candidate report. Không sửa worker R2.
8. **Tests:** planner/capture fixture: UTC vs UTC+8, month/day, exact units,
   duplicate/revision, quota, CRC/schema/precision, crash-before-receipt,
   native overlap evidence và missing delivery metadata. **Nguồn đã viết;
   kết quả fixture sẽ do main-agent chạy dưới `primus-build` và ghi riêng.**
9. **Resources:** **2 CPU/2 GiB/noSwap/128 PIDs; 4h, 7.200 CPU-s gồm tests;
   ≤600 tổng GET, ≤1 GET/s; 4 GiB response, 12 GiB ALL output, 16 GiB read/
   expanded**. Per-file≤512 MiB raw/2 GiB expanded/2 GiB output/128 MiB ledger,
   thêm trần global remaining; năm lease, volume≥305 GiB/local≥105 GiB và
   ≥100k inode, exact mount/pins/fresh health. Không dùng quota R2/N.
10. **Exit:** candidate có per-file native proof/CRC/hash/exact precision và
    coverage flags thật, hoặc bounded partial stop; chưa manifest/publication.
11. **Stop/recovery:** source/health/pin/lease/limit/OOM failure dừng, giữ raw/
    partial/checkpoint; không tự retry/reset/deadline extension. Không hotpatch,
    build/pull image, raw prune, user-env install hay permanent updater.
12. **Evidence/next:** báo actual source/task/cost/rows/bytes/gaps; A1/V04 audit,
    bounded DuckDB benchmark và publication exact gate sau writer dừng sạch.

### Tình trạng implementation tại handoff

Năm file mới: planner/capture, hai fixture module và guide này. AST của bốn
Python files đã kiểm; chưa tự chạy market-data job hoặc fixture nặng ở subagent.
Không runtime writes/provider GET/canonical mutation do nhánh source này;
không commit/push. Main-agent tổng hợp matching tests và bằng chứng thực thi.
`proposed_packet_limits()` 160GET là proposal nhỏ lịch sử; execution hiện tại
dùng **`approved_execution_limits()` 600GET**, không lấy grant cũ để reset.
