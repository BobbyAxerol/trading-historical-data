# Dự thảo packet L — công bố RFQ/Nitro hữu hạn

**DRAFT — CHƯA DUYỆT THỰC THI.** Chuẩn bị theo yêu cầu owner sau khi
13reader fixtures và5bounded real queries pass. Đây không phải packet R
native derivatives, không phải quyền publisher/updater hoặc pin mới.

## 1. Phạm vi và dữ liệu được đề xuất

Chỉ snapshot đã materialize từ finite ETH pilot `20261111-v1`; không fetch,
mở thêm BTC/đợt archive hay reset accounting. Hai dataset ID dưới đây là đề
xuất, chưa tồn tại như public exports:

- `okx_rfq_public_executions_v1`: public ETH packages, **mọi leg** của package
  kể cả mixed-underlying, cùng cursor/source anomaly. Public executions không
  phải quotes/eligibility/fill hay lịch sử RFQ firm bid/ask.
- `okx_nitro_market_history_v1`: confirmed native1m/UTCdaily candles, observed
  native L5/trades (chỉ khi có), catalogue observations và connection gaps.
  Không dùng candles để giả lập historical book. L5 chỉ từ capture thực tế;
  chưa có đường full historical Nitro book miễn phí đã qualified.

Loại mẫu Tardis đang SOURCE_QUALIFICATION_BLOCKED khỏi reader/release.
Không gọi subscription ACK là trade observation. Giữ signed spread prices,
Decimal128(38,18), source quantity/price units, package ratios và source IDs.
Không tự đổi coin/contract thành ETH/USD bằng rule hiện tại áp ngược lịch sử.

RFQ knowledge-time vẫn modeled execution+15minutes, không phải observed
publication. Giữ event/received/ingested/modeled timestamps riêng và quality
flags; không biến print thành quote khả dụng ở execution time. Metadata hiện
tại không chứng minh tick/lot/rules vintage. Consumer không được silently
forward-fill gap hoặc bỏ leg/anomaly chỉ để tạo backtest thuận tiện.

## 2. Kiến trúc storage/index/query

Một bản canonical typed Zstd Parquet; ưu tiên hardlink cùng filesystem những
part đã qualified thay vì copy/re-encode toàn bộ. Full SHA/schema/footer/
exact-readback receipt phải khớp. Giữ metadata writer-origin của file; public
capability envelope phải phân biệt origin PRIVATE với release acceptance,
không xoá/sửa metadata nhằm làm file private trông như đã public từ trước.

Public immutable locator index + root-relative receipts/coverage/profile nằm
dưới canonical storage, không symlink vào private state. Không cấp ACL cho
researcher đọc operator ledger, logs hoặc raw. Index chỉ các row thực sự có
trong snapshot materialization watermark; pending/source capture tiếp tục
được báo riêng. Index/row locator phải khớp toàn bộ Parquet, không chỉ5mẫu.

Public index đề xuất:

- Bounded SQLite read-only hoặc equivalent typed locator, không chứa secrets,
  đường dẫn host tuyệt đối hay private authority. Không dùng public reader để
  đọc mutable collector DB.
- Index `(dataset,instrument,bar,event_ts_ms,row_id)`; `bar` là column typed,
  không JSON scan. Catalogue coverage per-series/day có row count/min/max,
  quality/gap và part hashes, không quét hết history chỉ để tìm first/last.
- Parquet partition dataset/day; part statistics/locator để prune đúng phần
  cần đọc. Không eager-concat datetime range vào RAM. Không bắt buộc DuckDB
  scan full files cho truy vấn một vài event; nếu có SQL analytics path thì
  parameterized/time+instrument+bar pushdown,1thread/64MiB/spill bounded.
- Giữ giới hạn candidate: default512rows/1MiB, max4096rows/8MiB output,
  selected part32MiB/Arrow16MiB,128MiB full checksums/page, cooperative10s.
  Cursor keyset gắn immutable snapshot/query/index revision, range UTC `[a,b)`.
  Mở query mới để thấy batch incremental mới, không thay snapshot giữa trang.
- Không arbitrary SQL input, implicit resampling, dùng ingest order làm
  event/availability order hay tự chọn revision mới nhất mà không policy.

ABI dự kiến là bounded Arrow `page`/`iter_batches` qua class public RFQ và
Nitro riêng; tên class/export và chữ ký sẽ chốt trong implementation trước
release, chưa được quảng cáo là `from data_loader import ...` đã dùng được.
Contract/schema/provenance là ranh giới với QuantBT; không sửa code QuantBT.

## 3. Acceptance bắt buộc trước publication

1. Chốt immutable watermark/inventory/source/wheel/prior manifest hashes,
   actual coverage/EOF-vs-cap/gaps/zero-trade disposition. Dùng snapshot hữu
   hạn; không yêu cầu pilot live phải dừng hay biến pending thành mất data.
2. Full selected-part integrity/schema/footer/readback receipts, index-to-row
   completeness/uniqueness, native financial/level validation. Audit public
   payload/provenance để không lộ private path/credentials; giữ public raw
   provider JSON chỉ khi privacy/schema gate pass.
3.13candidate fixtures đã pass là baseline, KHÔNG thay thế public reader
   fixtures trên immutable index, additive exports và pinned installed wheel.
   Test cursor qua nhiều part/day/ties, checksum/index mutation/corruption,
   concurrent capture không đổi snapshot, empty/gap/revision semantics.
4. Bounded actual public queries đo cả discovery/page/RSS, đối chiếu nguồn;
   legacy loader regression và actual Bobby/Thanhvuong read/deny. Không cài
   wheel hay sửa venv/kernel của user trong publication packet.
5. Chỉ thêm đúng2dataset nếu tất cả gate pass, manifest lock/CAS từ exact
   prior được duyệt; giữ mọi old entry/build identity. Source/manifest drift
   thì stop, không auto-repin/rollback hay dùng pin của packet R cũ.

## 4. Phối hợp với R, tài nguyên và dừng lỗi

R vẫn chạy theo scope cũ. Chuẩn bị source/index offline có thể song song,
nhưng publisher mới phải chờ R settle; khi đó trình **hash prior thực tế**
và exact additive diff cho owner duyệt, không bind mù vào “latest”.

Giới hạn đề xuất cho một public-release packet tương lai:1CPU/1GiB/noSwap,
128tasks,300s/240CPU-s,128MiB metadata mới không gồm verified hardlinks,
volume free305GiB/local105GiB/100k inodes, fresh passing monitor. Chỉ dùng
deps/image hiện có, offline/no build/pull/install. Đây là QUOTA ĐỀ XUẤT,
chưa cấp quyền và chưa đảm bảo full integrity scan sẽ vừa; phải stat exact
inventory và giảm scope hoặc xin điều chỉnh hữu hạn nếu không vừa.

Failure giữ source/raw/parts/receipts, không xoá để ép fit; publication
post-CAS lỗi thì điều tra, không restore manifest cũ. Không automatic retry,
nguồn mới, raw retirement hay chỉnh worker/policy của project khác.

Updater dài hạn là packet riêng: cadence/rate/backoff, persisted request/
output quota, overlap/anomaly/cursor transaction, mount/disk/health guards,
observed WS gap/reconnect, checkpoint-before-incremental-publication và
retention được duyệt. Pilot hiện tại tiếp tục đến deadline cũ, không tự thành
service vĩnh viễn.

## 5. Tình trạng duyệt

Chỉ private operator acceptance tại
[báo cáo11/11](OKX_RFQ_NITRO_READER_ACCEPTANCE_20261111.md) đã hoàn tất.
Public index/export/wheel/ACL acceptance và CAS **NOT_RUN**. Owner duyệt
gói test một lần không đồng nghĩa duyệt packet L hoặc permanent updater.
Implementation/real immutable hashes sẽ được trình trước lần thực thi.
