# OKX native ETH options/delivery — bản công bố cho consumer

## 1. Kết quả thực tế

**PUBLISHED_NATIVE_ETH_DERIVATIVES**, hoàn tất **20:26:40 ngày11/11/2026 VN**.
Dataset `okx_eth_coin_derivatives_v1` đã được thêm vào manifest canonical;
12dataset cũ và build identities được giữ nguyên. R không còn ở trạng thái
candidate/WAIT_BATCH. Các log tiến độ trước giờ này được giữ làm lịch sử.

- Capture: **05/10–03/11/2026 UTC**,60family/day files,2.649instruments,
  24.091member-days,1.158.071.239native messages,141.396row groups.
- Parquet:19.376.768.541bytes; tất cả60file canonical vẫn cùng inode với
  candidate đã kiểm chứng. Không copy/re-encode payload, không tải lại dữ liệu.
-85installed tests PASS/0skip;60full SHA/schema/footer PASS; C/P/delivery,
  observed BBO, chunk/cursor và legacy smoke PASS trong acceptance gốc.
- Lượt chốt v7:20:26:11–20:26:40VN, service exit0,27,243CPU-s. CPU tính
  trong receipt27,211379s +765s debit bảo thủ trước đó <1500s tổng đã duyệt.
- Bobby UID1000 và Thanhvuong UID1001 đều PASS actual endpoint cho Call,
  Put và delivery. Thanhvuong đọc được canonical, không ghi Parquet/storage
  và không được truy cập private operator state. Không sửa venv/kernel của ai.

Manifest trước:
`a8c8ab8efda86c767728eafb8429aa40f8bffba9a46a88c25893f41013588c49`.
Manifest ngay sau CAS:
`2f899dd6b8ada84c66c57e13ca8737218dcfa95da7f69c21e9a29bad03f9cd8f`.
Đây là identity tại lần công bố, không phải quyền tự ghim theo manifest mới nhất.

## 2. Artifact và môi trường từng user

Consumer tiếp tục dùng logical root:
`/srv/primus/historical-market-data/storage`.
Không dùng đường vật lý `/mnt/...` và không trỏ vào `state/`.

Wheel công khai, đọc được qua reader group:

```text
/srv/primus/historical-market-data/storage/crypto/okx/eth_coin_derivatives/version=v1/snapshot=20261111T123357Z/primus_historical_market_data-0.1.0rc8-py3-none-any.whl
SHA256:39ea676234113d33d70ef0f421512451a372328aa94c3738934cff810ae00ab6
```

Wheel81703bytes được tái sử dụng nguyên vẹn; không build wheel/image mới.
Các kiểm tra actual-user đã import chính wheel này với dependency của từng
user; điều đó KHÔNG có nghĩa wheel đã được cài tự động vào venv của họ.

Bobby/Thanhvuong hoặc service owner tự nâng cấp trong môi trường riêng,
không sudo/global pip. Với project do `uv` quản lý, từ thư mục project:

```bash
uv add /srv/primus/historical-market-data/storage/crypto/okx/eth_coin_derivatives/version=v1/snapshot=20261111T123357Z/primus_historical_market_data-0.1.0rc8-py3-none-any.whl
export HISTORICAL_MARKET_DATA_ROOT=/srv/primus/historical-market-data/storage
```

Lệnh `uv add` là hành động của environment owner, cập nhật dependency/lock
của project đó. Không dùng pip tự phát rồi `uv sync` với lock cũ. Nếu dùng
venv không quản lý bằng uv, dùng `python -m pip install <wheel ở trên>` trong
venv của chính user. Restart notebook kernel đã import wheel cũ. Guide này
không tự thực thi bất kỳ lệnh cài đặt nào.

Container/service phải cài artifact trong môi trường riêng và mount canonical
storage **read-only**, với supplemental reader GID996 nếu cần. Không mount
private state/logs và không cấp quyền ghi storage. Thanhvuong dùng chính
`/home/thanhvuong/pool_alpha`/venv của mình, không cần dùng venv của Bobby.

## 3. Endpoint ổn định và cách đọc giới hạn RAM

Import vẫn qua `data_loader`; tương đương namespace
`primus.historical_market_data`. Đây là Python API, không phải HTTP endpoint.
Ví dụ delivery dưới đây dùng đúng một cửa sổ1ms đã được actual-user smoke:

```python
from data_loader import HistoricalDataCoverage, HistoricalOrderBook

root = "/srv/primus/historical-market-data/storage"
request = dict(
    venue="OKX", instruments=["ETH-USD-261225"],
    start_date="2026-10-05T00:00:00.005Z",
    end_date="2026-10-05T00:00:00.006Z",
    end_exclusive=True, depth=100, check_val=True,
)
coverage = HistoricalDataCoverage(storage_root=root).check(request)
coverage.require("book_replay").require("native_quantity")
with HistoricalOrderBook(storage_root=root).open_replay(
    **request, target_bytes=256*1024,
) as replay:
    for batch in replay.iter_batches(max_rows=16):
        print(batch.num_rows, batch.schema.metadata)
        cursor = replay.continuation
        # Xử lý rồi thả batch; không list/concat toàn bộ datetime range.
```

Chọn contract/date theo coverage thực tế. Full-chain30ngày không có nghĩa
mỗi contract có30ngày; mỗi request phải nằm trọn trong một accepted interval.
Không nối qua ngày thiếu, dùng snapshot tương lai hoặc giả định midnight.
Cursor gắn request/release và là vị trí input đã giao, không phải ACK/commit
của engine. Đọc tiếp cùng request bằng `after=cursor`; consumer phải tự lưu
state/output và input cursor nhất quán. Xem contract cho protocol ACK riêng.

Các route option đã được công bố cùng native book:

- `HistoricalOptionEvents.iter_batches(event_kind="book"|"quote")` với
  explicit option IDs; stream riêng từng instrument, không hứa global merge.
- `HistoricalOptionChain.load_asof(selection_policy="explicit_instruments",
  instruments=[...], max_quote_age_ms=...)`: observed BBO từ native book,
  past-only, kiểm stale/missing. Ví dụ/chữ ký chi tiết tại
  [consumer contract§6](OKX_INCREMENTAL_CONSUMER_CONTRACT.md#6-native-eth-optiondelivery-book-and-observed-bbo-contract).

Reader seek member/time/group, trả batch có trần byte/row, không tải toàn
chain/tháng vào RAM. `target_bytes` là output/backing-buffer ceiling, KHÔNG
là tổng RSS của process hay engine. Discovery metadata và consumer state có
chi phí riêng; R streaming planner không chứng minh constant-RAM arbitrary
whole-chain/multi-year discovery. Giữ admission và giới hạn RAM cho strategy.

## 4. Những capability không được ngầm suy ra

Quantity là **CONTRACTS**, không tự đổi sang ETH/USD. Giá option là ETH premium,
giá delivery là USD; book dùng exact int64 scale9, observed BBO dùng Decimal.
Không backdate ctVal/ctMult/tick rules hiện tại. Native source time là archive
push time; không có bằng chứng đầy đủ venue sequence/latency/queue/fill.

Automatic ATM±20% vẫn CHƯA mở: cần accepted causal fresh index1m, dated
identity/rules và held-leg coverage. Explicit-ID không đồng nghĩa auto-ATM.
`OkxIncrementalAdapter` hiện vẫn CORE-only; R không tự mở derivatives multi-leg.
RFQ/Nitro public index/wheel/CAS vẫn chưa hoàn tất dù28fixture đã pass.
Không tích hợp hoặc sửa code QuantBT/Portal trong gói R.

## 5. Bằng chứng, disk và bước tiếp

Private operator receipt:
`state/okx_historical/phase_h10_derivative_release/20261111-acceptance-finalization-v7/`
gồm packet/acceptance/actual-user-acl/actual-user-endpoints/publication JSON.
Consumer không cần và không được cấp quyền đọc thư mục này.

Sau publication, volume còn1.262.059.556.864bytes (~1,262TB decimal), local
còn247.551.397.888bytes. Đây là headroom đo thực, không phải disk tăng riêng
của lượt R. Payload tăng mới của R bằng0; metadata đã stage được rename
cùng volume, không nhân đôi275,5MB public index. Raw/partial/checkpoint và
failure evidence đều giữ nguyên; không có cleanup dữ liệu trong packet này.
Riêng v7 tạo5file evidence tổng30.368bytes. Không chạy thêm vòng full-hash
toàn60part; actual-user `check_val=True` vẫn đọc/checksum các part được truy
vấn theo hash-read envelope16GiB đã duyệt. Không diễn giải counter full60
rehash bằng0 thành lời hứa endpoint không đọc hay checksum payload.

Tiếp theo theo thứ tự đã duyệt: packet L public RFQ/Nitro acceptance/release;
H06/H07 causal references và ATM/held legs; H10 incremental operations; H09
finite ETH2025 batches dựa trên capacity đủ6nhóm. BTC/trước2025 tiếp tục hoãn.
B0 lịch sử giữ `pass_with_accepted_waivers`, không được diễn giải thành một
lần tái chứng nhận mọi nguồn.
