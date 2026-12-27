# RFQ/Nitro private reader acceptance — 11/11/2026

Kết quả: **PRIVATE_READER_FIXTURES_AND_BOUNDED_REAL_READ_PASS**.
Không phải công bố endpoint, chứng nhận đủ lịch sử hay bật updater dài hạn.
B0 giữ nguyên `pass_with_accepted_waivers`.

## Quyền và tài nguyên đã dùng

Bobby duyệt ngoại lệ một lần sau khi xác nhận host còn CPU/RAM nhưng khóa
`primus-build` bị lệnh Git của phiên khác giữ. Không kill Git, unlink khóa,
thay launcher hoặc sửa policy lâu dài. Ngoại lệ hiện đã dùng xong.

- Transient unit: `primus-build-hmd-liquidity-reader-check-20261111-v1.service`.
- UID/GID Bobby1000; parent `/primus.slice/primus-build.slice`, aggregate
  CPU3/memory.high6GiB/max8GiB đã kiểm trước launch, không thay đổi.
- Child CPUQuota100%, memory.high768MiB/max1GiB/swap0,128tasks,
  RuntimeMaxSec120, TimeoutStopSec5, Restart=no.
- NoNewPrivileges, ProtectSystem=strict, ProtectHome=read-only,
  ProtectControlGroups, PrivateTmp, PrivateNetwork, chỉ AF_UNIX;
  runtime project read-only. Fixture chỉ ghi thư mục tạm riêng và được dọn.
- Harness tự giới hạn affinity1CPU,60CPU-s,90s alarm,1.5GiB address space;
  đây là virtual address-space limit, KHÔNG thay cho1GiB cgroup RAM cap.
- Khởi chạy18:40:56VN, kết thúc18:42:20VN (11:40:56..11:42:20UTC).
  Journal ghi `Deactivated successfully`, CPU toàn unit10.836s. Unit transient
  được systemd thu hồi tự nhiên; các giá trị mặc định khi query unit đã mất
  KHÔNG mô tả giới hạn lúc nó chạy. Không còn test background phải chờ.

## Tests và query thực tế

13/13 fixtures PASS trong1.366s, không skip: exact Decimal/signed prices,
schema khớp frozen writer, order/tied timestamp/half-open range, query-bound
cursor, snapshot loại cả backfill mới lẫn late materialization, corruption,
row/byte bounds, candle timeframe, sample không qualified bị từ chối, không
tạo root mới và không sửa accounting.

| Query trên dữ liệu thật | Rows | Pages | Page/read-check time | Query đã hết snapshot? |
| --- | ---: | ---: | ---: | --- |
| RFQ package, ETH_PACKAGE | 2 | 1 | 0.0060s | Có |
| RFQ leg, ETH-USDT | 5 | 1 | 0.0065s | Có |
| Nitro primary spread1m | 60 | 4 | 0.0387s | Có |
| Nitro primary spread1Dutc | 32 | 2 | 0.1108s | Có |
| Nitro L5, ETH-USD-SWAP_ETH-USD-261127 | 64 | 4 | 0.0721s | Chưa; dừng đúng cap |

Primary spread: `ETH-USDT_ETH-USDT-SWAP`. Mỗi case tối đa4pages,
16rows/256KiB output mỗi page; L5 cursor còn tiếp là đúng, không phải mất data.
Tổng163rows/12pages,1044633bytes part checksums. Mỗi row đối chiếu identity,
event range/order, toàn bộ payload JSON,7financial Decimal fields và từng
native bid/ask level với source SQLite read-only. Không dùng SQLite payload
làm output thay cho Parquet. Không có network/canonical writes/manifest edits.

- PyArrow24.0.0 trong môi trường Pool Alpha đã có; không install/update deps.
- Peak process RSS131366912bytes (~125.28MiB); đây không phải peak cgroup
  memory gồm page cache. Một sample MemoryCurrent trong lúc chạy345374720bytes
  (~329.38MiB), không phải đo peak toàn lượt.
- End-to-end83.374466576s; process CPU10.688062s. Số page/read-check time
  trong bảng KHÔNG gồm setup/khám phá min/max của từng series. Không dùng nó
  để quảng cáo toàn query discovery chỉ mất vài ms hoặc benchmark full history.
- Khám phá range hiện đọc private ledger và lọc candle bar qua JSON. Public
  release cần coverage/catalogue materialized và index có bar, không scan
  payload cả series mỗi lần mở query. Chưa sửa index của worker đang chạy.

Source hashes đã chạy:

```text
reader_candidate.py  328304cf0ad5f6082285d4e45a6fbc96b46e139b181af3120d0ed20e3008298a
test_reader_candidate.py  62b92c88dba3944dacd199fdf44a2c17f04a0e58326c8849d3df22a2e7472347
reader_candidate.v1.json  34eab8ef2a018dd9c559013bfd7a2c4666a34cff52d3c8dc5e9bbac29185c37a
check_reader_candidate.py  0a9b6e980022bee41e37b711fddf417d0d7d04081c4f3b17333f7f5398906047
```

Journal gốc còn tại:

```bash
sudo journalctl -u primus-build-hmd-liquidity-reader-check-20261111-v1.service \
  --no-pager -o short-iso
```

## Giữ nguyên job nền và resource hygiene

Sau lượt kiểm chứng: FULL30 RUNNING attempt32,57/60. Queue R SHA
`8474aad4bba5a33292f45a27beb08236844495c683ec37c5df47e4f18dbf3051`,124pins
đều khớp. Không sửa frozen converter, queue, manifest, quota hay deadline;
không coi private reader test là acceptance cho R. R vẫn phải tự qua60/60,
native acceptance, clean exit và các gate đã duyệt.

Disk sau lượt: volume `/dev/sda` available1266445606912bytes; local `/dev/vda1`
available247589146624bytes. Đây là snapshot toàn host, không phải dung lượng
test làm tăng/giảm khi các job khác cũng chạy. Không build image/cache mới,
không nhân đôi dataset, không xoá raw/checkpoint/partials. PrivateTmp/unit
tạm được systemd thu hồi; evidence và source vẫn giữ để audit.

## Tiếp theo

[Contract candidate](OKX_RFQ_NITRO_CONSUMER_CONTRACT_CANDIDATE.md) và
[packet công bố dự thảo](OKX_RFQ_NITRO_RELEASE_PACKET_20261111.md) tách rõ
RFQ prints, Nitro candles và observed L5. Public release, consumer install,
full integrity/coverage audit và incremental dài hạn chưa thực hiện; không
cấp researcher quyền đọc private state hay dùng lại exception test này.
