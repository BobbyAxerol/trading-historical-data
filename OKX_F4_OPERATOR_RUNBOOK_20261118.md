# F4 — vận hành và preflight, 18/11/2026

## 1. Trạng thái thực, không phải chứng nhận commissioning

Snapshot kiểm tra lúc khoảng16:11UTC /23:11Việt Nam ngày18/11:

| Hạng mục | Đã xác minh |
| --- | --- |
| Source trước sửa preflight | Native2GiB PASS646/646, không OOM/restart |
| Hai lỗi preflight | Đã sửa ở `d16558e`;27 test nhẹ PASS/0skip trên Python3.12 |
| Regression mở rộng sau preflight |62 test nhẹ PASS/0skip,0.269s; không phải native suite |
| Lượt1GiB cũ | Chưa start; chỉ dừng wrapper đang đợi, giữ nguyên ZIP/config |
| Manifest hiện tại | `pass`, SHA256 `1e1f71b932231335e4942bddb6c95373d3771d9ec2d0f2ce3b4132d57350bec9` |
| Môi trường | Cả3 venv có cùng25 file reader đúng wheelrc13; metadata codec khớp |
| Quyền Thanhvuong | Đọc manifest được, không ghi manifest/storage, không xem private F state |
| Volume/guard | `/dev/sda` ext4,rw; mount guard active/exited,Result=success |
| Market/updater F4 | Market starts0; cả3 timer not-found/inactive; **chưa commissioning** |

Không dùng preflight metadata thay thế query thật trước/sau CAS. Source đã
sửa phải được native-qualify lại ở cả2GiB và1GiB bằng cùng ZIP, đầy đủ suite.
[Bổ sung tổng offline starts3→4](OKX_F4_NATIVE_PREFLIGHT_CORRECTION_PROPOSAL_20261118.md)
đã được Bobby duyệt riêng và ghi nhận bất biến sau snapshot trên; source/test
67PASS/0skip. Không tăng bất kỳ cap/deadline nào khác. Theo dõi trạng thái mới
nhất ở [execution record](OKX_F4_PRODUCTION_COMPLETION_EXECUTION_20261118.md).

**Cập nhật23:36Việt Nam:** cả2 profile cùng ZIP654/654PASS, đã dùng đủ4 lượt.
Production prepare dừng trước market vì per-work wall estimate6.19h vượt
day cap4h; whole screen còn thiếu kiểm shared-day wall. Import-only bằng
system3.10 cũng phát hiện thiếu `tomllib` trong root ongoing closure. Chưa
có canary/CAS/timer; xem [đề xuất khôi phục tổng thể, chưa duyệt](OKX_F4_POST_QUALIFICATION_RECOVERY_PROPOSAL_20261118.md).

## 2. Các đường dẫn có vai trò khác nhau

| Vai trò | Đường dẫn |
| --- | --- |
| Repo thực | `/srv/primus/src/historical-market-data` |
| Shortcut repo Bobby | `/home/bobby/historical_market_data` |
| Storage công khai cho reader | `/srv/primus/historical-market-data/storage` |
| Storage vật lý trên volume | `/mnt/primus_market_data_01/primus/historical-market-data/storage` |
| Private F state | `/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1` |
| Packet F4 hiện tại | Private F state + `/f4-production-completion-20261118-v1` |
| Secret hiện có, không di chuyển | `/srv/primus/historical-market-data/secrets/discord-webhook` |

`storage` được bind từ volume; không được suy ra rằng `secrets` cũng chuyển
sang volume. File secret hiện tại600, parent700, đều Bobby: không đọc/print
giá trị để kiểm tra, không copy/alias sang volume. Chỉ transport đã duyệt
mới nạp giá trị lúc thực hiện alert thật, với lỗi được redact.

## 3. Dung lượng đo thực, không quét lại kho

Theo `df -B1` tại preflight:

- `/dev/vda1`: available191,139,045,376bytes, khoảng178.01GiB.
- `/dev/sda`: available1,073,895,968,768bytes, khoảng1000.14GiB /1.074TB.

Đây là dung lượng trống toàn filesystem, không phải phần disk vừa tăng do
F4. Round này không tải market/raw mới, không copy Parquet hay build image.
Giữ cả hai terminal fixture/container cũ cho đến khi root xác minh độc lập;
không prune ảnh/volume hoặc xoá nguyên thư mục checkpoint để “dọn” disk.

## 4. Ba môi trường hiện có — không cài lại

| User | Python riêng |
| --- | --- |
| Bobby | `/home/bobby/pool_alpha/.venv/bin/python` |
| Bobby reader | `/home/bobby/pool_alpha/.venv-hmd-reader/bin/python` |
| Thanhvuong | `/home/thanhvuong/pool_alpha/.venv/bin/python` |

Cả3 là Python3.12.13; reader0.1.0rc13, pandas2.3.3, pyarrow24.0.0,
duckdb1.5.5. Code digest chung của25 Python members:
`83d3a392450e6b475a492e06cf0b3114aa84640b2e307ec0545d2b9b30abf9c9`.
Wheel public đã hash đúng:
`f72ffa72b836796caf444edbac4e082558fccee9ade22b0c94bf1467edcb8a20`.
Tổng logical read báo bởi3 tiến trình metadata8,720,059bytes; không import
pandas/Arrow/DuckDB/data_loader và không query dữ liệu trong phép kiểm này.

Đăng nhập user nào thì dùng pool/venv của user đó, không dùng chung thư mục
Bobby cho Thanhvuong. Reader là package đã cài, không cần thêm `__init__.py`
hoặc `sys.path` trỏ vào repo/private state. Không đổi kernel/lock/dependency.

## 5. Các endpoint được đưa vào F4

| Dataset đã có trong manifest | Python endpoint |
| --- | --- |
| `okx_ohlcv_1m_v1` | `CryptoOKX1m` |
| `okx_futures_metrics_5m_v1` | `OKXFuturesMetrics5m` |
| `okx_daily_universe_v1` | `OKXDailyMatrix` |
| `okx_core_history_v1` | `OkxMarketHistory` và các view reference đã được chứng nhận |
| `okx_rfq_public_executions_v1` | `HistoricalRfqExecutions` |
| `okx_nitro_market_history_v1` | `HistoricalNitroHistory` |

Giữ nguyên import `from data_loader import ...`; đây là Python SDK, không
phải HTTP server mới. Dùng range/ID rõ ràng, cursor/chunk có cap và giải phóng
mỗi batch; không concat full archive vào RAM. Coverage của immutable release
khác nhau theo series. Core hiện có index theo2 khoảng rời nhau, funding,
borrow và trade samples đã khai báo; không phải S1/T1 full248 đã acceptance.
F4 không tự phục hồi A1 hoặc công bố dữ liệu bị giữ lại/quarantine.

Xem [guide venue](OKX_N2_VENUE_CONSUMER_GUIDE_20261114.md),
[contract chung](OKX_INCREMENTAL_CONSUMER_CONTRACT.md) và
[endpoint catalogue](CONSUMER_ENDPOINTS.md); thông tin release thực phải theo
manifest/descriptor đang pin, không theo nhãn trạng thái lịch sử trong guide.

## 6. Kiểm tra vận hành chỉ đọc

Các lệnh sau không khởi chạy batch hoặc bật timer:

```bash
findmnt --target /srv/primus/historical-market-data/storage
df -h / /mnt/primus_market_data_01
systemctl show primus-hmd-volume-guard.service -p ActiveState -p Result
systemctl list-timers 'primus-hmd-okx-n2-*' --all --no-pager
systemctl show primus-build.slice -p CPUQuotaPerSecUSec -p MemoryHigh -p MemoryMax
```

Giữ slice chung3CPU, memory.high6GiB/memory.max8GiB, swap0. Heavy test/build
qua `/usr/local/bin/primus-build -- COMMAND`; busy75 thì chờ/retry sau,
không sudo launcher, bypass hay kill phiên khác. Tiny stdlib checks được phép
chạy riêng; dùng đúng Python3.12, không dùng Python3.10 thiếu `tomllib`.

## 7. Trình tự còn lại, tự chuyển khi đủ gate

1. Native đúng source2GiB → cùng ZIP1GiB; đầy đủ matching suite,0skip.
2. Whole-cost FIT14 terms với2x margin, original F/PREP/day counters và clock.
3. Một finite WORKER gốc: canary thật → settle day-work đầy đủ → timer-triggered
   scheduled thật; không reserve lại worker đã thành công.
4. Mỗi cycle: source/quality → canonical candidate → terminal clean → query
   thật3 môi trường trước CAS → exact-predecessor CAS → query thật3 môi trường.
5. Heartbeat, HTTP Discord thật, root audit độc lập, settle ledger, certificate.
6. Cài đúng6 unit files, enable3 timer, rồi quan sát scheduled ongoing thật.

Không gọi F4 “xong” chỉ vì test PASS, certificate tồn tại hoặc timer enabled.
Source/config/card phải được commit riêng trước khi dùng; endpoint hiện hành
và manifest không đổi trong giai đoạn preflight này.

## 8. Lịch dự kiến sau commissioning — hiện chưa bật

Tên cũN2 được tái sử dụng bởi F4, không phải một updater/ledger mới:

| Timer prefix `primus-hmd-okx-n2-` | UTC | Vai trò |
| --- | --- | --- |
| `eth-rest` | Mỗi15 phút | Chỉ released/qualified reference và RFQ/Nitro scope |
| `venue` | Mỗi30 phút | Released venue tails trong frozen allowlist |
| `eth-archive` |03:00 hàng ngày | Guarded idle khi chưa có approved archive-day work |

Worker REST/venue1CPU/1GiB, archive2CPU/2GiB; root foreman0.25CPU/256MiB.
Tất cả chịu tổng slice3CPU/8GiB; không phải quota nhân3. Archive timer không
cấp quyền tải ETH2025, BTC hay lịch sử cũ khi chưa qua gate tương ứng.

## 9. Budget, heartbeat và điều kiện dừng

Một shared day ledger/Registry/growth baseline:3000GET,1GiB response,
8000CPU-seconds,64GiB read,4GiB output,32GiB growth stop; spacing chung
ít nhất1.01s. Không tạo ledger riêng từng service hay reset ngày khi pending.

Mất mount/ACK, source/checksum/manifest drift, precision/unit lỗi,
gap/revision chưa chốt, stale heartbeat, UNKNOWN/pending chưa settle hoặc
vượt cap/deadline: dừng forward admission, giữ checkpoint/log/bằng chứng.
Không bỏ quality flag, tự repin, backdate metadata hay sửa giá để “đủ phút”.
RFQ là public executions, không phải firm historical quote; Nitro candle
không phải historical L2. Không suy ra RFQ/Nitro tape là CLOB depth.

## 10. Hạch toán và giới hạn bằng chứng round này

Original F4 ledger hiện charged12,810CPU-seconds,132,405,788,672 read bytes,
13,157,531,648 output bytes; bao gồm pending PREP đã reserve đầy đủ. Pending1,
stop_reason null, F4 market starts0. Đây là charged/reserved accounting,
không phải toàn bộ tài nguyên đã đo tiêu thực tế hoặc dung lượng disk mới.

PREP1500CPU/8GiBread/256MiBout/512MiBtemp và hạn19/11 17:33:54Việt Nam
không đổi. Mọi debit/UNKNOWN cũ giữ nguyên; metadata checks round này nằm
trong PREP đó, không phải một pool quota mới.

## 11. Source correction mới — chưa kích hoạt runtime

Commit `b551700` đã sửa dependency Python3.10 của root protocol, đưa thời
gian chạy vào đủ6field của shared-day fit, và thêm source hard-stop cộng
dồn transport/pacing cùng giới hạn publication/user probe.122test nhẹ PASS;
5protocol test PASS riêng trên Python3.10 thực tế. Không cài thêm thư viện.

Đây là source candidate, không phải successor native qualification hay F4
commissioning. Các receipt654/654 cũ vẫn thuộc đúng ZIP cũ. Không lấy chúng
chứng nhận source mới, không chạy lại `prepare` vào hai JSON cost cũ đã tồn
tại. Quota runtime vẫn tổng4offline, pending original PREP1, market0/GET0;
ba timer vẫn inactive và manifest không đổi.

Lớp an toàn đã từ chối tăng quota từ câu duyệt chung. Câu hỏi xác nhận cụ thể
800CPU/5GiB/128MiBout/512MiBtemp và2offline bổ sung (tổng6) đã gửi; chưa
ghi amendment/reservation hay chạy container. Giữ mọi chi phí cũ và cửa sổ
sửa kết thúc19/11 00:26:37Việt Nam, không tính lại. Chi tiết và next gate:
[execution record](OKX_F4_POST_QUALIFICATION_RECOVERY_EXECUTION_20261118.md).

## 12. Overnight status19Nov2026 — not commissioning

New night window ends10:00Vietnam /03:00UTC19Nov. Source/card commits
fa56769/763b5af; actual native5failed one omitted regression fixture after
673of674PASS, noOOM/restart. Frozen system3.10 metadata PASS. Fixture now
fixed at3840fb3; expanded155stdlib tests PASS, not corrected native proof.
Old1500 and new800 PREPs bothFULL BLOCKED, pending0/market0/GET0; no timer.
No job is running in this group, so there is nothing to sleep/wait for yet.

Do not run6as1GiB against a failed5 or use broad automatic approval to raise
the explicit total6 cap. The [single next proposal](OKX_F4_OVERNIGHT_NATIVE_PAIR_RECOVERY_PROPOSAL_20261119.md)
requests700CPU/5GiB and corrected6→7pair, same10:00end, unchanged original
stage/whole/day limits. It is PROPOSED ONLY; no source authority/ledger/start
for that new packet has been activated. Preserve all evidence and storage.

## 13. Latest actual19Nov01:34Vietnam — pair700 PASS, canary STOP

Supersedes proposal-only status in§12 ONLY for explicitly approved700 packet.
Native6at2GiB and7at1GiB SAME ZIP each680PASS/0skip/noOOM/restart0; full
fourteen-term FIT passed. Original canary stopped BEFORE create/GET/CAS on
precise JSON Decimal versus float clock mismatch. No job is running/waiting,
so do not sleep/poll a nonexistent worker or call pending ledger holds jobs.
F4 remains NOT_COMMISSIONED, no timers; manifest/endpoints/envs unchanged.

Fixf67713a/185stdlib tests PASS adds integer clock serialization, no guard
relaxation. It is NOT qualified by immutable native6/7 results. Lifetime7
offline starts consumed, no eighth/retry/automatic source adoption. Retain
original finite/shared pending holds and all costs until an explicitly priced
successor; do not reset/zero/recreate accounting. Detailed receipts, actual
physical disk and next authority boundary:
[pair700 result / canary STOP](OKX_F4_PAIR700_RESULT_AND_CANARY_STOP_20261119.md).
