# V02 — daily/metrics OKX, 13/11/2026

Original V02 **STOPPED_RETAIN_ALL**. V02-R đã được duyệt, đang chuẩn bị/test,
chưa registration/start. [Card/contract V02](OKX_OHLCV_METRICS_UNIVERSE_V1_20261113.md#v02).
Phạm vi số cụ thể đã được Bobby duyệt bằng yêu cầu tiếp tục. Không vay quota N.

## 1. Thực thi và kiểm tra

- CID `c0996d3913ba5d409abd7783dfdcbc0f07efe5408824bc9a74f9007f8bfb7e35`,
  tên `primus-hmd-okx-venue-v02-20261113-v1`.
- Chạy15:43:40→15:49:40 ngày13/11/2026 giờ Việt Nam; exit1 ở quality gate
  `OKX_PRE_LISTING_ROW`, **OOM=false/restart0**, không bị kill/restart thủ công.
-1CPU/1GiB/noSwap/128PIDs/restart=no/read-only rootfs/user1000, cap-drop ALL;
  exact kernel cgroup caps được worker xác minh. Năm heavy leases; frozen ZIP,
  không mutable checkout bind. Dùng lại image3ebae593..., **không build/pull**.
-60tests PASS host1.290s và đúng frozen source trong image offline1.461s qua
  ordinary shared build slot;4status stdlib fixtures PASS. Có crash raw/part/
  cursor transaction, dedupe/revision, strict older cursor/empty≠EOF, native
  funding/OI units, Decimal precision overflow, expiry, DuckDB đọc Parquet.
- Hai trang committed đầu đối chiếu source/hash/schema/mọi field chính xác:
  200rows/55,131B input, zero GET/runtime writes. Không gọi đây là full acceptance.
- Audit toàn bộ332committed pages sau khi writer dừng: ordinary build slot
  từ chối75, sau đó chờ hữu hạn60s hết hạn124; **chưa chạy audit toàn bộ**,
  không bypass hay dùng exception N. Recorded revisions0 là metadata, không
  được quảng cáo thành full source/hash/continuity PASS.
- Lỗi fixture trước activation: thiếu tests/__init__.py trong ZIP,5import
  failures/0GET/chưa registration; đã sửa và rerun đủ60trong image PASS. Lỗi tên
  list child quality_flags cũng được host fixtures bắt/sửa trước chạy thật.
- Source ZIP29member SHA
  `1ca8e184de400817f0307fe498b93122a2a8fc60e0ef5f076e6afa78e01ce0c0`.
  Registration HEAD7f9fef0 + hai-file fix được commit f131794; không gọi dirty
  tree lúc freeze là clean tagged release.29source hashes xác định runtime.
- Manifest chỉ pin đọc
  `4210fd8c4291b134a312be7135e0501ee9fbf971c3e3692f687d47b1c2b641a8`.
  Không publication, consumer install/kernel edit, permanent updater hay raw prune.

## 2. Dữ liệu đã về thật

Fresh scope:300crypto USDTspot +289USDTswap +12BTC/ETH conventional USDdelivery;
601daily +25metric/funding series. Đây là current registry, **không PIT proof**.

| Dữ liệu | Đã commit | Khoảng quan sát, giờ Việt Nam |
| --- | ---: | --- |
| OI5m/core5 |7,190rows|08/11 15:50→13/11 15:35/2026|
| All-account L/S5m/core5 |7,190rows|cùng khoảng trên|
| Top-account L/S5m/core5 |7,190rows|cùng khoảng trên|
| Top-position L/S5m/core5 |7,190rows|cùng khoảng trên|
| Funding settlement/core5 |1,425rows|10/08 23:00→13/11 15:00/2026, aggregate|
| Daily BTC-USD-261127 |49rows|25/09→12/11/2026, UTC-day opens07:00VN|

Core5 = BTC/ETH/SOL/BNB/DOGE, exact native IDs `BASE-USDT-SWAP`.
Tổng **30,234committed rows/332pages**, recorded revision0/unchanged0.
25metric/funding windows dừng SOURCE_EMPTY_UNRESOLVED, không suy thành full
historical EOF;600daily windows còn chưa được commit. Dữ liệu typed Decimal128
price18/amount24/Zstd6, source/native units/known-time assumptions và raw đầy đủ;
đây là **private journal staging**, chưa final canonical partition/public reader.

## 3. Lý do dừng — có bằng chứng, chưa tự bỏ gate

GET336 `/api/v5/market/history-candles`, instId=BTC-USD-261225, bar=1Dutc,
after=1794528000000, limit300 trả300nến từ17/01→12/11/2026. Nhưng registry
retained ghi listTime=1775808600859 =10/04/2026 15:10:00.859VN. Theo
[OKX instrument documentation](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-instruments),
listTime là thời điểm bắt đầu giao dịch trong tình huống thông thường.

Đó là **mâu thuẫn giữa hai response của nguồn**, chưa đủ bằng chứng kết luận
toàn bộ giá sai hoặc tự đổi listTime thành earliest candle. Trang300rows được
giữ nguyên pending/raw, **chưa commit/cursor chưa tiến**. Không giả ID dated
thành continuous, không lọc bỏ lỗi rồi báo PASS. Nến thuộc ngày bắt đầu listing
được xét cả interval, không reject chỉ vì UTC midnight sớm hơn giờ listing.

## 4. Accounting và disk terminal

-336/10000GET;3,968,850/268,435,456B response;unknown reservation0.
- Worker process CPU28.460304s theo result (không bao gồm toàn bộ startup/host
  diagnostics). Recovery đề xuất debit **120CPU-s bảo thủ tổng prep/tests/
  runtime/diagnostics**, còn1680/1800s; không quảng cáo con số process là tổng.
- Deadline gốc19:43:40VN vẫn không đổi. Chưa có recovery registration/start.
- Checker sau dừng:25,149,440B allocated (~23.98MiB),21,584,762B logical;
  số result trước cleanup WAL27,774,976B được giữ nguyên, không sửa lịch sử.
- Volume free1,231,793,741,824B (~1147GiB), vda1227,520,331,776B (~212GiB),
  còn trên305/105GiB +100k inode floors. Host dùng chung: không quy toàn bộ
  biến động vda1 cho HMD. Mẫu đang chạy:CPU7.25%/RAM72.11MiB, **không phải peak**.
- Không xóa dữ liệu/raw/failed evidence hay image material. Container fixture
  --rm/temp source do test tự tạo được thu hồi; không đụng tài nguyên khác.

## 5. Theo dõi chỉ đọc

```bash
cd /home/bobby/historical_market_data
/usr/bin/python3 -B -m tools.check_okx_venue_v02 --docker
```

Không cần chạy lại launcher để kiểm tra. Có thể bỏ --docker nếu chỉ xem metadata.
Checker không GET provider/reset/resume hay quét payload toàn kho. Runtime:
`/srv/primus/historical-market-data/state/okx_historical/phase_venue_compat/20261113-v02-v1`.
Các file chính: registration/source.zip, inventory, budget, heartbeat, progress,
result, responses/ và journal/. Không hướng researcher vào private state.

## 6. V02-R — OWNER_APPROVED, một recovery hẹp

Owner duyệt toàn bộ bằng “Duyệt hết nhé”. Proposal nguyên văn ở commit13cb744;
approval chỉ thay trạng thái, không mở quota/phạm vi/deadline. Các kết quả cũ
ở§§1–4 giữ nguyên, không sửa runtime evidence cũ.

1. **Status/action:** OWNER_APPROVED/NOT_ACTIVATED; chỉ một resume mới, không rerun
   old launcher/đổi result cũ. Hiện V02 đã tiêu thụ quyền ONE run ban đầu.
2. **Mục tiêu:** không để một series metadata-conflict chặn daily của series khác.
3. **Scope:** chỉ626series đã frozen; quarantine riêng series có pre-listing
   conflict bằng exact source refs, không coi dữ liệu nghi vấn là đã kiểm định.
   Schema/precision/negative OHLC/expiry/identity/cursor errors khác vẫn hard-stop.
4. **Inputs:** pin terminal336GET/332committed pages và source.zip/registration/
   result/failed pending hashes; giữ toàn bộ cũ. Registry/interval không refresh.
5. **Guide:** V02/card§§2–4, unified architecture§§9/11/18/22/26; HistoryJournal
   fsync/cursor invariants giữ nguyên. Listing conflict không phải quyền bypass.
6. **Deliverables:** source/quarantine adapter và fixtures mới, amendment/
   registration riêng, bounded prefix audit/reuse, explicit blocked-series report.
7. **Order:** tests host+same-image offline→guards/settle prior costs→verify/reuse
   committed prefix→isolate exact conflicting pending window WITHOUT cursor
   commit→resume other windows→terminal coverage/cost report.
8. **Tests:** pending/raw không mất, blocked cursor không tiến, complete windows
   không GET/convert lại, only pre-list conflict isolated, unknown errors fail;
   current IDs vẫn không thành historical PIT; quarantine không publish.
9. **Resources approved:**1CPU/1GiB/noSwap/128PIDs; **same deadline19:43:40VN**,
   total1800CPU-s minus conservative120 =1680remaining;9664GET remaining<=1rps,
  264,466,606B response remaining,1GiB ALL output INCLUDING old+new partials/
   reports, prefix audit≤128MiB. No extra provider/CPU/output budget reset.
10. **Exit:** per-series actual coverage and quarantine counts, not full601/PIT
    certificate. No1m-wide scope, endpoint/manifest/venv/permanent updater changes.
11. **Stop:** OOM/unclean/authority/health/disk/budget/unknown quality stops; no
    second resume or deadline extension. Preserve all data and failure evidence.
12. **Next/evidence:** owner approval recorded; matching tests trước registration;
    finish private V02 then separately qualify V03 and V04 release/readers.

Implementation riêng: `collectors/okx/venue_recovery.py`,
`tools/okx_venue_v02r_worker.py`, `tools/run_okx_venue_v02r_20261113.py`.
New60CPU-s prep/test/diagnostic reserve nằm TRONG1680còn lại, worker<=1620s;
không lấy120old debit để che chi phí mới. Prefix audit page-by-page hash/schema/
mọi field source + SQL metadata chain;32MiB conservative prior reads được trừ
trong128MiB. Snapshot riêng DB9.2MB là metadata bảo toàn checkpoint gốc;
không copy/re-encode raw hay Parquet. Raw/parts cũ tại chỗ, journal chỉ append
sau audit. Recovery namespace là `20261113-v02-v1/recovery-r`.

Host source regression lần đầu78PASS/zero skips1.786s qua ordinary primus-build;
chưa gọi đây là frozen-image PASS hoặc đã chạy worker. Mọi listing witness
được kiểm cả trang: lỗi OHLC/negative volume/expiry/precision/schema/duplicate/
cursor khác không bị che bởi lỗi listing ở row đầu.

## 7. Luồng N tách biệt

N vẫn STOPPED183/248 tại PART_CAP;183prefix + raw/partial184 nguyên vẹn.
Batch prototype có differential PASS, nhưng cần version-aware A1 adapter và
[gate recovery](OKX_NONBOOK_CONVERTER_OPTIMIZATION_20261113.md#5-card-tiếp-nối--phải-đạt-trước-runtime-recovery).
Không tự resume/đổi pin/deadline N, không dùng V02 làm quyền mở heavy job thứ hai.
