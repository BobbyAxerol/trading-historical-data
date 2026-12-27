# V02 — daily/metrics OKX, 13/11/2026

Original V02 và ONE V02-R đều **STOPPED_RETAIN_ALL**; hiện không chạy background.
Recovery đã dùng hết quyền một lượt. [Card/contract V02](OKX_OHLCV_METRICS_UNIVERSE_V1_20261113.md#v02).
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

1. **Status/action:** OWNER_APPROVED/CONSUMED (kết quả§8); chỉ một resume mới, không rerun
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

## 8. Kết quả V02-R — stopped tại precision, giữ toàn bộ

- Commit4c637b9 ghi approval; a8b5a6a implementation/tests. Final matching
  **84host PASS1.532s +84frozen-image PASS1.333s**, zero skips, ordinary shared
  slot; không bypass, build/pull hay mới cài thư viện.
- Start16:17:52.282→stop16:18:51.603 ngày13/11/2026 giờ Việt Nam.
  CID140d1a12d94706fc398934c47f9e6db0367f7950e26c644bcade5b577b93f2b9;
  1CPU/1GiB/noSwap/128PIDs/restart=no/rootfsRO/user1000; exit1/noOOM/restart0.
- Source ZIP5d27725ccaa558feb832159e83a31f6eff0e496afb8ef53f3603c2a2a066c6cc,
  registration614b7d60ff16a634eecd1683832b3cbfedb248f134728046d4579afa9afaa926,
  result7b24d36fe72a34a1a4a3f266c3fad88bb1919efad8ee4f443ce1ced642e35486.
  Frozen HEADa8b5a6a, không bind mutable checkout; docs commit sau không đổi worker.
- **332old pages/30234rows audit PASS** source SHA/schema/every-field exact,
  SQL metadata chain/cursor/integrity và frozen626requests. Internal5m gaps0
  trong prefix có sẵn, không phải full historical retention/PIT certificate.
  Audit charged max98,338,364B/128MiB, trong đó32MiB conservative prior reads;
  logical67,943,077B. Audit SHA dcb725a76f42f33d697c24a7d3dad937bdc3efe14229470e708723e549eaf658.
  Old prefix không GET/re-encode; original SQLite snapshot retained trước append.
- Bốn whole daily series bị quarantine: BTC-USD-261225/ETH-USD-261225
  (83conflicting rows/series), BTC-USD-270326/ETH-USD-270326 (181/series).
  Mỗi raw300row vẫn pending, ordinal0/cursorNULL/pages0; không filtered PASS.
-48newGET,44newcommitted pages và10,529newrows. Tổng **384GET/5,237,802responseB,
  376pages/40,763rows**; recorded revisions0/unchanged0. Trong đó daily10,578rows,
  metrics/funding giữ30,185rows. New page readback khi ghi đã PASS; không nói
  cả376pages đã được một vòng independent post-stop acceptance.
- GET384 BABYDOGE-USDT daily300rows bị chặn ở
  `ArrowInvalid: Rescaling Decimal128 value would cause data loss`.
  Đây là giới hạn **schema của mình**, không đủ lý do gắn nhãn source price sai.
  Giá source tối đa12fraction digits; native volume tối đa16integer digits.
  Decimal128(38,24) chỉ có14integer digits;275native-volume values vượt phần
  nguyên. Ví dụ220602984059620; maximum1720715375230781. Source hash
  c2d3500f28fb252598f427b40f9b043935afc16cfbd194a3d347bb2d8d2e2841;
  pending binding5552dc3ea64dfbfc69623a5019d936702e77d7f28b82c29ec6eca9c7150abe8f,
  raw SHA a20a925916858686b7489bfa3c54d274b1255e079377bcaa7963291545f83fc5.
  Page0 chưa commit/cursorNULL. Không làm tròn, cast float, xoá hoặc GET lại.
- CPU charged191.956686s =120old +60newprep +11.956686runtime/cgroup conservative
  max. Controller prep bound42.539271s nằm trong60reserved (gồm25s image-test
  ceiling và15s external diagnostic/source-test reserve); không cộng ngoài1800.
  RAM sample78.07MiB/CPU13.15%, **không peak**; memory.peak unavailable/null.
- Sau close:42,164,224B allocated files (~40.21MiB), tăng17,014,784B (~16.23MiB)
  so với old25,149,440B. Result44,797,952B dùng basis max(logical,allocated)
  gồm directory/terminal allocation, không thay bản terminal. Volume free
  1,231,776,710,656B (~1147GiB); local227,461,419,008B (~211.84GiB).
  Không raw/part/evidence/image nào bị xoá; fixture --rm/temp source tự thu hồi.
  Original-journal snapshot9.2MB giữ làm bằng chứng, không phải cache bỏ được.
- Canonical manifest vẫn pin4210fd8c...; không endpoint/venv/kernel/updater change.
  B0 vẫn pass_with_accepted_waivers. V03/V04 và N recovery chưa kích hoạt.

### Diagnostic số học — candidate, không deployed

Ordinary primus-build, read-only45,041B response đã có, không GET/runtime writes:
300confirmed rows normalize cùng original source/observed time; candidate daily
Decimal128(38,18) cho amounts, giá vẫn18. In-memory Zstd6 exact roundtrip PASS
(48,005B), DuckDB1thread/128MB/no spill COUNT/MAX/SUM exact PASS. Tổng native
base volume83455550341703210, không float/rounding. Đây chỉ là chứng minh sửa
được trang bị chặn; không chứng minh mọi token/amount đều fit18fraction digits.
Giữ profile24 cho metrics/funding và mọi worker/source cũ; không sửa V1 tại chỗ.

<a id="v02-r2"></a>

## 9. V02-R2 — precision recovery OWNER_APPROVED / preparing

1. **Status/action:** Bobby duyệt exact card này: "Duyệt nhé". Original proposal
   preserved commitfd408be; chỉ supersede NOT_APPROVED status. ONE new R2 source
   đang chuẩn bị/test, chưa registration/container; không dùng lại consumed R1.
2. **Mục tiêu:** sửa integer capacity của daily amounts, không mất precision;
   tiếp frozen scope thay vì bỏ BABYDOGE hay làm tròn dữ liệu.
3. **Scope:**626requests gốc; tái dùng4listing quarantines, exact pending BABYDOGE.
   Chỉ additive private daily profileV2 Decimal128(38,18) cho amounts, price18;
   metrics/fundingV1 giữ24. Không schema/public loader thay ngầm.
4. **Inputs:** exact R2 predecessor registration/result/source/audit hashes§8;
   settle journal376pages/40763rows +384GET/5237802B, pin mọi pending/quarantine.
5. **Guide:**§6/§8 và V02/unified§§9/11/18/22/26; exact native source/readback,
   bounded Parquet/DuckDB, disk-before-cursor; V04 phải hiểu cả private profiles.
6. **Deliverables:** versioned daily journal/schema adapter, mixed-V1/V2 audit
   fixtures/explicit metadata, finite frozen launcher, per-series coverage/cost.
   Không mutate original V1 schema/modules/oldparts/old receipts.
7. **Order:** source+fixtures→normal-slot host/image regression→fresh guards/
   fixed settled pins→hash/audit/reuse376prefix→recover BABYDOGE WITHOUT GET→
   round-robin remaining windows→report. Một resume, không tự retry tiếp.
8. **Tests:** exact rejected300row/Zstd/DuckDB, old V1 read/audit unchanged;
   amount >18fraction or >20integer still hard-stop (NEVER round), crash/cursor/
   revision/quarantine/terminal-skip tests; schema pin rõ, no fake EOF/PIT PASS.
9. **Resources approved:** giữ1CPU/1GiB/noSwap/128PIDs, original19:43:40.707VN
   deadline,1800TOTALCPU/10000GET/256MiB responses/1GiB ALL output. Debit
   **240CPU-s** bảo thủ toàn bộ cũ + diagnostics candidate;60newR2prep nằm trong
   1560remaining→runtime<=1500.384GET/5237802B đã dùng→9616GET/263197654B còn.
   **Duyệt thêm128MiB prefix-audit reads**, cumulative cap256MiB gồm98,338,364B
   cũ + diagnostic reads; không reset cap cũ. Không thêm GET/CPU/output/time.
   Implementation debit bảo thủ100MiB old audit/diagnostic +48MiB new host
   pin/preflight reads, đều nằm trong cap256MiB, không cộng ngoài.
10. **Exit:** private per-series coverage/quarantine/caps; không full/PIT/public
    endpoint certificate. Canonical consolidation/release vẫn là V04 riêng.
11. **Stop:** schema/precision/source/authority/health/cursor/disk/CPU/read cap/
    OOM/unclean/deadline failures giữ mọi raw/part/pending; no second R2.
12. **Next/evidence:** full matching host/frozen-image fixtures và fresh guards
    PASS mới tạo ONE registration/launch. Private query adapter safe-cast từng
    daily V1/V2 part trước DuckDB union, reject precision loss; không public
    V04 loader/release. Không resume N, publish, sửa venv hay bật updater.

### Preactivation admission —16:44VN13Nov, chưa tiêu ONE worker run

- Source9f3fef7:101host PASS1.758s và101frozen-image PASS1.282s,0skips.
  Launcher dừng ở fresh single-heavy lock trước registration/container/GET.
  VN daily PID2126315 giữ lock,165/398symbols lúc16:45:53VN; không dừng job.
- Prior full prep command5.092s wall + manual test2.004s; debit bảo thủ25CPU-s
  cho toàn bộ external prep, nằm TRONG60CPU-s R2prep (không cộng thêm quota).
  New frozen-image reserve vẫn25CPU-s, controller/host costs được đo/debit;
  admission cuối vẫn phải prep<55 và60reserve bao trùm, worker<=1500.
- Host prefix-read debit tăng nội bộ32->48MiB để tính lượt pin-read đã dùng;
  total prior148MiB nằm trong cumulative256MiB, không reset/read-cap increase.
- Launcher có finite --wait-for-leases: chờ30s mỗi lượt, không giữ lock hay
  đọc payload/fetch trong lúc chờ; dừng trước original deadline180s. Freeze
  source trước chờ, reject drift; khóa rảnh mới full host/image tests và fresh
  preflight. Không tự retry nếu đã registration/worker hoặc quality stop.

### Handoff chờ admission —16:48:38VN13Nov

- Commits199fccb approval,9f3fef7 precision/recovery,1a9fe96 finite admission/
  prep accounting,40e841f cumulative read debit. Chỉ local commit, chưa push.
- Ba fixture admission/deadline/debit mới PASS0.020s qua ordinary primus-build;
  matching full104host +104frozen-image sẽ chạy sau khi khóa rảnh, trước launch.
- Launcher --run-approved --wait-for-leases đang sống, thông báo
  V02R2_WAIT_SINGLE_HEAVY_NO_WORKER_NO_GET. Vẫn KHÔNG có recovery-r2
  registration/container; V02 journal giữ376pages/40763rows,384GET đã dùng.
  Không coi queued launcher là data worker đang chạy hay acceptance PASS.
- VN daily heartbeat16:47:53VN:195/398symbols, statusok; không can thiệp job.
  Launcher dừng admission chậm nhất19:40:40.707VN, không gia hạn19:43:40.707VN.
- Disk đo physical/bind backing:volume /dev/sda1.4TiB,128GiB used/~1.2TiB
  available;root /dev/vda1 621GiB,410GiB used/~211GiB available. Không xoá raw,
  Parquet, checkpoint, image hay bằng chứng lỗi. Canonical manifest/endpoint/
  user venv/kernel không đổi; B0 pass_with_accepted_waivers không đổi.

### Admission tiếp theo —17:08VN13Nov, chưa activation

- VN daily đã nhả single-heavy lock sau cycle398symbols. Launcher chờ trước
  đó dừng vì ordinary build-slot refusal75: NO TEST STARTED, không registration,
  container hoặc GET. Không gọi đây là lỗi data/worker hay lượt R2 đã tiêu.
- Giữ toàn bộ chi phí vào25CPU-s external prep debit/48MiB host read debit;
  không tăng60prep,1800totalCPU,256MiB audit read hoặc original deadline.
- Matching host/image fixture dùng primus-build --wait, mỗi subprocess vẫn
  timeout120s, không bypass slot/stop holder. Source mới được full-test/freeze
  lại trước ONE registration; không sửa source nào của worker đang chạy.
