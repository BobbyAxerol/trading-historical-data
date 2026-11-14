# OKX venue song song Binance — OHLCV, metrics, delivery và daily universes

## 14Nov2026 — full native 1m độc lập S1/T1: scope approved, runtime proposal

Owner yêu cầu: "Cái này 1m thì bạn call hết luôn đi". Đây là yêu cầu mở rộng
venue native history, không phải tải lại248T1 archives hoặc orderbook. Ghi nhận
đồng thời approval về hướng gộp publication non-book/commissioning; approval đó
chưa có numerical envelope mới và không reset consumed N203/N204.

**Hiện có ba venue endpoints PUBLIC rc12**, khác với các trạng thái lịch sử
13Nov bên dưới: core5 native1m273600rows/38days, metrics7190joined rows và
daily531series/500452rows. [Coverage/consumer guide hiện tại](OKX_N2_VENUE_CONSUMER_GUIDE_20261114.md).
Full-history capture mới **chưa chạy**, không giả rằng source planner là một
collector đang hoạt động hoặc quyền bypass shared slot đã có.

### S1 và T1 thực sự là gì

- **S1 = supplement:** hai ETH-swap mark1m + bốn OHLCV1m (BETH-ETH,ETH-USDT,
  ETH-USD-SWAP,ETH-USDT-SWAP),259206minute rows cùng exercise/delivery/catalogue.
- **T1 = trade/non-book archive capture:** module1 trades của sáu family và
  module2 candles của ETH delivery/options;31UTC+8 file dates ×8groups =248files,
  144853961captured rows. Event range05Oct–03Nov2026UTC, không phải L100 book.
- **A1 = acceptance/benchmark** của các retained S1/T1 inputs; không phải một
  source, ticker hoặc timeframe. Native venue1m có thể được kiểm định riêng.

### Số đo nguồn và giới hạn đã kiểm

Actual V03-R1 result:273600native minutes,915successful new pages; cumulative
931GET includes16inherited,28080321response bytes,192544768all-output bytes,
643.763535charged CPU-s and1799189144read/decoded bytes. CPU/read already include
old/prep charges; KHÔNG nhân toàn bộ chúng thành dự báo compute full-history.
Proportional ALL-output planning≈704bytes/row, không phải chỉ Parquet bytes.
Không coi giấy estimate là benchmark, peak hoặc availability/continuity proof.

Ví dụ CHỈ để sizing: requested floor01Jan2017→14Nov2026UTC,5coreSWAP+BTC/ETHspot,
trừ273600accepted minutes, giả sử mọi ID có đủ nến cả kỳ:≈36.05Mmissing minutes,
≥120183full300-row requests trước month-boundary/empty/retry overhead. Đây là
**over-request scenario, không khẳng định các instrument tồn tại từ2017**.
Ở1GET/s riêng phần lượt gửi tương ứng≈33.4h; thực tế ngắn hơn nếu source ít hơn,
hoặc lâu hơn do network/fsync/backoff/validation. Proportional retained-output
≈25.4GBdecimal; dùng2x headroom≈50.8GB để đề xuất64GiB all-output, không lấy
con số này làm cam kết compression hoặc để bỏ raw/provenance.

Official policies rechecked14Nov:
[history candles](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-get-candlesticks-history)
max300records/request, public IP20requests/2s; native OHLC/base/quote giữ trọn bộ.
[OI history](https://www.okx.com/docs-v5/en/#trading-statistics-rest-api-get-contract-open-interest-history),
[contract ratios](https://www.okx.com/docs-v5/en/#trading-statistics-rest-api-get-contract-long-short-ratio)
advertise latest1440points. 5m1440points≈5days, KHÔNG phải1440page và không phải
quyền suy ra full multi-year5m. Older native metrics cần source/archive evidence
riêng; không dùng daily/1H/current OI để tạo dữ liệu5m giả.

### V06 — 12-field finite capture proposal, NOT activated

1. **Status/action:** owner-approved scope; source-only planning implemented,
   execution/quota/parallel-capture exception PROPOSED. No new GET/runtime yet.
2. **Objective:** native1m lịch sử dài nhất thực sự trả được, per-ID coverage
   trung thực; recent5m metrics theo native horizon, không buộc chờ T1 acceptance.
3. **Scope/non-goals:** core5BTC/ETH/SOL/BNB/DOGE-USDT-SWAP, BTC/ETH-USDTspot;
   tối đa32explicit BTC/ETH-USD dated IDs có archived identity/expiry proof,
   không synthesize IDs/continuous contracts. Requested floor01Jan2017,
   upper bound last COMPLETED UTC minute lúc activation, freeze exact ms.
   Metadata/listTime conflicts vẫn quarantine; không tự chứng nhận70daily.
   Không orderbook/trades/options expansion, private API hoặc paid source.
4. **Prerequisites:** frozen committed source; matching tests; exact retained
   public receipts and active mount/identity/policy/healthy monitor. Không sửa
   A1 source/controller/pins hoặc248T1inputs. Current registry không phải PIT.
5. **Guide:** V03 native proof, venue contract, N2 consumer guide, unified
   §§8/9/22/26; reuse accepted intervals, strict native quantities and time.
6. **Deliverables/reuse:** `venue_full_history_plan` +9stdlib fixtures done;
   reuse NativeMinuteJournal/MinuteRequest and exact native bars. Dedicated
   resumable capture launcher still **NOT_IMPLEMENTED**, no runnable CLI is
   advertised. It must freeze source/argv/clock/ledger before execution.
7. **Order:** qualify/freeze source → tests → tail catch-up then older UTC-month
   windows → raw/receipt → exact Parquet readback → transaction cursor → audit
   and report. Reuse accepted38days, permit only bounded reconciliation overlap.
   Empty/no-progress/retention limit is unresolved availability, not full EOF.
8. **Tests:** actual source/grid/native volume/Decimal/schema; pending recovery
   without repeat GET; overlap/dedupe/revision; durable aggregate reservations;
   resource/kernel/stop/checkpoint; old public endpoints unchanged. Current
   planner9PASS/0skip0.004s, NOT full codec/runtime acceptance. Read-only
   planning against current qualified public receipts gives833UTC-month tasks,
   120330optimistic pages +833boundary allowance for the7-ID sizing scenario;
   retained273600minutes are excluded. This is not actual source coverage.
9. **Proposed envelope, needs one explicit numerical approval:** capture
   0.5CPU/1GiB/noSwap, shared build parent3CPU/8GiB unchanged;72h INCLUDING
   prep/test/wait/final report,50000CPU-s,150000TOTALGET,16GiBresponse;
   native-candle global sends≤4GET/s (below documented10/s), metrics≤2GET/s
   and per-route token buckets. This is a NEW rate proposal, not authority to
   change the prior1GET/s policy.429/5xx use bounded Retry-After/backoff within
   the same attempt/time budget; max rate is not achieved throughput.
   At4GET/s the illustrative full-page send-only floor≈8.35h, not an ETA.
   512GiBread/decode,64GiBALLoutput,8GiBtemp. Max2capture starts including one
   allowlisted corrective retry, never reset quota/deadline across them.
   Separate private generation/own writer lease. To run alongside A1, propose
   **packet-only lightweight IO-capture exception** to the shared heavy slot/
   maintenance lease: no canonical writes, no build/heavy audit/test outside
   normal wrapper. It is NOT currently granted. Aggregate parent guards stay;
   root105GiB/volume305GiB+72GiBreserve/100kinodes and healthy monitor required.
10. **Exit:** every committed page exact-source verified and coverage/status
    reported per-ID; requested boundary ≠ earliest exchange history. Public
    publication is separately gated, and must not change manifest under A1.
11. **Stop/recovery:** cap/floor/identity/monitor/schema/precision drift stops
    own IO; retain raw/pending/receipts and budget, no unknown-reservation refund.
    No broad kill/cleanup, changing another job, venv install or image build.
12. **Handoff:** exact IDs/ranges/missing/revision/requests/CPU/read/output/disk
    and source hashes. Declare NOT_STARTED until actual worker admission;
    no timer, publication or retry beyond the approved finite envelope.

Planner source changes do not alter the frozen A1 closure. Finite IO concurrency
and budget must be decided explicitly rather than silently treating the heavy
slot refusal as permission to run outside it. Once approved and implemented,
within-scope transitions do not require repeated technical approvals.

13/11/2026. Owner yêu cầu thêm venue, giữ tương thích endpoint/schema Binance,
kéo lịch sử dài nhất có thể. **Source/probe/audit đã làm; full backfill, public
loader/wheel/manifest và updater mới CHƯA chạy.** Không diễn giải yêu cầu scope
thành reset ngân sách N hoặc bỏ exact source/resource/release gates.

Đây là supplement cho [unified OKX guide](QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md)
§§5,8,9,11,18,20,22,26,28 và H06/H07/H09/H10 trong
[implementation plan](implementation_plan.md). Không thay scope orderbook,
option chain, RFQ/Nitro hay quyết định hoãn BTC/pre2025 **orderbook**.
BTC non-book trong yêu cầu mới này là scope riêng, không phải mở BTC book.

**Update21:27VN13Nov:** [source-proof/audit và card tiếp nối](OKX_VENUE_SOURCE_RECOVERY_20261113.md).
R2 đã dừng sạch; V03 archive đã dừng vì thiếu volume, không còn chờ queue.
24GET probe mới PASS: REST có native base/quote ở mẫu core5 cũ/mới;70daily
quarantines đã audit nguồn/cursor, vẫn chưa accepted.189venue testsPASS.
Source exports đã có trong checkout, nhưng wheel/publication/updater chưa mở.
Các status SOURCE_PLAN/NOT_RUN trong card gốc bên dưới là checkpoint thiết kế;
trạng thái thực thi mới nhất nằm trong link trên, không phải quyền retry cũ.

## 1. Nguồn thực tế đã kiểm, không đoán Binance có gì thì OKX cũng có

Probe24publicGET/23.525s,1.01s spacing;2,466,437response bytes. Private source:
`/srv/primus/historical-market-data/state/okx_historical/phase_venue_compat/20261113-probe-v1`.
Result SHA `f292409524a14439ae5474554bbaee1d18a28fa6244baa24bb9f1c776c3a169b`.
Không auth/paid/private/trading API, GET retry, canonical write hay old quota.

| Nguồn/mẫu | Đã thấy thật | Giới hạn kết luận |
| --- | --- | --- |
| Current registry crypto, USDT |300SPOT/289SWAP|Không bao gồm proof coin đã delist|
| Conventional BTC/ETH coin delivery |12current USD contracts|Không đổi thành USDT/quarterly hay continuous alias|
| Daily ETH/BTC USDT swap |299closed rows mỗi symbol trong mẫu mới;2rows mỗi symbol30–31Dec2020|Không chứng nhận continuity từ2020 tới nay hay earliest EOF|
| OI5m ETH/BTC USDT swap |100rows mỗi symbol,13Nov06:25–14:40VN|Probe ngàyJan2024 trả rỗng; không coi là EOF hoặc có history5m từ2024|
| Long/short3routes |100recent rows/route/symbol|Population riêng OKX, không khẳng định giống Binance|
| Funding ETH/BTC USDT swap |284settlements/symbol,10Aug16UTC–13Nov00UTC|Native REST window, không phải full history|
| Taker volume |72recent5m rows/currency|Currency/family aggregate, KHÔNG phải per-symbol taker ratio|

Registry còn stocks/commodities và crypto `USD_UM`/`XPERP`. Helper mới chỉ chọn
`instCategory=1`, conventional native IDs và đúng product/quote; không gom tất
cả543swap/291FUTURES thành crypto perpetual/dated delivery.

Nguồn chính thức: [OKX API documentation](https://www.okx.com/docs-v5/en/).
Native candles trả riêng contract/base/quote volumes; history-candles tối đa
300rows/page. OI history chỉ trả latest1440points theo period, nên1440×5m là
5ngày, **không phải5m từ2024**. Funding REST gần3tháng; lịch sử cũ phải khảo sát
archive riêng. Route có ngày bắt đầu triển khai không chứng minh API giữ mọi
điểm từ ngày đó. Đường miễn phí/retention phải chứng minh cho từng feature.

Read-only audit thực tế đã PASS mọi hash, parse/unit của602closed daily rows,
200OI và600ratio samples;13stdlib scope/schema/universe tests PASS/0skip/0.004s.
In-memory typed Parquet/Zstd6 exact roundtrip:602rows,149,918Arrow bytes,
58,911Parquet bytes. Đây là **mẫu daily hỗn hợp**, không phải1m/all-symbol disk
forecast. Không ghi602rows thành canonical hay công bố endpoint trong audit.

Tái kiểm, không GET hoặc ghi storage:

```bash
cd /home/bobby/historical_market_data
/usr/local/bin/primus-build -- /home/bobby/pool_alpha/.venv/bin/python -B \
  -m tools.inspect_okx_venue_probe --parquet-measure
```

## 2. Scope và thứ tự ưu tiên

- Daily: toàn crypto USDT spot và USDT swap đủ điều kiện; BTC/ETH conventional
  coin delivery có native IDs rõ ràng. Universe là views, không6bản sao wide.
- Core1m tương đương Binance hiện tại: BTC/ETH/SOL/BNB/DOGE USDT swap. Cả5ID
  đã thấy trong catalogue. BTC/ETH spot, BTC/ETH coin swap là nhóm bổ sung rõ
  venue/product; BETH-ETH tái dùng S1 khi accepted, không download lại kho30ngày.
- Delivery1m: từng ID/expiry, BTC/ETH trước. Reuse historical contract catalogue
  đang có và khám phá expired IDs từ nguồn lịch sử; current12ID KHÔNG được
  gọi là tất cả delivery đã từng tồn tại. Không nối roll hay back-adjust tự động.
- Metrics: OI, global-account/top-account/top-position ratios, funding và giá
  mark/index/rule/lifecycle có provenance. Taker family aggregate giữ dataset
  riêng; không tự nhét vào `sum_taker_long_short_vol_ratio` theo từng contract.
- Historical full là “tối đa nguồn thực sự cung cấp”, có per-series source-
  unavailable/capped/EOF flags. Không synthesize/forward-fill metrics hay
  candle để có một date range đẹp. Không auto-fetch1m cho toàn589symbol.

Daily nhẹ về disk; **API/quota không đồng nghĩa nhanh**. Inventory read-only
cho22current minute IDs (gồm12delivery) và601daily IDs, yêu cầu lý thuyết từ
01Jan2017 tới13Nov2026 có ceiling7813daily GET và380490minute GET nếu mọi ID
tồn tại suốt kỳ. Đây là ceiling rất bảo thủ, không ETA/khả năng nguồn/quota:
phần lớn delivery mới list2026. Phải giảm bằng archive phù hợp và date/contract
proof; không hứa full1m nhiều năm xong trong vài phút bằng REST300rows/page.

## 3. Contract tương thích — chưa phải public imports đã cài

Không đổi `CryptoBinance*`, `BinanceFuturesMetrics5m` hay `CryptoDailyMatrix`.
Tách venue/product, không thêm OKX vào default discovery của Binance.

| Loader dự kiến sau acceptance/release | Semantics |
| --- | --- |
| `CryptoOKX1m` |Native perpetual IDs, không discover delivery/spot|
| `CryptoOKXSpot1m` |Native spot IDs|
| `CryptoOKXDelivery1m` |Concrete dated IDs; expiry riêng; không continuous|
| `OKXFuturesMetrics5m` |Per-instrument metrics với feature coverage riêng|
| `OKXDailyMatrix` |Daily6features, symbol/universe/date projection|

**Các tên trên đã có additive source exports trong checkout; chưa được công
bố trong wheel/manifest venue.** Không chạy ví dụ dưới như thể đã install/release:

```python
# DỰ KIẾN sau V04, giữ calling style cũ:
from data_loader import CryptoOKX1m
data = (
    CryptoOKX1m()
    .load_resampled("ETH-USDT-SWAP", timeframe="15min", check_val=True)
    .sort_values("time")
    .rename(columns={"time": "datetime"})
    .set_index("datetime")
)
```

Schema chung OHLCV: `time,symbol,open,high,low,close,volume`; time naive UTC ở
Pandas view, canonical typed UTC; `volume` luôn BASE coin. `columns="full"`
phải thêm quote_volume, native volume/unit, venue/market/contract_type, expiry,
source/hash/ingested_at/known-time basis và quality flags. Quote volume lấy từ
native `volCcyQuote`; giữ native `vol` contracts và `volCcy` base của derivatives.
Không dùng ctVal HIỆN TẠI để chuyển giá trị lịch sử. Không gộp USD với USDT.

Default pandas view giữ numeric behavior tương thích Binance; canonical và
typed chunk giữ Decimal lossless. Consumer contract phải nói rõ float view,
không thay precision của canonical. Resample mở đầu/đóng cuối, max/min và SUM
cả base/quote volume; không lấy mean volume, không đếm nến rỗng thành giao dịch.

Fields Binance mà OKX không cung cấp (trade count/taker buy sizes) là NULL với
availability flags, không0. Metrics compatibility `sum_open_interest=oiCcy`,
`sum_open_interest_value=oiUsd`; giữ `oi` contracts. Các ratio phải có metric
definition OKX, không cam kết population/timing bằng Binance. Không suy ra
historical long/short từ hiện tại. OI timestamp khác period alignment bị chặn.

Daily presets: `core5_usdt_swap`, `all_crypto_usdt_swap`, `all_crypto_usdt_spot`,
`top25_usdt_swap_previous_close`, `top100_usdt_swap_previous_close`,
`top400_usdt_swap_previous_close`. Ranking theo quote volume ngàyUTC đã đóng
trước ngày hiệu lực. top400 chỉ trả tối đa số ID có thật, không pad400coin.
Historical membership proof và causal rank là HAI gate khác nhau; current
registry không được backdate thành survivorship-free history. Strict PIT
universe phải fail-closed nếu chưa đủ listing/delisting evidence.

## 4. Lưu trữ/query và điều phối

Đề xuất một canonical long table cho mỗi native resolution, partition rõ:

```text
storage/crypto/okx/ohlcv/{spot|swap|delivery}/{1m|1d}/symbol=ID/year=YYYY/month=MM/...
storage/crypto/okx/metrics/{5m|1h|1d}/symbol=ID/year=YYYY/month=MM/...
storage/crypto/okx/instruments/...       # versioned listing/expiry/rules
storage/crypto/okx/universe/...          # membership/effective-time, không copy OHLCV
```

Đây là layout đề xuất CHƯA ghi. Reuse accepted S1/native data qua lineage;
không rewrite30ngày đang chờ N02, không tạo data song song rồi union trùng.
Private journal/index/receipts ở `state/okx_historical/phase_venue_compat`, không
cho reader access state. Dùng immutable shards + later bounded compaction,
không1file/page mãi mãi hoặc rewrite full month cho mỗi nến.

DuckDB: prune product/symbol/time/projection trước scan; giới hạn threads/RAM/
temp và output rows. Reader có bounded owned Arrow chunks, cursor pin snapshot,
row AND byte caps; `.load()`/wide pivot có materialization cap, không âm thầm
concat toàn historical vào RAM. Không provider fallback trong consumer loader.
Daily matrix pivot theo feature/universe/date khi query, không đọc nguyên kho.

One heavy HMD job vẫn giữ nguyên. Metadata/source/docs/fixtures nhẹ có thể
song song; heavy scan/encode phải xếp slot, không chia worker nhân RAM/CPU.
Public API spacing phải tính tổng IP/client activity, không tự nhân1rps theo
số tiến trình. Quota venue mới riêng, không tái dùng N/S1/T1/Q/L. No images
build/pull, consumer venv/kernel edit, canonical publication hay updater tự bật.

## 5. Phase cards — source request không thay numerical runtime approval

<a id="v01"></a>
### V01 — source/capability/contract baseline

1. **Status/action:** owner-requested; source/probe/audit COMPLETE, no release.
2. **Mục tiêu:** biết venue có gì, units/retention và universe thực tế.
3. **Scope:** public metadata/small samples, pure helpers; không full fetch.
4. **Inputs:**24pinned responses/result ở§1, current canonical unchanged.
5. **Guide:** unified§§5/8/9/11; contract§3 và source evidence§1.
6. **Deliverables:** venue_bars/venue_inventory, probe/read-only audit/tests/docs.
7. **Order:** inspect→official docs→bounded probe→hash/unit audit→contract.
8. **Tests:**13PASS;602bar/200OI/600ratios native validation + exact typed codec roundtrip.
9. **Resources:** probe24GET/120s/12CPU-s/256MiBAS/8MiBresponse/16MiBoutput;
   no retries. Audit read2.47MB, encode602rows in RAM under ordinary build slot.
10. **Exit:** RETAINED_SAMPLE_SCHEMA_UNIT_HASH_PASS_NOT_RELEASE, full/PITfalse.
11. **Stop:** changed source/schema/units/source API error retain evidence.
12. **Next/evidence:** result pin§1; V02 phải có exact new numerical packet.

<a id="v02"></a>
### V02 — daily broad + giữ metrics trước khi hết retention

1. **Status/action:** OWNER_APPROVED13Nov2026 by continuation after the explicit
   numerical proposal. Activation only after matching tests/fresh preflight;
   one new namespace, not a reused N/S1/T1/Q/L authority.
2. **Mục tiêu:** private daily history rộng + native recent metrics core5,
   checkpoints/gap/feature availability; ưu tiên dữ liệu có retention ngắn.
3. **Scope:** current eligible spot/swap daily, ETH/BTC coin delivery IDs có
   chứng cứ; core5USDTswap metrics/funding + existingETHcoin references reuse.
4. **Inputs:** reviewed V01 pins/retired-ID catalogue/public docs, exact interval
   targets và new own authority ledger; not mutable latest registry as PIT proof.
5. **Guide:**§§1–4; unified§§5/9/11/18/22/26; existing HistoryJournal/snapshot reuse.
6. **Deliverables:** `tools.run_okx_venue_v02_20261113 --check` / `--run-approved`,
   separate `PRIMUS_HMD_OKX_V02_20261113_APPROVED=approved`; frozen source/image;
   private numeric Parquet, raw reservations, cursor, revisions, coverage report.
7. **Order:** matching fixtures/preflight→fresh inventory→finite daily/metrics
   pages→fsync/readback→cursor→audit. Required retention source trước broad daily.
8. **Tests:** crash/recover pending page without GET; strictly older cursor,
   empty≠EOF, confirmed-only/units/duplicate/revision/expiry/PIT/calendar.
9. **Resources approved:**1CPU/1GiB/swap0,4h/1800CPU-s,≤10000GET inclusive
   retries at≤1rps,256MiB responses/1GiB ALL output; volume/local floors giữ.
10. **Exit:** declared per-series boundaries/caps, exact native validation;
    partial/source unavailable được report, không full/PIT certificate giả.
11. **Stop:** cap/deadline/quality/health/lock/resource failure giữ mọi checkpoint;
    scope approval không phải implicit numerical extension hoặc arbitrary retry.
12. **Next/evidence:** actual pins/cost/coverage mới trình V03/V04; không publish
    manifest, install wheel, fetch books hoặc bật permanent updater ở V02.

Implementation: `collectors/okx/venue_journal.py` extends only the storage/lock
primitive of HistoryJournal; no changes to frozen old request/normalizer modules.
New private versioned schema uses Decimal128(price18/amount24), Zstd6, one bounded
page/row-group, exact source/native-unit readback before cursor. This is journal
staging, NOT final canonical partition layout/publication. V04 must perform
coverage/revision/continuity and immutable-index/release gates before imports.
Actual response envelopes remain under private responses/ and journal/. No
current metadata ctVal conversion, fake taker ratio, zero-filled unknown fields
or survivorship-free claim. The source taker-contract endpoint found in official
docs is a future qualification item, not silently substituted in this run.

Actual execution: [V02 evidence/status và V02-R recovery proposal](OKX_V02_EXECUTION_20261113.md).
60host+60frozen-image testsPASS; captured30,234rows, then quality STOP on source
history/listTime conflict. NoOOM/restart; complete prefix/raw pending retained.
Private capture is NOT a released compatible reader or full historical proof.

<a id="v03"></a>
### V03 — core1m + lịch sử từng delivery, dài nhất có nguồn

1. **Status/action:** SOURCE_PLAN; chưa có full-history execution packet.
2. **Mục tiêu:** khớp coverage theo core/product, không gọi minute full bằng
   hàng trăm nghìn REST request nếu có archive phù hợp.
3. **Scope:** core5perp/2spot/2inverse + BETH reuse và ETH/BTC concrete delivery.
4. **Inputs:** V02 availability/cost, historical IDs/expiry, archive schema proof;
   quote/base volumes phải native hoặc có historical conversion evidence.
5. **Guide:**§§2–4; unified§§5/8/9/22/26 và existing archive CSV profiles.
6. **Deliverables:** inventory/month/day tasks, exact header/unit profile,
   source-before-cursor checkpoint, typed Parquet và boundary/overlap audits.
7. **Order:** bounded archive/REST overlap qualification→measured fit→finite
   exact batch review→fetch/convert→reuse complete→source-qualified tail.
8. **Tests:** daily UTC vs archiveUTC+8, expiry,8-vs9column schema, native quote
   volume, completed reuse/no reset, source gaps/revisions/cross-file dedupe.
9. **Resources:** chưa cấp; derive per-batch GET/CPU/read/output/deadline từ
   V02/pilot thật. Không lấy10000GET của V02 hoặc quota N để chạy V03.
10. **Exit:** từng actual interval và error/gap ledger có evidence; không hứa
    coverage Binance=OKX hoặc historical expired source luôn còn truy vấn được.
11. **Stop:** thiếu quote/base native không đoán ctVal; giữ unsupported field
    NULL/blocked strict capability. Failed candidate/raw không tự xóa.
12. **Next/evidence:** actual candidate/inventory hashes và resource report cho V04.

<a id="v04"></a>
### V04 — acceptance, compatible readers và public release

1. **Status/action:** contract/design; reader implementation/publication NOT_RUN.
2. **Mục tiêu:** endpoint§3 dùng được thật, giữ endpoints Binance và N unchanged.
3. **Scope:** accepted OKX datasets only; no QuantBT/Portal integration code.
4. **Inputs:** clean writer exit, exact candidate/source/index/schema/coverage/
   wheel pins; review manifest diff, current accepted snapshot identity.
5. **Guide:**§§3–4; unified§§11/22/26; reuse snapshots/manifest CAS/user probes.
6. **Deliverables:** additive SDK exports/typed chunks/cursors, schema/API docs,
   code-only wheel, public immutable index, migration note cho từng user.
7. **Order:** tests→full candidate audit→bounded real query benchmark→wheel
   installed tests→shadow+both-user ACL→CAS→public smoke; no earlier cutover.
8. **Tests:** resampled quote volume SUM, no mixed-product discovery, timezone,
   checksum/cursor/old snapshot, native decimals/materialization caps, old loaders.
9. **Resources:** finite offline budget phải chốt theo sizes thật; normal build
   slot, original resource floors; không blanket approval full-store scan.
10. **Exit:** actual Bobby và Thanhvuong own-env import/read pass/denied writes,
    accepted coverage manifest; only then examples§3 are runnable.
11. **Stop:** no dataset/PIT proof means fail-closed; no private state shortcuts,
    silent DATA_ROOT bypass, install user env, CAS rollback hay paid source.
12. **Next/evidence:** exact release+wheel hashes/actual queries cho V05; không
    gọi SOURCE_PLAN hoặc sample roundtrip là public endpoint READY.

<a id="v05"></a>
### V05 — incremental, gap/revision và mở rộng có kiểm soát

1. **Status/action:** operations design, NOT_ACTIVATED.
2. **Mục tiêu:** giữ metrics retention ngắn, daily/1m latest và lifecycle cập nhật.
3. **Scope:** only accepted venues/IDs/presets; no broad1m/default book expansion.
4. **Inputs:** V04 real release/canary, exact named service/argv and own quotas.
5. **Guide:** unifiedH10/§26 và N04 existing operations patterns, not its grant.
6. **Deliverables:** bounded overlap jobs/heartbeat/monitor/gap/revision ledgers,
   source-retention/known-time docs, per-day resource/growth ceilings.
7. **Order:** finite canary→revision audit→acceptance→explicit schedule gate→
   incremental; historical backfill chunks retain separate authority/deadline.
8. **Tests:** outage429/backoff/jitter, stale response, crash-safe cursor,
   retained snapshots/no duplicate, fresh/denied consumer ACL, cap refusal.
9. **Resources:** separate commissioning/day/rolling growth limits must be
   reviewed; no permanent updater from V01 probe or V02 finite approval.
10. **Exit:** installed real heartbeat/canary/alerts + measured daily costs;
    no “fully automated” claim before actual runtime evidence.
11. **Stop:** unsafe mount/health/quota/source changes stop forward work,
    preserve checkpoint/evidence; no deletion to fit forecast.
12. **Evidence/next:** report real disk reclaimed/growth, coverage by feature,
    remaining historic source gaps; expansion only explicit reviewed scope.
