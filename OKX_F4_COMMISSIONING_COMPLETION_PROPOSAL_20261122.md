# F4 COMMISSIONING COMPLETION — đề xuất 22/11/2026

**CHƯA KÍCH HOẠT.** Yêu cầu “bạn làm tiếp nhé” cho phép chuẩn bị bước tiếp,
không tự tăng quota hoặc chuyển quyền offline thành quyền GET/CAS/updater.
Một lần duyệt card này cho toàn chặng bên dưới; tự chuyển khi gate PASS,
không xin lại từng sửa source/fixture nằm trong scope/quota/clock.

## 1. Mục tiêu và kế hoạch gốc

Hoàn tất F4 cho **sáu dataset đã released**, không phải hoàn tất lịch sử toàn
dự án: `okx_core_history_v1`, `okx_ohlcv_1m_v1`,
`okx_futures_metrics_5m_v1`, `okx_daily_universe_v1`,
`okx_rfq_public_executions_v1`, `okx_nitro_market_history_v1`.
Giữ5minute/5metrics/531daily series,541tails/556plans/8core roles,
RFQ64pages/cycle,Nitro1m+1Dutc,hai finite cycles và ba consumer environments.

Theo [implementation plan](implementation_plan.md),
[runbook](PRIMUS_NEW_VPS_CLEAN_REBUILD_AND_PACKAGE_RUNBOOK.md),
[unified OKX guide](QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI%281%29.md),
[scope F đã duyệt](OKX_FINISH_F_APPROVED_PACKET_20261115.md) và
[gates commissioning](OKX_F4_FIT_ACCOUNTING_FINAL_PROPOSAL_20261121.md).
Card mới thay **quyền chạy/clock/caps kế tiếp**, không sửa authority/chi phí cũ.
A1 tiếp tục `BLOCKED_RETAINED`; archive chỉ guarded-idle. F5/ETH2025 là bước sau,
không được tự chạy trong card này.

## 2. Bằng chứng đã có — không bỏ đi hoặc chạy lại vô cớ

[WHOLE-UNION execution](OKX_F4_WHOLE_UNION_RUN_20261122.md), source `f72cee1`,
report `74194bd`: native80/81 mỗi lượt1173PASS/0skip; finite và ongoing
full-density PASS; cả4container exit0/Pid0/noOOM/restart0. Đủ9752physical
hashes và1361637original liquidity events. Completion SHA:
`7ccd17b45266d6a7ce59a8757f5ebfb0cfa03f85297efee46957b368c6acedaa`.
Full14-term price SHA:
`36b312571088e279f3ebcda4e5befc09a569bdc8a08dffb5fbe75947ed14128f`.
Qualified ZIP:
`c7ae8948167c7b67f937cac4f9a797ba01c9736e9f8b3d5933475c4c98f80ee0`.

Offline PASS không làm mới source window, không chứng nhận dữ liệu mới hoặc
bật updater. Ledger finite0pending. Shared read-only14:07VN:0pending,
active stop=null,historical stop acknowledged=true,growth310464512B; giữ
nguyên raw historical stop/ACK và mọi debit/UNKNOWN. Không tạo ledger mới,
xoá stop, replay token hoặc coi ngày UTC mới là xoá chi phí cũ.

## 3. Đường thực thi và tái sử dụng code

Tái sử dụng authority/context,normal-slot,native/density,pricing/calendar,
source renewal,controller,reader/user,CAS,root installer và failure settlement
đã có. Chỉ thêm successor/bridge tường minh cho quyền mới; không monkeypatch,
ghi đè receipt, thay schema/union algorithm hoặc bớt guard/hash/reconciliation.
Preserve primary exception và bounded cleanup diagnostics như source đã PASS.

Không lặp lại phép đo cũ cho cùng closure chỉ để tạo receipt mới. Pin và xác
thực lại bằng chứng hiện có. Nếu wiring authority/context buộc đổi functional
closure thì phải freeze source/config riêng, chạy matching native đầy đủ
2GiB→1GiB; nếu ảnh hưởng đường production/guard/phase/argv, chạy đúng một
finite+ongoing qualification của source mới trước market. Không gán PASS của
ZIP cũ cho ZIP mới. Toàn bộ requalification dự phòng nằm trong PREP mục4.

Tối đa4native starts (một corrective pair CHỈ trước matching nếu lỗi kỹ thuật),
2matching starts,1CREATE-only không start,2finite market starts canary→scheduled,
3installed observations venue→ETH-rest→archive. Tối đa11actual container starts,
không lén dùng start dư cho retry/probe. Không retry matching/market, không
sửa nóng job chạy. Source/fixture fix trước market được tự làm trong quota;
hard data/pin/OOM/authority failure phải dừng, không dùng correction để bypass.

Giữ OLD cộng dồn240CPU/6GiB,matching600CPU/16GiB/1800s finite và
900CPU/24GiB/2400s ongoing; daily92.677285CPU/3528086653B/120s,
RFQ90CPU/256MiB,Nitro30CPU/64MiB,metrics10CPU/16MiB/90s.
Giữ128-row batch,SQLprogress cadence,freshACK/lease/clock/OOM/IO/growth mỗi
invocation,allocation0.5s,host/progress15s,forcedIO/terminal fences.

## 4. Một ngân sách mới bao trọn pipeline

**16000CPU-s/256GiB read+decode/12GiB total retained output/4GiB peak scratch**,
scratch nằm trong12GiB; **3200public OKX GET/2GiB response** cho toàn gói,
không phải mỗi worker/agent/ngày. Giữ≤1GET/s qua shared limiter/backoff.
Một Discord test POST≤12KiB vào secret runtime hiện có, response≤64KiB,
nằm trong CPU/read/output/response tổng; không đọc/in secret hoặc đổi webhook.

| Thành phần | CPU-s | Read GiB | Output GiB | GET | Response MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| PREP,planning/bridge/tests/qualification/FIT/renewal/closeout |4500|64|2|20|16|
| Finite canary+scheduled,full14terms/2x |5000|88|3.5|2700|1024|
| Installed observations+final settlement |4900|100|6|410|512|
| Dự phòng trong tổng,không thêm start/scope |1600|4|0.5|70|496|
| **Tổng** |**16000**|**256**|**12**|**3200**|**2048**|

Giá đã qualification, gồm2x: market còn lại9615.844CPU-s/
192213800500readB/6947864576outputB/3110GET/1162611750responseB.
Cộng fullPREP4500CPU/64GiB/2GiB/20GET/16MiB vẫn fit tổng trên.
Không nhân thêm2x lần nữa, cũng không giảm margin/4OLD freezes để PASS.

Planning/read-only card này bắt đầu14:04:02VN22Nov; tổng actual UNKNOWN,
không báo0. Bao gồm conservative tối thiểu200CPU/256MiBread/8MiBout trong
PREP; mọi source/test/queue/controller/proof/report/failure settlement đều
trong tổng. Charge full non-network PREP một lần kể cả dừng sớm, không refund.
Market charge theo original reserve/actual APIs; UNKNOWN giữ conservative
debit đúng policy, không tự refund hoặc ghi actual network bằng network cap.

## 5. Cumulative caps — giữ toàn bộ chi phí cũ

Basis chính xác là closeout mục2; admission khác số phải STOP.

| Phạm vi | CPU cap ms cũ→mới | Read cap B cũ→mới | Output cap B cũ→mới |
| --- | ---: | ---: | ---: |
| Finite F |198500000→214500000|3368328101888→3643206008832|171798691840 giữ nguyên|
| Stage F4 |124500000→140500000|2199023255552→2473901162496|90194313216→103079215104|
| Whole F |356500000→372500000|7429219680256→7704097587200|304942678016→317827579904|

Finite GET4000/response16GiB và whole GET4500/response16GiB giữ nguyên;
3200GET mới fit phần còn lại3909GET finite. Không mượn quota A1/V03/VN.
NEW inclusive cap cũ và mọi effective successor screen phải được nối append-
only thành **retained charged baseline + toàn grant mới**, kiểm đủ5field;
không dùng legacy NEW24000 hoặc network cap làm historical network debit.

Nếu tiêu hết grant mới, financial upper projection (không phải disk đo thực):

| Phạm vi | CPU ms | Read B | Output B |
| --- | ---: | ---: | ---: |
| Finite |214490367|3619053745460|161587658752|
| F4 |140044812|2411530401076|102139691008|
| Whole |371801473|7670550082868|307605012480|

Finite/stage/whole/shared là các view cùng công việc, không cộng đúp vào
whole-F. Giữ exact original DB/binding/growth baseline, mọi oldFAILED/UNKNOWN.

## 6. Shared-day commissioning và lịch — không reset mỗi lượt

Chỉ UTC22–23Nov2026 (day20779/20780), đến hard end hoặc commissioning done:
reauthorize profile commissioning **4000GET/2GiBresponse/16000CPU-s/
256GiBread/16GiBout/57600wall-s**, một shared ledger cho mọi mode.
Đây là ngoại lệ dated tường minh so với ordinary profile, không global edit.
Mọi task nằm trọn một UTC day, giữ actual old charges; không rollover pending.
PREP offline không bịa thành N04 market Work; renewal actual traffic charge
vào cả finite và original shared đúng identity, không double-charge whole.

Sau commissioning/hard end, ordinary caps tự trở về3000GET/1GiBresponse/
8000CPU/64GiBread/4GiBout/14400wall-s;32GiB cumulative growth stop không đổi.
Timer15/30phút là lịch thử admission, KHÔNG SLA mọi trigger đều fetch thành
công: guard có thể budget-defer và phải heartbeat rõ, không báo data fresh
giả. Tối ưu delta-metadata/capacity dài hạn là scope sau, không bỏ đối soát ở đây.

Giữ venue mỗi30phút,ETH-rest mỗi15phút,archive03UTC/10VN,Persistent=false.
Không ép trigger sớm hay manual invocation để gọi đó là actual scheduled.

## 7. Clock khả thi và forecast đã kiểm

Hard end mới **14:00VN23Nov2026/07:00UTC**, ngoại lệ tường minh cho F4 này
qua whole-F cũ16:50:38VN22Nov. First thực thi/approval ghi một lần; PREP tối
đa3giờ trong cùng clock. Chờ slot/sửa fixture không khởi tính lại hay gia hạn.
Không mở lại clock/quota predecessor. Nếu duyệt muộn không còn đủ full
calendar, STOP trước start thay vì chỉ chạy bước kế tiếp rồi xin nối hạn.

Pure forecast bằng `f4_calendar_forecast.pack`, dùng chính giá đã pin,split
finite và600s giữa2cycle,full3hPREP; lúc14:08:29VN22Nov:

| Chặng | Forecast upper theo giá hiện tại, giờ VN |
| --- | --- |
| Canary |22Nov17:08–19:13|
| Scheduled |22Nov19:23–21:29|
| Actual installed venue |22Nov21:30–23:08|
| Actual installed ETH-rest |22Nov23:15–23Nov00:53|
| Actual installed archive guarded-idle |23Nov10:00–10:12|
| Final settlement |23Nov10:12–10:32|

`FORECAST_PACKABLE_NOT_ADMISSION`; không ETA/cam kết. Full new priced market
day22:9235.844CPU/187851724340readB/6775898112outB/3110GET;
day23:380CPU/4362076160readB/171966464outB/0GET. Renewal20GET/16MiB dự
phòng trong dated cap, không giả actual=0. Fresh actual headroom/source/pins/
slot/calendar phải FIT lại trước mỗi start, kể cả natural calendar wait.
Controller≤0.25CPU/512MiB,sleep30–60s,không giữ build slot khi idle.

## 8. Source freshness và kiểm định dữ liệu

Tối đa **một renewal20GET latest**:4native metrics×5existing perpetuals,
original parsers/paths/query/fsynced wire;16MiBresponse,≤1GET/s,no transport
retry. Derive common closed watermark/72closed5m buckets,six-hour window,
≥2min closed lag/≤30min source age; freeze trước market. Bảo toàn60old
observations và oldunused windows; không gọi probe cũ lần nữa/cherry-pick.
Canary native freshness revalidation vẫn nằm trong plan/cap riêng; không
thay renewal bằng một caller PASS hoặc lùi source-age để vừa gate.

Unknown/empty/missing required native stream STOP; không zero/fill/giả EOF,
bớt symbol/feature hay thêm waiver. Schema/Decimal/units/provenance,logical
overlap/revision,fulloriginalID/hash,coverage/gap checks giữ nguyên.
Daily current `INCOMPLETE_DAY` được defer rõ, không biến modeled523old cells
thành fresh market acceptance hoặc công bố rank ngày chưa đầy đủ.

## 9. Isolation, paths và publication authority

Normal Bobby `primus-build`,không sudo launcher/bypass busy75; giữ shared
3CPU/8GiB. Native/finite1CPU2GiB,lower/ongoing1CPU1GiB;archive2CPU2GiB;
swap0/PIDs128,rootRO,canonicalRO trong capture. Host/publisher mới có scoped
write,partition/snapshot/manifest locking và original source/ID/growth gates.
Image duy nhất giữ nguyên:
`sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45`.
Không build/pull. Floors root105GiB,volume305GiB,inodes100000,mount identity
và freshB0/Discord health trước mỗi start. No full payload clone/in-memory load.

New private root dự kiến `f4-commissioning-completion-20261122-v1` dưới cùng
CONTROL; không overwrite stage/ZIP/authority/token cũ. Xác thực original unused
market token rồi cấp đúng một successor generation; token đã dùng thì STOP.
Initial manifest pin giữ chính xác:
`c64ebe764f7e17b3a4b5e00c8a95be91e1ecbeadd4c39965d86364562ef6673b`.
Chỉ own accepted publication CAS successors được đi tiếp; external drift STOP,
không auto-repin. Chỉ6dataset mục1; không A1/nonbook/orderbook/raw rewriting.

Sau native/source/data/reader PASS: kiểm đúng installed readers trong ba
môi trường Bobby/backtest,Bobbyreader,Thanhvuong; actual read/no-write ACL,
snapshot/hash/native queries trước và sau ownCAS. Không cài lại wheel/venv,
đổi import/schema/kernel/QuantBT/Portal để qua gate. Root proof graph và một
Discord transport test phải có actual receipt, không chỉ unit-active/fixture.

Chỉ sau genuine canary+scheduled/publication/certificate PASS mới cài controls
hash-pinned tại `/etc/primus-hmd-volume/okx-f4-v1` và đúng6unit:
`primus-hmd-okx-n2-{venue,eth-rest,eth-archive}.{service,timer}` dưới
`/etc/systemd/system`, cùng enabling links của chính3timer. Không sửa global
Docker/build slice hay service project khác. Observe đủ3actual scheduled
cycles,settle rồi trở về ordinary profile; không tuyên bố commissioned trước đó.

## 10. Auto-transition và terminal acceptance

Exact approval→authenticate predecessor/allcosts/zero pending/fresh health/
pin/headroom/calendar→append-only authority/fullPREP→source bridge/regression/
conditional exact requalification→CREATE-only→one renewal→all14terms/2x/FIT
mọi field→ONE finite market reservation→canary→scheduled≥600s→actual
three-environment pre/post readers/CAS/heartbeat/alert/root certificate→install
đúng6units→observe venue+ETH-rest+archive→settle/zero pending/report.

PASS chỉ là **COMMISSIONED_INCREMENTAL_WITH_DOCUMENTED_HISTORICAL_GAPS**.
B0 vẫn `pass_with_accepted_waivers`,không sửa thành unconditionalPASS.
Không gọi complete toàn F/A1/F5 hoặc full historical coverage.

## 11. Failure, cleanup và exclusions

STOP khi clock/remaining fit/slot/resource/mount/health/pin/hash/schema/source/
reader/user/lease/CAS/actualterminal lỗi hoặc UNKNOWN. No market retry/new
renewal/hotpatch/cap reset. Preserve first error,wire/checkpoint/partial/old
data,terminal/noOOM/restart evidence; ghi actual overrun/UNKNOWN đúng thật.
One-time FAILED/BLOCKED settlement qua original APIs được phép sau actual
writer terminal,fullconservativePREP và actual/UNKNOWN network/elapsed; không
force-settle live job hoặc clearing historical stop. Nếu timer đã cài mà
commissioning fail, disable chỉ own mới3timers,giữ evidence/config; không rollback
accepted data/manifest tự động. Clean/remove chỉ tiny generated probes đã hết
reference; không xoá raw/Parquet/checkpoint/receipt hay prune image/volume.

Không A1 recovery,F5/ETH2025/BTC/pre2025 book,fetch thêmorderbook/history,
dependency/env/kernel/ACL-wide/global/otherproject change,Gitpush/merge.
Không source mới trả phí,Tardis,oldVPS hoặc secret đọc/in vào chat/Git.

## 12. Xác nhận một lần

**“Duyệt F4 COMMISSIONING COMPLETION đúng card.”**

Bao gồm trọn16kCPU/256GiBread/12GiBout/4GiBscratch/3200GET/2GiBresponse,
cumulative caps mục5,dated commissioning days mục6,hardend14:00VN23Nov,
source renewal,conditional tests/corrections,FIT,canary/scheduled,ownCAS/root
controls/6units/3actualobservations và failure settlement trong card.
Trước exact approval: chỉ planning/read-only/docs/local focused commit;
không activation/ledger reserve,containerstart/GET/CAS/timer hay updater.
