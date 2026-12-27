# Gói đêm N2 hoàn tất kiểm định và endpoint OKX

Trạng thái: **PROPOSED — chờ Bobby duyệt toàn bộ; chưa kích hoạt quyền mới.**

Gói này nối phần việc đã làm, không tải lại 248 file non-book hoặc 38 ngày
core5. Sau một lần duyệt, agent được tự chuyển năm chặng, sửa lỗi kỹ thuật và
resume trong các giới hạn dưới đây. Không cần xin lại chỉ vì đổi phase, sinh
hash kết quả, sửa harness hay gặp lỗi đường dẫn đã thuộc phạm vi được duyệt.
Đây là ủy quyền cho đúng gói việc, không tắt sandbox, safety review hoặc cơ
chế xác nhận của ứng dụng trên toàn bộ host.

## 1 Phạm vi một lần duyệt

| Chặng | Việc cần hoàn tất | Gate trước khi đi tiếp |
| --- | --- | --- |
| N201 | Tiếp quản kết quả C: F0, A1 toàn kỳ và V04 core5 | Kết quả thực, worker terminal, không OOM |
| N202 | Kiểm định daily, metrics và funding V02-R2 | Tách rõ dữ liệu đạt chuẩn và 70 series quarantine |
| N203 | Công bố non-book và venue readers, wheel, docs hai user | Chỉ công bố nhánh đã acceptance PASS |
| N204 | Commission incremental, gap/revision, heartbeat và lịch chạy | Tests, canary, quota và quyền đọc đều PASS |
| N205 | H09A: catalogue bảy ngày và pilot một ngày năm 2025 | Đủ sáu nhóm, đúng source, vừa ngân sách |

Ưu tiên là đưa bộ đang có tới endpoint dùng được, rồi mới pilot mở rộng.
N201 và N202 độc lập về dữ liệu; một nhánh bị chặn không cấm chuẩn bị source,
docs hoặc hoàn tất nhánh còn lại. Heavy job vẫn chạy **từng job một**. N203 chỉ
công bố dataset có báo cáo acceptance riêng đã PASS; N204 chỉ cập nhật dataset
đã công bố. N205 chỉ bắt đầu sau khi N201–N204 đạt exit criteria trong phạm vi
được khai báo, không tranh tài nguyên để bỏ dở release 30 ngày.

Đây không phải cam kết hoàn thành toàn bộ H01–H10, full lịch sử 1m OKX, full
năm 2025 hoặc toàn bộ lịch sử RFQ/Nitro trong một đêm. Không đổi endpoint
Binance, không triển khai code QuantBT/Portal, không mở BTC book hay book trước
2025. BTC trong core5 non-book vẫn thuộc scope venue đã được duyệt.

## 2 Baseline và chuỗi input phải giữ

Baseline lúc 17:01–17:04 UTC 13/11/2026, tức đầu ngày 14/11 giờ Việt Nam:

- B2 đã commit đủ **248/248**, metadata báo 144.853.961 dòng và 54.187 part.
  Container gốc exit 1 do ghép receipt lỗi, không OOM/restart. Giữ nguyên lỗi,
  raw, checkpoint và chi phí; F0 mới không được sửa lịch sử thành exit 0.
- V03-R1 thực sự exit 0, noOOM/restart 0: **273.600 nến 1m**, mỗi mã core5 có
  54.720 slot từ 05/10 tới hết 11/11/2026 UTC. Đây là capture, chưa acceptance.
- V02-R2 đã kết thúc: **669.237 dòng/3.267 trang**, gồm 639.052 daily,
  28.760 metrics và 1.425 funding. Số 40.763 dòng là checkpoint cũ, không phải
  trạng thái cuối. Trong daily, 138.600 dòng thuộc 66 series spot bị chặn;
  thêm bốn delivery bị quarantine. Không tính chúng là dữ liệu đã chấp nhận.
- C đang active, chờ slot `primus-build`; thư mục chỉ có metadata chuẩn bị,
  chưa có receipt bắt đầu tests/F0/A1/V04. Kiểm lại khi N2 activation vì trạng
  thái này có thể tiến triển trong lúc Bobby đọc gói.
- Volume vật lý available 1.224.107.397.120 byte, root 211.491.262.464 byte.
  Đây là số đo `df` trên `/mnt/primus_market_data_01` và `/`, không đo symlink
  rồi coi đó là toàn bộ disk. Phải đo lại trước từng heavy phase.

| Input | SHA256 hoặc định danh cố định |
| --- | --- |
| Canonical manifest trước N2 | `4210fd8c4291b134a312be7135e0501ee9fbf971c3e3692f687d47b1c2b641a8` |
| C proposal được duyệt | `3169224267c4d7fbe86a68027e6df3f9a074ada428e2322f0ca67a72db0d0737` |
| C activation | `254f40df0c57508e482f32a96ad9f71707a8a8be11c9e2385d4dc415561913c7` |
| C source ZIP | `a936fe249c2e68f7ced176212a2baa4227f455c67d58f8843c73875b23f3a894` |
| B2 failure | `f7c01e5ad3d3c96c8492d2ca1007fb327669467f056636e70c292dd24a34836f` |
| B2 exact checkpoint 248 | `41c6507ebc6a62571b06dac6bd97679b85d37072ca6e352bfba38bb21f4435a7` |
| T1 inventory | `adfbe58ac7f50c94573436778e9d89d453ab533663cec8f1c33eed7d7159fdeb` |
| S1 result | `8cc9e9a142d66944ab80d3289a285991a8ade162d0ff12b4dc50cded00a3aec6` |
| V03-R1 registration | `8138786634ffae5b047c20f73ceef862a87b1e9b84b9c5826187a5bd0878baec` |
| V03-R1 result | `fd428992c65ad43c0b3773259ada57f8a8e8741b476c8a78961ddc623d9bf572` |
| V03-R1 coverage | `23efaddad77c17b729f51994e1007812645da1fe571469bb1c28a0ceb2dbaef7` |
| R2 quarantine audit 70 | `be6561cc85fbcd1bb3132015db5518f770e973cb9dbc217c698c17be01656d36` |
| Native-volume source proof | `21adc016d0a6e97031c720bbf4695b36cee3fe49c0660f35f8e27e2217830ade` |
| Volume policy | `40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9` |
| Volume identity file | `66ea640e5ed5d24a611fec1997b2191f9ef375066f3e6edc1db3296eb50edfbc` |
| Volume UUID | `d6f27697-65af-4e65-8b24-78f735ccd84e` |
| Boot clock domain | `256e89c6-ea8a-4619-bcf8-52181dd05cd5` |
| Existing Docker image | `sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45` |

R2 final registration/result/coverage, 70 exact blocked IDs, accepted L/QR
references và số dư từng ledger phải lấy từ đường dẫn của các execution record
được link dưới đây, hash và đóng băng trong activation **trước payload IO**.
Không chọn file bằng mutable `latest`. Hash mới do N2 tạo được tự nối vào chuỗi
accepted predecessor; không cần xin duyệt lại từng hash. External manifest
drift chỉ được đọc tiếp nếu diff duy nhất là Binance daily `audit_sha256` và
top-level `updated_at`, giữ cả hai bản và receipt đối chiếu. Mọi đổi khác dừng
publication; không tự adopt dataset/schema/policy/quyền mới.

## 3 Thời hạn và điều phối không chạy trùng C

Sau approval, ghi một activation chứa nguyên văn approval, hash gói này,
source/test pins, số dư và deadline tuyệt đối. Deadline hữu hạn của N2 là
**min(activation + 14 giờ, 20:00 ngày 14/11/2026 giờ Việt Nam)**, tương đương
mốc cứng 13:00 UTC 14/11. Chỉ nhận activation trước **06:00 VN 14/11** để còn
đủ cửa sổ tối đa. Đây là hàng rào an toàn, không phải ETA bảo đảm hoàn tất.

N2 là successor mới, không chỉnh sửa proposal/receipt đã duyệt của N hoặc C:

1. Nếu C đang chạy tests/worker: chỉ quan sát, không hotpatch, kill hay tạo
   worker cạnh tranh. Chờ terminal thật và nhận kết quả/costs của đúng C.
2. Nếu C chỉ đang queue: giữ nguyên queue hữu hạn đã duyệt; N2 chuẩn bị source,
   docs và fixtures trong giới hạn cho phép, không cài queue heavy thứ hai.
   Chờ C tự admission hoặc dừng tại cutoff cũ 04:45 VN. Không dùng một lần
   quan sát "chưa started" làm lý do stop unit có thể vừa admission; không
   signal holder `primus-build`, không steal lock hoặc patch controller C.
3. Nếu C đã PASS một stage: kiểm lại pins/identity rồi dùng lại, không chạy
   stage đó lần hai để có log mới. Nếu C dừng sạch vì queue/deadline, N2 được
   nhận phần chưa dùng qua receipt successor, không ghi đè clock cũ.
4. N2 **đề xuất gia hạn cửa sổ phần C chưa xong tới deadline N2**, và thêm một
   corrective retry theo §5. Không cấp lại quota F0/A1/V04. Mọi C costs/prep,
   failed output và attempts đã dùng đều trừ vào các trần tương ứng dưới đây.

Mỗi stage có một clock bắt đầu từ preparation/regression đầu tiên của stage
trong N2; không khởi động lại clock khi đổi generation hoặc retry. Nếu C đã
bắt đầu clock trước đó thì phần thời gian đã dùng cũng bị trừ. Successor chỉ
gia hạn mốc tuyệt đối; không tự có thêm ba giờ A1. Chặng đã hết wall/CPU/IO
cap không được restart. Đợi admission và điều phối trước stage thuộc global
clock/controller cap; không đợi vô hạn hoặc chạy vào cuối cửa sổ không đủ fit.

Heavy tests/build chạy bằng Bobby qua `/usr/local/bin/primus-build -- ...`,
không sudo launcher. Heavy audit/convert/publish giữ admission chuẩn tới actual
terminal; aggregate vẫn **3 CPU/8 GiB**, chỉ một heavy HMD job. Slot busy không
là quyền bypass. Trong lúc chờ được làm source/docs, kiểm AST và fixture stdlib
nhẹ; không scan payload nặng hoặc chạy worker ngoài admission.

**Ngoại lệ test hữu hạn xin duyệt cùng N2:** sau 15 phút queue thường vẫn bận,
được tối đa **6 unit fixture cho toàn N2**, mỗi unit 1 CPU/2 GiB/no-network,
300 giây wall/240 CPU-giây/16 MiB output, tổng tối đa 1.800 wall/1.440 CPU-giây/
96 MiB. Chúng nằm trong `primus-build.slice`, chỉ khi headroom thật đủ và
không có heavy HMD worker. Chi phí trừ quota stage, không cộng thêm. Mỗi unit
có command/source hash và marker một lần. Ngoại lệ **không áp dụng** acceptance,
backfill, publication hoặc slot đang giữ bởi job khác. Không tái dùng ngoại lệ N
cũ và không tăng parent CPU/RAM. Nếu admission heavy còn bận, báo WAIT_SLOT;
không hứa ngoại lệ fixture sẽ làm heavy pipeline tự chạy được.

## 4 Ngân sách hữu hạn và dự phòng disk

Đơn vị GiB là 2^30 byte. Tests/preparation/hash/benchmark/retry/finalization đều
nằm trong trần; không lấy quota phase khác bù. IO bao gồm re-read/hash/decode,
không chỉ kích thước file đầu vào. Output bao gồm raw, ledger, logs, metadata,
wheel, partial và mọi generation do phase tạo; temp peak được kiểm riêng.

| Stage | CPU / RAM | Tổng wall / CPU-giây | Read hoặc decode / temp peak / toàn output |
| --- | --- | --- | --- |
| N201 F0, kế thừa C | 1 / 1 GiB | 10 phút / 120 | 64 MiB / 0 / 64 MiB |
| N201 A1, kế thừa C | 2 / 4 GiB | 3 giờ / 15.000 TOTAL | 256 GiB / 64 GiB / 24 GiB |
| N201 V04 core5, kế thừa C | 1 / 2 GiB | 20 phút / 600 | 8 GiB / 1 GiB / 256 MiB |
| N202 daily/metrics audit | 2 / 2 GiB | 45 phút / 2.400 | 32 GiB / 8 GiB / 4 GiB |
| N203 release bốn dataset | 1 / 2 GiB | 60 phút / 3.600 | 128 GiB / 1 GiB / 1 GiB |
| N204 commissioning | 1 / 2 GiB | 45 phút / 1.800 | 16 GiB / 1 GiB / 1 GiB |
| N205 capacity pilot | 2 / 4 GiB | 90 phút / 7.200 | 64 GiB / chung 16 GiB / 24 GiB |
| Coordinator và queue | 0,25 / 256 MiB | Trong global clock / 120 | 64 MiB / 0 / 64 MiB |

Tổng ceiling hữu hạn **30.840 CPU-giây**, gồm A1 prior debits và mọi C costs,
không phải cấp thêm 30.840 giây. Read/decode tối đa **504,125 GiB**; toàn output
tối đa **54,375 GiB**. Đây là trần tài nguyên, không phải dự báo disk tăng đúng
bằng số đó. A1 trừ ít nhất 300 CPU-s cũ + 10 observer + 120 preparation và
512 MiB read cũ + 55.106.497 byte observer + 512 MiB preparation; dùng số actual
lớn hơn nếu có. Capture B2/V03/R2 cũ vẫn giữ đầy đủ ledger lịch sử, không hoàn
GET/CPU/output của capture vào quota N2.

N201–N203 offline. N204 được tối đa **1.200 public GET/128 MiB response**;
N205 tối đa **60 GET/8 GiB response**, gồm catalogue/reference/retry, một
transfer, giãn cách ít nhất 1,01 giây giữa request. Tổng finite mới tối đa
**1.260 GET**, không áp dụng cho service sau commissioning: service có ledger
UTCday riêng tại N204. Commissioning phải debit đồng thời first-day ledger;
không coi cùng một chi phí là hai khoản ngân sách dùng được.

Tất cả worker: noSwap, PIDs tối đa 128, restart=no, read-only root, cap-drop ALL,
no-new-privileges, existing pinned image `--pull never`. Không build image.
Source wheel code-only offline được phép riêng tại N203 bằng backend local đã
pinned. Controller nhỏ có namespace riêng, không thừa hưởng quyền worker vô hạn.

Giữ reserve **208 GiB** cho finite outputs/temp và growth incremental, cộng
floor **305 GiB free trên volume**, **105 GiB free trên root**, 100.000 inode
free mỗi filesystem. Reserve là headroom bảo thủ, không phải giao quota mới.
Host MemAvailable tối thiểu 8 GiB khi admission, tối thiểu 4 GiB khi đang chạy;
watchdog tối đa 30 giây. Không cap/kill job khác để đáp ứng floor. Chừa ít nhất
60 giây wall, 60 CPU-giây và 8 MiB report mỗi stage để đóng receipt sạch.

Output và temp dùng hai bucket đã đăng ký, theo meter hiện hữu của C/A1:
scratch/spill tính vào temp; raw/ledger/Parquet/metadata/log và retained partial
tính vào output. Không đổi loại file sang scratch để né cap. Báo cả peak temp
và logical/device IO, không gọi output ceiling là tổng byte ghi vật lý.

Bulk/spill/SQLite/log chỉ trong runtime HMD trên volume. Root writes của toàn
N2 tối đa 128 MiB cho controls/unit/config, không dữ liệu thị trường. Fresh
guard phải `ACTIVE_BINDINGS_VERIFIED`, đúng policy/identity/boot và năm lease
hiện hữu; không đổi mount/fstab, ACL toàn hệ thống hoặc policy volume.

## 5 Tự xử lý trong phạm vi và điều kiện phải dừng

Được tự sửa harness/import/namespace, report composition, hardlink/rename bằng
hai đường vật lý cùng mount, streaming parse/sort, batch size và SQLite disk
sizing **trong caps hiện hữu**. Mỗi stage tối đa **hai worker starts**, gồm
initial và một corrective retry; C start nếu có được tính vào hai lần của
N201, không cấp hai lần mới. Regression chỉ chạy lại cho source đã sửa, giữ
evidence cũ, debit đầy đủ vào cùng phase clock/quota. Không cần xin từng retry.

Retry chỉ sau actual terminal đã settle, lỗi nằm trong allowlist, source mới
được commit/test/freeze và đủ ngân sách. File đã hoàn tất dùng hash/receipt để
reuse; không GET/convert lại. Partial giữ nguyên, file chưa hoàn tất được thử
destination mới trong cùng cap; không xóa để làm nhỏ ledger. Lỗi 429/5xx chỉ
backoff hữu hạn, theo Retry-After nếu vừa thời gian, tối đa hai attempt/item và
tính mọi request. Empty/no-progress/page cap không được giả thành EOF.

Không tự đổi schema, precision, native units, interval, selection, source proof,
lifecycle hay quality gate. Versioned adapter giữa staging và canonical chỉ
được map lossless theo hai contract đã link; chưa có profile thì dừng phần đó.
Không làm tròn hay điền 0/forward-fill để biến lỗi thành PASS.

**Hard stop toàn gói:** OOM/137/forced kill/reboot, mount/policy/identity sai,
accounting không chứng minh được, mất disk/memory floor, sai source/hash hoặc
hết global deadline. Dừng forward IO của chính worker, ghi receipt và giữ data;
không signal job khác. Monitor unhealthy: pause tối đa 300 giây trong clock cũ,
không hồi phục thì stop sạch. Không hứa chờ watchdog tới OOM mới dừng.

**Block riêng dataset:** schema/unit/CRC/precision/revision/coverage/source-proof
không đạt. Không publish dataset đó, không lọc bỏ lỗi ngoài mask đã khai báo
ở N202. Nhánh độc lập có inputs/locks/caps hợp lệ được tiếp tục. Hết stage cap
hoặc hết hai starts thì stop stage, không xin approval kỹ thuật lắt nhắt trong
đêm và không tự cấp thêm. Báo cáo remaining để Bobby quyết sau.

Publication dùng CAS dưới manifest lock. Pin đầu vào được derive từ accepted
predecessor của chính N2; không sửa/rollback manifest để vừa pin. CAS thành công
mà public smoke fail: giữ snapshot/evidence, chặn updater của dataset và báo;
không CAS lặp hoặc rollback để che lỗi.

Chỉ dọn scratch/spill của N2 sau accepted readback, writer đóng và chứng minh
không còn reference. Receipt ghi exact paths, byte reclaimed và khả năng phục
hồi. **Không xóa raw, failed partial/evidence, private dedupe journal cần audit,
canonical hoặc retained snapshots; không Docker prune.** Nếu chưa đủ gate,
cleanup ghi 0 byte reclaimed, không tự nâng retention privilege.

<a id="n201"></a>
## N201 Chốt C và acceptance bộ dữ liệu đang giữ

1. **Status và action:** PROPOSED successor C theo §3; không nhân worker.
2. **Mục tiêu:** F0 qualify retained B2, A1 kiểm toàn kỳ và benchmark, V04 kiểm
   năm native perpetual; kết quả capture không thay acceptance.
3. **Scope và non-goals:** đúng 248 T1/S1 file 30 ngày UTC và core5 38 ngày;
   không GET, đổi manifest, sửa receipt gốc hay tải thêm option/book.
4. **Inputs:** pins §2, C actual registrations/terminal/costs, reference QR hai
   khoảng riêng. Giữ B2 exit 1 và lỗi gốc; chỉ F0 attestation mới có exit riêng.
5. **Guide:** [C closeout](OKX_B2_CLOSEOUT_AND_ACCEPTANCE_RECOVERY_20261113.md),
   [C execution](OKX_PACKET_C_EXECUTION_20261113.md),
   [A1](OKX_S1_T1_ACCEPTANCE_BENCHMARK_PACKET_20261112.md), unified §§22/26/28.13.
6. **Deliverables và reuse:** reuse `packet_c*`, `a1_*`, HistoryJournal và
   snapshot primitives; successor authority/receipt riêng, không viết lại C.
7. **Order:** settle handoff → matching tests → F0 → included eight-group
   pilot/fit → full A1 nếu fit → core5 V04. Không bridge hai khoảng QR.
8. **Tests:** raw CRC/hash/EOF, exact Decimal/unit/source, cross-file duplicate
   và conflict, coverage/gap, causal timestamps; benchmark DuckDB/chunk/cursor,
   dense/sparse 5m/1h/24h, RAM peak/read/temp thật, không drop host cache.
9. **Resources và write gate:** ba dòng N201 §4, chi phí C đã dùng bị trừ;
   reuse đủ 248, không rewrite toàn bộ chỉ để compact cho đẹp.
10. **Exit:** full A1 và core5 V04 có actual PASS, terminal hợp lệ và receipt
    reconcile; pilot không fit thì dừng, không mặc định full run sẽ fit.
11. **Risks và recovery:** §5; A1 data FAIL không được retry chỉ để thành PASS.
    Core5 có thể được kiểm độc lập nếu non-book bị block riêng.
12. **Evidence và next:** báo từng nhánh PASS/FAIL/WAIT, hash/rows/gaps/CPU/RSS/
    read/temp/disk; nhánh PASS đủ điều kiện N203, không tự coi đã public.

<a id="n202"></a>
## N202 Kiểm định daily metrics và funding của venue OKX

1. **Status và action:** PROPOSED offline audit mới, không resume V02 capture.
2. **Mục tiêu:** biết chính xác phần nào trong 669.237 dòng có thể release,
   có coverage theo feature và universe, không lẫn checkpoint cũ 40.763 dòng.
3. **Scope và non-goals:** R2 retained toàn bộ journal/parts/raw; acceptance
   subset loại nguyên 70 series đã frozen quarantine **trước khi chạy**.
   Không nới listTime/expiry, không GET bổ sung hay chứng nhận PIT giả.
4. **Inputs:** R2 exact final receipt/registration/hash, 70-ID quarantine mask,
   native source proofs §2 và profiles daily18/amount24 đã khai báo.
5. **Guide:** [source và quarantine](OKX_VENUE_SOURCE_RECOVERY_20261113.md),
   [V02 execution](OKX_V02_EXECUTION_20261113.md),
   [V04 contract](OKX_VENUE_CONSUMER_CONTRACT_20261113.md).
6. **Deliverables và reuse:** reuse venue journal/schema/source audit và reader;
   full audit, accepted private long-table/index, feature/universe quality report.
7. **Order:** hash source/parts → reconcile exact native values → kiểm lifecycle/
   gaps/revisions → tạo accepted subset → benchmark daily pivot/metrics/chunks.
8. **Tests:** six daily features, base/quote SUM, scale/overflow, metrics population
   và timestamp, no fake taker field, causal previous-close rank, quarantine
   không lọt discovery, strict PIT fail-closed khi thiếu historical membership.
9. **Resources và write gate:** N202 §4, no-network; canonical chưa đổi. Không
   giữ một lake OHLCV riêng cho mỗi universe hoặc nhân sáu bảng feature.
10. **Exit:** audit toàn input, subset đúng mask PASS, exclusions/retention/gap
    hiện rõ. Trạng thái là `ACCEPTED_SUBSET_WITH_DECLARED_EXCLUSIONS`, không
    full historical/PIT/all-series PASS. Lỗi mới ngoài mask chặn family liên quan.
11. **Risks và recovery:** §5; 66 spot và bốn delivery vẫn pending source proof.
    Không gọi integrity audit của quarantine là bằng chứng dữ liệu đó đúng.
12. **Evidence và next:** interval/rows/gaps/available fields của từng product/
    feature/universe, actual benchmark và remaining; subset PASS sang N203.

<a id="n203"></a>
## N203 Công bố reader wheel và tài liệu consumer

1. **Status và action:** PROPOSED publication có điều kiện, không bắt mọi nhánh
   phải PASS cùng lúc. Branch chưa PASS không được có accepted entry.
2. **Mục tiêu:** endpoint native và non-book đọc được accepted storage, giữ
   calling style cũ, public index giới hạn RAM và docs cho hai Linux user.
3. **Scope và non-goals:** chỉ bốn dataset `okx_nonbook_history_v1`,
   `okx_ohlcv_1m_v1`, `okx_futures_metrics_5m_v1`, `okx_daily_universe_v1`.
   Không thay default discovery Binance, không cài vào venv/kernel user.
4. **Inputs:** actual N201/N202 PASS theo nhánh, exact candidate/schema/source/
   audit/index pins, current accepted manifest chain và local build backend pin.
5. **Guide:** [non-book contract](docs/OKX_NONBOOK_CONSUMER_CONTRACT_V1.md),
   [venue contract](OKX_VENUE_CONSUMER_CONTRACT_20261113.md),
   [snapshot release pattern](OKX_H10R_NATIVE_RELEASE_20261111.md).
6. **Deliverables và reuse:** code-only offline wheel có version mới chưa dùng,
   existing compatibility exports/snapshot_catalog/CAS; public immutable index,
   retained descriptor, README/CONSUMER_ENDPOINTS và guides Bobby/Thanhvuong.
7. **Order:** freeze source → wheel → installed-wheel regression trong scratch
   → verified physical same-volume links/shadow → actual two-user probes →
   reviewed allowlist diff → CAS từng accepted branch → public smoke.
8. **Tests:** old endpoint parity, product isolation, native quote/base, Decimal
   và float-view contract, time bounds, materialization caps, owned chunks,
   cursor/snapshot/checksum/ACL; Bobby/Thanhvuong read và denied-write thật.
9. **Resources và write gate:** N203 §4; chỉ reader GID 996 read/traverse đúng
   published paths, không home/group-membership/private-state ACL change.
   Không payload copy nếu same-volume link đã chứng minh an toàn.
10. **Exit:** public smoke và cả hai user PASS qua wheel scratch, docs ghi rõ
    coverage thực và user dùng `/home/<user>/pool_alpha` của chính mình.
    Wheel được công bố **khác** wheel đã cài trong notebook đang mở.
11. **Risks và recovery:** §5; thiếu dependency của existing user environment
    phải báo rõ, không tự uv sync, downgrade thư viện hay cấp quyền state.
12. **Evidence và next:** wheel/source/manifest/index SHA, actual snippets,
    compatibility và ACL receipts; dataset đã release đủ điều kiện N204.

<a id="n204"></a>
## N204 Incremental có quota và giám sát

1. **Status và action:** PROPOSED commissioning và **ongoing scheduler authority**
   riêng; approval N2 bao gồm lịch chạy sau finite deadline với policy này.
2. **Mục tiêu:** tự cập nhật nguồn đã release, gap/revision/retention minh bạch;
   không gọi service enabled là toàn historical backlog đã được bù.
3. **Scope và non-goals:** accepted S1 mark/OHLCV/index/funding/borrow ETH;
   ETH RFQ/Nitro đã release; tám T1 archive groups, tối đa một source-day bucket
   cho cả tám nhóm mỗi UTCday; native 1m/metrics core5 và daily các IDs R2 đã
   accepted tại activation. Không thêm book, symbol hoặc dated contract mới.
4. **Inputs:** N203 relevant branch PASS, pinned L/QR references, immutable ID
   allowlist, settled pending/cursors/quarantine của pilot cũ, không old writer.
5. **Guide:** [operations handoff](OKX_S1_T1_ACCEPTANCE_READER_OPERATIONS_20261112.md#consumer-and-operations-handoff),
   [H10 continuation](OKX_H06_H10_CONTINUATION_20261112.md),
   [venue V05](OKX_OHLCV_METRICS_UNIVERSE_V1_20261113.md#v05).
6. **Deliverables và reuse:** reuse history_operations, capture_cycle, quota/
   growth ledgers, snapshot_catalog và Discord adapter; frozen named controls,
   three bounded services/timers, reports và heartbeat trong runtime HMD.
7. **Order:** tests → drain pending offline → first REST canary → một BETH-trade
   archive canary → acceptance → backlog/rate simulation → bật đúng timers nếu
   fit daily caps → quan sát successful cycles/alert/readonly smoke. Pause timer
   admissions của chính N2 trong N205 nếu có tranh heavy lock; giữ backlog.
8. **Tests:** fsync/cursor crash, strictly older RFQ overlap, revision quarantine,
   429/backoff, empty không EOF, sourceUTC+8/bookUTC, closed-minute lag, UTCday
   rollover/reservations, outage/cap/growth/pin/ACL refusal và monitor alert.
9. **Resources và write gate:** commissioning N204 §4; ongoing shared daily cap
   **3.000 GET/1 GiB response/8.000 CPU-s/4h active wall/64 GiB read/4 GiB
   output**, temp peak 4 GiB. REST/venue worker 1 CPU/1 GiB, archive 2 CPU/2 GiB;
   one heavy HMD, noSwap/128PIDs/restart=no. Cả ba service chung một ledger và
   spacing ≥1,01s, không mỗi service một quota. REST 15 phút, venue 30 phút
   (giữ native 5m metrics, không downsample), archive 03:00 UTC; broad daily
   catchup tối đa một lần/UTCday. Routine cycle wall REST/venue≤15 phút,
   archive≤1h, vẫn bị daily cap giới hạn. Quota hết thì pending, không bỏ cursor.
10. **Exit:** real accepted first cycles, source/consumer/alert/resource checks
    PASS và exact enabled/stopped state. Backlog từ boundary cũ tới hiện tại
    vẫn ghi remaining và oldest-first; không jump cursor tới now.
11. **Risks và recovery:** tổng new-growth **32 GiB** từ commissioning baseline,
    không reset theo ngày, gồm raw/partials/logs/retained revisions. Hết growth
    hoặc có unresolved quality/source lỗi thì pause dataset, không auto xóa hay
    đổi source. Sau finite deadline chỉ timer đã commissioned PASS mới tiếp tục;
    không nhận N205/backfill grant mới từ UTC rollover. Ongoing timers ngừng
    forward work khi hard guard lỗi; không tự restart failed worker.
12. **Evidence và next:** per-cycle/UTCday/growth counters, pending windows,
    feature lag/gaps/revisions và sanitized Discord receipts. Chỉ được CAS
    accepted revisions của bốn dataset N203 cùng `okx_core_history_v1`,
    `okx_rfq_public_executions_v1`, `okx_nitro_market_history_v1`; giữ retained
    snapshots. Không claim historical firm RFQ quotes/Nitro book từ executions.

Cho phép cài đúng sáu file service/timer mới dưới `/etc/systemd/system/`:
`primus-hmd-okx-n2-eth-rest`, `primus-hmd-okx-n2-eth-archive`,
`primus-hmd-okx-n2-venue`, mỗi tên có `.service` và `.timer`. Controls chỉ dưới
`/etc/primus-hmd-volume/okx-night-n2-v1/`; persistent policy đính kèm approval,
source hash, ledger path và canary hashes. Không sửa existing/global unit.
Phải kiểm không có updater cũ trùng scope trước activation, không bật hai bộ.
Các child cgroup runtime nằm trong unchanged `primus-build.slice`; controllers
và worker cùng bị tính, admissions không vượt quota hoặc bỏ qua heavy lock.

Commissioning chịu cả finite cap và first-day cap. Trong global window ≤14h
chạm tối đa hai UTCday; upper bound bảo thủ finite + daily CPU là **46.840 CPU-s**,
GET **7.260**, không phải khoản cộng cho phép cùng một chi phí được tiêu hai lần.
Ongoing daily/growth policy có hiệu lực sau N2 chỉ nếu actual commissioning PASS.

<a id="n205"></a>
## N205 Pilot backfill sáu nhóm ETH cho một ngày năm 2025

1. **Status và action:** PROPOSED finite private pilot, không full-year fetch.
2. **Mục tiêu:** có tỷ lệ raw/Parquet/query/CPU thật để chọn batch tiếp, giữ
   đường checkpoint/backfill ghép nối mà không nhân lake hoặc tải vào RAM hết.
3. **Scope và non-goals:** catalogue 01–07/01/2025, 42 file; chỉ fetch/convert
   **01/01/2025, sáu file**: BETH-ETH, ETH-USDT, hai ETH swap, ETH-USD delivery
   chain và option chain. Không fetch sáu ngày còn lại, BTC hoặc trước 2025.
4. **Inputs:** N201–N204 declared-scope PASS, six-group catalogue/source profiles,
   pinned past-only QR reference cho ngày pilot, fresh capacity/health/locks.
5. **Guide:** [six-group capacity tool](tools/liquidity_pilot/okx_capacity_six_groups.py),
   [H09 continuation](OKX_H06_H10_CONTINUATION_20261112.md),
   [unified guide](QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI%281%29.md)
   §§22/26/28.13/44 và [N05 design](OKX_OVERNIGHT_AUTONOMY_PACKET_20261113.md#n05).
6. **Deliverables và reuse:** H02 transport, H03 numeric, H04 bounded reader,
   qualified native profiles; raw receipts, private Parquet/index/quality,
   six-group disk/query table và next finite batch proposal.
7. **Order:** stat đủ sáu nhóm → catalogue proof → measured fit → streaming từng
   file, không full CSV extract → exact numeric/replay/bootstrap/gap audit →
   bounded query benchmark → cleanup scratch đủ gate. Không xóa raw.
8. **Tests:** quantity units, cadence, levels, snapshots/updates, expiry/IDs,
   checksum/cursor; ATM ±20% theo completed index minute và held-leg coverage,
   benchmark ≤65.536 messages, không đọc future index hay giảm update cadence.
9. **Resources và write gate:** N205 §4, ≤60 GET tổng/8 GiB response/64 GiB
   reads+decoded; raw≤8 GiB, Parquet+temp cùng bucket≤16 GiB, toàn output≤24 GiB.
   Native full-chain canonical lưu một bản; không durable ATM lake thứ hai.
10. **Exit:** sáu file acceptance PASS, source-native earliest replay coverage,
    measured CPU/RSS/read/temp/disk và compression ratio thật. Source unavailable
    phải báo unavailable, không dùng ngày khác hoặc mẫu nhẹ hơn thành PASS.
11. **Risks và recovery:** thiếu bootstrap thì bắt đầu tại full snapshot đầu
    tiên thật, không fetch Dec2024. Không lấy current factor áp cho quá khứ;
    thiếu historical proof phải block capability liên quan. §5 áp dụng.
12. **Evidence và next:** physical inode-aware raw/Parquet/ledger/temp growth,
    query/page latency, 7/30-day/full-year sensitivity; chỉ đề xuất batch sau,
    không tự tải năm 2025 từ kết quả pilot một ngày.

## 6 Ghi nhận tiến độ commit và kết thúc

Repo: `/srv/primus/src/historical-market-data`, shortcut hiện hữu. Runtime mới
chỉ dưới `/srv/primus/historical-market-data/state/okx_historical/phase_n2_overnight/20261114-N2-v1`
và release/storage HMD theo accepted publication. Source/controller/fixtures
mới có thể đặt dưới `tools/okx_overnight/` và `tests/okx_overnight/`; reuse module
hiện hữu, không dựng framework/lake thứ hai. Các launcher N2 là deliverable
sau approval, không đưa một lệnh chưa implement để Bobby chạy ngay.

Trước khi activation/transition phải ghi exact argv/CID/cgroup/limits/source/
input/approval/deadline/remaining caps. Matching tests, fixture import origins,
frozen source sạch theo commit và no-ambient-wheel fallback là gate bắt buộc.
Không hotpatch source của worker active. No-network tại offline stages phải
được kiểm ở cấu hình thực, không chỉ ghi trong docs.

Focused local commits cho từng nhóm implementation/tests/docs đã kiểm chứng,
review exact staged allowlist; không gom dirty backlog, không commit runtime
hoặc secret. Việc chuyển HEAD không đổi frozen source của C/N2. **Không
push/merge/reset/checkout, build/pull/prune Docker image, cài venv/kernel, đổi
account/group membership, xử lý project khác hoặc tự nâng bất kỳ cap nào.**

Heartbeat và progress JSON trong runtime, cập nhật tối đa mỗi 15 phút và khi
chuyển stage/guard-stop; sanitized status link qua project shortcut. Báo cáo
cuối gồm bảng nguồn/endpoint/coverage/gap/quality, actual tests và two-user
smoke, commits/wheel/manifest hashes, resources, physical disk delta/cleanup,
timer state và remaining. Không gọi background started, hết giờ hay fixtures
PASS là goal complete. Chỉ complete declared N2 khi đủ năm exit criteria;
nhánh bị block giữ checkpoint và báo trạng thái, không mất dữ liệu đã tải.

## 7 Câu duyệt một lần

> **Duyệt toàn bộ gói N2 trong OKX_NIGHT_N2_APPROVAL_PACKET_20261114.md và bắt
> đầu goal. Tự thực hiện N201–N205, tiếp quản C không chạy trùng, tự sửa/retry
> và chuyển phase trong allowlist, quota và deadline của gói; bao gồm ngoại lệ
> fixture hữu hạn, publication có gate và H10 timers/daily-growth policy.
> Ngoài phạm vi hoặc hard stop thì dừng phần tương ứng, giữ data và báo cáo.**

Ở thời điểm soạn: chỉ đọc metadata/source/docs và soạn proposal. C vẫn chạy
theo approval cũ; chưa tạo N2 runtime, goal, worker, GET, publication hay timer.
