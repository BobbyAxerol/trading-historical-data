# A1-COMPLETE → RELEASE — ngân sách toàn pipeline còn lại

Ngày lập: 15/11/2026. **OWNER_APPROVED_COMPLETE_PACKET — 15/11/2026.**
Bobby đã duyệt toàn bộ A1-COMPLETE → RELEASE và tự chuyển bước khi gate PASS.
Clock cố định bắt đầu prep: **08:06:09 UTC 15/11/2026**; deadline thực tế
**08:06:09 UTC 17/11/2026 (15:06:09 giờ Việt Nam)**. Không đặt lại tại admission.
Các chữ “đề xuất/chưa duyệt” bên dưới được giữ làm lịch sử thẻ gốc đã duyệt;
trạng thái thực thi mới nằm ở [execution record](OKX_A1_COMPLETE_EXECUTION_20261115.md).

## 1. Kết luận để Bobby quyết định một lần

Gói này tính từ chuẩn bị đến công bố **một dataset non-book S1/T1**, không
chỉ normalization. Bao gồm checkpoint/source proof, toàn bộ reconciliation,
sort, Parquet write/readback, benchmark, reader, quyền hai user và manifest CAS.
Giữ **2 CPU/4 GiB**, không thêm image, tải lại dữ liệu hoặc tăng RAM host.

| Tài nguyên | Dự toán có margin và dự phòng | Trần mới đề xuất, bao gồm mọi bước |
| --- | ---: | ---: |
| CPU cộng dồn | 129.010 CPU-giây | **140.000 CPU-giây** |
| Thời gian toàn gói | 44,13 giờ | **48 giờ** kể cả prep/chờ slot |
| Tổng read + decode, không phải disk lưu | 1,772 TiB | **2 TiB** |
| Temp/scratch của gói | 112,31 GiB | **128 GiB** |
| Toàn bộ output của gói | 18,57 GiB | **24 GiB** |

Đây là **estimate**, không phải kết quả full acceptance hoặc cam kết ETA.
Mô hình giữ margin 2×, thêm dự phòng spill, sửa lỗi kỹ thuật hữu hạn và 6 giờ
chờ slot. Dung lượng DB/sort ở mật độ toàn kỳ chưa được đo trực tiếp.
Nếu gate thực tế không fit thì dừng giữ checkpoint, không tự nới trần.

Đề xuất deadline tuyệt đối mới: **00:30:40 ngày 18/11/2026 giờ Việt Nam**
(17:30:40 UTC ngày 17/11). Thời hạn thực tế là thời điểm sớm hơn giữa
deadline này và **48 giờ từ lần chuẩn bị đầu tiên sau approval**. Muốn có
đủ cửa sổ 48 giờ thì bắt đầu prep chậm nhất 00:30:40 VN ngày 16/11.
Không đặt lại clock tại lúc worker lấy được slot. Đây là thay đổi cần duyệt
rõ, không mặc nhiên kế thừa deadline cũ 00:30:40 VN ngày 16/11.

## 2. Phạm vi dữ liệu và đường tái sử dụng

- T1: **248 file / 54.187 Parquet parts / 144.853.961 source rows** đã có.
  S1: sáu projection, mỗi projection 43.201 rows; tổng source population
  dùng để tính là **145.113.167 rows**. Đây là source rows, không phải số
  canonical rows sau dedupe. Không fetch hoặc convert CSV/archive lại.
- Sample đã đo M3-r1: đúng tám whole parts / 77.089 rows, so sánh mọi field
  canonical và staging với implementation gốc. [Kết quả M3-r1](OKX_A1_M3_R1_RESULT_20261115.md).
- Đường kế hoạch dùng checkpoint **27.876.073 rows** có proof thực, DB+WAL
  **5.782.431.758 bytes**, không suy diễn checkpoint từ kích thước DB.
  Trước reuse vẫn hash/copy riêng, WAL replay trên bản riêng, kiểm schema,
  so sánh từng source row/ordinal/digest và tái xác nhận toàn bộ prefix.
- Checkpoint lớn hơn của DR3, DB **29.247.156.224 bytes**, được giữ nguyên.
  Chưa requalify nên không dùng số file/count/FD/size để tuyên bố proof mới.
  Không xoá, sửa hoặc mở ghi original DB nào. Chọn prefix cũ là đường đã có
  bằng chứng để dự toán; không có nghĩa dữ liệu capture bị mất/tải lại.
- Không trừ CPU normalization của prefix; mô hình còn tính append cho toàn
  bộ population, dù runtime có thể skip phần insert đã chứng minh khớp.

## 3. Phương pháp và chi phí từng chặng

Nguồn tính là inventory và receipt M3-r1 đã pin, không dùng mức speedup 28%
đồng đều cho mọi nhóm. Với từng nhóm: chi phí sample/rows × đúng source rows
nhóm đó × **2**. Bảy stage exclusive được cộng đủ; phần timer còn dư của
wrapper cũng được tính. Không chia wall cho hai CPU.

Riêng global sort thêm hệ số mật độ `log2(total_rows)/log2(sample_rows)`
trước margin 2×. Đây là giả định mô hình cho tăng trưởng sort, **không phải
benchmark full-density** hay bằng chứng rằng spill chắc chắn fit 4 GiB RAM.

| Stage | CPU-giây | Wall-giây | Căn cứ |
| --- | ---: | ---: | --- |
| Input verification của pipeline | 1.506 | 1.410 | Tám sample, scale theo nhóm, 2× |
| Exact normalization, kể cả prefix | 56.962 | 58.151 | Tám sample, scale theo nhóm, 2× |
| Prefix wrapper trong pipeline | 25 | 27 | Sample wrapper; KHÔNG thay proof thật bên dưới |
| Append staging, không lấy prefix savings | 7.976 | 7.721 | Tám sample, scale theo nhóm, 2× |
| Reconciliation/revision/unit checks | 540 | 419 | Tám sample, scale theo nhóm, 2× |
| Global sort | 8.491 | 6.363 | Sample × density factor × 2 |
| Canonical Parquet write + readback | 12.924 | 15.283 | Tám sample, scale theo nhóm, 2× |
| Wrapper overhead chưa gán stage | 1.754 | 2.371 | Tổng timer trừ exclusive stages, 2× |
| Raw/ledger/hash/overlap/lifecycle/S1 audit | 1.063 | 1.488 | 2× TOÀN lượt DR2 đã đo |
| Hash/copy/checkpoint proof reserve | 18.837 | 19.603 | 2× TOÀN lượt DR1 đã đo |
| Revalidation sáu S1 projections | 332 | 432 | Worst measured per-row rate, 2× |
| Prep + matching fixtures | 1.200 | 1.800 | Reserve, gồm source/config/tests |
| Controller/watchdog/settlement | 2.400 | 600 | Reserve CPU cộng riêng; phần giám sát chạy chồng worker |
| Full-density spill uncertainty | 6.000 | 7.200 | Reserve chính sách, chưa phải measurement |
| Sáu query benchmark full-density | 1.200 | 1.800 | Reserve benchmark, không mượn sample PASS |
| Hash/reader/hai user/manifest CAS | 3.600 | 5.400 | Bao gồm publication P1-sized reserve |
| Sửa fixture/publication hữu hạn | 4.200 | 7.200 | Không bao gồm retry full worker |
| Chờ slot/điều phối | 0 | 21.600 | 6 giờ wall; không bypass slot |
| **Tổng chưa làm tròn** | **129.010,004** | **158.869,180 = 44,13 giờ** | Không phải actual đã tiêu |

Hai dòng reserve DR2/DR1 cố ý lấy **toàn worker cũ**, không gọi nhầm là
exclusive source-proof hoặc exclusive clone cost. DR2 đã chạy 531,549431
CPU-giây/744,008612 wall-giây; DR1 9.418,637680 CPU-giây/9.801,632585 wall-giây.
Chúng chứa cả công việc đã có ở dòng khác nên dự toán **bảo thủ có overlap**,
không phải tổng measurement độc lập. Không nhân 2 lần nữa các reserve cố định.

## 4. Read, temp và output: ba loại khác nhau

### Read/decode cộng dồn

| Thành phần | GiB xấp xỉ |
| --- | ---: |
| Pipeline hash/decode/reconciliation/readback | 411,37 |
| Source-proof reserve theo DR2 | 419,45 |
| Prefix reserve theo DR1 | 470,54 |
| Ba lượt đọc DB/WAL clone đã chứng minh | 16,16 |
| Benchmark | 32 |
| Publication | 192 |
| Controller/import/metadata | 16 |
| Spill read uncertainty | 64 |
| Technical correction reserve | 193 |
| **Tổng** | **1.814,52 GiB**, dưới **2.048 GiB** |

Không nhân kích thước whole-file hash theo số rows: giữ riêng `3×source
Parquet bytes + 2×receipt bytes`, chỉ scale phần residual của sample theo rows.
Read reserve cũ có overlap vẫn tính đủ. **2 TiB read không chiếm thêm 2 TiB
disk**: cùng file có thể được đọc/giải mã nhiều lượt khi kiểm chứng và sort.

### Disk

Mô hình nominal canonical payload T1 khoảng **9,1537 GB** (8,53 GiB), chưa
margin/S1/metadata; đây không phải kích thước đã materialize của full release.
Mô hình durable DB khoảng **35,39 GB**. Không scale tiny sample WAL peak
thành peak sort toàn kỳ. Temp tính `2×modeled DB + 32 GiB spill + 1 GiB
headroom`, cộng clone DB/WAL đã chứng minh và 8 GiB scratch dự phòng.
Output tính `2×(nominal payload + worst-case S1) + 1.280 MiB` metadata/package.

Đo host lúc **14:40:20 VN ngày 15/11/2026**, đường vật lý trên volume:

- Volume available: **1.116.473.856.000 bytes**, khoảng **1.039,8 GiB**.
- Root/vda1 available: **206.700.691.456 bytes**, khoảng **192,5 GiB**.
- Trần disk mới đồng thời tối đa: **128 + 24 = 152 GiB**. Không cộng read cap
  vào dung lượng lưu. Sau khi reserve thêm 305 GiB volume, còn khoảng 582,8
  GiB headroom theo phép tính tại thời điểm đo; root giữ floor 105 GiB.
- Floor volume 305 GiB, root 105 GiB và 100.000 inodes/mount/boot/monitor vẫn
  giữ. Phải đo lại lúc admission và trong runtime vì host có job khác.
- Reuse shard bằng hardlink cùng physical mount sau khi hash/ACL hợp lệ;
  không tạo một bản canonical payload thứ hai cho publication.
- Không xoá raw/checkpoint/evidence để làm đẹp disk report. Không có market
  payload mới trong round lập đề xuất này, chỉ source/tests/docs nhỏ.

## 5. Giữ đủ chi phí cũ, sửa trần tổng một cách minh bạch

[A1-FINAL cũ](OKX_A1_FINAL_PREFLIGHT_RESULT_20261115.md) dừng ở metadata
preflight, **0/3 starts**, không phải đã tiêu 30.000 CPU. Giữ full conservative
prep debit 600 CPU/128 MiB read/8 MiB output của lượt đó và mọi debit cũ.

| Khoản trước round kế hoạch này | Debit giữ nguyên |
| --- | ---: |
| CPU | 77.644,365589 CPU-giây |
| New-read lineage | 80.146.184.804 bytes |
| Temp | 57.573.617.664 bytes |
| Output | 1.112.109.056 bytes |
| Older-read lower bound riêng | 703.834.662.837 bytes **+ UNKNOWN_RETAINED** |

Gói mới **không fit** các trần tổng cũ; cần duyệt rõ các amendment sau:

| Aggregate | Cũ | Đề xuất mới | Debit cũ + TOÀN allowance mới |
| --- | ---: | ---: | ---: |
| CPU | 110.000 CPU-giây | **220.000 CPU-giây** | 217.644,365589 |
| Temp | 128 GiB | **192 GiB** | 181,62 GiB |
| Output | 24 GiB | **28 GiB** | 25,04 GiB |

**2 TiB là new-read envelope riêng**; không tuyên bố cả lịch sử chỉ đọc 2
TiB, không trừ/ghi đè 80.146.184.804 bytes hay older known/UNKNOWN. Mỗi receipt
phải giữ đủ lineage này. Không vay quota V06/N hoặc hoàn lại debit M3/M3-r1.

Trong 1.200 CPU prep reserve của gói mới đã dành **600 CPU/128 MiB read/8 MiB
output** cho round source/test/lập kế hoạch này; đó là conservative debit,
không tuyên bố đã quan sát dùng 600 CPU. Nếu gói chưa được duyệt, vẫn carry
khoản prep đó sang successor; không reset hoặc charge thêm lần thứ hai.

## 6. Thẻ thực thi đủ 12 trường — CHƯA DUYỆT

1. **Authority/status:** `A1-COMPLETE → RELEASE`, successor mới, hiện chỉ là
   đề xuất. Owner duyệt toàn thẻ là cho phép tự chuyển các bước có gate bên
   trong, không xin lại từng bước nhỏ. Không dùng approval FINAL cũ để chạy.
2. **Objective:** hoàn tất acceptance toàn S1/T1, benchmark và công bố đúng
   `okx_nonbook_history_v1` nếu mọi gate PASS; không gọi toàn H06–H10 xong.
3. **Scope/non-goals:** chỉ dữ liệu retained ở mục 2. Không GET/archive/book
   mới, build/pull image, cài wheel/venv/kernel, updater/timer, xoá raw/data,
   đổi business code project khác, push/merge hoặc mở rộng V06/universe.
4. **Inputs:** tám pinned JSON trong estimator; exact source inventory,
   genuine old prefix, actual successful M3-r1, actual failed FINAL và toàn
   old costs. Manifest hiện pin
   `754bb1421bd7b48b7f0c3a67a688ad4db94cba66fd06659f6296485108cf7284`.
   Manifest thay đổi ngoài gói thì dừng trước CAS, không tự repin.
5. **Guide/reuse:** H06/H07 acceptance và H10 release theo
   [implementation plan](implementation_plan.md), unified guide
   [§23.6–23.7 và các H06/H07/H10 links](QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md).
   Reuse prepared exact checker, batched transaction/Arrow finalizer,
   VerifiedPrefix, streaming index, existing hash/link/ACL/CAS implementation.
6. **Artifacts/source:** source chức năng và config phải commit/pin riêng
   trước activation, root mới immutable dưới `phase_h06_acceptance`, không
   ghi đè generation/ZIP/receipt cũ. Explicit successor context cho publisher;
   không đổi nhãn DR3 đã FAIL thành PASS. Source fixes chỉ ở private successor.
7. **Sequence:** chuẩn bị source/context → fresh matching fixture → metadata
   fit/profile/mount/leases → private hashed clone/exact prefix proof → full
   A1 → actual worker+controller terminal sạch → full benchmark → reader/user
   gates → one-dataset CAS → post-CAS smoke/report. Mọi bước dùng chung quota;
   không reset clock khi chờ hoặc khi chuyển bước. Stage sau không chạy nếu
   stage trước FAIL. Không có retry full A1.
8. **Testing/quality:** đủ schema/Decimal precision/units/source provenance,
   ledger/hash/overlap/lifecycle/coverage/gap/duplicate/revision/order;
   reconciliation xuyên tất cả parts. Matching native fixture zero skips;
   sáu bounded query dense/sparse × 5m/1h/24h, chunk/cursor exact parity,
   actual elapsed/CPU/RSS/IO/temp, cache state nói rõ. Shadow và post-CAS
   đọc bằng quyền thật Bobby/Thanhvuong, storage/venv không writable cho reader.
9. **Quota/deadline/profile:** toàn bộ trần mục 1 và amendment mục 5;
   worker 2 CPU/4 GiB/noSwap/128 PIDs, network none, read-only root,
   cap-drop ALL/NNP. Publication child tối đa 1 CPU/2 GiB; controller tối đa
   0,25 CPU/256 MiB, đều trong shared envelope 3 CPU/8 GiB và cùng tổng debit.
   Normal Bobby `primus-build` slot, không bypass busy/refusal, không đụng
   phiên khác. Tối đa **5 container starts**: fixture + full A1 + publication,
   thêm tối đa **2 corrective starts chia chung chỉ fixture/publication**.
   Tối đa **8 finite native user probes** gồm 4 shadow/post-CAS cơ bản và
   tối đa 4 corrective; mọi probe cũng nằm trong cùng quota/envelope.
10. **Exit/publication:** full A1+benchmark PASS, exit 0/noOOM/restart 0,
    exact committed source/config/image/profile, original inputs nguyên vẹn,
    public immutable index/descriptor/hash và code-only reader audit PASS;
    hai user smoke PASS rồi CAS đúng một dataset, không sửa dataset khác.
    Mọi qualification hash phải được xác nhận lại từ dữ liệu/receipt thực.
11. **Stop/correction/accounting:** correction tự động hữu hạn chỉ cho lỗi
    fixture/bootstrap/path/report plumbing sau khi lượt trước terminal, giữ
    evidence/debit và cùng tổng quota/deadline. Không retry full worker,
    không tự bỏ qua precision/source/revision/hash/profile/manifest/authority
    failure, không tự rollback sau CAS. Quá cap, thiếu window, OOM, source
    proof mismatch hoặc acceptance FAIL thì giữ dữ liệu/checkpoint và báo
    nguyên nhân; không tự nới tài nguyên hoặc phân ra approval nhỏ để chạy.
12. **Handoff:** báo cáo actual cả pipeline, manifest/index/reader/commit pins,
    coverage/quality/cost/peak disk và consumer examples. Non-book PASS không
    tự chứng nhận V06 expanded history, 70 daily quarantine, H07 causal ATM/
    held-leg đầy đủ, H10 incremental hay H09A nhiều năm; các phạm vi đó giữ
    nguyên gate riêng, không nằm trong con số 140.000 CPU/48 giờ này.

## 7. Những phần source phải chốt bên trong prep, không giả vờ đã sẵn sàng

Existing DR3 publication handoff pin chính DR3/container/startup receipt cũ;
không thể cấp receipt successor vào rồi gọi đó là DR3 thành công. Cần adapter
explicit context + matching regression, giữ predicates receipt/profile/hash
và CAS gốc. Chi phí đã ở prep/correction, không phải thêm lượt full capture.

Reader public rc12 và source H07 đã sửa ở local không còn code-identical.
Vì vậy không dùng lại assertion cũ “25 reader modules hiện tại đều khớp”.
Đường gói này là **freeze/audit đúng artifact reader đang public** cho contract
non-book, pin đầy đủ byte/codecs và kiểm query bằng hai user; không tự đưa H07
source mới vào wheel hoặc công bố causal ATM fix trong gói non-book. Phải có
explicit frozen-reader/source binding trong successor publisher. Nếu binding
và matching tests không chứng minh được thì STOP, không bỏ reader gate hoặc
cài lại môi trường hai user. Native/image consumer codecs khác nhau vẫn phải
audit đúng contract như P1 gốc, không giả định versions giống nhau.

Sáu S1 projection cũ chỉ được reuse sau khi audit pin/schema/coverage; không
được reuse PASS cũ để bỏ kiểm nguồn/reconciliation của T1 mới. Đường reuse
checkpoint/reader/source ở trên không hạ precision hoặc mở rộng authority.

## 8. Bằng chứng và kiểm chứng của round lập kế hoạch

Estimator: [a1_completion_cost.py](tools/okx_overnight/a1_completion_cost.py),
source/tests đã commit riêng: `435a355`.
Đọc đúng **8 JSON / 438.966 bytes**, SHA256-pin từ immutable runtime roots;
**0 market payload bytes / 0 runtime writes / 0 native engines imported**.
Tái lập chỉ bằng lệnh read-only:

```bash
cd /srv/primus/src/historical-market-data
python3 -B -m tools.okx_overnight.a1_completion_cost --report
```

`planning_envelope_fits: true` chỉ so sánh dự toán/caps trong đề xuất;
`worker_start_authorized: false`, `consumer_released: false`,
`current_larger_db_requalified: false`, `full_density_sort_measured: false`.
Lệnh này không tạo registration, controller, database hay publication.

Ba module tiny stdlib tests: `test_okx_a1_completion_cost`,
`test_okx_a1_final_gate`, `test_okx_a1_wall_fit`: **30 PASS / 0 skip**,
0,101 giây; một affinity CPU, AS 512 MiB, CPU soft/hard 25/30 giây,
alarm 60 giây, import guard từ chối Arrow/DuckDB/pandas/numpy. Đây không phải
native/full acceptance. Thử shell alias `python` đầu tiên không tồn tại,
dừng trước mọi test; chạy lại đúng interpreter `python3`, không cài Python.

Negative cases: thiếu/nonfinite/overlap stage timer, prefix chưa có proof,
fake 29 GiB clone, original mở ghi, mất old debit/aggregate non-fit, lịch sử
cost tăng và phân biệt read với disk. Original all-field/sample predicates
được gọi lại qua validator hiện có, không dựng số đo synthetic làm evidence.

Mốc kiểm host 14:40:20 VN: không có OKX container đang chạy hay
`primus-hmd-okx*` service running. Manifest pin ở mục 6 không đổi. Stat của
old proven DB/WAL và bảy semantic source module hashes khớp evidence cũ;
**stat match không phải fresh payload hash hoặc prefix requalification**.
Mọi tám evidence SHA256 đầy đủ nằm trong `PINS` của estimator và output report.

Không start worker, GET, build image, mở DB/market payload, đổi manifest,
sửa môi trường/timer, xoá dữ liệu hoặc push/merge trong round này.
