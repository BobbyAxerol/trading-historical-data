# F4 SOURCE-GAP RECOVERY — bổ sung clock và pin đọc, 21/11/2026

**PROPOSED — chờ Bobby duyệt bản bổ sung này; chưa kích hoạt recovery.**

Card gốc: [F4 SOURCE-GAP RECOVERY](OKX_F4_SOURCE_GAP_RECOVERY_PROPOSAL_20261120.md),
commit `f3c2abf`, SHA-256
`60cd3d0d6bed45044aa28f7d696e296ca89cf89190bc4d57152a84f10fa5d227`.
Bobby đã duyệt card gốc bằng câu **“Duyệt toàn bộ F4 SOURCE-GAP RECOVERY
đúng card”**. Sau đó Bobby yêu cầu sửa và xin duyệt lại trước khi chạy.
Giữ nguyên bytes card gốc, toàn bộ checkpoint, evidence và chi phí đã ghi.

## 1. Hai thay đổi cần duyệt

### A. Gia hạn đúng clock PREP, không khởi tính lại

| Clock | Card gốc | Bản bổ sung đề xuất |
| --- | --- | --- |
| PREP/probe/qualification hard end |21/11/2026 **10:00 VN**, epoch `1795230000`|21/11/2026 **18:00 VN**, epoch `1795258800`|
| Pipeline hard end |22/11/2026 **14:00 VN**, epoch `1795330800`|**Giữ nguyên**|
| Whole-F hard end |22/11/2026 **16:50:38 VN** /09:50:38 UTC|**Giữ nguyên**|

VN là Asia/Ho_Chi_Minh (UTC+07:00). PREP mới tương ứng21/11/2026 11:00 UTC;
pipeline vẫn22/11/2026 07:00 UTC. Đây là giờ kết thúc cố định, không phải
“tám giờ từ lúc chạy”. Chờ slot, sửa source, probe, qualification và FIT đều
phải nằm trong hạn này; không tự gia hạn nếu Bobby duyệt sau hạn mới.

Hạn PREP gốc đã qua khi kiểm tra đầu tiên10:11:29 VN21/11. Vì vậy card gốc
chưa được kích hoạt; không dùng approval đó để chạy quá hạn hoặc backdate.

### B. Chấp thuận đúng một bước chuyển pin đọc manifest

- Pin cũ: `bed43ab1eec7f7297093e529ba833823f86946a0f702cdb7141f745b382add5e`.
- Pin mới: `f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad`.
- Manifest vật lý:
  `/mnt/primus_market_data_01/primus/historical-market-data/storage/_primus_metadata/release_manifest.json`.
- Bản cũ được giữ tại
  `state/okx_historical/phase_f_finish/20261115-F-v1/f4-pin-contract-final-20261120-v1/read-manifest.json`.

Đối chiếu toàn JSON bằng helper hiện có `f4full_manifest.compare`, không
chỉ so sáu entry OKX. Hai manifest có cùng19 dataset đúng thứ tự; chỉ đổi:

| Đường dẫn | Giá trị cũ | Giá trị mới |
| --- | --- | --- |
| `updated_at` |`2026-11-20T01:12:19+00:00`|`2026-11-21T01:12:11+00:00`|
| `datasets[5].audit_sha256` của `binance_daily_matrix` |`88982a9e10819d6b01c5fc8618708215f95dd3def94b3dec4b87f166de9b82e6`|`aaa8964b226ed595643c6479d3153ccc3ba46fc020c15eb8b618049fdf542357`|

Audit thực `/srv/primus/historical-market-data/state/audits/binance_daily_matrix_phase_e.json`
có4393byte và SHA đúng giá trị mới. Sáu entry thuộc allowlist F4 giữ nguyên,
digest canonical của cả sáu vẫn
`c6330256630f59a97109d656e3d8ba8532b1335af9047c3fde7ea49a86d3c89c`.
Toàn bộ entry OKX còn lại cũng không đổi. Không suy diễn từ metadata này
rằng dữ liệu market đã được acceptance hay gap đã được sửa.

Đây chỉ là quyền dùng **đúng pin đọc mới nêu trên** trong authority/source
mới. Không sửa/rollback manifest chung, không thay pin của worker cũ, không
auto-follow latest hay cấp quyền repin lần sau. Before-activation phải đọc
lại đúng bytes, so hash/diff/audit và chứng minh clean checkpoint. Nếu có
thay đổi ngoài pin này thì STOP; chỉ pointer kế tiếp do chính transaction
đã PASS công bố mới được xử lý theo card gốc.

## 2. Các trường còn lại của card gốc không đổi

Cả12 trường§1–12 của card gốc tiếp tục áp dụng; chỉ clock PREP tại§7 và
baseline read pin tại§2 được thay như§1 ở trên. Không cấp một pool thứ hai.

- NEW tổng vẫn **24.000 CPU-s /512 GiB logical read+decode /16 GiB retained
  output /4 GiB scratch /3.200 GET /2 GiB response**. PREP vẫn7.000 CPU-s/
  128 GiB/2 GiB; probe vẫn64 GET/15phút/300 CPU-s và các cap riêng§4.
  Công lập card, đối soát và mọi prep lần này nằm trong cùng allocation;
  ghi nhận trước activation, không miễn phí planning hoặc cộng overhead ngoài.
- Giữ nguyên mọi trần cộng dồn đề xuất đã duyệt tại§9: finite186.000 CPU-s/
  3.009 GiB read; F4 stage112.000 CPU-s/1.920 GiB/82 GiB output;
  whole344.000 CPU-s/7.291.780.726.784 read byte. Không reset/refund debit cũ.
- Giữ cặp native54/55, tối đa một correction trước market56/57, matching
  starts, một CREATE-only và đúng một recovery market generation gồm
  canary +scheduled successor≥600s. Không thêm start/retry; stage7 vẫn FAILED.
- Giữ original finite/shared DB/binding, natural-day accounting, mọi cap
  ngày/profile, fixed2x, sáu pin/all14-term FIT, normal Bobby primus-build
  slot, mount/free-space/health/source/reader/user/CAS/Discord gates.
- Giữ policy bootstrap sáu giờ core5 đủ bốn feature, watermark fresh,
  accepted intervals/gap catalogue/quality và genuine overlap cycle sau.
  Không fake EOF/zero/continuous coverage hay tuyên bố lịch sử đã đầy đủ.
- Giữ endpoint/schema/precision/units và ba môi trường; không cài wheel/
  venv/kernel, build/pull image, xoá raw/evidence, push/merge, sửa dự án khác,
  phục hồi A1, mở F5/ETH2025 hoặc gỡ quarantine.

## 3. Kiểm lịch và admission trước khi chạy

Archive vẫn lịch thật **10:00 VN22/11** /03:00 UTC, Persistent=false. Không
gọi tay để giả observed scheduled cycle. Hạn PREP18:00 ngày21/11 còn16giờ
tới lịch đó và20giờ tới pipeline hard end; đây chỉ là calendar slack,
**không phải FIT/ETA bảo đảm**.

Trước market phải đo/price source mới và chứng minh đủ toàn pipeline,
day packing, latest-safe-install, observation và closeout trong mọi cap.
Giữ nguyên phân bổ read250 GiB ở commissioning UTC day sạch,104 GiB ở ngày
kế như§7 card gốc nếu dùng packing này; tính cả chi phí đã có trong ngày.
Không hạ uncertainty margin hoặc bỏ timer observation để làm số fit.
Không fit thì STOP có bằng chứng, không tự xin quota bằng cách chạy thử.

Baseline chỉ đọc21/11 khoảng10:16 VN: original finite/shared PENDING đều0;
runtime root recovery chưa tồn tại. Docker không có live container tên
`primus-hmd-okx-f4*`; hai unit stage7 cũ failed/MainPID0/restart0. Không
chạy helper closeout cũ lần nữa. Các kết quả này phải kiểm lại khi admission.

## 4. Duyệt một lần và tự chuyển bước

Đề nghị Bobby xác nhận: **“Duyệt F4 SOURCE-GAP RECOVERY CLOCK/PIN đúng bản
bổ sung”**.

Sau xác nhận, authenticate cả hai committed document/hash và original
quiescent ledgers; ghi authority mới giữ cả chuỗi approval, old costs và
đúng pin mới. Tự chuyển probe → source/qualification → full FIT → canary/
scheduled → reader/publication → timer commissioning → settlement khi
từng gate PASS, trong card gốc và hai sửa đổi này; không hỏi lại mỗi bước.
Failure vẫn STOP, giữ evidence/checkpoint, không tự reset hay market retry.

Hiện chỉ chuẩn bị/kiểm chứng/commit tài liệu bổ sung này: **không activation,
provider GET, container start, manifest write hay timer install** của recovery.
