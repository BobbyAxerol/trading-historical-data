# A1 — điều phối controller: thiết kế/kiểm chứng, không chạy lại worker

## 1. Quyền và kết quả hiện tại

Bobby duyệt riêng **thiết kế/kiểm chứng điều phối để giữ worker/checkpoint**,
không tăng tổng quota, không chạy lại A1. Phạm vi này không cấp container
start thứ ba, không cho đổi controller đang chạy hoặc sửa receipt cũ.

**Kết quả kiểm tra:** worker đã dừng trước lúc triển khai bất kỳ thay đổi nào.
Container exact `a2d2f3723e67dba4c8343dc2fcf80cce8b65c4d6b43df600a372fc512b2780c1`
chạy06:50:52–**08:57:01.778UTC14Nov2026**; actual exit137, OOM=false,
restart0. Controller completion lúc08:57:02 ghi
`FULL_A1_STOP_RETAINED_NO_RETRY`, nguyên nhân
`FULL_A1_CONTROLLER_RESERVED_CPU_READ_CLOCK`.

Không còn live worker để handoff. Không restart/retry, sửa registration,
nới cap, đổi manifest, fetch hoặc xoá dữ liệu trong lượt này. Không gọi A1
PASS, không gọi toàn N2 hoàn tất. Journal controller xác nhận exit1; truy vấn
Docker events40giây không trả event, vì vậy chưa có event độc lập để khẳng
định chính xác signal nào gây exit137. Source controller có nhánh
`docker stop --time10`; exit137 ở đây **không phải bằng chứng OOM**.

## 2. Nguyên nhân và chi phí có bằng chứng

Controller đọc **538.036.277B**, vượt quota riêng **536.870.912B/512MiB**
**1.165.365B**. CPU controller chỉ56,633722s/600s; không chạm trần CPU.
Quota riêng controller khác trần256GiB của toàn lineage. `within_caps:true`
trong completion cũ chỉ phản ánh phép kiểm tổng, không phải controller PASS.

Hai probe chỉ đọc, mỗi lệnh đúng một lần, đo delta `/proc/self/io` của cả
parent và child đã wait:

| Probe | Output byte | rchar delta | Wall |
| --- | ---: | ---: | ---: |
| Exact `docker inspect` CLI | 21.011 | 213.897 | 0,064s |
| Existing active-volume guard CLI | 350 | 1.427.622 | 0,118s |

Controller cũ khởi chạy inspect mỗi10s, guard mỗi30s. Extrapolation36h từ
hai mẫu này, cộng setup/finalization: **8.953.656.591B**, vượt512MiB.
Đây là phép fit từ mẫu, không phải8,95GB đã tiêu. Overhead Python/CLI và
các child của guard được tính, không chỉ350B stdout hay block read vật lý.

Completion gốc charge10843,050663CPU-s/223616157541readB. Audit bổ sung giữ
nguyên receipt gốc, không refund reservation: read **ít nhất223617322906B**
sau cộng overshoot. Last progress08:56:57 còn trước actual stop, nên chi phí
đuôi worker chưa settle; không dùng số này để cấp quyền resume hoặc hứa
chính xác phần quota còn lại. Prep/test/probe lượt hiện tại vẫn là chi phí
cần carry, không tự reset debit hoặc mượn V06.

## 3. Dữ liệu được giữ — chưa chứng nhận resume DB

- Giữ248 retained T1 candidates, sáu S1 projections và immutable source/
  activation/registration/fixture/progress/completion; không hash lại payload
  lớn hoặc chạy acceptance trong lượt thiết kế này.
- Source A1 frozen3020329, ZIP
  `f26d55e13679157c9c45184ecd7a7c04e143a40bb65904e0e2cfa570625fb16b`
  giữ nguyên; fixture trước full là108PASS/0skip.
- Stat-only: `bulk/a1/shadow/_scratch/reconciliation.duckdb`
  5.766.656.000B, WAL15.775.758B. Tổng generation theo completion:
  5.891.936.256B allocated. Không copy, mở DB bằng DuckDB, checkpoint,
  truncate WAL hoặc xoá bất kỳ file nào để “làm sạch”.
- Last stage `CROSS_FILE_EXACT_RECONCILIATION` bao gồm cả ingest trong
  `a1_pipeline.build`; tên stage không chứng minh đã ingest đủ145,11M rows.
  Chưa có final result, candidate accepted hay benchmark toàn kỳ.
- Pipeline chỉ `CHECKPOINT` sau toàn bộ input ingestion; chưa có journal
  nối từng part/row-group đã commit với source hash. File DB tồn tại không
  chứng minh prefix đủ/đúng. Phải kiểm read-only recovery với version/pins,
  ordinal, transaction/WAL và nguồn trước khi thiết kế skip prefix; hiện
  **không chấp nhận scratch là checkpoint hợp lệ**.

## 4. Thiết kế điều phối thay thế, không hotpatch

1. **Một nguồn quyền bất biến:** exact original CID/source/boot/policy/volume/
   manifest, cùng deadline1794763840 và mọi spent cost. Deadline còn thời gian
   hoặc CPU còn dư không tự cấp start mới. Chỉ classify actual running/exited;
   không suy liveness từ systemd active, PID có child hoặc progress còn chữ
   RUNNING. Worker đã chết luôn `STOPPED_WORKER_NOT_ADOPTABLE`.
2. **Tách lifecycle, health và budget:** exact launch+inspect+kernel verifier
   vẫn bắt buộc. Worker tự watchdog/leases như cũ, không bỏ guard để tiết kiệm.
   Controller resident không spawn Docker CLI mỗi poll. Full existing volume
   guard tại admission/finalization được giữ; light continuous guard phải có
   semantic-equivalence proof trên mount/ACL/device/identity/floors trước khi
   được phép thay polling hiện tại. Chưa implement/deploy phần equivalence này.
3. **Read-only transport hẹp:** chỉ GET `/containers/<exact64hex>/json` trên
   kết nối Unix đã mở/được attested; không tạo socket, DNS/TCP fallback, list,
   exec/start/stop hoặc Docker-wide endpoint. Production helper phải tách
   quyền và đóng allowlist; source prototype không phải quyền root helper
   dài hạn, không thêm Bobby vào docker group hay sửa ACL socket.
4. **Giới hạn trước khi đọc:** reserve74752B/call gồm64KiB body+8KiB header+
   1KiB framing. Bọc recv trước HTTP parser, kể cả chunk/trailer/header flood;
   lỗi không refund, đóng connection lỗi, không tự reconnect. Docker thực
   trả `Transfer-Encoding:chunked`, nên chỉ cap decoded body là chưa đủ.
5. **Không lách meter:** trên host này recv có thể không vào rchar. Charge
   explicit wire bytes bên cạnh startup/process-tree read; process/cgroup CPU,
   logical reads, all children và allocated output vẫn theo meter hiện có.
   Không quảng cáo rchar98B của raw socket probe là chỉ tốn98B.
6. **Fit trước admission:** `read_plan` tính đủ endpoint polls, worst-case
   per-call bytes và finalization. Candidate: inspect<=60s/74752B và light
   guard+meter<=10s/20KiB, setup4MiB/finalization32MiB =>464729088B/512MiB.
   Đây chỉ là **fit số học**;20KiB guard chưa có measured bound/equivalence,
   không phải authority giảm cadence hoặc runtime qualification. Nếu guard
   thực tế không fit, dừng để chốt thiết kế khác, không tăng cap ngầm.
7. **Checkpoint và stop:** một source revision về sau phải durable-bind mỗi
   committed input prefix với source hash/count/ordinal trong cùng transaction,
   fsync trước advance; cooperative cancel/interrupt DuckDB và final receipt
   trước deadline. Đây là yêu cầu thiết kế, không sửa pipeline frozen này.
   Không SIGSTOP, kill guard, cướp build slot hay gọi DB partial là accepted.

## 5. Thẻ thực hiện 12 trường — chỉ phần thiết kế đã được duyệt

1. **Status:** SOURCE/PROTOCOL_VERIFIED; NOT_DEPLOYED; stopped worker retained.
2. **Goal:** xác định lỗi controller và kiểm chứng cơ chế quan sát bounded.
3. **Scope:** A1 coordination/accounting/checkpoint safety; V06 chỉ quan sát.
4. **Prerequisites:** exact host receipts, immutable ZIP/manifest, stopped
   worker fact. Approval không thay original max2starts/0retry.
5. **Guide/reuse:** [full-A1 packet](OKX_A1_FULL_EXECUTION_PACKET_20261114.md),
   existing profile verifier, meter/watchdog/leases, shared build rules.
6. **Artifacts:** additive `a1_supervision.py`, stdlib tests, enhanced bounded
   status checker và guide này; không runtime activation hay replacement unit.
7. **Order:** exact status → bounded probes/stat → pure design/protocol fixture
   → one exact-ID read-only prototype query → report/commit; không A1 run.
8. **Tests:** overshoot/non-refund, exact-ID/no mutation, deadline-independent
   no-adoption of stopped worker, HTTP framing/read caps và accounting; không
   chạy full-codec/full-payload acceptance hoặc giả lập đó bằng fixtures.
9. **Resources:** tiny stdlib/read-only metadata; existing quotas unchanged.
   Không heavy build-slot bypass. Không launch container hay background helper.
10. **Exit:** source/transport prototype PASS không phải production controller,
    valid recovery checkpoint, acceptance, publication hoặc updater PASS.
11. **Stop/recovery:** quá cap/profile/pin hoặc stopped worker → giữ mọi file,
    không automatic retry/renew/debit reset; cần runtime packet riêng nếu phục hồi.
12. **Handoff:** báo actual failure/costs/retained artifacts, kết quả test,
    transport limitations, concurrent V06 và gate tiếp theo dưới đây.

## 6. Kiểm chứng thực tế và gate tiếp theo

One-shot prototype chỉ đọc actual Docker qua Unix socket PASS trong lượt này:
exact CID, running=false/exit137/noOOM; **12.707wireB**,74752B reservation,
process rchar kể cả startup2.182.859B; charge floor2.195.566B,
CPU0,263057s/RSS24368KiB/inspection0,002407s. Đây không phải benchmark toàn
controller, production privilege broker hay equivalence của continuous guard.
Thử quyền socket trực tiếp bằng Bobby trước đó bị EACCES trước GET; giữ nguyên
quyền hệ thống, chỉ scoped sudo read-only probe, không cài helper hay service.

Final regression: **71 tiny stdlib tests PASS/0skip,1,400s**, gồm16supervision,
9status, meter/full-A1, venue acceptance preparation và source recovery. Một
fixture assertion cũ không khớp bounded chunked transport và một lệnh chọn sai
tên module đã được sửa trước bộ final; không có worker retry. Actual bounded
checker09:13UTC đọc37020B metadata, xác nhận manifest/frozen profiles nguyên;
V06-R+2661720rows trong start3,0revisions/0quarantine/noOOM/restart0.
Hai exact-ID unavailable vẫn giữ ledger, không gọi đó là full-source EOF.
B0 monitor `pass_with_accepted_waivers`, healthy; không coi là full N2 PASS.

Gate tiếp theo nếu muốn phục hồi A1: packet riêng cho **kiểm chứng khả năng
reuse DB/checkpoint + controller qualified + một worker start bổ sung có điều
kiện**, với remaining CPU/read/temp/output/deadline sau settlement. Không reset
quota cũ; nếu recovery proof hoặc fit fail thì giữ dữ liệu và báo rõ, không
tự chuyển sang tải lại/rebuild toàn bộ. Approval thiết kế hiện tại **không cấp
gate runtime này**. Publication vẫn phải đợi full acceptance+benchmark PASS.
