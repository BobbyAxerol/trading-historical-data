# N3 — gói đêm đến 10:00 Việt Nam, owner-approved

Bobby duyệt tự động theo khuyến nghị trong cửa sổ này. Đây là gói thực thi,
không phải yêu cầu duyệt lại. Không bảo đảm hoàn tất mọi chặng trước deadline.

## Thẻ thực thi 12 trường

1. First prep 16Nov17:32:12UTC; hard stop **17Nov03:00:00UTC = 10:00VN**.
   Khi gần hạn: không bắt đầu bước không đủ thời gian; dừng sạch, giữ checkpoint.
2. N3 thêm đúng **8.000 CPU-s / 80GiB đọc / 6GiB output** cho corrective F2
   gồm coding, tests, controller, ACL/hash/readback, hai user và CAS.
   Không reset chi phí cũ; whole-F ceilings316.000CPU/3.712GiB đọc/284GiB output.
3. Native prep<=2.400CPU/8GiB; package+users<=1.800CPU/64GiB;
   controller<=1.000CPU/4GiB; phần còn lại là sửa kỹ thuật/finalization trong
   tổng gói, KHÔNG cấp lại tổng theo lần chạy. Peak temp256MiB của F2.
4. Initial + tối đa hai sửa lỗi kỹ thuật có bằng chứng, namespace/config mới,
   tổng quota không tăng. Không tự retry OOM/hash/data-quality/source/mount lỗi.
   Mỗi kernel unit thực sự khởi chạy phải có log/start/terminal/accounting.
5. F2 chỉ tái dùng candidate12.623.268 dòng/3.155part đã giữ: không GET,
   không tải/convert lại. Giữ toàn bộ F2/F2R/F2M/F2P source/ledger/failure.
6. Sửa sampler riêng: unreadable LIVE/unowned process phải FAIL; chỉ chấp nhận
   terminal IO race khi waitpid/Popen chứng minh đúng direct child đã exit.
   Unknown tail vẫn trừ đủ read reserve; không sửa /proc/ptrace policy.
7. Test production child path native/offline + full matching-wheel regression
   zero skips -> indexed hardlinks -> ACL + hash/full readback mọi part ->
   Bobby/Thanhvuong own-venv shadow -> one-dataset CAS -> cả hai post probes.
   Không sửa venv hay coi fixture PASS là publication.
8. Khi F2 genuine PASS mới tiếp **F3 daily/causal ATM ±20%/held-leg**, giữ
   **26.500CPU còn lại**, read/output còn lại theo ledger gốc; tính prep/tests
   trong trần đó. Sửa wheelhouse/private codecs trước admission, không build image.
9. F3 PASS mới **F4 commissioning incremental**, giữ **9.300CPU còn lại**;
   native canary + scheduled-cycle PASS mới bật timer. Cả finite và UTC-day
   ledger phải trừ đủ. Ongoing cap3.000GET/1GiB response/8.000CPU/64GiB đọc/
   4GiB output mỗi UTC day, growth32GiB stop. Không mở updater chưa qualified.
10. F4 PASS mới **F5 capacity + sáu nhóm ETH book 01Jan2025**,
    conditional through07Jan khi fit; 65.000CPU/640GiB đọc/64GiB output
    trong original F. BTC/book trước2025 và A1 recovery vẫn ngoài phạm vi.
11. Heavy work qua Bobby primus-build, shared3CPU/8GiB; worker<=2CPU/4GiB,
    publication1CPU/2GiB, controller0,25CPU/256MiB. Admission8GiB/runtime4GiB
    MemAvailable, volume305GiB/root105GiB/inodes100k floors. Không chiếm job khác.
12. Coding/thinking/test trước; khi worker nền ổn định thì sleep và đọc progress
    metadata định kỳ, không scan payload liên tục. Không fetch ngoài stage,
    external repin, image build/pull, raw deletion, push/merge hay sửa project khác.

## Chuỗi tự chuyển

F2Q production-path qualification -> genuine F2 publication -> F3 -> F4 -> F5.
Mọi bước phải PASS đủ native/data/reader/ACL/manifest gates của plan/guide gốc.
Nếu gate không an toàn hoặc hết quota/deadline thì STOP_RETAINED, không nới gate.
Authority/snapshot/reservation đã đăng ký ở runtime20261117-N3-v1 trước edits.
Các khoản F3/F4/F5 là dư trần gốc, không cộng lại như ngân sách mới.

A1 vẫn BLOCKED_RETAINED. Ordinary collectors được giữ nguyên. Không có lý do
để khởi chạy lại dữ liệu F2 đã hoàn tất.

## Sửa kỹ thuật lần1, cùng quota/deadline

Native prep đầu kết thúc lỗi session tree; chưa start package/CAS. Full logs
và212 frozen members giữ nguyên. Debit prep bảo thủ600CPU/4GiB+128MiB đọc/
64MiB output; native thực2,753CPU-s. Successor ở attempt-2, không cấp quota mới.
Theo dõi root bằng actual waitpid; descendant có lineage/starttime hợp lệ và
pidfd POLLIN terminal mới chấp nhận inaccessible IO. LIVE vẫn fail-closed.
Prep successor dùng child reserve512MiB (nhỏ hơn cap production4GiB), bao gồm
fixture subprocess lồng nhau; không bỏ fixture để tránh lỗi. Attempt prep cap
1.200CPU/2GiB đọc vẫn nằm trong tổng prep2.400CPU/8GiB. Không refund ledger cũ.

## Native/package PASS; finalization controller correction1

Prep có3 lượt (hai lỗi harness đã giữ), lượt cuối **80/80 native PASS/zero
skips**, package **42/42 matching wheel PASS** và full3.155part/12.623.268row
post-ACL SHA/native readback PASS; unit exit0/noOOM. Payload901.371.135bytes.
Shadow Bobby actual unit exit0/sáu query PASS. Controller parse nhầm trailer
systemd thành JSON; chưa CAS, giữ nguyên completion thất bại ở attempt-3.

Chốt cùng publication bằng parser có kiểm exact unit/terminal/duy nhất JSON.
Giữ và xác thực lại receipt Bobby gốc (không relabel/reexecute); chỉ còn3 user
starts Thanhvuong shadow + Bobby/Thanhvuong post. **Không có package start
thứ2**, không hash/download/convert lại; tất cả witness phải giữ identity.
Finalization là correction1 của controller publication theo original F
initial+2/per-stage, không phải prep thứ4 hay packet mới. CPU<=1.000/read20GiB/
metadata256MiB nằm trong N3 tổng8.000/80GiB/6GiB đã reserve một lần. Các
settlement của attempt trỏ CÙNG global reservation, không cộng/refund một
debit8.000 mới mỗi attempt. Global settlement chỉ ghi một lần khi chốt gói.

## F2 genuine release hoàn tất; F3 trong dư trần gốc

F2 finalizer PASS lúc18:11:33UTC16Nov, canonical SHA039919a1356361afd2924b790bb93dab082014653f481d74dff6b5ee18ee6db4.
Hai user shadow/post query, cursor, ACL PASS;12.623.268row/3.155part đã public.
Không sửa venv, tải lại hay convert lại. Ledger N3 đã settle full8.000CPU một lần.

F3 context mới chỉ chấp nhận đúng genuine completion và manifest trên. Prep
reserve500CPU/2GiB/64MiB được tính trong26.500CPU dư gốc. Worker16.500CPU,
finalization9.000CPU và controller500CPU; toàn bộ gate/source/data giữ nguyên.
Native codec overlay chỉ riêng job/offline, không image/uservenv upgrade.
Hard stop03UTC17Nov/10VN không dời theo lúc khởi chạy. Native fixtures trước
worker; worker PASS mới reader-pointer CAS, qualified code-only env finalize.

## Actual F3 stop; no quota renewal

F3 native prep180/180 và worker139/139 fixture PASS, sau đó synthetic Arrow
round-trip lỗiLIST item/element; worker exit1/noOOM/restart0, chưa đọc audit
thị trường hay sửa manifest. Bản sửa additive có8/8 native regression PASS.
Read debit bảo thủ của failed worker đã settle352.5GiB; F3 chỉ còn27.25GiB,
không đủ whole pipeline. Không hoàn/refund/reset old rows hay tự tăng cap.
F4/F5 chưa chạy. Chi tiết và đề xuất CHƯA KÍCH HOẠT:
[F3 recovery decision](OKX_N3_F3_RECOVERY_REQUIRED_20261117.md).
