# N2 execution và các gate dữ liệu OKX

Bobby duyệt toàn bộ [gói N2](OKX_NIGHT_N2_APPROVAL_PACKET_20261114.md) bằng câu
**“Duyệt toàn bộ N2 và bắt đầu goal”**. Proposal nguyên bản được giữ tại commit
`e36e5f2811656933deb00d9139e44936a934d71d`, SHA256
`52cc69becb4896f61d2dc52b816852f97f1e6bd8b942f32c6a46b24837d1d3d3`.
Wording PROPOSED trong bản đó là lịch sử proposal, được approval này thay thế.

## Goal và cửa sổ thực thi

Goal bắt đầu **00:15:56 ngày 14/11/2026 giờ Việt Nam** (17:15:56 UTC 13/11),
epoch `1794590156`. N2 giữ mốc này cho toàn bộ preparation, queue và retry;
deadline là **14:15:56 VN 14/11/2026**, không được khởi động lại clock ở mỗi
worker. Trần hữu hạn 30.840 CPU-giây bao gồm A1/C costs, không cấp lại chi phí
đã dùng. Mọi giới hạn network/day/growth/ACL theo đúng proposal đã duyệt.

## Ghi nhận approval và chuẩn bị metadata

`night_n2.py` định nghĩa authority, caps, clock kế thừa, accounting và một
corrective retry trong allowlist. `night_n2_activate.py` chỉ ghi activation
metadata sau khi proposal/source commit, exact inputs, boot/volume/monitor và
terminal V02-R2 được kiểm chứng; nó không chạy tests, queue, worker hoặc GET.

Chín fixture stdlib authority PASS trong 0,002 giây, với CPU15 giây,
AS256 MiB và alarm30 giây theo tiny-test exemption. Các fixture kiểm caps,
deadline, no reset, same clock, exhausted-wall refusal, retry allowlist và chỉ
quan sát C active. Đây chưa phải installed-image/data acceptance PASS.

| Nhánh | Trạng thái ở bước ghi approval |
| --- | --- |
| N201 | C active, chờ normal build slot; không restart hoặc hotpatch |
| N202 | Đã xác định R2 final input và mask 70; payload audit chưa chạy |
| N203 | Chờ acceptance từng dataset; manifest/wheel/env chưa đổi |
| N204 | Chưa commissioned, chưa cài/bật timers mới |
| N205 | Chưa fetch catalogue hoặc archive năm 2025 |

Input data giữ nguyên 248 T1 files, core5 native 38 ngày và R2 669.237 dòng;
không dùng checkpoint 40.763 dòng cũ để báo coverage cuối. B2 exit1 gốc,
quarantine và mọi ledger/partial/raw được giữ nguyên.

Canonical manifest vẫn SHA `4210fd8c4291b134a312be7135e0501ee9fbf971c3e3692f687d47b1c2b641a8`.
N2 activation khi thành công sẽ nằm trong
`/srv/primus/historical-market-data/state/okx_historical/phase_n2_overnight/20261114-N2-v1`.
Mỗi stage phải có actual registration/terminal/result và cost receipt trước
khi trạng thái ở bảng trên được nâng thành PASS.

## Activation thực tế và điều phối chỉ đọc

Activation đã ghi thành công sau commit `24535fc`, SHA256
`06b404476efd189d3f7831f3674c64d533f3bfdabb290c0f0edf946f83b9ccc1`.
R2 actual exit0/noOOM/restart0, original B2 failure/checkpoint, final R2 inputs,
mask 70, L/QR references, volume guard và monitor đều được đóng băng trong
activation. Dispatch lúc ghi là `OBSERVE_C_QUEUE`; không có GET/worker mới.

Observer N2 là controller metadata riêng, **không phải queue heavy thứ hai**.
Nó chỉ quan sát systemd C và receipt names mỗi năm phút, ghi heartbeat rồi dừng
khi C terminal để review kết quả/costs. Nó không start/stop C, không tự gọi
acceptance, không chiếm build slot hoặc kết luận data PASS từ systemd exit.
Trần 0,25 CPU/256 MiB/no-network, cùng `primus-build.slice`; accounting dành
trước 20 CPU-giây/8 MiB cho preparation và kiểm soát trần coordinator 120 CPU/
64 MiB. Mười bốn fixture authority/observer PASS trong 0,002 giây bằng stdlib
nhẹ; không sử dụng một trong sáu ngoại lệ heavy fixture.
