# F4 commissioning — sửa đúng một giả định authority trong card

**PROPOSED, chưa được kích hoạt.** Không tăng ngân sách, clock, số lượt,
scope, source API, pin hay quyền publication so với card `17bdf2a` đã duyệt.

## Bằng chứng và lỗi trong card mình lập

Card mục9 yêu cầu original market token chưa dùng và STOP nếu đã dùng.
Đọc trực tiếp original financial DB cho thấy token stage8
`3720f4b362a1b840aef0da7201c39b657b4fa31ec59d924c9ec92bda9ef4ea4e`
đã FAILED với fault `OLD_FREEZE_CPU_STOP_BEFORE_PROVIDER_RETAINED`,
actual market0GET/0response. Không được diễn giải0GET là chưa dùng start.
Đây là lỗi giả định trong card, không phải thiếu RAM hoặc cần mua tài nguyên.

Closeout SHA `1838d44990aaadf727be4a3a21a93857f08115df2434a3b0c3c2de5b8a7cd63d`.
8old market reservations và toàn bộ debit/UNKNOWN phải giữ nguyên; finite
và shared đều0pending. Full-union offline PASS đã giải quyết đường OLD,
nhưng không hồi sinh quyền market đã tiêu. Manifest pin giữ nguyên `c64ebe…`.

## Một sửa đổi đề xuất để tiếp tục trọn card

Thay điều kiện “original market token chưa dùng” bằng: xác thực đủ8old market
reservations, exact FAILED stage8/closeout/0GET/terminal noOOM/restart0 và
zero pending; cho phép **đúng một successor stage9 mới**, token mới,
không reset/replay stage8 hoặc ghi đè source/data/receipt/token cũ.

Các gate sau đó vẫn nguyên: append-only original accounting → explicit source
context/bridge → native full suite2GiB/1GiB → nếu closure đổi, một finite+
ongoing qualification → CREATE-only → một renewal20GET → all-field whole FIT
→ canary → scheduled → real readers/CAS/alert/certificate →6units →3natural
observations → settlement. Không bỏ gate, không retry matching/market.

Giữ first22Nov07:17:31UTC/14:17:31VN; PREP kết thúc17:17:31VN22Nov;
hard end14:00VN23Nov. Queue/sửa card không resetclock. Nếu không còn đủ
calendar khi được duyệt thì STOP trước start, không tự gia hạn.
Giữ toàn16kCPU/256GiBread/12GiBout/3200GET/2GiBresponse của card gốc.
Full4500CPU/64GiBread/2GiBout PREP là nghĩa vụ conservative của cùng grant,
bao gồm mọi planning/source/diagnostic hiện tại; chưa được post vào original
DB vì admission bị chặn, KHÔNG coi chưa post là0cost hoặc cấp grant lần2.
Khi authority hợp lệ, post/debit đúng một lần, không reset baseline.

**Xác nhận hẹp:** “Duyệt sửa authority commissioning: giữ stage8 FAILED,
cho phép một successor stage9 mới; giữ mọi quota và clock card gốc.”
