# F4 REWINDOW-COMPLETE — đề xuất, CHƯA có quyền thực thi

## 1. Quyết định cần duyệt / trạng thái giữ nguyên

F4 chưa commissioned. HOST-READMISSION dừng trước khi đăng action/native:
`HOST_MEMORY_WAIT_EXPIRED_NO_ACTION_POSTED`. Không có lượt native mới, GET,
market hay publication. Cửa sổ PREP cũ kết thúc **23/11/2026 22:00 VN**;
điểm admission giữ đủ10.440s còn kết thúc sớm hơn,19:06 VN. Không thể resume
bằng việc đổi deadline ở launcher: worker và authority cũng ràng buộc clock.

Đề xuất ONE gói tiếp nối bao trọn phần còn lại, có một corrective candidate
trước network/market. Đây là **quyền source/clock/quota mới cần duyệt**, không
phải sử dụng lại HOST-READMISSION đã STOP hay tự gia hạn câu “tiếp tục”.

## 2. Mục tiêu / điều kiện hoàn tất

Hoàn tất thực tế:
`COMMISSIONED_INCREMENTAL_WITH_DOCUMENTED_HISTORICAL_GAPS`, ba NATURAL modes
đã quan sát và cuối cùng finite/shared pending0. Toàn bộ native, matching,
whole-price, canary/scheduled, reader/quyền/CAS, heartbeat/alert và installed
unit phải có chứng từ thật. Không đồng nghĩa full lịch sử hay xong H09A/F5.
PASS mới tự chuyển bước; không cần hỏi lại từng chặng trong card này.

## 3. Phạm vi source / không làm

Cho một successor context tường minh, clock/authority/additive accounting và
controller mới, namespace riêng; sửa đúng các producer/consumer joins cần
thiết để toàn pipeline nhận cùng clock, caps và source pin. Không giả context
cũ, monkeypatch global, đọc clock giả, xoá STOP hay giảm validation.
Original first1795331851 và toàn bộ ancestry/cost không đổi.

483 members trong archive và Git pins/ZIP/config102 cũ giữ nguyên như bằng
chứng; không refreeze102, không sử dụng103 cũ hay adopt container Created.
Sau duyệt, source working-tree chỉ được sửa trong clock/authority/join scope
nêu trên, không thay byte archive cũ. Candidate mới phải freeze closure/config
mới và qualify lại thực tế, không gọi source mới “same source”.
Cho tối đa một corrective candidate kỹ thuật trước mọi GET/market ở gói này;
đổi source phải freeze/requalify lại đủ, không hotpatch worker đang chạy.

Không đổi dữ liệu/schema/precision/coverage/endpoint semantics, cache policy,
universe/dates, retention, permission hay bỏ bất kỳ data/native/user gate.
Không build/pull image, install/dependency/venv, xoá raw/checkpoint/evidence,
chạm project/user khác, A1/F5/BTC/pre2025, push/merge. Không có backfill mới.

## 4. Kế hoạch gốc / bằng chứng bắt buộc

Bám [H10](implementation_plan.md#okx-phase-h10),
[guide chi tiết H10](<QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md#okx-h10>),
[runbook](PRIMUS_NEW_VPS_CLEAN_REBUILD_AND_PACKAGE_RUNBOOK.md),
[PRODUCER card](OKX_F4_PRODUCER_CONTRACT_RECOVERY_PROPOSAL_20261123.md) và
[HOST-READMISSION thực tế](OKX_F4_NATIVE_HOST_READMISSION_EXECUTION_20261123.md).
Giữ các proof lịch sử thật, không tính chúng là qualification source mới.

```text
manifest d3dd5a1e1c31271c0d5695b5522ab744e3a9d73e97dd05aee0e6485cc36e6653
old ZIP 10126c83f818f265027ea28c2384db07546e01d0134a94a9c43009eb266ac792
old IDs b815b712d20e38b447654449466c935641991203e47f0b26e46aea34addae1e2
old config102 1750b8038245bd8a8c9318cfb6000f1a8a8f0236db6fe1fa856df5fac5bb3be0
old native action intent 0e86029d7e154e4142353be926c3a77a58f1f9c00426748fbc19d6dd63e951f2
old native action result e2b8fd21cf4dc20560feb8e3312cb5b4a51920fb6550453c5693021ed4bf3262
host STOP 5ae76af3ccbf52e6bdd4be80d8cfb5e979fcfae40c220596252095bbaafcd194
```

Trước source admission: xác minh toàn bộ exact old authority/terminal receipts,
483 bytes,1326 ordered IDs, hai pending PREP/actualNULL/GET0/response0,
stage9 absent, shared pending0/active stop null/historical ACK, manifest không
đổi, host/mount/ACL/monitor/disk/inode. Extra hold/action, sai pin hay thay đổi
ngoài scope đều STOP. Old Created CID2f35e9cd… không adopt/start/delete.

## 5. Trình tự tự chuyển trong một gói

1. Source + full-path structural/negative fixtures trước. Audit TẤT CẢ argv,
   names, context, clock, cap, reservation joins và entrypoint còn lại; sửa
   producer đúng contract thay vì mở rộng validator. Commit functional source
   rồi config riêng trước khi freeze/register. Không activation khi proposal.
2. Append authority trên original ledger, nối đúng hai holds cũ + một offline
   supplemental hold ở§8 qua original API. Prepost toàn bộ old+new uppers,
   first/deadline/card/source/counts. Không chỉnh reserved/actual/meta bằng SQL.
3. Screen host memory rồi normal build slot/in-slot recheck theo§10. Chạy một
   native104/2GiB →105/1GiB, cùng ZIP/IDs; finite →ongoing full matching;
   CREATE/inspect/noSTART, path/name mới. Actual kernel/profile/exit proof.
4. Nếu có đúng một lỗi kỹ thuật trước GET/market, giữ FAILED/full upper,
   cho corrective candidate một lần106/107 + full matching + CREATE mới.
   Chỉ trong remaining CPU/read/output/count/calendar; không reset hay retry
   source cũ. Không corrective cho thiếu tài nguyên/thời gian/quota, sai data,
   permission/CAS/authority pin, hay sau bất kỳ GET/market của gói này.
5. Native/matching/CREATE PASS mới exact committed renewal-config. Chỉ nếu
   freshness gate hiện có yêu cầu, dùng original single conditional20GET.
   Không thêm GET/response hoặc retry network; API/precision/data failure STOP.
6. Fresh original14-term/fourOLD/2x pricing + physical ALL retained output,
   component/aggregate/shared dated/day và toàn remaining calendar. Chỉ FIT
   PASS mới settle cả ba exact PREP holds qua API gốc, reserve stage9 ONCE.
7. Canary →separate scheduled>=600s →actual ba môi trường reader/ACL/CAS →
   heartbeat/one alert →six existing N2 units →THREE NATURAL observations →
   settle passive hold/pending0 →báo cáo. Không force timer/thêm market start.

Mọi bước dùng source/config qualification tương ứng, không lấy historical
green receipt thay source hiện tại. FIT không đủ thì STOP, không tự đổi giá.

## 6. Test / evidence bắt buộc

Giữ toàn bộ1326 ordered IDs cũ, thêm case cho new clock/caps/three-hold join,
old-context retired, exact predecessor exceptions, immutable failed evidence,
day/calendar edges, no retry/reset, new source/name/collision và đủ nhánh
finite/ongoing/canary/scheduled/install/NATURAL. Tiny fixtures không thay
actual native pair, matching full-density hay actual-user commissioning.

Prove: no new intent trước memory/slot admission; busy75 không chiếm start;
wrong pin/extra hold/expired time/unknown counter/second correction/network
before qualification đều refuse; no unmetered controller/test/SQLite/ACK path.
Full plan/read-decode/output/scratch tính cả parent + retained partials.

## 7. Số lượt / một corrective hữu hạn

Giữ toàn bộ counts cũ dù slots102/103 chưa dùng. Nâng riêng ceilings:

| Count cộng dồn | Cũ | Đề xuất mới | Phần thêm tối đa |
| --- | ---: | ---: | --- |
| Worker-source correction/candidate | 5 | 7 | initial6 + corrective7 |
| Native containers | 15 | 19 | 104/105, corrective106/107 |
| Matching | 10 | 14 | hai cặp finite/ongoing |
| CREATE-only attempts | 4 | 6 | một cho mỗi candidate |
| Actual-container upper | 32 | 42 | 10 gồm native/matching/CREATE |

Không tăng finite market2, NATURAL3 hay one alert. Đây là ceilings, không phải
số actual đã chạy. Candidate2 không dùng thì vẫn giữ upper đã posted; không
tái phân bổ sang market/source thứ ba. Không chạy lại old failed action.

## 8. PREP bổ sung / tính đủ cả hai candidates

Xin mới **8.000 CPU-s /128 GiB read /4 GiB ALL output gồm scratch**,
**0 GET/0 response**, một exact supplemental offline token trên original DB.
Giữ hai holds cũ FULL:5.000CPU/96GiB/4GiB và3.000CPU/64GiB/0out; không
refund unused slots/early exit hay coi UNKNOWN=0.

Composite PREP mới **16.000CPU /288GiB read /8GiB output**. Chỉ exact ba-hold
composition này được phép; không nới generic pending rule. Original hold
duy nhất có20 conditionalGET/16MiB response; hai supplemental holds offline.
Settle non-network đầy đủ qua original API, giữ actual traffic chính xác.

Uppers của MỖI candidate, conservatively giữ hai bộ đầy đủ:

| Action | CPU-s | Read | ALL output incl scratch | Wall-s |
| --- | ---: | ---: | ---: | ---: |
| Source/generated tests/config preparation | 600 | 4 GiB | 128 MiB | 1.800 |
| Bootstrap/admission | 100 | 1 GiB | 32 MiB | 180 |
| Freeze EACH, hai lượt | 60 | 256 MiB | 16 MiB | 180 |
| Native EACH, hai lượt | 315 | 2,5 GiB | 128 MiB | 660 |
| Finite matching | 630 | 16 GiB+64 MiB | 392 MiB | 1.830 |
| Ongoing matching | 930 | 24 GiB+64 MiB | 392 MiB | 2.430 |
| CREATE/inspect/noSTART | 10 | 32 MiB | 2 MiB | 60 |
| Renewal config | 60 | 512 MiB | 16 MiB | 180 |
| Conditional renewal, không thêm quyền network | 100 | 64 MiB | 32 MiB | 300 |
| Whole FIT preparation | 60 | 2 GiB | 64 MiB | 180 |
| Host wait/controller | 30 | 128 MiB | 8 MiB | 1.800 |
| Accounting/source closeout/report | 300 | 2 GiB | 64 MiB | 900 |

Một bộ: **3.570CPU /59.424.899.072 read B /1.486.880.768 output B /
11.340 wall-s**. Hai bộ giữ FULL: **7.140CPU /118.849.798.144 read B /
2.973.761.536 output B /22.680 wall-s**; fit new8.000/128GiB/4GiB.
Controller idle allowance bảo thủ được priced hai lần, nhưng tổng memory-wait
thực tế của cả gói không quá30 phút; không có hai renewal GET allowances.

Giữ FULL old posted plan7.940CPU/136.834.973.696readB/3.670.016.000outB.
Combined preposted plan **15.080CPU /255.684.771.840 read B /
6.643.777.536 output B**, fit composite16.000/288GiB/8GiB. Old unused
renewal/FIT cũng không refund. Tính cả prep/test/parent/control/accounting;
planning card/read-only diagnostics trước approval mang conservative50CPU/
512MiBread/16MiBout nằm TRONG source row600, không thành khoản ngoài cap.

## 9. Aggregate caps / network giữ nguyên

Nâng đúng phần offline8.000CPU/128GiBread/4GiBout, không reset chi phí cũ:

| Inclusive cap | Cũ CPU / read B / output B | Đề xuất mới CPU / read B / output B |
| --- | --- | --- |
| Original-first | 31.500 /601.295.421.440 /23.622.320.128 | **39.500 /738.734.374.912 /27.917.287.424** |
| Finite F | 230.000 /3.969.623.523.328 /182.536.110.080 | **238.000 /4.107.062.476.800 /186.831.077.376** |
| F4 stage | 156.000 /2.800.318.676.992 /113.816.633.344 | **164.000 /2.937.757.630.464 /118.111.600.640** |
| Whole F | 388.000 /8.030.515.101.696 /328.564.998.144 | **396.000 /8.167.954.055.168 /332.859.965.440** |

Original-first read688GiB/output26GiB. GET/response/alert/whole-F traffic caps,
shared day/growth và dated grants20780/20781 giữ nguyên; không tạo grant cho
UTC day khác. Whole end mới vẫn trong UTC20781. Giá market/components phải
được đo fresh và FIT trong phần còn lại, không lấy new offline grant làm
network/service allowance, không discount sparse data hay missing counters.

## 10. Resources / clocks cố định, không renewable

Giữ normal Bobby `primus-build`, tổng shared3CPU/8GiB. Native/finite1CPU/2GiB,
lower/ongoing1CPU/1GiB, swap0/PIDs128. Không tăng worker RAM/CPU hay bypass
slot/host floors. Metadata idle0,25CPU/512MiB, không giữ build slot khi ngủ.
Host MemAvailable>=8GiB ba mẫu cách15s, sau đó normal-slot recheck trước intent.
Tổng memory wait<=30phút, nằm trong remaining clock; không stop/cap phiên khác.

- Original first **1795331851** giữ nguyên trên mọi financial authority.
- New PREP end **24/11/2026 18:00 VN**, epoch**1795518000** (11:00UTC).
- New WHOLE end **25/11/2026 06:00 VN**, epoch**1795561200** (23:00UTC24Nov).
- New first preparation phải còn đủ **8 giờ tới PREP end**, do đó admission
  strict **trước24/11 10:00 VN**, kể cả source/fixtures/slot waits. Không lấy
  lúc rảnh slot làm first mới. Hai candidate wall uppers22.680s=6h18m đã
  gồm phần prep; 8h không phải ETA. Mỗi action kiểm remaining thực tế và
  nguyên envelope corrective, không âm thầm bỏ phần corrective để FIT.
- Giữ ít nhất12h từ PREP end đến whole end cho original commissioning path;
  fresh full pricing/calendar phải PASS thật. Nếu toàn remaining không fit,
  STOP trước action; không chỉ dựa vào old10.440s helper để admit gói này.

Không clock override môi trường/source cũ hay reset expired host900s; dùng
explicit new witness và requalification toàn source/consumer clock contract.

## 11. STOP / điều phối / an toàn

Card chưa duyệt: chỉ documentation/read-only checks; không ledger/unit/start.
Sau duyệt mới authenticate exact old STOP là historical predecessor, append
exception tường minh tại context mới, không xoá/sửa/relabel old STOP/failure.
Khác pin, extra action/hold, insufficient budget/clock/memory/disk/monitor,
data/precision/ACL/CAS failure hay dùng hết một corrective thì STOP retained.
Không retry market/network, forced timer, partial-release waiver hay xoá raw.

Chỉ bounded metadata polls/sleep khi chờ; không lặp inference/test/quét payload
liên tục. Giữ writer checkpoints/data và payload đã download/compact. Bất cứ
cleanup nào ảnh hưởng evidence/data/Created container đều ngoài card.

## 12. Báo cáo / xác nhận một lần

Report actual source/config/card/receipt pins, fixtures vs actual native và
matching/kernel, counts attempted/created/started, all full/UNKNOWN debits,
GET/response/pending/STOP, root/volume/scratch delta, actual user/CAS/unit/
heartbeat/alert/NATURAL và coverage gaps. B0 vẫn `pass_with_accepted_waivers`.
Không gọi F4 DONE bằng source/tests PASS hay container Created.

Snapshot read-only trước card,24Nov khoảng00:03VN: MemAvailable
10.646.196.224B (~9,91GiB), root free140.614.545.408B, volume free
1.085.681.356.800B; manifest/hostSTOP hashes còn khớp. RAM là snapshot,
không phải stable admission hay bảo đảm tài nguyên tương lai.

Xác nhận cần duyệt: **Duyệt F4 REWINDOW-COMPLETE đúng card**.
Sau duyệt tự làm toàn sequence§5 và một corrective đúng giới hạn; không hỏi
lại giữa các bước PASS. Chạm điều kiện STOP vẫn phải dừng và báo trung thực.
