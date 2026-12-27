# F4 PIN-JOIN COMPLETION — proposal only, not execution authority

**CHƯA DUYỆT.** Không kích hoạt quota, successor, container, API, publication
hay updater từ tài liệu này. DEADLINE-FIX đã được thực hiện; đây là đề nghị
khôi phục sau lỗi admission mới, không đổi kết quả/chi phí của lượt cũ.

## Kết quả thực tế và lỗi cần sửa

- Native88/89: cùng ZIP`87da17e8…`, mỗi profile1211PASS/0skip; exit0,
  noOOM/restart0. Giữ nguyên cả native86/87 cũ.
- Matching mới finite205.797132CPU-s/240.254191wall-s và
  ongoing322.065632CPU-s/342.254211wall-s đềuPASS; mỗi lượt kiểm SHA đủ9752file.
- CREATE-only PASS, không start. Renewal đúng20GET/99464responseB PASS.
- `prepare` dừng trước reserve/start stage9 tại
  `F4_FIT_ORIGINAL_MEASUREMENT_PIN_REQUIRED`. Producer đã dùng pin matching
  mới cho OLD bound240CPU-s/6GiB×4; pure validator còn bắt pin lịch sử cũ.
  Không đổi manifest, chạy canary, công bố hay bật updater.
- Candidate sửa đúng phép nối hai loại bằng chứng, vẫn giữ pin lịch sử,
  đủ14terms/fourfreezes/2x/allheadrooms và yêu cầu240CPU/6GiB×4 cho nhánh mới.
  Không bypass validator, giảm cost hay gán PASS cũ cho ZIP mới.

## Phạm vi đề nghị duyệt một lần

1. Giữ original PREP4500CPU/64GiB/2GiB FAILED, full debit một lần,
   actual20GET/99464B; mọi prior failure/PASS/stop/ACK/receipt bất biến.
2. Append một successor PREP mới2500CPU-s/48GiBread/2GiBout, scratch nằm
   trong output; không sửa/refund/reset original row hoặc originalfirst.
3. Hoàn tất integration fixture **producer→pin authentication→screen→
   recompute require_fit**, rồi freeze/commit mới. Chạy đúng hai native mới
   2GiB→1GiB và hai matching mới finite→ongoing, cùng ZIP mới. Không dùng
   exception để ghép bằng chứng matching ZIP cũ cho code mới.
4. Một CREATE-only mới/không start. Giữ renewal cũ; chỉ nếu fresh-proof gate
   yêu cầu thì cho một renewal successor20GET duy nhất, không cherrypick,
   không tự retry hay lùi age. Original20GET không bị xoá/reset.
5. Fresh đủ14terms/2x, component/aggregate/shared-day/calendar FIT mới được
   reserve unused stage9 token; đúng hai market starts canary→scheduled,
   kiểm source/full-original-union/ba môi trường/CAS/heartbeat/alert.
6. PASS mới install đúng6units cũ, quan sát đủ3natural cycles và chốt
   actualnetwork/nonnetwork qua API gốc, zero pending. Không ép timer chạy.

## Các thay đổi số học phải được xác nhận rõ

| Trần cộng dồn | Hiện tại | Đề nghị |
| --- | --- | --- |
| Native actual starts |4, đã dùng4 |6, thêm2 |
| Matching actual starts |3, đã dùng3 |5, thêm2 |
| Actual container starts toàn gói |12 |16; thêm4offline, không thêmmarket |
| CREATE-only tổng, không start |1, đã dùng1 |2 |
| Inclusive CPU grant từ originalfirst |16000s |18500s |
| Inclusive read/decode grant |256GiB |304GiB |
| Inclusive retained output grant |12GiB |14GiB; scratch vẫn trong tổng |

Tăng đúng2500CPU/48GiB/2GiB, không lấy quota project hay packet khác.
Mọi chi phí cũ được trừ đủ. Corresponding finite caps:
217000000CPU-ms/3694745616384readB/173946175488outB;
F4 caps143000000CPU-ms/2525440770048readB/105226698752outB;
whole-F caps375000000CPU-ms/7755637194752readB/319975063552outB.

Giữ tổng3200GET/2GiBresponse, không xin tăng network. Chuyển riêng
20GET/16MiB từ contingency70GET/496MiB thành successorPREP20GET/16MiB;
contingency còn50GET/480MiB. TổngPREP network tối đa40GET/32MiB gồm20GET
đã dùng, không khai báo40GET là actual. Finite2700GET và installed410GET giữ
nguyên. Shared dated caps/≤1GET/s/backoff và duy nhất mộtDiscordPOST không đổi.

PREP mới2500CPU upper gồm2×315nativeparent,630finite,930ongoing,310control;
read48GiB gồm4native+16finite+24ongoing+4control. Fresh actual tests/measurement
và all-retained-output phải FIT, không giả planningUNKNOWN thành0.

## Clock, profile và điều kiện dừng không đổi

Originalfirst22Nov07:17:31UTC vẫn giữ. PREP hardend22Nov14:00UTC/21:00VN;
whole hardend23Nov07:00UTC/14:00VN. Không tính lại clock từ lúc duyệt.
Remaining native+matching+control full envelope5880s phải còn FIT trước
start đầu; toàn calendar finite/naturalcycles/final phải FIT trước market.
Không cố khởi chạy khi hết clock hoặc chỉ chặng đầu vừa deadline.

Giữ1CPU2GiB/nativefinite,1CPU1GiB/lowerongoing,swap0/PIDs128, pinnedimage,
normal shared `primus-build` slot/floors/mount/health/lease và mọi freshguard.
Không tăngCPU/RAM/build/pull, sửa environment/schema, xoá raw/checkpoint,
đụng project khác, externalauto-repin, F5/ETH2025 hoặc A1BLOCKED_RETAINED.
Source thay đổi phải qualification mới; không retry native/matching/market
ngoài đúng các lượt trên. Mọi FAIL giữ bằng chứng, dừng và settle qua API gốc.

Mục tiêu cuối vẫn chỉ
`COMMISSIONED_INCREMENTAL_WITH_DOCUMENTED_HISTORICAL_GAPS`, không phải
full historical backfill. Giữ initial manifest
`c64ebe764f7e17b3a4b5e00c8a95be91e1ecbeadd4c39965d86364562ef6673b`;
chỉ own acceptedCAS successor được nối tiếp.

Câu duyệt: **“Duyệt F4 PIN-JOIN COMPLETION đúng card: thêm2500CPU/48GiB
đọc/2GiBoutput; native tổng6, matching5, container16, CREATE-only2;
giữ PREP21:00VN22/11 và hardend14:00VN23/11.”**
