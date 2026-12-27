# F4 FULL-UNIVERSE RECOVERY — gói phục hồi hoàn chỉnh đề xuất

**PROPOSAL ONLY — chưa cấp quyền thực thi các trần/lượt chạy mới.**

Ngày20/11/2026, Bobby trả lời “Duyệt làm tiếp nhé” cho yêu cầu chuẩn bị card
phục hồi hoàn chỉnh. Quyền chuẩn bị này không được hiểu thành quyền retry
canary, đổi pin/ledger hay bật updater. Card JOURNAL-RECOVERY cũ đã dùng lượt
canary duy nhất và giữ trạng thái STOP_RETAINED_NO_RETRY. Tài liệu này không
sửa card cũ, worker/source cũ hoặc dữ liệu đang công bố.

## 1. Objective và vị trí trong kế hoạch

Hoàn tất **F4 commissioning**, không phải hoàn tất mọi dữ liệu/phases của dự
án. Đây là sub-gate H10, không tạo H11. Bám [gói F](OKX_FINISH_F_APPROVED_PACKET_20261115.md),
[guide chi tiết §28.11 và §34](QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI%281%29.md#2811-okx-h10--consumer-release-conformance-và-operations),
[implementation plan](implementation_plan.md) và [runbook](PRIMUS_NEW_VPS_CLEAN_REBUILD_AND_PACKAGE_RUNBOOK.md).

Đích: source/measurement khớp thực thi -> kiểm toàn pipeline -> một canary
mới -> scheduled cycle thật -> reader/ACL/CAS -> root/mount/Discord -> đúng
sáu updater descriptors -> quan sát thật ba mode -> đối soát/đóng gói.
Tự chuyển bước khi PASS sau khi toàn card này được duyệt, không hỏi lại từng
sửa lỗi kỹ thuật nằm trong quyền PRE-WORK hữu hạn dưới đây.

## 2. Actual baseline, nguyên nhân và điều kiện đầu vào

Read-only snapshot20/11 lúc khoảng11:20Vietnam/04:20UTC:

- Stage6 container `31aabf8798ab800b7ce4dbf677196fba78a7bff89525dbdfefb54005b566e0f9`
  đã exit1/noOOM/restart0/PID0; canary parent/waiter MainPID0. Lỗi gốc
  `F4_SOURCE_PHASE_WORKER_OLD_CPU_READ_STOP_RETAINED`, trước GET đầu tiên.
- Finite token `a7cb6c88fd10c533ebaa1422c8aaacc2812794ea9fb184646e918b6e499fbc04`;
  shared work `abc5cfbde848345f0a8c6b7cb8427aa5bebe007e16e680079a6ea51979e52b9a`.
  Cả hai PENDING/giữ FULL; thực tế0GET/0response, wire directory rỗng.
- Frozen source `f8fb0dc9ecf66843479340ef09d17d83542b551646dfa3ae283869d4ec3002cd`;
  916test executions đã PASS ở2GiB và1GiB. Đây là fixture evidence, KHÔNG
  chứng minh full finite freeze/cumulative OLD fit. Xem [execution record](OKX_F4_JOURNAL_RECOVERY_EXECUTION_20261119.md#actual-stage6-terminal--stop_retained_no_retry).
- Phép đo cũ gọi `freeze(... ongoing_mode=mode, rotation_state=empty())`,
  nhưng finite canary gọi full `freeze` không rotation:541physical venue
  tails/556native venue plans,8core profiles và native liquidity. Last
  progress đạt535tails. Financial FIT không thay thế phase-profile FIT.
- Worker-old fence hiện có92.677285CPU-s/3,528,086,653readB; đây là cumulative
  freeze + allocator + union, không phải ngân sách riêng cho từng hàm. Không
  kết luận chính xác CPU hay read limb đã chạm từ whole-worker sample.

## 3. Scope code, dữ liệu và phần loại trừ

Tái sử dụng collector/normalizer/auditor, Decimal/native units, schema,
Parquet, immutable index, bounded DuckDB, cursor/chunk và existing SDK.
Không viết ingestion hoặc storage architecture mới.

Sáu family đủ điều kiện vẫn là `okx_ohlcv_1m_v1`,
`okx_futures_metrics_5m_v1`, `okx_daily_universe_v1`, `okx_core_history_v1`,
`okx_rfq_public_executions_v1`, `okx_nitro_market_history_v1`.

Sửa đo sai profile; tìm và loại IO/parse/hash/open lặp không cần thiết trong
cycle-local reader/index/proof path. Cache chỉ bounded theo cycle và pin;
không cache tùy ý qua CAS, thay SDK bằng max-time, bỏ kiểm hash/identity,
precision, source, continuity, revision hoặc provenance. Giữ 531daily series
trong scope finite; không lấy bounded ongoing planner thay full finite work.

Không A1 recovery/publication, F5/ETH2025, BTC/pre2025 book, thêm symbol/ngày,
gỡ quarantine, tích hợp code QuantBT/Portal, build/pull image, install wheel/
venv/kernel, xoá raw/payload/image, push/merge hoặc sửa project/session khác.

## 4. Manifest/pins — đề xuất chuyển đúng một pin đọc, không rollback

Exact retained old bytes tại `f4r-20261119-v1/read-manifest.json` có SHA256
`eef3603e2c922b7d156aeb672f09b922ab682d7ea40cee2f3a455fe93336b6c7`.
Current canonical SHA256 là
`bed43ab1eec7f7297093e529ba833823f86946a0f702cdb7141f745b382add5e`.
Đã so sánh đủ53,730metadata bytes, không scan payload. Chỉ hai leaf đổi:

- `datasets[5].audit_sha256` của `binance_daily_matrix`:
  `e2d5b9198d765254e6f491fa4d694e9e681709ecde147aab6c48ea7a9089aec8`
  -> `88982a9e10819d6b01c5fc8618708215f95dd3def94b3dec4b87f166de9b82e6`.
- `updated_at`:19/11/2026 01:12:26UTC ->20/11/2026 01:12:19UTC.

19dataset entries không thêm/bớt; sáu OKX entries giống hệt. SHA256 của
canonical-encoded dictionary sáu entries vẫn
`c6330256630f59a97109d656e3d8ba8532b1335af9047c3fde7ea49a86d3c89c`.

Card này đề xuất duyệt kèm chuyển **pin đọc** eef -> bed đúng hai leaf trên,
không sửa/rollback manifest. Sau approval vẫn phải kiểm lại exact bytes,
reader artifacts, indexes/payload provenance; metadata comparison không
chứng nhận lại toàn dữ liệu. Own validated CAS chain sau đó phải có receipt
riêng cho từng bước.

**Ngoại lệ metadata hẹp MỚI ĐỀ XUẤT, cần duyệt trong card:** global manifest
có thể đổi audit Binance giữa các UTC day trong khi sáu OKX entries không
đổi. Việc bắt global hash vĩnh viễn sẽ chặn cả updater dù snapshot OKX không
thay đổi. Cho phép trước Work, tại checkpoint sạch/no pending foreign work,
chuyển control read-anchor qua một metadata-only receipt nếu và chỉ nếu full
old/new JSON diff CHỈ thuộc `updated_at` và `audit_sha256` của đúng dataset
`binance_daily_matrix`; số/thứ tự19entries, mọi field còn lại và sáu full OKX
entries giữ nguyên. Audit hash phải là SHA256 hợp lệ, không phải reference
payload/reader/schema/coverage mới. Không sửa canonical manifest để làm việc này.

Lưu đủ old/new bytes/hash/diff/clock/source/control binding và join receipt
vào mọi admission/status/reader/CAS; chỉ refresh authority context/read-anchor,
không sửa source ZIP, old receipts hay token đã chạy. Kế thừa policy này trong
accepted updater để chịu được đúng benign metadata drift đó dưới shared-day
quota; mọi dataset/reader/index/contract/scope drift khác STOP. Không follow
arbitrary latest, không đổi pin giữa một Work đang chạy, không restart cycle
đã thất bại. Full JSON/schema/type/duplicate-key/bounds/failure regressions
và fresh source qualification bắt buộc trước khi sử dụng ngoại lệ. Nếu không
chứng minh được transition sạch, dừng thay vì mở rộng allowlist.

## 5. NEW inclusive allowance và các trần cộng dồn đề xuất

**NEW toàn bộ:12,000CPU-s /208GiB logical read-decode /9GiB retained output /
4GiB peak scratch.** Bao gồm chuẩn bị card này, source/fix/tests/measurements,
mọi controller/đối soát predecessor, canary/scheduled, publication, root,
installed observations và báo cáo. Không có pool phụ ẩn.

**FULL included PREP:3,500CPU-s /64GiBread /2GiBout**, nằm TRONG NEW.
Không refund các lượt/source/PREP cũ; không đổi missing/UNKNOWN thành0.

| Trần | Hiện tại | Đề xuất sau approval |
| --- | ---: | ---: |
| Original finite CPU/output/GET/response |180,000CPU/160GiB/4,000GET/16GiB|Giữ nguyên|
| Original finite logical read |2,224GiB|2,432GiB =2,611,340,115,968B|
| COMPLETE cumulative CPU/read/output |57,200CPU/912GiB/40GiB|69,200CPU/1,120GiB/49GiB|
| F4-stage CPU/read/output |76,000CPU/1,200GiB/57GiB|88,000CPU/1,408GiB/66GiB|
| Whole-F CPU/output/GET/response |316,000CPU/304,942,678,016B/4,500GET/16GiB|Giữ nguyên|
| Whole-F logical read |6,449,967,136,768B|6,673,305,436,160B (+208GiB)|

Đây là trần đề xuất, không phải tài nguyên đã dùng, ETA hay tăng physical
disk thêm208GiB. Các exception chỉ append authority đã xác thực; không sửa
blanket CAPS/policy hashes hay giảm nghĩa vụ cũ để FIT.

## 6. Conservative accounting và closeout đúng predecessor

Chỉ sau approval: kiểm lại exact stage6 container/source/host/waiter/wire/
finite/shared receipts, rồi đóng đúng hai holds ở§2 bằng FULL CPU/read/output
(và FULL shared wall). Finite giữ7,257,954CPU-ms/145,602,975,300readB/
6,947,864,576outB; network thực tế0/0. Shared giữ1,819,008CPU-ms/
33,994,042,404readB/1,706,033,152outB/6,957,026wall-ms,0GET/0response.
Host actual đã nằm trong inclusive hold, không cộng hai lần hoặc thay FULL
worker hold bằng số đo host thấp hơn.

Proof late administrative settlement phải bind exact stopped Docker time,
boot/source/token/row hash và receipt; không backdate clock, tạo generic
late-lease bypass, clear historical stop, reset UTC-day/spent/backoff, sửa
old token/source, hoặc tái dùng stage6. Incomplete cross-DB closeout STOP.

Đối soát read-only hiện tại dùng actual của terminal rows và FULL pending
row; không có terminal row thiếu actual. Whole-F tính từ original authority:
`whole_amended_before + current finite - original_ledger_before`.

| Ledger | Giữ toàn bộ charge/hold hiện tại | + ENTIRE NEW maximum | Trần sau duyệt |
| --- | ---: | ---: | ---: |
| Finite CPU |144,947.961CPU-s|156,947.961CPU-s|180,000CPU-s|
| Finite read |2,353,968,412,972B|2,577,306,712,364B|2,611,340,115,968B|
| Finite output |115,328,679,936B|124,992,356,352B|171,798,691,840B|
| F4 CPU |70,502.406CPU-s|82,502.406CPU-s|88,000CPU-s|
| F4 read |1,146,445,068,588B|1,369,783,367,980B|1,511,828,488,192B|
| F4 output |55,880,712,192B|65,544,388,608B|70,866,960,384B|
| Whole-F CPU |302,259.067CPU-s|314,259.067CPU-s|316,000CPU-s|
| Whole-F read |6,405,464,750,380B|6,628,803,049,772B|6,673,305,436,160B|
| Whole-F output |261,346,033,664B|271,009,710,080B|304,942,678,016B|

CPU headroom whole-F sau ENTIRE NEW chỉ1,740.933CPU-s; không được âm thầm
vay/tăng. Stage6 giữ FULL resource debt sau closeout; chỉ bỏ network chưa
thực hiện khỏi old hold theo receipt, không coi đó là GET pool mới. Còn
actual2GET/54,147responseB từ stage5 và toàn lịch sử trước đó giữ nguyên.
Snapshot này là arithmetic, không phải admission; fresh original ledgers,
mọi cost term/profile/day/calendar phải FIT lại trước từng transition.

## 7. Fixed clocks, CPU/RAM, disk và shared-day policy

- FIRST gốc19/11/2026 07:55UTC giữ nguyên.
- PREP hard end **21/11/2026 03:00Vietnam =20/11 20:00UTC**.
- Packet hard end giữ **22/11/2026 10:00Vietnam =22/11 03:00UTC**.
  Whole-F end22/11 16:50:38Vietnam giữ nguyên. Không reset launch-relative.
- Finite host/worker1CPU/2GiB; ongoing venue/REST1CPU/1GiB, archive2CPU/2GiB;
  worker/transaction clocks giữ profile hiện tại và source-qualified bound.
  Controller0.25CPU/512MiB, swap0. Aggregate3CPU/8GiB, normal Bobby
  `primus-build` slot;75 là WAIT, không bypass/kill job khác.
- Giữ32GiB growth stop/4GiB scratch/105GiB free/100k free inodes; shared
  volume guard305GiB reserve nếu đang active vẫn áp dụng, không hạ xuống105.
  Snapshot vật lý20/11: vda1 free175,193,858,048B, volume free1,085,868,548,096B.
- Reuse SAME shared ledger/policy/history. Scoped temporary commissioning:
  4,000GET/2GiBresponse/16,000CPU-s/256GiBread/16GiBout/57,600active-wall-s
  mỗi UTC day, chỉ đến completion/packet end. Không cấp pool network mới.
  Giữ pacing/rate/backoff hiện tại. Sau đó ordinary admission trở về
  3,000GET/1GiBresponse/8,000CPU-s/64GiBread/4GiBout/14,400wall-s, không
  clear spent. Nếu charge đã vượt ordinary thì WAIT sang ngày đủ điều kiện.

## 8. Code/fixture qualification — tối đa một correction PRE-WORK

New explicit context/authority/private root `f4-full-universe-recovery-20261120-v1`
và stage7, không overwrite stage6. Source/test/evidence commits focused;
config freeze ở commit riêng trước start. Không động unrelated dirty backlog.

Retain ENTIRE916-execution multiset và toàn prior suite, thêm regressions:
full-vs-bounded profile mismatch phải FAIL; meter bao cả freeze/allocator/union
không reset; actual manifest/source/context/namespace admission; bounded
cycle-local cache invalidation/mutation/close/failure paths; source/Decimal/
quality gates; stopped hold/exact two-leaf metadata bridge/cost/calendar/
steady-state expiry. Metadata exception không được tạo lối bypass cho OKX
entries, unknown JSON keys, changed list order/length hay Work đã chạy.
Zero skips; no omitted source/tests để fit ZIP6MiB expanded/4MiB compressed.

Initial native44/2GiB ->45/1GiB; chỉ một correction trước Work, dùng46/2GiB
->47/1GiB. Max4 NEW native container starts, không reuse40–43. SAME winning
ZIP/member hashes/full test inventory ở hai profile. Mỗi native1CPU/offline/
swap0/RO/capdrop/NNP/128PIDs,255CPU/600wall/2GiBread/128MiBtmpfs; parent
60CPU/8MiBout. Giữ actual manager/kernel/Python3.10 metadata preflight.

Một CREATE/inspect/NO START proof10CPU/60wall/32MiBread/2MiBout, không gọi
provider. Không có unbounded retry: một correction dùng chung cho source,
qualification, density/FIT failures trước Work; phải còn PREP/quota/clock.

## 9. Matching real-density qualification — sửa đúng chỗ đã bỏ sót

Tối đa hai **measurement pairs**: một pair ban đầu, một pair chỉ khi dùng
correction ở§8. Mỗi pair có một1CPU/2GiB finite container và một1CPU/1GiB
ongoing container; max4 NEW measurement starts. Existing image only, source
ZIP đã qualify, offline/canonical RO/private output, kernel thực được kiểm.
Mỗi measurement300CPU/1,800wall/12GiBread/384MiBout/1GiB scratch; parent
30CPU/8MiBout. Tất cả nằm trong FULL PREP, không chia pool mới.

Finite measurement dùng cùng bootstrap/clock/request plan/SDK/data scope,
full freeze và cumulative SourcePhase như canary, không truyền ongoing_mode.
Phải chạy đủ541venue physical tails/556native plans/8core roles và liquidity
OLD scope đã authenticated; sau đó đo allocator + original liquidity union
trong **cùng** cumulative worker-old fence. Count/identity/content mismatch,
cap stop hoặc thiếu phase là FAIL, không được relabel PASS partial.

Ongoing1GiB measurement chạy đúng bounded venue và ETH-REST rotation/profile
với planner/index/SDK/OLD/phase semantics hiện hành; archive chỉ guarded-idle
nếu chưa có approved day work. Giữ riêng full SHA scan, daily-complete
finalizer, shadow/assembly/publication/user/host terms; không coi5phase cũ
là full finite proof. Fixture synthetic native maxima vẫn chỉ là upper-bound
test, không relabel thành thị trường/canonical mới.

Không tăng worker_old/daily_finalizer/RFQ/Nitro per-phase fences để qua lỗi.
Tối ưu có kết quả đo mới mới đi tiếp. Whole-worker sample không thay phase
receipt; lưu actual counts/costs/CPU/read/wall/RSS/IO/temp/output + source/
manifest/image/kernel pins. Scope/cumulative fence phải join vào qualification,
cost model, FIT và runtime, không chỉ thêm một test PASS không được admission dùng.

## 10. Toàn bộ execution pipeline và điều kiện tự chuyển

1. Authentic predecessor terminal/0GET -> conservative two-ledger closeout ->
   append exact authority/PREP/pin bridge. Không reset original policy.
2. Sửa source/cache/measurement/profile mismatch, fixtures và cost/control
   integration; focused commit -> full regression -> dual-profile frozen
   native -> matching real-density pair -> CREATE-only proof.
3. Tính lại **toàn fourteen-term/2x-margin path**, FULL PREP, all-mode host+
   worker/root/users, scheduled wait, output/temp, same-day/UTC rollover,
   timer calendar, installed observations và closeout. Unknown/unqualified
   term/không đủ fixed clock STOP trước Work, không dựa FIT cũ để start.
4. Chỉ một new seventh financial successor/one canary trong stage7; không
   adopt stage6 như clean checkpoint. Giữ published accepted frontier; không
   fetch lại completed history hay copy600private rows lỗi từ stage5.
5. Actual canary clean exit0/noOOM/restart0 + source/data/reader/ACL/CAS PASS
   mới queue scheduled successor cách thật ít nhất600s theo original protocol.
   Không manual tick giả scheduled. Mỗi bước giữ duplicate/revision/gap,
   precision/units/provenance/hash/continuity và immutable snapshot acceptance.
6. Kiểm shadow/post bằng ba existing environments: Bobby pool_alpha `.venv`,
   Bobby `.venv-hmd-reader`, Thanhvuong pool_alpha `.venv`; actual UID/groups/
   reader-artifact/source/module pins. Thanhvuong read-only/private-state
   denial; không cài lại hoặc mở quyền ghi. Publish chỉ đúng sáu family,
   additive CAS expected-pin; preserve mọi dataset ngoài scope.
7. Actual root/mount guard/Discord delivery theo existing secret mechanism;
   không in secret. Install đúng `primus-hmd-okx-n2-{venue,eth-rest,eth-archive}`
   service/timer sáu file, existing calendars, một shared budget/lock/growth
   guard. Không thêm persistent slice/updater thứ hai.
8. Quan sát thật từng installed mode một lần bằng manager/timer/container/
   shared-work/reader receipts. Guarded-idle archive không phải backfill.
   Priority lần đầu, finite typed day/slot WAIT; không chạy mode lặp làm tiêu
   quota trước mode khác. Đủ cả ba mới settle/restore ordinary admission/report.

## 11. Stop rules, kiểm soát background và kỳ vọng thời gian

Actual canary/scheduled/installed market/source/quality/profile/pin/CAS/OOM/
quota/clock/unknown-accounting failure: **STOP retained, không market retry**.
Pre-admission day/slot deferral chỉ WAIT/sleep bounded khi chưa có Work;
không giữ lease qua UTC midnight/expiry. Nếu controller mất, không tự tạo
duplicate: chứng minh exact worker/process/checkpoint trước mọi handoff.

Không cam kết ETA từ benchmark bounded sai profile. Old priced remaining
execution khoảng7h21m không bao gồm sửa/qualification/slot/calendar waits
và KHÔNG là current-source qualification. Sau matching measurements phải
xuất forecast đủ toàn pipeline trước start; không fit đến10:00Vietnam22/11
thì STOP, không chạy nửa đường rồi tự xin gia hạn. Archive timer03:00UTC là
10:00Vietnam; phải còn đủ ngày/timer window và closeout trước hard end.

Ưu tiên thinking/code/tests trước; khi background chạy thì sleep và check
metadata thưa (khoảng5–10phút, không heavy rescan/poll liên tục). Việc chờ
phải hữu hạn trong controller/packet clocks và control quota, không giữ slot
build lúc idle. Không tự cleanup raw cần cho proof graph.

## 12. Evidence/handoff và một lần approval cần thiết

Mỗi sub-gate lưu immutable source/config/actual profile/pins, PASS/FAIL/
NOT_RUN riêng, exact command/container/unit, tests/skips, traffic thực so với
reservation, coverage/gap/revision/anomaly, reader/ACL/CAS, host resources và
physical disk. Local commits focused theo dependency; không push/merge.
Report cuối phải phân biệt published endpoints, installed timers, actual
updates/idle và scope chưa làm. Không gọi F4 complete khi thiếu bất kỳ gate
commissioning nào; A1/F5/2025 expansion vẫn riêng.

**Câu duyệt một lần đề xuất:**

> Duyệt toàn bộ F4 FULL-UNIVERSE RECOVERY đúng card: NEW12,000CPU-s/
> 208GiBread/9GiBout/4GiB scratch, included FULL PREP3,500CPU/64GiB/2GiB;
> giữ toàn bộ chi phí cũ; finite read2,432GiB, COMPLETE69,200CPU/1,120GiB/
> 49GiB, F4stage88,000CPU/1,408GiB/66GiB, whole read6,673,305,436,160B;
> whole CPU316,000 và các pool GET/profile khác giữ nguyên. Duyệt exact
> pin đọc eef3603e… -> bed43ab1… và ngoại lệ metadata hẹp đúng§4 (chỉ audit
> Binance daily/updated_at; sáu OKX entries bất biến); exact stage6 closeout,
> một stage7 financial/canary successor, initial44/45 + conditional46/47,
> max hai matching measurement pairs và một CREATE-only. PREP end03:00VN
> 21/11, packet end10:00VN22/11/2026; auto chuyển code/test/FIT/canary/
> scheduled/publication/updater/observations khi PASS, không market retry,
> reset costs/clocks, tăng phase fences hay mở A1/F5/backfill scope.

Chưa có runtime authority/source implementation/ledger mutation/resume/CAS/
timer từ việc soạn card này. Approval việc chuẩn bị không tự kích hoạt các
con số và starts vừa được xác định.
