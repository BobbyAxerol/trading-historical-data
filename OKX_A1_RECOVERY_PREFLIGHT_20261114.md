# A1 — conditional recovery, 14Nov2026

## 1. Quyền mới và nguyên tắc

Bobby: **“Duyệt hết, bạn làm tiếp nhé”**, sau gói đề xuất cuối tại commit
`c9fadc4`: kiểm chứng DB/checkpoint → settle đủ chi phí → một worker bổ sung
**có điều kiện**, không tăng tổng quota. Đây không phải quyền khởi chạy lại
launcher cũ, reset debit hay thay file frozen. Publication vẫn ngoài phạm vi.

Thẻ này bổ sung, không sửa các receipt/activation/ZIP cũ. Lịch sử thiết kế:
[controller coordination](OKX_A1_CONTROLLER_COORDINATION_20261114.md).

## 2. Thẻ 12 trường

1. **Status:** OWNER_APPROVED_CONDITIONAL_RECOVERY; chưa tiêu extra start.
2. **Goal:** chứng minh khả năng tái sử dụng trước khi tiếp full A1.
3. **Scope:** đúng248T1/sáu S1 hiện có, controller/accounting/checkpoint;
   V06 chỉ quan sát, không sửa hoặc restart.
4. **Prerequisites:** exact stopped CID/source/profile, immutable input pins;
   settle mọi chi phí, DB-prefix proof và qualified controller trước resume.
5. **Guide/reuse:** full-A1 card, `a1_inventory`, exact source receipts,
   `a1_supervision`, existing meter/five leases/normal `primus-build`.
6. **Artifacts:** additive stdlib metadata preflight/tests/report và factual
   recovery decision; không đổi old pipeline/worker/source ZIP/receipts.
7. **Order:** bounded retained evidence → matching tiny fixtures → metadata
   audit trong ordinary build slot → gate decision. Extra worker chỉ khi
   toàn bộ prerequisites và remaining-fit chứng minh được; không tự fallback.
8. **Tests:** all248 binding/counts/identity, path/symlink/size mutations,
   metadata budgets/hash/strict JSON, không nhầm stat với payload proof,
   không lấy stale completion/positive upper-bound headroom làm start grant.
9. **Resources:** giữ110000CPU-s/256GiBread/128GiBtemp/24GiBoutput toàn lineage,
  2CPU/4GiB và deadline1794763840 (16Nov00:30:40VN). Metadata subset hữu hạn
  <=60processCPU/120wall/1CPU/64MiB JSON; RLIMIT_AS512MiB đặt sau import
  không phải một cgroup RSS cap512MiB. Báo toàn-process rchar/CPU/RSS
   kể startup và tiếp tục carry prep/test/probe; không phải quota mới.
10. **Exit:** metadata match không phải fresh payload SHA, DB recovery,
    acceptance/benchmark hay consumer release. Conditional extra start chưa
    dùng nếu gate fail.
11. **Stop/recovery:** missing terminal accounting/valid prefix/guard-fit
    → giữ nguyên dữ liệu, không restart/reset/nới cap. Không mượn V06, GET,
    build/pull/install, manifest write, raw deletion, push/merge.
12. **Handoff:** số input thật, proof scope, actual costs/blockers, commit/tests,
    V06 và next permissible gate. Không báo “chờ duyệt” cho quyền đã cấp.

## 3. Bằng chứng trước metadata audit

- Actual A1 exit137/OOMfalse/restart0,08:57:01.778UTC; controller dừng vì
  read538036277B>512MiB. Last progress08:56:57.145UTC, chưa phải terminal.
- Chỉ đọc12dòng cuối log exact container: **empty**. Không final result/failure
  của worker. Không có final rchar/logical-read receipt.
- Read-only query exact stopped Docker scope: unit/cgroup đã bị thu hồi,
  CPUUsageNSec not-set, IOReadBytes UINT64_MAX sentinel. Sentinel là
  **unavailable**, không phải0 hoặc số đọc thật. Không dùng block IO thay
  logical/rchar vì hai đại lượng khác nhau.
- Read ít nhất223617322906B sau overshoot; headroom tính từ đây chỉ là upper
  bound (~47,7GiB trước prep mới), chưa phải remaining grant. Không tự gán
  một “tail reserve” ước đoán hoặc gọi256GiB đã tiêu thực tế.
- DB5.766.656.000B/WAL15.775.758B còn giữ. Không durable input-prefix journal;
  source stage bao gồm ingest, nên chưa chứng minh ordinal/source mapping.
  Chưa copy/open/replay/checkpoint WAL, không sửa file gốc.

## 4. Kết quả thực thi

Source preparation: **82 tiny fixtures/regressions PASS/0skip,4,029s** qua
ordinary `primus-build`;11fixture mới. Kiểm frozen ZIP A1/V06:95/43members,
exact archive pins và toàn bộ member bytes vẫn khớp checkout; source mới
không nằm trong closure worker đang chạy. Không có hotpatch/HEAD dependency.

Chưa chạy metadata audit tại thời điểm commit source này. Command hữu hạn:

```bash
cd /srv/primus/src/historical-market-data
PRIMUS_HMD_A1_RECOVERY_METADATA_20261114_APPROVED=approved \
PYTHONDONTWRITEBYTECODE=1 /usr/local/bin/primus-build -- \
  python3 -B -m tools.okx_overnight.a1_recovery_preflight --record-approved-metadata
```

Program chỉ đọc JSON/stat; chế độ trên ghi đúng một receipt mới exclusive
`recovery-preflight-20261114-v1.json` dưới A1 generation. Không mở DB/Parquet/
raw, không container start. Không dùng lại command nếu receipt đã tồn tại.
Actual output sẽ ghi dưới đây; không biến fixture thành acceptance thật.

### Actual09:37:29UTC /16:37:29VN — metadata PASS, admission BLOCKED

`968b51b` committed source; exact command trên qua ordinary slot exit0,
**8,068510wall/8,073789processCPU-s**. Actual audit:

- **248/248 receipt SHA256** khớp capture checkpoint
  `41c6507ebc6a62571b06dac6bd97679b85d37072ca6e352bfba38bb21f4435a7`.
- Tám nhóm x31file; **54.187 part/144.853.961rows theo receipt**. Đủ đường
  dẫn/size/device; raw và per-file SQLite signatures vẫn khớp original
  inventory. Không phát hiện input missing/metadata mutation trong audit này.
- Đọc14.318.240B JSON, reserved14.318.493B; conservative whole-process read
  **18.647.151B** kể startup/imports, không chỉ tính JSON delta. Thêm64KiB
  finalization read/2CPU-s/64KiB output reserve, không refund.
- `getrusage` peak **629.120KiB (~614,4MiB)** được giữ nguyên bằng chứng.
  Không báo RAM512MiB-PASS: RLIMIT_AS sau import không chứng minh RSS cap.
  Actual vẫn dưới original4GiB; audit không phải isolated worker qualification.
- Payload/DB mở0, raw deletion0, GET0, container start0, manifest change0.
  Receipt exclusive3.495logical/4.096allocatedB tại physical runtime:
  `state/okx_historical/phase_h06_acceptance/20261114-A1-full-v1/recovery-preflight-20261114-v1.json`,
  SHA **66ec59270acb5d3bdd2b7bd692adff563fdf107c5a5e82a54a9f5d55b271d194**.

Read lower bound sau riêng audit+finalization allowance:
**223.636.035.593B**; remaining upper bound51.241.871.351B (~47,72GiB).
Đây vẫn **không** phải spendable quota: thiếu final worker tail và toàn bộ
design/prep/tests/probes trước audit chưa có terminal settlement chung. Không
báo con số này là final tổng hay dùng nó để reset debit.

Stat sau audit: original DB/WAL giữ nguyên inode/size/mtime/ctime so với
preflight; DB5.766.656.000B/WAL15.775.758B. **Không chứng nhận DB prefix**,
không chạy integrity/replay/copy hay fallback rebuild.

### Luồng song song và disk thực

09:38:31UTC: V06 vẫn `V06_RUNNING_PRIVATE_NOT_RELEASED`, **3.996.720newrows/
13.340pages** trong start3,0revision/0quarantine. Hai exact-ID unavailable
vẫn tách ledger; các số trên không phải accepted full-history count.
09:30 bounded exact Docker check: running/noOOM/restart0 và healthy monitor,
B0 `pass_with_accepted_waivers`; không tự khởi chạy thứ tư.

`df -B1` trên bind runtime thật: `/dev/sda` còn1.184.614.592.512B (~1.103GiB),
`/dev/vda1` còn206.457.786.368B (~192GiB). Round này tạo đúng4KiB runtime
receipt, không tạo payload/image/raw/temp copy. Không xoá gì; DB/WAL và input
vẫn là active recovery evidence, không phải rác có quyền thu hồi.

## 5. Kết luận và quyền còn thiếu

**Phần được duyệt đã làm:** source/test/retained-input audit. **Extra worker
start chưa tiêu.** Không phải đang đợi duyệt lại checkpoint package; đang
fail-closed ở điều kiện settlement/remaining-fit mà package yêu cầu.

Không có nguồn terminal accounting còn truy xuất được từ worker log/cgroup/
receipt. Trong quota cũ, không thể chứng minh remaining read; tự nhận tail0
hoặc một reserve đoán sẽ làm sai accounting. Thiếu DB-prefix journal và
qualified replacement controller vẫn là các prerequisites tiếp theo, không
được bỏ qua chỉ vì stat đã PASS. Giữ private, chưa acceptance/publication.

Muốn thực thi forensic/conditional resume tiếp cần owner quyết **một envelope
recovery độc lập hữu hạn hoặc sửa riêng quota/accounting policy**, giữ mọi
old receipt/spent cost/unknown tail. Đó là thay đổi authority so với “không
tăng tổng quota”, không được tự suy ra từ approval hiện tại. Không tiêu lượt
worker bổ sung chỉ để phát hiện lại blocker đã có bằng chứng.

## 6. Đề xuất DR1 — CHƯA DUYỆT, CHƯA CHẠY

Đây là đề xuất thay **read envelope/accounting gate**, không xin lại quyền
verification/extra start đã cấp. Không gán missing tail bằng0, không gọi
read cap cũ là chi phí thực đã đo. Owner cần chấp nhận việc giữ lịch sử I/O
ở trạng thái “lower-bound + terminal tail unknown” rồi cấp read budget mới
độc lập để tiếp, thay yêu cầu settlement vốn không còn đủ telemetry.

1. **Status:** PROPOSED_ONLY; chưa activation/worker/GET.
2. **Goal:** kiểm prefix từ DB/WAL retained, rồi tiếp A1 chỉ khi proof/fit PASS.
3. **Scope:** đúng248T1+sáu S1; không tải thêm, không fallback rebuild toàn bộ.
4. **Prerequisites:** owner duyệt amendment trên; nguyên source/input/authority
   pins, ordinary slot/five leases/healthy monitor/mount/resource floors.
5. **Reuse:** same pinned image/codecs, exact checker/normalizer, meter,
   original source/DB và source-only supervision; không đổi V06 closure.
6. **Artifacts:** new frozen recovery source/registration/receipt, scratch copy
   riêng của DB+WAL với hash, durable source-prefix binding trước khi skip.
   Original DB/WAL RO. Không install root broker/đổi socket ACL.
7. **Order:** commit source → matching host tests → duy nhất một extra worker
   (startup fixtures bên trong cùng worker) → forensic proof/remaining-fit →
   conditional continue → acceptance/benchmark report. Không retry.
8. **Tests:** WAL/crash prefix/source-ordinal/digest, exact Decimal/provenance,
   missing/changed inputs, cancellation/receipt/accounting; actual image/profile
   và full original acceptance bắt buộc, fixture không thay full audit.
9. **Resources:** thêm độc lập **256GiB logical+rchar read** kể prep/tests/
   forensic/resume/controller. Giữ **110000TOTAL CPU-s,2CPU/4GiB,128GiBtemp/
   24GiB ALLoutput** toàn lineage và deadline **1794763840** cũ. Controller
   riêng<=0,25CPU/256MiB, reserve<=1200CPU-s/8GiBread bên trong các trần trên;
   không tăng tổng CPU/RAM/disk caps hay reset spent cost. Bounded CPU debit
   của stopped worker phải suy ra bảo thủ từ lifetime×2CPU+cgroup period margin,
   không lấy stale last sample; thêm đủ current prep/tests/probes. Fit fail dừng.
10. **Exit:** full A1 actual exit0/noOOM/restart0 + acceptance/benchmark PASS
    mới gọi A1 hoàn tất; vẫn private, không publication/timer/user install.
11. **Stop:** invalid prefix, insufficient remaining-fit, precision/pin/profile/
    guard/health/resource failure → giữ evidence, không extra retry/GET/rebuild/
    raw deletion/manifest change. Phải fit controller polling vào8GiB trước start.
12. **Handoff:** exact measured new costs, old known lower-bound/unknown tail,
    output/input/prefix hashes, actual test/audit result, V06, next release gate.

256GiB là **ngân sách đọc**, không phải thêm256GiB disk lưu data. Mọi temp/
payload còn chịu original caps. Không có hành động nào trong§6 được thực thi
bởi metadata audit vừa xong; chỉ owner approval mới cho phép chốt source và
activation packet DR1 theo đúng những giới hạn này.

## 7. DR1 approved execution

Owner reply **"Duyệt hết nhé, bạn làm tiếp"** approves the exact§6 proposal
as committed at3b46b0d. Its historical CHƯA DUYỆT wording is preserved as the
approval target, not a current blocker. No further approval is needed for
in-scope source fixes/tests/pre-start validation. One extra worker only;
after it starts there is no corrective retry authority.

Implementation uses additive `a1_db_prefix` and a separately frozen DR1
controller/worker. Original DB/WAL are read-only bind mounts; a new scratch
copy is hashed while copying and rehashed on both sides. WAL replay only on
the copy. All retained canonical fields, provenance, native exact Decimal,
market digest and ingest ordinal must match the original ordered source
stream. A count or matching stat alone cannot authorize skipping inserts.
Prefix must end at an atomic source row-group boundary. A durable proof and
remaining-fit receipt precede the first forward INSERT. No full rebuild path.

Old full-worker CPU is bounded using exact Docker StartedAt/FinishedAt times2
CPUs plus two cgroup-period allowances, not its stale progress CPU sample.
Old read lower-bound/UNKNOWN terminal tail is retained separately from the
new256GiB grant. Conservative prep/test and controller reservations count
against the unchanged CPU/temp/output totals. Fresh bounded codec/pipeline
measurement is required because the new recovery path changes the pipeline;
R2 is evidence, not a substitute for new matching qualification.

Actual test/start/result receipts are appended after verification, never
pre-labelled PASS. Acceptance stays private, no manifest/endpoint promotion.

Pre-start verification14Nov10:38UTC:

- Ordinary-slot stdlib regression **89PASS/0skip** (2.546s).
- Existing host libraries DuckDB1.5.5/Arrow24.0.0:13prefix/pipeline fixtures
  PASS (3.167s), then complete **121PASS/0skip** (10.883s), each codec run
  capped2CPU/4GiB/<=120CPU-s. No venv change. Host Arrow24 is NOT the image's
  Arrow20 qualification; the sole worker still repeats all121tests on pinned
  DuckDB1.5.5/Arrow20.0.0 before reading real retained DB.
- Pre-start failures retained in conversation: timestamp nanosecond parsing/
  polling fit caught and fixed by stdlib tests; one host test invocation used
  wrong argv0 and could not find venv libraries, fixed without installation.
  These are preparation, no extra container starts.
- Scratch crash/WAL replay, source-field/ordinal/schema/boundary mismatches,
  no-forward-insert after fit failure, immutable original hashes all covered.
- DR1 uses conservative non-refundable prep reserve1200CPU-s/1GiBread plus
  post-old-audit120CPU-s. Stopped worker lifetime bound15140CPU-s, not the
  stale10843CPU sample. Old registration3350CPU already includes its original
  controller reservation. New controller1200CPU/8GiBread inside total caps.
- Six small S1 API projections are re-proved against pinned journal/raw to
  avoid trusting unpinned orphan snapshot receipts; no GET/T1 re-conversion.
- Controller30s inspect/60s host admission; worker hard watchdog10s and bounded
  main-thread2s guards unchanged. Measured transport read-fit must pass before
  any activation/start; actual read/CPU still fenced throughout.
- Actual normal-slot admission10:38UTC: monitor healthy, active volume/bindings
  PASS, host22.57GB available RAM, volume1184811675648B/root206719123456B free.
  Stopped-worker CPU bound15140s; measured inspect213946B/host1447256B rchar.
  Remaining-window controller fit7748062184B <8589934592B read reserve.
  All43V06 frozen members still byte-identical to checkout; no V06 edits.

### Actual DR1 background start —14Nov2026

- Focused commits: `d501edc` exact DB-prefix/copy/WAL tests; `6db8ef9` authority/
  controller/worker; `4a639e0` approval/rules; `f073440` explicit sole-start cap.
  No push/merge. Unrelated dirty backlog preserved.
- Source commit `f07344048961577e8bae6e5a666a4b00be43ea00`,101members, ZIP
  `461ed4bf2623eef5e0c82d023d04944e1d775386796c1bd02c4bef85d82dd431`.
- Named finite service `primus-hmd-okx-a1-dr1-20261114.service` runs as Bobby
  through ordinary primus-build. Actual CID
  `b2d7da30c4433ed536014696f3647bead142ff4c511ab3e26f91e87f680b235c`,
  started **10:39:53.882837984UTC**. Single extra start CONSUMED; no retry.
- Actual Docker+kernel+exact mounts PASS, original `/old` RO. Worker2CPU/4GiB,
  noSwap/networknone/read-only root/cap-dropALL/NNP/128PIDs/restartno.
- **121actual image fixtures PASS/0skip**,23.3075wall-s/17.045913CPU-s,
  DuckDB1.5.5/Arrow20.0.0. This is startup qualification, NOT full acceptance.
- Registration conservatively debits **21010CPU-s** from unchanged110000total;
  new read debit **9663676416B** =prep1GiB+controller8GiB reserved. Old read
  ledger retained lower-bound>=223636035593B+UNKNOWN tail, not zero/refunded.
- 10:41:46UTC worker stage `ALL248_RAW_LEDGER_PART_HASHES`, charged CPU21071.43s,
  read17081484824B includes reservations, RSSpeak248152KiB. DB-prefix proof/
  remaining-fit/full acceptance/benchmark not completed, no false PASS.
- Actual subsequent inspect: DR1 and V06 running/noOOM/restarts0. V06 capture3
  has7692780new rows/25669pages at10:40:26UTC,0revisions/0quarantine; two proved
  dated-ID source-unavailable dispositions retained, not EOF/full history.
- New DR1 runtime only: temp10059776B/output3952640B, physical14012416B at
  handoff; source/pilot/receipts active, no safe/authorized cleanup yet.
  Physical volume/dev/sda1184723480576B free, root/dev/vda1206719668224B free.
- Manifest remains `dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8`.
  No GET/image build/install/user-environment/endpoint/raw deletion.

Next transition is automatic **inside this same worker and grant**:
source proof -> hash-copy/replay only scratch DB -> complete exact prefix ->
durable remaining-fit -> conditional forward reconciliation/full benchmark.
On mismatch or insufficient fit it stops and retains evidence; no retry or
full rebuild fallback. Service-active alone is not progress/acceptance evidence.
Runtime receipts:
`/srv/primus/historical-market-data/state/okx_historical/phase_h06_acceptance/20261114-A1-DR1-v1/`.

## 8. Ordered-goal handoff preparation —14Nov2026

1. **Status/approval:** owner auto-approves the recommended ordered completion
   scope in the active goal. Current work here is additive source and tiny
   tests/read-only checks, NOT a fresh DR1 start or runtime publication.
2. **Objective:** make a settled DR1 result usable by the publication stage
   without manufacturing an old N02 success envelope or trusting live progress.
3. **Scope/non-goals:** exact current DR1 plus V06 manifest-pin interlock.
   No DB/payload scan/write, provider request, restart, manifest/ACL/venv change,
   image build, deletion, timer or other-project mutation.
4. **Inputs:** independently observed immutable activation/registration/launch/
   fixture/profile/all248hash receipt pins; fresh exact-ID Docker inspection;
   eventual prefix/fit/candidate/terminal/controller receipts. Missing is STOP
   after actual exit; a live worker is WAIT, not inferred failure.
5. **Detailed authority:** implementation_plan.md ordered goal and H06/H07/H10;
   detailed requirements guide§§26,29 and phase H10. All prior DR1 limits and
   original UNKNOWN old-read tail/costs are preserved.
6. **Deliverables/reuse:** additive `tools/okx_overnight/dr1_release_handoff.py`
   and `tests/test_okx_dr1_release_handoff.py`. Reuse DR1 actual Docker/kernel/
   mount validator, terminal gate, exact numeric/schema contract and existing
   publication gates. The old N03/N02 receipt contract remains unchanged.
7. **Ordered work:** live exact-ID inspect -> WAIT or bounded final metadata
   validation -> immutable private handoff -> independently budgeted actual
   wheel/link/hash/ACL/user gates -> exact CAS -> post-CAS smoke. Last two
   steps are still NOT_RUN, never consequences of a source-only fixture PASS.
8. **Tests:**38tiny stdlib regression tests PASS/0skip,0.185s in the final
   matching invocation. Includes DR1 new16fixtures plus existing DR1/N03/
   execution-profile checks: malformed/missing receipts, immutable pins,
   nonzero/OOM/restart, kernel/mount changes, exact DB/WAL prefix identity,
   failed fit/cap overage, source counts/precision/gap/duplicates, six actual
   benchmark windows/cursor and disjoint reference intervals. Synthetic facts
   do NOT certify live acceptance, isolation or publication.
9. **Runtime/resource gate:** read-only literal command
   `python3 -B -m tools.okx_overnight.dr1_release_handoff --check` from the repo
   as Bobby. At most one exact two-CID inspect/20s/1MiB response; on terminal,
   only12named receipt files,≤1MiB each/4MiB aggregate, zero payload/DB reads.
   No new heavy job/slot exception, old-ledger refund or worker budget change.
10. **Exit:** source preparation/test gate PASS. Actual read-only check returned
    `WAIT_EXACT_DR1_WORKER_LIVE`,0receipt bytes/0payload reads/0runtime writes.
    Full A1/consumer release remains unproven; do not record it as completed.
11. **Risks/stop:** BOTH frozen workers enforce the whole manifest pin. A
    non-book-only CAS would still invalidate running V06. Fresh exact-ID
    terminal/quiescence of both is mandatory before publication; never use a
    free heavy slot or a V06-independent writer lease as substitute. A failed
    V06 terminal permits quiescence only, NOT V06 data publication/EOF/retry.
12. **Handoff:** phase transitions in owner-approved scope need no repeated
    generic approval, but their exact finite packets and real acceptance must
    be registered before execution. All runtime publication/commissioning/
    H09A work still pending. Preserve immutable originals/partial evidence;
    this preparation has no safe/authorized runtime cleanup target.

## 9. DR1 private package and published wheel reuse —14Nov2026

1. **Status/approval:** additive SOURCE_PREPARATION_COMPLETE under the owner's
   ordered auto-approved H06/H07/H10 goal. Runtime package/controller/CAS is
   NOT_RUN; this does not activate a new clock or restart either worker.
2. **Objective:** consume real DR1 final receipts and reuse existing reader/
   Parquet machinery, avoiding unnecessary wheel/image builds or N02 forgery.
3. **Scope/non-goals:** new dr1_release_package module and tiny fixtures only;
   no GET, DB scan, runtime payload conversion, ACL/CAS/timer, install, deletion,
   source hotpatch, new start or old cost/deadline/counter renewal.
4. **Inputs:** exact settled DR1 metadata/startup pins plus fresh actual DR1
   and V06 inspections; full frozen reader/test source pins and unchanged
   canonical manifest. A live pin holder stops preparation before file writes.
5. **Detailed guide:** implementation_plan ordered H06/H07 -> H10 stages;
   unified requirements guide H10/sections26,29; this recovery guide section8.
6. **Deliverables/reuse:** tools/okx_overnight/dr1_release_package.py and
   tests/test_okx_dr1_release_package.py. Reuse existing n03_artifact,
   n03_shadow, n03_package child/probe helpers and n03_projection catalogue/
   additive manifest helpers unchanged; no fork of loader/Parquet formats.
7. **Ordered work:** genuine terminal/hash chain -> pure private descriptor
   projection -> exact published wheel and frozen-code audit -> bounded real
   wheel regression -> full index/shard hash+same-device links -> eight
   bounded private native-series/cursor queries. These source paths never
   grant ACL/CAS authority; the actual qualified successor still owns those.
8. **Tests/results:**67 tiny stdlib regressions PASS/0skip,0.590s with existing
   /home/bobby/pool_alpha/.venv/bin/python -B; no env change. Includes13new
   tests plus existing DR1 handoff, N03 projection/artifact/package/shadow.
   Initial /usr/bin/python3 run failed import because it is3.10/no tomllib;
   no dependency was installed or version gate weakened. One synthetic
   stopped-container fixture lacked Pid0; fixed the fixture, not production
   terminal validation. Neither earlier failure counted as a passing run.
9. **Actual bounded evidence:** read the already-public rc12 wheel110120B,
   SHAfd95ac1de9b0861254d54f0850854f1600bd4e4953b54c928c3fc579dc280c14;
   all25 Python reader members match current source exactly, nonbook reader
   included. No build/extraction/install and no market-payload read. Its
   published reference must be checked again under the successor's live pin.
   In-memory deterministic code-only source-bundle preview includes148members/
   25reader modules; no bundle/runtime file was written, secrets/state excluded.
10. **Exit/runtime gate:** SOURCE tests PASS only. No successor starts/clock/
    runtime directory were created. Real package requires a separately
    registered finite controller/profile/cost envelope within the auto-approved
    goal, ordinary build admission and BOTH pin holders actually terminal.
11. **Risks/stop:** wrong/missing final receipt, live worker, changed wheel or
    source, non-identical code, wrong metadata/dependencies, existing dataset,
    EXDEV or hash/count mismatch stop and retain. Pinned image Arrow20/
    pandas2.2 compatibility is explicitly NOT consumer dependency certification;
    actual Bobby and Thanhvuong must still prove Arrow24/pandas2.3.3 endpoint
    access and deny paths before publication is considered completed.
12. **Handoff/cleanup:** implement/qualify successor orchestration; after real
    acceptance, run private package -> post-ACL full hashes -> actual users ->
    exact one-dataset CAS -> post-CAS smoke. Existing rc12 code can be reused
    only while identical. No safe authorized cleanup target in this source
    round; keep all DR1/V06 raw/checkpoints/partial DB and old failure evidence.

## 10. DR1-P1 orchestration prepared —14Nov2026, not activated

[Twelve-field publication packet](OKX_DR1_PUBLICATION_PACKET_20261114.md)
now defines the separate finite controller/package/user stage under the
auto-approved ordered goal, with exact code/manifest/caps registration.
120 tiny source tests PASS/0skip,1.653s; new read-only actual check WAITs for
BOTH live workers. No P1 activation/runtime/start/ACL/CAS or env change.
Physical common-mount links/rename avoid the bind-mount EXDEV trap; the
new explicit probe profile does not renew expired N03. All genuine DR1
full-acceptance and actual-user gates remain required. Existing101/43-member
DR1/V06 frozen closures still match with zero drift; no worker hotpatch.
