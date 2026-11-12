# OKX — gói đêm N, năm chặng tự nối tiếp — 13/11/2026

**Trạng thái: PROPOSED / PENDING_OWNER_APPROVAL / NOT_ACTIVATED.**
Đây là gói để Bobby duyệt một lần, chưa phải quyền chạy mới. Chỉ soạn/rà tài
liệu và commit cục bộ trong lượt đề xuất; không tạo goal, fetch, resume, publish,
cài môi trường hay bật timer. R4 hiện tại tiếp tục theo đúng quyền cũ.

## 1. Chốt phạm vi và ý nghĩa của một lần duyệt

Sau khi Bobby duyệt **toàn bộ gói N này và yêu cầu bắt đầu goal**, N01 → N02 →
N03 → N04 → N05 được phép tự chuyển chặng khi đủ exit criteria; không hỏi lại
chỉ vì chuyển phase, sinh hash kết quả mới hoặc sửa lỗi kỹ thuật thuộc allowlist.
Đây là một composite approval cụ thể, thay yêu cầu xin riêng từng B/R sub-gate
**chỉ trong năm card dưới đây**, không phải auto-approve mọi thao tác trên host.

| Chặng | Map vào plan hiện hữu | Kết quả phải có |
| --- | --- | --- |
| N01 | H06/H07, T1 completion | Đủ 248/248 file, writer dừng sạch; reuse checkpoint/raw |
| N02 | A1 đã duyệt | Acceptance toàn kỳ và benchmark thật, không chỉ fixtures |
| N03 | H06/H07 consumer release | Thêm endpoint non-book, wheel/contract và smoke hai user |
| N04 | H10, phạm vi operations bên dưới | Incremental REST/archive hữu hạn mỗi chu kỳ, giám sát và gap ledger |
| N05 | H09A seed/capacity | Inventory bảy ngày; pilot **một ngày** 2025 đủ sáu nhóm book |

Không tuyên bố toàn bộ H01–H10, full-2025, full-history Nitro, mọi economic
factor hoặc integrations QuantBT đã hoàn tất chỉ vì gói N hoàn tất. Công bố
contract cho QuantBT; không sửa code/venv của QuantBT, Portal hoặc project khác.

## 2. Baseline đã kiểm tra, không phải kết quả của gói mới

- Repo `/srv/primus/src/historical-market-data`, shortcut
  `/home/bobby/historical_market_data`, nhánh `feat/option-ingestion`.
  Baseline source khi soạn: `4acdb86`; dirty backlog không thuộc gói phải giữ.
- Lúc **01:02 VN 13/11/2026**, progress R4 là **167/248**, raw đã capture168;
  không có failure trong progress. Inspect độc lập sau đó: running,
  OOM=false, restart0. Running không phải terminal exit0 hoặc full acceptance.
- R4 bắt đầu21:11:57VN12/11, deadline cũ02:11:57VN13/11. Không hotpatch,
  stop/kill/recreate R4 hoặc sửa consumed registration chỉ để chuyển sang gói N.
- B0 vẫn `pass_with_accepted_waivers`; không đổi disposition này thành PASS.
- Stat vật lý lúc18:03:55UTC12/11: volume available1,253,775,691,776bytes;
  sau reserve305GiB còn926,284,435,456bytes. Đây là available, không phải
  tổng dung lượng hay quota riêng. Local filesystem cũng phải còn105GiB.
- Sáu nhóm book30ngày: compressed raw31,063,854,968bytes,
  Parquet38,295,054,125bytes, ratio1.232785. Không giả định Parquet nhỏ hơn ZIP.
  Ước lượng650ngày còn thiếu, giữ cả raw:1,502,776,363,682bytes; **không đủ
  disk khả dụng**. Đây là ngoại suy mẫu, không phải forecast bảo đảm.

### Chuỗi pin gốc phải giữ

| Input | SHA256 / identity |
| --- | --- |
| Original T1 registration | `763c2d620c92a4d99f7bea7b630d71d99d327b3726d7803d0a401f35ffed8baf` |
| 248-file inventory | `adfbe58ac7f50c94573436778e9d89d453ab533663cec8f1c33eed7d7159fdeb` |
| S1 result | `8cc9e9a142d66944ab80d3289a285991a8ade162d0ff12b4dc50cded00a3aec6` |
| Canonical manifest trước N03 | `185e9d173ff7c6d411f142ef39bcb108595dcdeef281bcf609d12e362c96064a` |
| Volume policy | `40da865dbb24ecf99ea24ea2cf9c178e595db3b6e2d237d5af2f6973dbce13f9` |
| Volume UUID | `d6f27697-65af-4e65-8b24-78f735ccd84e` |
| Existing image | `sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45` |
| Running R4 CID | `88087f553fae9a059764115fa239ef0ebe457d09debaa42c7691996c5d0c38e4` |
| R4 registration | `f7f60b07be353a36536fc53a720c10794dccb53c48307b8dbe14a74cf559df9c` |
| R4 launch | `3dade56544e6d63aca61b097c45b17d96dd65b277ecb0c336fe1727b2c964686` |
| R4 frozen ZIP | `865aef6d0b4e17e66f770e40a27f7eb95b0d4cf0d178e8876f888475a04acbaf` |

Khi activation: kiểm lại pin, namespace/mount/security, monitor mới, five heavy
locks và mọi giá trị settled. Hash terminal của R4/N01, source/wheel/candidate
chưa có được **tính, review và đóng băng theo chuỗi input này**; không bịa hash
trước, không cần hỏi lại chỉ vì hash mới được sinh. Mọi source amendment có
registration riêng, link về predecessor; không sửa bytes/receipts gốc.

## 3. Ngân sách tổng và điều phối — tất cả là đề xuất mới trừ A1

Một activation duy nhất; thời hạn cả gói là **min(start +14giờ,
22:00VN13/11/2026)**. Nếu duyệt sau mốc tuyệt đối đó thì gói hết hiệu lực.
Đây là hard safety deadline, không phải hứa hoàn tất sau14giờ. CPU, IO, output,
thời gian retry/queue/finalization đều debit; không reset khi đổi process/goal.

| Chặng | CPU / RAM / wall tổng | CPU-giây cộng dồn | IO / disk / network |
| --- | --- | ---: | --- |
| N01 | 2CPU /2GiB /8h, kể cả đợi R4 | **60,000 capture TOTAL**, gồm mọi lượt cũ | Rehash64GiB; capture output48GiB TOTAL; giữ600GET/24REST/2GiBresponse cũ |
| N02 | 2CPU /4GiB /3h | 15,000 | A1 cũ: read256GiB, temp64GiB, output24GiB; offline |
| N03 | 1CPU /2GiB /30phút | 1,800 | Read128GiB; wheel/index/report512MiB; offline |
| N04 commissioning | 1CPU /2GiB /45phút | 1,800 | Read16GiB, temp1GiB, output1GiB; ≤1,200GET/128MiB response |
| N05 | 2CPU /4GiB /90phút | 7,200 | ≤60GET/8GiBresponse; read/expanded64GiB; raw8GiB + Parquet/temp16GiB |

- Tổng ceiling CPU các chặng **85,800CPU-s**, **đã gồm lịch sử capture**,
  không phải85,800s cấp thêm. N01 trừ mọi actual cost đã dùng tới terminal R4,
  không dùng lại sample cũ để hạ debit. Các chặng không mượn quota của nhau.
  Đây là tổng finite cards, không bao gồm service sau commissioning: service
  có ledger8,000CPU-s/UTCday riêng tại N04. Trong cửa sổ≤14h có tối đa2UTCday;
  tổng bảo thủ finite+ongoing trong cửa sổ≤**101,800CPU-s**, gồm old capture.
  Commissioning bị kiểm cả phase cap và first-day cap, không tính thành hai
  lần CPU thực đã dùng. Sau deadline, chỉ timers đã accepted được tiếp tục
  theo policy N04; finite worker/controller của gói phải dừng.
- N01 nâng riêng capture20,000→60,000CPU-s và12→48GiB all-output; chỉ worker
  kế tiếp sau terminal mới dùng. SQLite ledger on-disk≤2GiB/file, tổng mọi
  output của file≤4GiB incl ledger/journal/partials; vẫn RAM2GiB, không mmap
  toàn ledger. Legacy defaults không đổi. Các giá trị này **chưa được duyệt**.
- N02 giữ nguyên mọi số A1 đã duyệt; gói N chỉ đề xuất thêm recovery hữu hạn
  theo§4, không xin cấp lại/nhân đôi A1. Pilot A1 vẫn phải chứng minh full work
  có thể nằm trong trần; nếu không đủ thì dừng, không tự tăng trần.
- Chỉ **một heavy HMD job**; test/publish/heavy scan không chạy cùng writer.
  Có thể chuẩn bị code/docs/fixtures nhẹ và xem metadata song song. Existing
  collectors nhẹ giữ profile hiện hữu, không stop/cap các phiên khác.
- Tất cả worker swap0, PIDs≤128, existing image không build/pull; RO root,
  cap-dropALL/no-new-privileges, source frozen không bind checkout writable.
  Shared build slice vẫn aggregate3CPU/8GiB, không nhân theo số worker.
- Admission heavy worker cần host MemAvailable≥8GiB; khi chạy phải giữ≥4GiB
  qua watchdog≤30s. Không đủ thì không start/pause forward work và stop sạch
  trong finalization reserve nếu không hồi phục; không kill job khác để lấy RAM.
- Dự phòng tối đa **208GiB mới** trên volume cho các trần đồng thời gồm cả
  growth/temp N04; đây là reservation bảo thủ, không phải dự báo sẽ chiếm hết.
  Chỉ admit khi free sau reservation vẫn≥305GiB, local≥105GiB, inode≥100k
  mỗi filesystem. Root mới≤256MiB; bulk/spill trên volume, log có rotation.
- Runtime/market data chỉ trong dedicated root và physical volume đã chấp
  thuận; không đặt CSV/Parquet/SQLite runtime vào repo hoặc `/tmp` trên vda1.
- Để lại≥60wall/60CPU-s và8MiB report mỗi chặng; hết phần làm việc thì đóng
  receipt trước khi trần cưỡng chế. Global controller cũng tính vào phase ledger.

### Test slot: xin duyệt ngoại lệ mới, hữu hạn, ngay trong gói này

Mặc định chạy qua Bobby `/usr/local/bin/primus-build -- ...`, queue hữu hạn
≤15phút, không sudo launcher. Nếu slot vẫn bận và đủ host/cgroup headroom,
gói N đề xuất tối đa **4 unit test ngoại lệ cho cả gói**, mỗi unit
1CPU/2GiB/noSwap/no-network/300wall/240CPU-s/16MiB output. Tổng≤1,200wall/
960CPU-s/64MiB, **debit trong quota phase, không cộng thêm**. Mỗi lần freeze
command + source/test hashes + one-use marker; unit nằm trong shared
`primus-build.slice`3CPU/8GiB, không chạy khi heavy capture còn active.
Không đụng phiên Git/lock đang được user khác dùng; không tái dùng ngoại lệ cũ
đã consumed, không có lần thứ5. Nếu slice/host không đủ thì đợi hoặc dừng.
Đây là thay đổi policy cần Bobby duyệt cùng gói, chưa được phép thực thi.

## 4. Quyền tự sửa, retry, pin và điểm dừng

- Cho phép sửa source HMD về harness/import/namespace check, path/hardlink
  cùng physical mount, ghép status/report, streaming parse/sort và SQLite
  disk sizing **trong đúng caps trên**. Không thay schema/unit/precision,
  selection semantics, giá trị raw, source-proof policy hoặc quality gates.
- Mỗi chặng tối đa **2 lần khởi chạy worker trong gói**: initial + một
  corrective retry. R4 đang chạy là predecessor, không phải worker mới của N.
  N01 chỉ được successor sau R4 dừng sạch: đã đủ248, hoặc có receipt guard
  CPU/wall/output/on-disk SQLite capacity với mọi chi phí/locks được settled.
  Nếu R4 đã đủ248 thì bỏ successor, đi thẳng N02; không download lại cho đẹp log.
- Retry chỉ sau terminal đã xác minh, failure thuộc allowlist kỹ thuật trên,
  giữ evidence/partials và toàn bộ costs, matching regression pass, đăng ký
  generation mới. Dùng **cùng phase clock/quota**, không thêm thời gian.
  Chặng fail data gate không được retry chỉ để biến FAIL thành PASS.
- Complete files: hash/reuse đúng inode/source; không GET/convert lại.
  Incomplete partials giữ nguyên, không coi EOF. Được xử lý lại chỉ file chưa
  commit vào destination mới, charge đủ old+new output; không xoá để né cap.
- Future input/result pins được derive từ accepted predecessor. Prior manifest
  phải là baseline§2 hoặc kết quả CAS của chính gói N đã ghi nhận; không adopt
  mutable latest. Chỉ cho đọc tiếp external manifest drift nếu chứng minh diff
  **duy nhất** Binance daily `audit_sha256` và top-level `updated_at`, giữ cả hai
  bản và chứng cứ. Bất kỳ dataset/contract/build/policy/ACL khác drift: dừng.
  Reader selected snapshot/policy/hash vẫn pinned; read-repin không phải CAS.
- **Dừng và báo, không auto-duyệt:** OOM/137/forced kill/reboot, mất accounting,
  source/CRC/hash sai, overflow hay schema/unit chưa được khai báo, conflicting
  values chưa có revision policy, thiếu source proof, sai mount/ACL, hết cap/
  deadline/attempts, unavailable required source hoặc thiếu nguồn lực thực tế.
  Monitor không healthy thì pause forward IO≤300s trong clock cũ, hết thì stop.
- Không signal/kill job khác, steal/unlink lock, nới global resource policy,
  mua data, dùng private/trading API, in secret, đổi account/SSH/fstab/mount.
- Local commits sau từng nhóm source/test/docs đã kiểm chứng; stage allowlist,
  giữ dirty backlog. Không push/merge/reset/checkout branches trong gói này.
- Chỉ dọn scratch/spill do chính gói tạo sau accepted readback, writer đóng và
  proof không còn reference. Exact allowlist/bytes freed vào cleanup receipt.
  Không xoá original raw, failed evidence/partials, canonical hoặc retained
  snapshots; không Docker-wide prune. Nếu chưa đủ gate thì báo0reclaimed.

<a id="n01"></a>
## N01 — hoàn tất T1 từ checkpoint, không tải lại

1. **Status/approval/action:** PROPOSED, runtime chưa kích hoạt; successor
   authority mới theo§3–4, không sửa quyền R4 đã consumed.
2. **Mục tiêu:** ordered248/248 đầy đủ, source-qualified, receipt và exit sạch;
   exact per-file totals, costs và lỗi được công bố cho N02.
3. **Scope/non-goals:** đúng248 input T1, sáu ETH/BETH trade groups và hai
   delivery/options bar groups, UTC05/10–03/11/2026. Không book/BTC/date mới.
4. **Prerequisites/inputs:** pins§2; exact R4 terminal/receipt/costs; predecessor
  158-prefix, complete prefix mới và8overlap proofs; fresh monitor/volume/locks.
5. **Guide/conformance:** [completion/R4-S](OKX_S1_T1_COMPLETION_PACKET_20261112.md#r4-s-sqlite-capacity-repair),
   [H06/H07 source/card](OKX_H06_H10_CONTINUATION_20261112.md), unified guide
   §§18,20,22,26,28.13; archive calendarUTC+8 khác book bucketUTC.
6. **Deliverables/reuse:** reuse HistoryJournal, nonbook_r4/recovery/archive;
   proposed source dưới `tools/okx_overnight/`, matching tests, exclusive
   amendment/registration/frozen ZIP/checkpoint/result/counters trong private state.
7. **Thứ tự:** observe R4 → verify terminal → settle/account → hash complete
   prefix → bounded matching tests → freeze next generation nếu cần → qualify
   một incomplete file → tiếp các incomplete còn lại → disk-before-checkpoint.
8. **Tests/actual:** require no-reset/reuse/tamper/crash/known-stop/noOOM,
   exact Decimal V2/legacy/EOF/CRC/unit/overlap và regression source phù hợp.
   Actual N01: **NOT_RUN**; old331PASS không phải fresh matching proof.
9. **Runtime/resources/write gate:** N01 row§3; total60kCPU/48GiB bao gồm
   mọi predecessor/partial. Launcher kế tiếp **chưa có**; phải implement/test,
   ghi exact argv/CID/image/source/pins trước activation; không copy lệnh R4 cũ.
10. **Exit:** actual clean terminal, complete ordered248, total counters khớp
    durable receipts, no unresolved conflicts. Progress248 một mình không đủ.
11. **Risks/stop/recovery:**§4, không adopt partial. Guard-stop được successor
    hữu hạn; unclean/OOM/source failure thì dừng, không force ledger completed.
12. **Evidence/next:** append sanitized status/per-file rows/parts/hash/cost/
    disk receipts; N01 PASS tự sang N02. Capture hoàn tất chưa phải release.

<a id="n02"></a>
## N02 — A1 acceptance toàn kỳ và benchmark DuckDB/RAM

1. **Status/approval/action:** A1 numerical grant đã APPROVED; execution còn
   NOT_ACTIVATED. Gói N xin delegation và tối đa2starts cùng ngân sách.
2. **Mục tiêu:** xác minh dữ liệu thật, tạo exact sorted canonical candidate
   và đo query/page/cursor/IO/RSS; có báo cáo PASS/FAIL độc lập capture.
3. **Scope/non-goals:** completed T1 + S1 và accepted references trong đúng
   intervals; offline. Không GET, consumer install, publish hay raw prune.
4. **Prerequisites/inputs:** N01 PASS/clean terminal; immutable final inventory,
   receipts/SHA/size; S1 fixed revision; reference hai khoảng riêng, không bridge.
5. **Guide/conformance:** [A1 12-field card và caps đã duyệt](OKX_S1_T1_ACCEPTANCE_BENCHMARK_PACKET_20261112.md),
   [contract](docs/OKX_NONBOOK_CONSUMER_CONTRACT_V1.md), unified guide§§22,26,28.13.
6. **Deliverables/reuse:** nonbook_acceptance/history_snapshot/project_snapshot,
   shard metadata index và private candidate, full audit + benchmark.json;
   không index một row/event vào public SQLite hoặc dựng catalog service mới.
7. **Thứ tự:** metadata readiness → meter final sizes → included pilot≤16parts/
  65,536rows → fit test → hash/EOF/provenance/numeric checks → cross-file
   reconcile → streaming compact/index → exact readback → query benchmark.
8. **Tests/actual:** stale pin/writer/precision/cursor/bytes/IO guards; legacy
   endpoints, cross-file equal duplicates counted, conflicting values block.
   Bar continuity theo declared interval; trade silence không là gap nến.
   Actual N02/full benchmark: **NOT_RUN**; không dùng fixtures làm data PASS.
9. **Runtime/resources/write gate:** đúng2CPU/4GiB/3h/15kCPU/read256GiB/
   temp64GiB/output24GiB/index256MiB; pilot600wall/600CPU/4GiBread/512MiBtemp/
  256MiBoutput **included**. Không có executable A1 launcher hiện tại.
10. **Exit:** full audit + real benchmark PASS, exact coverage/gaps/provenance
    và no-float native units; memory/IO/temp đo thật trong caps, manifest giữ nguyên.
11. **Risks/stop/recovery:** pilot estimate không fit thì STOP, không nới A1.
    Streaming source optimization được regression trước worker mới; fail chất
    lượng hoặc chưa reconcile đủ không được partial PASS để sang publication.
12. **Evidence/next:** CPU/wall/RSS/cgroup peak/logical reads/device IO/temp,
    prune counts, dense/sparse5m/1h/24h, cursor resume và exact sample agreement.
    Không drop host caches; không gọi warm run là cold. PASS tự sang N03.

<a id="n03"></a>
## N03 — công bố endpoint S1/T1 và docs hai Linux user

1. **Status/approval/action:** PROPOSED additive R/publication; không phải
   công bố ngay trong lượt viết card này.
2. **Mục tiêu:** consumer đọc được accepted non-book snapshot bằng bounded
   reader, docs/contract/wheel rõ ràng, endpoints cũ không đổi semantics.
3. **Scope/non-goals:** thêm **chỉ** `okx_nonbook_history_v1` và
   `hmd-okx-nonbook-history-v1`; không thay entry data khác, không .venv/kernel
   install, endpoint proxy/network service mới hoặc QuantBT code integration.
4. **Prerequisites/inputs:** N02 PASS; exact report/candidate/index/profile/
   wheel/source SHA; manifest chain§2/§4; both-user dependencies đủ cho probe.
5. **Guide/conformance:** [consumer contract](docs/OKX_NONBOOK_CONSUMER_CONTRACT_V1.md),
   [R retained-snapshot pattern](OKX_H10R_NATIVE_RELEASE_20261111.md), unified
   guide§§22,26,28.13. Không tái chạy consumed R/L/QR launcher.
6. **Deliverables/reuse:** existing snapshot_catalog + manifest lock/CAS;
   pinned code-only offline wheel, release descriptor, quality/coverage/index;
   repo docs cho Bobby và Thanhvuong với own pool_alpha/venv của mỗi user.
7. **Thứ tự:** offline wheel bằng pinned local backend → installed-wheel tests
   trong isolated scratch → same-volume shadow/hardlinks → actual user read/
   denied-write/private-state probes → reviewed exact diff → CAS → public smoke.
8. **Tests/actual:** old loaders unchanged; exact Decimal, time range, projection,
   chunk/cursor/retained pin, no lost trade IDs, tamper/path/ACL deny, manifest
   negative gates. Actual new wheel/publication/user probes: **NOT_RUN**.
9. **Runtime/resources/write gate:** N03 row§3. Bulk payload reuse bằng verified
   physical same-filesystem links; no payload copy. Scoped canonical reader GID996
   read/traverse only, không sửa group membership/home ACL hay private state access.
10. **Exit:** đúng additive CAS, source/result-derived hashes đã frozen,
    public smoke/both users PASS, all prior entries byte-equivalent về semantics.
11. **Risks/stop/recovery:** before CAS lỗi thuộc§4 được correction retry;
    CAS thành công rồi smoke fail: giữ snapshot/evidence, STOP điều tra,
    không rollback manifest hoặc lặp CAS để che lỗi. Không tự cài reader cho user.
12. **Evidence/next:** manifest before/after SHA, diff, wheel checksum, actual
    examples/coverage/limits và read/deny receipt; N03 PASS tự sang N04.
    Wheel được công bố không đồng nghĩa đã được cài trong notebook đang mở.

<a id="n04"></a>
## N04 — H10 incremental, backlog ledger và vận hành có trần

1. **Status/approval/action:** PROPOSED runtime + **new ongoing scheduler
   authority** chỉ cho ETH public datasets dưới đây. Approval gói N bao gồm
   hành vi sau goal; không mượn quota pilot/R/S1/T1 đã consumed.
2. **Mục tiêu:** dữ liệu mới có incremental/overlap, revision/gap/heartbeat,
   snapshot acceptance trước publish; archive backlog có oldest-first cursor,
   không pretend gap từ04/11 tới activation đã được lấp bằng một lần gọi.
3. **Scope/non-goals:** đúng S1 mark2swap/OHLCV4series; ETH-USD index, funding
  2swap/borrowETH-USDT; released ETH RFQ packages/Nitro spread histories.
   Archive queue đúng8T1groups, tối đa **một ngày đóng/UTCday** từ completed
   boundary đến yesterday. Không tải mới orderbook, BTC-only universe, WS
   daemon, private RFQ quotes, full-history Nitro claim hoặc Tardis trả phí.
4. **Prerequisites/inputs:** N03 PASS; published L/QR/N03 snapshot chain,
   exact frozen stopped liquidity ledger/pending217watermark rechecked at
   activation, no active old pilot. Giữ lịch sử old quota/EOF/observation gaps.
5. **Guide/conformance:** [operations source/revision policy](OKX_S1_T1_ACCEPTANCE_READER_OPERATIONS_20261112.md#consumer-and-operations-handoff),
   [H10 và remaining ledger](OKX_H06_H10_CONTINUATION_20261112.md), unified
   guide§§18,20,22,26,28.13. Public prints không phải historical firm quotes.
6. **Deliverables/reuse:** history_operations/capture_cycle/HistoryJournal,
   fixed-watermark snapshot_catalog, sanitized Discord adapter đã có. Proposed
   code/config/tests trong `tools/okx_overnight/`, `configs/okx_overnight/`;
   exact services/timers và root-owned controls theo runtime gate bên dưới.
7. **Thứ tự:** fixtures → bounded drain pending offline → quality snapshot →
   REST catchup≤14ngày/series + closed-minute lag/5m overlap → archive planner
   và một BETH-trade canary file → acceptance/publication đúng dataset →
   enable timers → xác minh first cycles/heartbeat. Không skip gap/cursor để bắt
   đầu tại now; backlog chưa xử lý phải hiện rõ và tự resume trong daily caps.
8. **Tests/actual:** crash-before/afterfsync, recovery-beforeGET, strictly older
   RFQ cursor, duplicate/revision quarantine, no-progress/empty/pagecap not EOF,
   closed-dayUTC+8 vs bookUTC, max growth, quota UTC rollover, lock/mount/health
   failure. Actual commissioning/updater/new data: **NOT_RUN**.
9. **Runtime/resources/write gate:** commissioning row§3, first-call costs
   **also debit first UTCday ledger**. After commissioning: REST1CPU/1GiB,
   archive2CPU/2GiB, swap0,128PIDs, serialize heavy work; shared daily caps
   **3,000GET /1GiB responses /8,000CPU-s /4h active wall /64GiB reads /
  4GiB new output**, temp peak4GiB; ≥1.01s spacing incl retries. At most2GET
   attempts per logical item/cycle, no busy retry loop. Runtime/source processes
   not started by an unrestricted Compose profile. New unit names are exactly
   `primus-hmd-okx-eth-rest-incremental.service` + `.timer` (15min) and
   `primus-hmd-okx-eth-archive-incremental.service` + `.timer` (daily03:00UTC;
   source-not-ready stays pending). Installation allowed only those four files
   under `/etc/systemd/system/` and root-owned project controls under
   `/etc/primus-hmd-volume/okx-overnight-v1/`; no existing unit/global policy edit.
   Timer activation AFTER tests/canary, not merely unit creation. Code/argv/pins
   must be frozen first; these units **do not exist as new approved runtime yet**.
10. **Exit:** actual accepted REST first cycle, archive canary + backlog dry-run,
    timers/resource/alert/readonly smoke PASS, factual freshness/coverage ledger.
    Service enabled không chứng nhận toàn historical backlog hoàn tất.
11. **Risks/stop/recovery:** runtime cumulative new growth≤**32GiB** from N04
    baseline across days, incl raw/parts/snapshots/logs/failures; no daily reset
    of this growth ceiling. Daily quota renews once at UTC boundary by this NEW
    policy only, no carry credit/backdated debit. Stop on source/quality/pin/
    mount/OOM or growth ceiling, retain evidence. Native correction quarantined,
    affected series paused, no auto overwrite. Only publish accepted new
    snapshots for `okx_nonbook_history_v1`, `okx_core_history_v1`,
    `okx_rfq_public_executions_v1`, `okx_nitro_market_history_v1`; preserve old
    retained refs and other datasets. No timer auto-restart on failed worker;
    routine clean next cycle allowed, unresolved failing series stays blocked.
12. **Evidence/next:** first-cycle receipts, daily reserved/used counters, pending
    windows/known gaps, source-empty/EOF disposition, lag, RSS/CPU/disk and alert
    test without secret output; N04 declared-scope PASS tự sang N05. Timers
    tiếp tục dưới daily/growth caps sau gói; historical book tail/backfill ngoài
    N05 và broader H10 capabilities chưa có evidence vẫn ghi remaining.

<a id="n05"></a>
## N05 — H09A capacity sáu nhóm và seed một ngày năm 2025

1. **Status/approval/action:** PROPOSED finite capture/normalize/acceptance,
   private candidate; không toàn bộ2025 hoặc thêm ngày vào public manifest.
2. **Mục tiêu:** đo raw→Parquet/query/CPU/disk thực trên giai đoạn cũ, có đường
   backfill/resume ghép nối và capacity quyết định batch tiếp theo.
3. **Scope/non-goals:** catalog inventory **01–07/01/2025,42files**; chỉ fetch/
   convert **01/01/2025,6files**, bookUTC buckets: BETH-ETH,ETH-USDT,
   ETH-USD-SWAP,ETH-USDT-SWAP,ETH-USD-futureschain,ETH-USD-optionchain.
   Không tự chạy6ngày còn lại, BTC hoặc books trước2025. Current30dayfull-chain
   giữ nguyên, không thay bằng durable ATM copy.
4. **Prerequisites/inputs:** N04 commissioning PASS, no heavy writer/locks;
   qualified native source profile/past-only reference QR2025firstweek, catalog
   exact selected IDs/size/profile/availability trước GET; stage-specific hash pins.
5. **Guide/conformance:** [capacity source/tool](tools/liquidity_pilot/okx_capacity_six_groups.py),
   [H09A measured limits](OKX_H06_H10_CONTINUATION_20261112.md), unified guide
   §§22,26,28.13,44. Không công bố650ngày fit dựa vào một ngày nhẹ.
6. **Deliverables/reuse:** H02 transport/H03 numeric/H04 reader/H07 native
   profile, byte-pruned DuckDB; six-group inventory, per-file receipt,
   cursor/cost ledger, private candidate/report và next-batch capacity plan.
7. **Thứ tự:** stat all six groups → catalog/inventory → fit against reserves
   → stream compressed source từng file, không full CSV extract → exact numeric
   Parquet/CRC/units/replay/bootstrap/gap audit → query benchmark. Bounded ATM
   selection benchmark≤65,536messages dùng confirmed index1m đã hoàn tất,
   giữ held-leg coverage; không hạ cadence update, không ghi kho ATM thứ hai.
8. **Tests/actual:** source/archive/calendar/causal index/both rights/depth,
   cursor và quantity units; real6file numeric/replay readback + memory/query/
   whole-byte digest. Actual N05 capture/acceptance/estimate2025: **NOT_RUN**.
9. **Runtime/resources/write gate:** N05 row§3 incl retries/reference/catalog,
  1transfer,≥1.01s spacing,≤2attempts/file; decoded/read64GiB, raw8GiB và
   temp+Parquet16GiB,24GiB peak. Private project volume paths only; no accepted
   source re-download, original raw delete, public CAS hoặc next batch loop.
10. **Exit:** six-file acceptance PASS hoặc báo SOURCE_UNAVAILABLE/FAIL rõ
    ràng, actual earliest usable replay time/coverage/gaps và full capacity table.
    Gói complete chỉ khi declared six-file scope PASS; unavailable không tính PASS.
11. **Risks/stop/recovery:** thiếu snapshot bootstrap thì coverage bắt đầu tại
    full snapshot thật đầu tiên; không fetch Dec2024book/fabricate preroll.
    Unproven historic factors/leg inventory phải flag, không dùng current rule
    backdate. Cap/quality fail thì giữ candidate/checkpoint và dừng§4.
12. **Evidence/next:** disk physical before/after, raw/Parquet/temp/retained
    allocation (dedupe inode), compression ratio, CPU/RSS/IO/query cost,
    7day/30day/full2025 sensitivity; đề xuất next finite batch, **không tự chạy**.

## 5. Reporting, goal completion và cách duyệt

- Sau approval: ghi một activation receipt chứa đúng approval message, card
  SHA, absolute deadline, source/tests, old counters, input/authority pins và
  five phase ledgers. `--check` phải read-only; execution cần one-use approval
  marker. Launcher/controller mới là deliverable cần implement, chưa có CLI
  để copy chạy trong gói đề xuất này.
- Progress JSON + bounded rotating logs/heartbeat dưới dedicated runtime;
  latest sanitized report link trong project shortcut. Report khi start/
  transition/failure và checkpoint định kỳ≤15phút; không đợi đến sáng mới log.
- Mỗi code/docs/test change là focused local commit sau kiểm chứng. Bản báo cáo
  cuối ghi commit/source/wheel/manifest SHA, actual tests (PASS/FAIL/NOT_RUN),
  coverage từng nguồn, query snippet hai user, resource peak/disk delta/cleanup,
  timers thật đang enabled hay stopped và mọi capability còn deferred.
- Goal chỉ COMPLETE nếu N01–N05 đều đạt declared exit criteria. Nếu chạm hard
  stop thì ngừng phần bị ảnh hưởng, giữ checkpoint/costs và báo chính xác;
  không gọi hết deadline/đã bắt đầu background là hoàn thành. Updater đã
  commissioned được để chạy theo policy§N04, không nhân thêm capture grant.
- **Exclusions xuyên suốt:** no push/merge, Docker image build/pull/prune,
  user venv/kernel changes, raw/canonical/evidence retirement, BTC/pre2025book,
  full2025book pull, paid/private/trading APIs hoặc sửa project khác.

Câu duyệt đề nghị:

> **Duyệt toàn bộ gói N trong OKX_OVERNIGHT_AUTONOMY_PACKET_20261113.md và bắt
> đầu goal. Tự chuyển N01–N05, sửa/retry trong allowlist và quota đã nêu; bao
> gồm quota N01 mới, ngoại lệ test hữu hạn và H10 timers/daily-growth policy.
> Ngoài phạm vi hoặc fail hard gate thì dừng và báo.**

### Evidence khi soạn — không phải activation

- Chỉ metadata/stat/inspect/docs/Git read-only trước khi soạn. R4 còn chạy,
  không scan nặng payload hoặc thay source của worker.
- Các trần mới, retry delegation, scheduler và publication trên đều
  **PENDING_OWNER_APPROVAL**; actual N01–N05 **NOT_RUN** trong lượt đề xuất.
- Local documentation validation/commit được ghi sau khi thực hiện; không
  chuyển trạng thái approval từ một lần lint Markdown hay commit thành công.
- Actual validation sau khi soạn: đủ5card×12mục,16local links/anchors của
  packet và top-plan kiểm tra PASS;
  arithmetic85,800CPU-s/49,500wall-s finite caps và208GiBreservation PASS;
  frozen R4 ZIP + registration + toàn bộ31member SHA vẫn khớp. Đây là tiny
  stdlib/read-only checks,0providerGET/0runtime writes, không phải data audit.
