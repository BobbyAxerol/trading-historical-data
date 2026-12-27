# OKX-H02 — Actual source qualification, evidence và remaining blockers

Ngày: 05/11/2026, Asia/Saigon. Tracker duy nhất:
[phase H02](implementation_plan.md#okx-phase-h02).
Authority: [guide H02](<QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md#okx-h02>),
đặc biệt §§18.1–18.3, 21, 23.9.1, 24.3 và29.

## 1. Trạng thái và quyền đã nhận

Latest2026-11-09: four CORE30 native books are now accepted/released under
the explicitly owner-approved versioned empirical profile; see
[§16](#16-owner-accepted-native-archive-mapping--2026-11-09). The full broader
H02 phase still has delivery/options/economic-factor work pending. Earlier
blanket no-release statements below describe their dated gates, not a veto
of this subsequent narrow native-reader release.

Owner sau đó xác nhận: “Tôi duyệt hết: H02 ... làm đầy đủ như trong phase ...
markdown guide”. Đã thực hiện A **và B**, không xin lại approval từng capture/
inspection step. H02 không còn blocker thiếu owner approval A/B.

**Current: IN_PROGRESS_SOURCE_CAPABILITY_GATES_PENDING, chưa PASS toàn phase.**
Latest owner request2026-11-07 additionally approves H03/H04 work on the180
existing RAW30 inputs without further lookback download. Historical statements
below that H03 is NOT_OPEN are superseded by the current plan work card, not
by an invented semantic PASS. No further H02 A/B approval is needed.
Current RAW30 numeric/replay disposition and real parser correction are in
[the execution report](OKX_RAW30_NUMERIC_READER_QUALIFICATION_20261107.md).
Owner đã duyệt supplemental budget (“Duyệt nhé”); B3 đã thực hiện xong trong
bounds:282/320 additional metadata attempts,2 archive GET/216,605,672 bytes.
H02 total322 metadata attempts/8 archives/651,875,753 raw bytes (621.68MiB).
Full daily catalog query hoàn thành:4,028 unique files/673 requested days;
111 focused tests PASS.7 archives full CRC verified; old option sample capped,
không fake CRC pass.538,433 unique prefix records checked; xem actual §11.
Historical semantic/unit/reference proofs còn thiếu; không còn blocker duyệt
H02/B3 hoặc full daily inventory chưa chạy. Không tự mở phase tiếp theo.
Không ghi canonical/Parquet/manifest, build/start Docker, dependency install,
reader/venv change, Git commit/push/merge hoặc raw deletion. H03 chưa mở.

**§§2–4 dưới đây giữ nguyên evidence của H02-A và original proposal tại thời
điểm chưa capture. Các trạng thái PENDING/NOT_RUN ở đó là historical, được
supersede bởi initial execution §§6–9 và latest B3 §11, không phải current register.**

## 2. Code thực tế, reuse và giới hạn

| File / surface | Đã thực hiện | Chưa được chứng minh |
| --- | --- | --- |
| [catalog.py](collectors/okx/catalog.py) | Grammar, UTC0/UTC+8 date buckets, <=10 inclusive buckets, module constraints, dateTs/dataTs conflict, unique file locators, size estimates/URL redaction | Complete source inventory, actual content hash/bytes, per-date availability |
| [client.py](collectors/okx/client.py) | Public GET allowlist, strict envelope/JSON, typed errors, aggregate attempt/byte/wall budget, bounded retry/Retry-After, no redirects/proxy credentials | Provider/entity request acceptance; shared-IP contention outside this project NOT_INSPECTED |
| [instruments.py](collectors/okx/instruments.py) | Exact initial identities/family/settlement, raw contract factors and revisions, no default1 conversion, causal-index/corridor/held-coverage guards | Historical expired universe, effective scale/tick/settlement revisions, historical reference freshness profile |
| [archive.py](collectors/okx/archive.py) | ZIP magic/member/path/symlink/encryption/expansion checks; bounded CSV quoting/BOM and JSONL shape inspection; preserve physical order, fractional precision | Actual source layout, snapshot completeness, absolute/additive quantity, zero/delete/reset/gap/cadence semantics |
| [qualification.py](collectors/okx/qualification.py) | Offline packet check/source fingerprint; explicitly gated finite metadata runner, private fsynced evidence, lock/resources/headroom/health guards | Real runtime/source qualification; run not executed with approval |
| [metadata packet](configs/okx_h02_metadata.packet.json) | 24 exact request definitions, dates/products/budgets; no archive/canonical/live permission | Owner approval B1 |
| [offline tests](tests/test_okx_h02_qualification.py) | 41 H02 synthetic tests, including complete runner simulation/partial-budget persistence | Market/source/replay/performance proof |

Reused repository stdlib unittest/config/atomic-evidence patterns. Không reuse
broad `retry_sync(Exception)` vì source schema/permission errors không được
retry như transient errors. Không import common env helpers để tránh `.env`
loading; không import Deribit BTC config/checkpoint/schema làm OKX authority.
Existing reader/wheel dependencies và packaging không đổi; collectors không
nằm trong reader wheel package selection. New modules không export endpoint.

Archive inspector chỉ nhận exact five-field shape đã khai báo hoặc quarantine;
CSV không được đoán từ extension bằng best-effort mapping. Mọi kết quả inspect
vẫn `SHAPE_ONLY_SEMANTICS_UNQUALIFIED`, `replay_qualified=false`, cadenceUNKNOWN,
bootstrap=false. Không reconstruct L100 hoặc mặc định zero quantity là delete.
CSV/JSONL fixtures đều SYNTHETIC, không giả là downloaded OKX samples.

Protocol reference được đối chiếu với [official OKX historical-data API](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-historical-market-data).
Current registry chỉ là current observation, không backdate thành expired
universe. ETH-USD index candles được giữ riêng với point-index observations;
không dùng candle close trước thời điểm available để chọn option.

## 3. Tests và evidence đã có

Executed trong repo bằng host Python3.10.12, stdlib/PyYAML hiện có, không install:

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest tests.test_okx_h02_qualification tests.test_okx_h01_contracts tests.test_storage_manifest tests.test_reader_dependency_contract tests.test_production_preflight tests.test_collector_entrypoint
PYTHONDONTWRITEBYTECODE=1 python3 -B -m collectors.okx.qualification check
```

PASS81 tests/1.766s (final rerun): 41 H02 +40 existing H01/manifest/config/guard regressions.
Check: `OFFLINE_PACKET_VALID`, 24 planned requests. Run without approval:
BLOCKED before health/runtime write/network; negative gate also unit-tested.
Full fake transport run persists24 attempt records, deduplicates identical raw
bodies and labels empty states unresolved. Two-attempt fake budget stop retains
completed outputs and explicitly lists22 unattempted requests. Fixtures write
only temporary test directories, never production state.

Synthetic conformance contributions:

- HDT41–46: catalog grammar/windows/timezone/alias/URL identity checks PASS;
  real provider catalog/file coverage NOT_RUN. Legacy module6 end-only runtime
  behavior NOT_RUN; this runner requests modules1/2/3/4/11 only.
- HDT63: envelope/business-error/empty/retry boundaries PASS synthetic.
- HDT64/65/71/78/79: family/unit/provenance/policy/precision/public-route
  guards PASS synthetic; complete real-source/consumer cases NOT_RUN.
- HDT47–52, actual source level mutations/sequence/reset/checksum, scale
  conversion fixtures, real causal index history and whole-history inventory
  remain NOT_RUN, not skipped or certified by these tests.

Preserved identities:

- HEAD `1e1c29735872a2a74537a8d94b20c114ed2d0ff9`, branch
  `feat/option-ingestion`, ahead6 versus LOCAL tracking only; no fetch/push.
- Accepted manifest unchanged SHA256
  `cfa80eca1fef80648e06c1ba02116a9936dbcf124f7f49484fff22180cc8187b`.
- data_loader.py, storage_manifest.py, loaders/deribit_options.py match H01
  hashes. Legacy endpoints, timezones, signatures and frozen Deribit unchanged.
- B0 remains recorded `pass_with_accepted_waivers`; fresh B0 NOT_RUN.
  H01 OOM/heartbeat exceptions are NOT repaired or reclassified as healthy.

Documentation validation PASS:107 local links, ten12-field cards, explicit
anchors unique/fences balanced; old plan suffix byte-identical with HEAD;
git diff --check clean, manifest/review/packet hashes match. H02 runtime
directory chưa tồn tại: chỉ offline code/tests/docs, chưa có capture job.

## 4. Exact approval packet — H02-B1 metadata only

Approval status: PENDING_OWNER_APPROVAL. Đây là bước cụ thể xin duyệt kế tiếp,
không phải permission cho archive download hoặc toàn bộ H02 runtime.

| Mục | Exact boundary |
| --- | --- |
| Action | H02 / B1: run one finite host stdlib metadata tool; no service deployment |
| Provider/entity | OKX_GLOBAL_PUBLIC, only https://openapi.okx.com:443; no regional fallback/auth/private endpoints |
| Code identity | Review bundle SHA256 `9ab41751409c421c8b97563242442ff77b32559aa46db4a27e3917aea7669402`; includes all six module files, packet and H01 contract |
| Config identity | configs/okx_h02_metadata.packet.json SHA256 `b441577d1bc031561c46221015a081cb9818bf1d1fb9bf2c69561d756a862476` |
| Image/wheel | NOT_USED; `/usr/bin/python3` stdlib on host, no install/build/bind mount |
| Requests | 24 fixed GET definitions; <=40 total HTTP attempts including retries; <=2 attempts/definition; one worker/one project lock |
| Rate/deadline | <=1 request/s; <=10s socket timeout; <=30s backoff; honor longer Retry-After by stopping; hard wall600s |
| Bytes | <=4 MiB/response, <=64 MiB aggregate HTTP response bodies; derived operator evidence adds bytes, not a claim total disk writes equal response bytes |
| Process | CPU affinity<=2 allowed CPUs, single process; RLIMIT_CPU120s; RLIMIT_AS4GiB address-space cap; NOFILE128; no DuckDB/temp/Arrow job |
| Disk guard | Free>=100GiB reserve+5GiB host-growth allowance; >=100,000 free inodes, checked before each planned request |
| Read scope | Reviewed repo/config and dedicated runtime monitor/disk metadata only; no `.env`, secrets, other homes/projects |
| Write scope | Only runtime/state/okx_historical/phase_h02/{metadata.lock,run-UTC...}; directory0750/files0640; no storage/logs/releases writes |
| Existing health exception requested | Fresh monitor loop pass required (<=180s); only pre-existing expected_heartbeats block may remain for THIS metadata-only tool. This is not a waiver for new data writers or fixing VNDIRECT. Any new/unknown failure or stale monitor stops job |
| Evidence | attempt-NN.json + raw response SHA256 object + result-NN.json + report.json in operator-private state; signed URLs never in summary/stdout |
| Exit/validation | All24 accounted for, exact errors/empty/unresolved states retained, request/body budgets respected; source_qualified=false even when transport passes; inspect actual evidence before B2 |
| Stop/resume | Fail closed on budgets/unsafe schema/TLS/auth/health; preserve completed evidence; no deletes/overwrites. B1 is finite, NOT a full-history checkpointing collector; rerun is another separately approved bounded metadata capture |

24 definitions, exact params in packet:

| Group | Count | Dates / scope |
| --- | --- | --- |
| Current instruments | 6 | ETH-USDT, BETH-ETH, ETH-USDT-SWAP, ETH-USD-SWAP; FUTURES/OPTION familyETH-USD |
| Module4 book catalog | 12 | Each of six scope classes at2025-01-02 and2026-11-01, UTC book bucket |
| Module1/2 catalog | 2 | SPOT ETH-USDT at2026-11-01, UTC+8 bucket |
| Module3 catalog | 1 | SWAP familyETH-USDT, January2025 monthly bucket, UTC+8 |
| Module11 catalog | 1 | SPOT ANY at2026-11-01, UTC+8; metadata only, no currency archive download |
| Index history pages | 2 | ETH-USD,1m,limit100; after2025-01-03T00:00Z and2026-11-02T00:00Z; no pagination loop |

Offline identity check (already run, no runtime side effects):

```bash
cd /srv/primus/src/historical-market-data
PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -B -m collectors.okx.qualification check
```

Literal B1 command FOR APPROVAL ONLY — chưa thực hiện:

```bash
cd /srv/primus/src/historical-market-data
PRIMUS_HMD_OKX_H02_METADATA_APPROVED=approved \
PRIMUS_HMD_OKX_H02_REVIEW_SHA256=9ab41751409c421c8b97563242442ff77b32559aa46db4a27e3917aea7669402 \
PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -B -m collectors.okx.qualification run
```

Source/config đổi => fingerprint mismatch, cần review packet mới. Không thêm
generic writer flag vào Docker, không gỡ guard để chạy job này.

## 5. Các điều kiện còn lại để đóng H02

1. Qualify old-profile snapshot/update/units. Mismatch trước một snapshot mới
   không tự chứng minh omissions/corruption (§11); không tự bỏ2025 hoặc đổi
   snapshot-only để gọi full tape PASS.
2. Daily full-horizon catalog query DONE trong B3; preserve actual unlisted
   intervals, không biến catalog-empty thành no market data hoặc tự fill.
3. All recent family member prefixes đã inspect trong B3. Old option sample
   chưa full CRC/inventory do expanded cap; historical whole-file/unit proof
   vẫn chưa đủ, không extrapolate new-profile behavior ngược về2025.
4. Historical expired revisions, index known-time/freshness và required broader
   non-book/provider fixtures còn thiếu. Không reset gói6 files/512MiB để lách cap.

H03/bulk/live/release NOT_OPEN. H02/B3 đã được duyệt đầy đủ và gói bổ sung đã
thực hiện. Remaining blockers là source capabilities và storage-design gate,
không phải thiếu duyệt A/B hoặc cần tự động gọi thêm API.

<a id="okx-h02-actual-execution"></a>

## 6. Initial H02 A+B execution — trước supplemental B3

Full-phase owner approval supersedes original A-only interpretation. Runtime
chỉ ghi dedicated operator `state/okx_historical/phase_h02`, directories0750/
files0640. Host stdlib Python3.10.12; không dependency/image build hoặc service.
Monitor fresh pass/control loop được check; only existing expected_heartbeats
exception admitted. B0 vẫn **recorded pass_with_accepted_waivers**, không fresh
B0 pass; VNDIRECT OOM/other existing service không sửa trong H02.

Actual budgets: metadata24+16=40 attempts/≤1rps/no retry,4MiB/body/64MiB successful
response-body cap;6 archive GET/512MiB compressed total;2GiB expanded/archive/
4GiB total, cumulative pilot≤10GiB. CPU affinity≤2, AS4GiB, CPU120s/process;
metadata wall600s, sample wall1800s, inspection wall300s; free reserve100GiB+
5GiB growth/inodes≥100k. No private/auth/regional fallback or other-project IO.

Executed commands — audit record, **consumed packets, not rerun instructions**:

```bash
# cwd /srv/primus/src/historical-market-data
PRIMUS_HMD_OKX_H02_METADATA_APPROVED=approved PRIMUS_HMD_OKX_H02_REVIEW_SHA256=b133f8375c8051b80741e301db39e820467ccde8855041182f3f97331a85dc1f PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -B -m collectors.okx.qualification run
PRIMUS_HMD_OKX_H02_SAMPLES_APPROVED=approved PRIMUS_HMD_OKX_H02_SAMPLES_SHA256=0dff9dcdf1317d5980debf616cf26ccbffb358937046f11ce25cadafb90c7361 PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -B -m collectors.okx.sampling run
PRIMUS_HMD_OKX_H02_SUPPLEMENT_APPROVED=approved PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -B -m collectors.okx.supplement
PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -B -m collectors.okx.inspection
PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -B -m collectors.okx.disposition
```

B1 exit2 vì borrow aggregate ban đầu quarantine; decoder correction reparse
captured raw thành công, original result giữ nguyên. Remaining tools exit0 là
tool completion, không H02 source acceptance. Current runner hardening chặn
consumed/incomplete capture packet rerun; không reset request/file budgets.

## 7. Actual source results và replay decisions

Recent samples ngày2026-11-01 UTC; old BETH ngày2025-01-02 UTC. Đây không phải
full coverage interval. Actual books là **tar.gz → `.data` UTF-8 JSONL**,
không phải assumed ZIP/CSV. Exact five fields `instId,action,ts,asks,bids`,
snapshot/update; levels `[price,quantity,order_count]`; không seq/checksum.
Actual archive inspector riêng [inspection.py](collectors/okx/inspection.py)
giữ physical order, không extraction, không production replay writer.

| Archive | Raw MiB đo thực | Expanded MiB stream | Members | Members parse / hết member | Records parse |
| --- | ---: | ---: | ---: | ---: | ---: |
| BETH-ETH old | 0.18 | 20.03 | 1 | 1 / 1 | 11,305 |
| ETH-USDT spot | 48.01 | 346.19 | 1 | 1 / 0 | 44,240 |
| ETH-USDT-SWAP | 183.76 | 1,260.12 | 1 | 1 / 0 | 35,086 |
| ETH-USD-SWAP | 38.66 | 341.19 | 1 | 1 / 0 | 45,366 |
| ETH-USD futureschain | 50.36 | 715.69 | 6 | 4 / 0 | 200,000 |
| ETH-USD optionchain | 94.12 | 1,212.94 | 760 | 235 / 49 | 200,000 |

6 gzip CRC PASS, full tar inventory770 members, unique expanded bytes
4,085,413,888=3.805GiB. Parse535,997 records trong243 member prefixes;
50 members parse hết. Không claim complete parsing của remaining527 members.
CPU51.336s/maxRSS445,904KiB (~435.45MiB), no extraction/DuckDB/spill/DataFrame.

Old BETH:1,440 snapshots/9,865 updates;982,818 trailing triple-zero padding
entries. Chỉ ignore đúng trailing `[0,0,0]` snapshot placeholders, không coi
là executable liquidity hoặc cho phép zero-price update. Actual minimum
asks28/bids87. Options có side trống và first snapshot1 ask/3 bids; không pad100.

Diagnostic compares absolute/delete-zero, additive/delete-zero và absolute/
ignore-zero với subsequent source snapshots, không áp WS semantics lên archive.
Không rank-trim updates trước apply; giữ all observed keys trong bounded state.

| Parsed source | Barriers sau update | Absolute/delete-zero full matches | Disposition |
| --- | ---: | ---: | --- |
| Old BETH full member | 778 | 0 | Initial diagnostic; corrected interpretation §11 |
| Recent ETH-USDT | 2 | 1; top1002 | Partial support; boundary proof thiếu |
| Linear swap prefix | 0 | 0 | Prefix chưa tới barrier; unqualified |
| Inverse swap prefix | 2 | 2 | Empirical support, chưa certify all rows/units |
| Futures subset | 25 | 22 | Mismatches;2 members chưa parse |
| Options subset | 4,200 | 4,199 |1 mismatch;525 members chưa parse |

Ví dụ old BETH physical row5/ts1735776129949: sau3 updates, replay còn ask1.0018
qty1.999523 nhưng source snapshot không có; row7 có qty tại1.002 khác replay.
Không sửa raw, không tự đoán omitted cancels/additive semantics. **Correction:**
snapshot là một source event mới có thể thay state; không phải checksum độc lập
phải khớp state trước event. Counts trên là empirical diagnostics, không đủ
chứng minh file hỏng hoặc missing updates. Old profile vẫn chưa qualified;
không tự unlock replay/continuous L100 từ correction này.

Không thấy timestamp lùi trong phần parse. Event deltas thường10ms/20ms và
nhiều khoảng khác, không force100ms. `UNVERIFIABLE_NO_SEQUENCE` luôn explicit;
CRC đúng không chứng minh venue gap-free, snapshot completeness hoặc updates
đầy đủ. Mọi production replay vẫn false; observed snapshot view không đổi nhãn
thành replay-qualified hoặc engine-ready.

### 7.1 Current master, expired observations, units và index

Current registry: spot1+1, swap1+1, futures6, options694. Actual archive:
6 dated futures,760 options (380C+380P,14 expiry-day codes/79 strikes).
262 archive option IDs không có trong current registry. Reconciled master giữ
current revision và historical archive observation riêng; không backdate
current scales/listing times hay giả full expired universe từ2025.

Conversion current `ETH-USD-261106-1850-C`:1 contract→0.1ETH,10→1ETH;
current ctVal1×ctMult0.1 phù hợp. Tick bands current0–0.005:0.0001,
0.005–10000000:0.0005;1 exercise-history page captured. Không áp ngược2025.

Hai ETH-USD confirmed1m index pages,100 candles/page:2025-01-02T22:20Z…23:59Z
và2026-11-01T22:20Z…23:59Z, times là candle-open. Không có qualified point-index
history/known-time/freshness profile; không dùng unfinished candle close hoặc
today's price cho old ATM. Inclusive±20%/wrong-role/stale/future/tie/held guards
PASS offline, real causal option-selection reference vẫn UNQUALIFIED.

### 7.2 Catalog và broader-source limits

12 daily book catalogs:6 classes×2 dates, actual locators. Non-book modules
1/2/3/11 metadata cũng captured. Borrow module11 là blank instId/ccy aggregate:
decode explicit `ALL_MARGIN_CURRENCIES`; reparse offline thành công; original
quarantine record retained và correction lineage trong final disposition.

Supplement12 grouped monthly book catalog requests đều HTTP400. Original
transport không đọc HTTPError bodies: chỉ biết status, không exact business
reason; không kết luận mọi monthly variant unsupported hoặc source no-data.
Remaining4 current unit/tick/exercise requests thành công. Initial40 attempts
consumed; subsequent separately approved B3 daily inventory DONE (§11).

Non-book archive headers/rate units/trade overlap/additional-provider option
fixtures NOT_RUN trong6-file book budget; qualify trước affected H06/H07.
Không chạy live WS/private/L5000/new Deribit books hoặc dùng frozen Deribit
trade-based proxy làm observed OKX book proof.

## 8. Final tests, real fixtures và protected legacy

[Real public fixture excerpts](tests/okx_h02_real_public_fixtures.json):6 actual
JSON lines có exact line SHA256/raw archive/member/physical row cursor; không
phải fabricated fixtures hoặc full replay proof. Synthetic cases giữ đúng nhãn.

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest tests.test_okx_h02_inspection tests.test_okx_h02_sampling tests.test_okx_h02_qualification tests.test_okx_h01_contracts tests.test_storage_manifest tests.test_reader_dependency_contract tests.test_production_preflight tests.test_collector_entrypoint
```

PASS97/1.724s final rerun:57 H02 +40 H01/manifest/dependency/config/guard regressions.
Negative cases gồm corrupt hash/CRC, traversal/symlink, expansion/line bounds,
unknown schema, unsafe padding, exact qty, causal/reference rules, business
errors/retry budgets, truncated download, unknown length, private immutable
evidence và consumed-packet reset rejection. Bucket/anti-rerun hardening thêm
sau capture được unit test, không giả network đã chạy bằng revised source.

Existing reader endpoints/timezones/imports, accepted manifest và frozen Deribit
không đổi. Source hashes từng execution pin trong report; current code hashes
pin trong disposition. No complete-source/QuantBT/performance certification.

## 9. Evidence, capacity và handoff

Operator root `/srv/primus/historical-market-data/state/okx_historical/phase_h02/`;
private state không phải đường consumer đọc/import. Actual capture13:29–13:42UTC
(20:29–20:42ICT); inspection13:49–13:50UTC; disposition13:55UTC.

| Relative report | Purpose |
| --- | --- |
| run-20261105T132940395041Z/report.json | Original24 attempts/raw/results/source identity |
| samples-20261105T133627799659Z/report.json | Six raw hashes/actual bytes/packet identity |
| supplement-20261105T134119513171Z/report.json |16 attempts/current unit fixtures/HTTP400 limits |
| inspection-20261105T134907575882Z/report.json | CRC/members/parse bounds/hypothesis mismatches/resources |
| disposition-20261105T135527017631Z/report.json | Initial master/correction/quarantine ledger; retained |
| disposition-20261105T140435853523Z/report.json | Final source hashes after hardening, master/correction/quarantine ledger |

Raw archives giữ1 lần/content hash, không copy family file theo option ID.
415MiB compressed đã expand3.805GiB; riêng optionchain94.12MiB raw/1.185GiB
expanded cho một ngày. ±20% ATM giảm selected canonical/query, không giảm
archive full-chain đã download. Không extrapolate một ngày thành certified
annual capacity. H03 phải tính raw retention+canonical+peak work+host growth;
chưa chứng minh full2025→now fit disk, chưa Parquet/DuckDB encoding benchmark.

No canonical/release/write/delete/Git action. Giữ owner dirty files. H02 còn
source-capability gates tại §5; **không tự mở H03 hoặc bulk**.

Final protection checks: accepted manifest SHA256
`cfa80eca1fef80648e06c1ba02116a9936dbcf124f7f49484fff22180cc8187b`
và3 legacy loader/manifest module hashes match H01. Operator evidence mode/owner
audit:134 files/448,067,779 bytes, no issues; free293,700,157,440 bytes tại14:05UTC,
shared/not reserved. Monitor status pass, operational blocked only expected_heartbeats.
Fixture SHA256 `c17d718fd4d43497ba6097abcac54f6827fe8ca5fcb5dba8f715d78295d8a209`.
Final source/input-evidence hashes match disposition SHA256
`38ab7e8ac200df45afc3e44d6405a38d2f977051cd4ec427e7129a6cf58283f5`.
Documentation QA:110 local links/source-line refs,10×12-field phase cards,
unique anchors/balanced fences/source syntax/whitespace PASS. Legacy plan
suffix byte-identical with HEAD, SHA256
`1079944409c72e2414feb523fa3f04a34cecfc20fbd9ae7b3cb30750ba58101d`.

<a id="okx-h02-supplementary-budget"></a>

## 10. Additional budget — OWNER APPROVED / EXECUTED WITH DOCUMENTED LIMITS

Full H02 đã được duyệt. Nhưng original40 attempts/6 files là hard packet caps;
không tự reset chúng để hoàn thành inventory. Đề xuất supplemental bounds:

- Thêm≤320 public metadata attempts, kể cả retries,≤1rps/one worker/600s hard
  wall/4MiB per body/64MiB aggregate. Canary daily grouped scopes trước loop;
  lỗi grammar/entity mới dừng, không lặp hàng trăm requests lỗi. Fixed inventory
  target2025-01-01…2026-11-04 UTC,≤10 daily buckets/request; published end vẫn
  phải đo thực. Gộp SPOT2IDs/SWAP2families chỉ sau canary; no ANY books.
- Thêm2 exact already-cataloged samples: BETH-ETH2026-11-01 và
  ETH-USD-optionchain2025-01-02.≤256MiB compressed **tổng thêm**,≤2GiB expanded
  mỗi archive và tổng thêm; unknown/oversized lengths stop. Cumulative raw
  ceiling768MiB/8 archives, unique expanded ceiling6GiB; không extraction.
- Same host allowlist, CPU≤2/AS4GiB/CPU120s/process, one heavy process,
  reserve105GiB/inodes100k/fresh monitor cùng existing exception. Only H02
  private state, no canonical/writer/live/H03/release/Git actions.
- Preserve all completed objects; revised raw/member/profile fingerprints;
  qualify old/new BETH separately. Additional capture không bảo đảm giải được
  source omissions hoặc historical unit/known-time evidence thiếu; vẫn quarantine
  nếu proof fail. Không tự exclude interval2025 hoặc downgrade requested L100.

Owner replied “Duyệt nhé” to this budget. Supplemental runner IMPLEMENTED:
`collectors/okx/b3.py`, packet `configs/okx_h02_b3.packet.json`, source review
SHA256 `f261d6e6685b49512be363baf94634deccc8561f47d198cebf46488f9a725b81`;
packet SHA256 `2f7e9c77c5f27503e66829ea7d0df90844eb599b02c8ff88b486d5ec4513c200`.
Plan276 metadata definitions:4 grouped daily canaries +272 ten-day windows;
≤320 attempts including retries. Unknown canary failure stops immediately.
HTTPError bodies now bounded/counted/persisted, not silently dropped.

Exact approved commands, cwd `/srv/primus/src/historical-market-data`:

```bash
PRIMUS_HMD_OKX_H02_B3_APPROVED=approved PRIMUS_HMD_OKX_H02_B3_REVIEW_SHA256=f261d6e6685b49512be363baf94634deccc8561f47d198cebf46488f9a725b81 PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -B -m collectors.okx.b3 metadata
PRIMUS_HMD_OKX_H02_B3_APPROVED=approved PRIMUS_HMD_OKX_H02_B3_REVIEW_SHA256=f261d6e6685b49512be363baf94634deccc8561f47d198cebf46488f9a725b81 PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -B -m collectors.okx.b3 samples
```

Each stage one-shot below private phase_h02/b3-{metadata,samples}-UTC/;
fsynced review/packet/request/attempt/raw/result/report evidence. No automatic
rerun/reset. Đây là approved H02 budget expansion, không permission cho phase
khác và không lời hứa source quality sẽ tự PASS. Actual results append below.

### 10.1 Supplementary confirmation and fair inspection packet

Within same approved320-attempt budget,276 main metadata requests completed;
remaining44 attempts, not a new/reset budget. Six confirmations use the same
catalog/module4/daily route: SPOT ETH-USDT+BETH-ETH2025-02-28, OPTION ETH-USD
2025-01-19…20, and four grouped product classes on2026-11-04. Stop on errors;
empty catalog remains unresolved market-data availability, never confirmed-empty.
Source/requests/prior report hash captured before first call in b3-confirm review.

Fair offline inspection: two new archives share≤2GiB **additional unique**
expanded cap. Re-read existing futures/option raw streams only to inspect all
member prefixes fairly; no duplicate raw copy/new HTTP. Per-member row cap
prevents earlier members exhausting global rows. Byte-cap stop retains partial
member identities and explicitly unknown CRC/inventory, no fake success.
Later snapshot is a new source state event, not an independent checksum of
the prior update stream: old mismatches alone cannot prove missing updates.
All production replay still gated pending snapshot/update/unit proof.

Exact commands before execution, cwd same repo:

```bash
PRIMUS_HMD_OKX_H02_B3_APPROVED=approved PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -B -m collectors.okx.b3_confirm
PRIMUS_HMD_OKX_H02_B3_APPROVED=approved PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -B -m collectors.okx.b3_inspection
```

Both single-use, same phase lock/CPU/AS/private-state bounds; no canonical,
image/service or other-phase action. Supplementary synthetic tests14 PASS.

<a id="okx-h02-b3-actual"></a>

## 11. Actual B3 results — approved supplementary packet completed

Owner approval: “Duyệt nhé”, responding to §10 limits. All requested B3 work
accounted for, including explicit cap-stop. **Not a full H02/consumer PASS.**
No automatic request/file/expanded-byte budget reset; no further approval is
being requested to repeat B3. No H03/bulk/release action.

### 11.1 Full-horizon daily catalog inventory

276 main requests (4 canaries+272 windows), then6 targeted confirmations;
**282/320 additional attempts**, all transport/business success, zero retries.
Metadata response bodies1,064,208 bytes, first-to-last elapsed529.926s including
idle between main/confirmation, within600s.38 unused attempts not spent on
unnecessary calls. Initial40+282 =322 total H02 metadata attempts.

All673 requested UTC days2025-01-01…2026-11-04 queried for6 scope classes;
4,028 unique family/spot files listed, no conflicting catalog revisions.
Inventory complete means all request windows queried, **not all data downloaded**.

| Scope | Listed days/files | Listed first…last UTC day | Not listed, confirmed again in targeted catalog requests | Provider sizeMB estimate sum |
| --- | ---: | --- | --- | ---: |
| SPOT ETH-USDT | 671 | 2025-01-01…2026-11-03 | 2025-02-28,2026-11-04 | 139,727.65 |
| SPOT BETH-ETH | 671 | 2025-01-01…2026-11-03 | 2025-02-28,2026-11-04 | 698.20 |
| SWAP ETH-USDT | 672 | 2025-01-01…2026-11-03 | 2026-11-04 | 351,725.53 |
| SWAP ETH-USD | 672 | 2025-01-01…2026-11-03 | 2026-11-04 | 127,261.68 |
| FUTURES ETH-USD | 672 | 2025-01-01…2026-11-03 | 2026-11-04 | 111,271.98 |
| OPTION ETH-USD | 670 | 2025-01-01…2026-11-03 | 2025-01-19,2025-01-20,2026-11-04 | 232,360.97 |

Six targeted responses contain zero file locators. This confirms **catalog
not-listed at capture**, not confirmed-empty market data. Nov4 may be publication
lag but reason/SLA not proven; older dates remain explicit archive-availability
holes, not fabricated data or synthetic candles. No unpublished day accepted.

For all six classes, catalog paths change from old `/L2/` through2026-07-04
to `/pro/L2/` from2026-07-05 (122 pro-path days per class). This is a locator
observation, not proof every file before/after shares one schema/semantics.
Raw file identities/hashes/profile fixtures remain authoritative.

### 11.2 New samples and fair member-prefix inspection

| New archive | Raw bytes / SHA256 | Inspection result |
| --- | --- | --- |
| BETH-ETH2026-11-01 | 10,884 /8704ef6dc208a30edaf8da55d597441a432fd8f372b01d67a4bbfe5a03b22971 | Full member+gzip CRC PASS;800 rows,96 snapshots/704 updates |
| ETH-USD optionchain2025-01-02 | 216,594,788 /76bacf5eb4c73230db0665077cf6e09f3e1bdf2640b0ba256c9e7fc553322274 | Raw capture/hash retained;169 member prefixes/330 rows inspected; expanded cap stop, full CRC/inventory UNKNOWN |

Additional raw216,605,672 bytes (~206.57MiB), within256MiB. Additional unique
expanded bytes read exactly2,147,483,648; old option stops at remaining
2,147,221,504 after BETH262,144 expanded bytes. Footer ISIZE reports3,653,197,824
mod2^32 for old option, **not** independently verified full size/CRC. Do not
equate cap stop with corruption or successful whole-file validation.

Reprocessed existing recent futures/options without another download or copy:
6/6 futures and760/760 option member prefixes now inspected, zero shape errors.
Earlier527 uninspected recent members are no longer a prefix-inspection blocker.
This is not full-row validation: per-member cap128 futures rows/2 option rows.
Original large-prefix/full-member evidence remains retained and combined by
raw hash/member/row cursor, not duplicated.

Across all evidence:8 archives/651,875,753 raw bytes,7 full gzip CRC verified,
one budget-capped.538,433 **unique** prefix rows/940 member observations have
been checked; old option total member count remains unknown. Additional offline
inspection13.676CPU-s/reported maxRSS445,904KiB.2,022,309,888 bytes re-read from
existing raw are separately accounted, not new unique source expansion.

### 11.3 Correction to original snapshot mismatch interpretation

The original0/778 BETH diagnostic counts are preserved, but the earlier inference
that this proves source omissions/corruption was too strong. A later `snapshot`
is itself a new market-state observation and may legitimately replace the
previous state; it is **not an independent checksum that must equal state before
that new event**. Re-seeding at that actual snapshot is different from inventing
missing updates. Exact mutation/completeness/profile proof still required.

Current BETH full sample supports absolute quantity/delete-zero:84/84 tested
barriers match that hypothesis,0/84 additive matches,83/84 ignore-zero matches;
one positive-price zero-quantity update discriminates deletion. Sparse snapshot
example25 asks/37 bids, no fabricated100. Old versus new profiles stay separate:
new full-member evidence is not backdated to2025 or a full-horizon certificate.
No schema/quantity failure found in new inspected prefixes. No sequence fields,
no venue gap-free/queue/fill claim, no production decoder/release automatically
unlocked by these diagnostics. Synthetic regression covers changed snapshots
as new events, fair member limits and explicit partial-CRC cap stops.

### 11.4 Capacity conclusion and remaining gates

Unique catalog sizeMB estimates sum **963,046.01**: about963GB if decimal MB or
1.010TB if binary MiB. These are **provider estimates**, not actual local bulk
disk measurement; the two interpretations are not a statistical confidence
interval. Actual sampled archive sizes are independently measured above.
Either interpretation greatly exceeds current free293,440,036,864 bytes;
after105GiB reserve/growth allowance, only180,697,145,344 bytes remain at audit.

**Full local raw retention does not fit**, even before canonical Parquet,
checkpoints/temp and other host growth; also exceeds proposed100GiB new durable
data gate. ±20% ATM selection does not reduce all-family archive downloads.
No scope reduction, raw deletion, downsampling or retention change performed.
H03 must review measured encoding+raw-retention/cold-storage/added-disk options;
no claim a Parquet codec alone fixes nearly1TB mandatory raw retention.

B3 work is complete within approved bounds. H02 full source acceptance remains
pending: old option full CRC/inventory capped; historical scales/expired revision
master; causal point-index known-time/freshness; broader non-book/provider
fixtures and per-profile snapshot/update completeness. These remain explicit
capability gates, not another automatic request to increase calls. No release
can silently adopt candle-index proxies or today's contract factors.

Final focused command:

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest tests.test_okx_h02_b3 tests.test_okx_h02_b3_inspection tests.test_okx_h02_inspection tests.test_okx_h02_sampling tests.test_okx_h02_qualification tests.test_okx_h01_contracts tests.test_storage_manifest tests.test_reader_dependency_contract tests.test_production_preflight tests.test_collector_entrypoint
```

PASS111/1.893s:71 H02 +40 regressions. No Docker/image/dependency install,
legacy endpoint/wheel/canonical/manifest change or Git push/merge/delete.
B0 remains recorded pass_with_accepted_waivers, not freshly re-passed.

### 11.5 Evidence

All relative paths under operator-private phase_h02 root from §9:

| Report | SHA256 |
| --- | --- |
| b3-metadata-20261105T142210421175Z/report.json | 3fda9702fbef8075e62d090e2ea7efc3a34be5ee747a44e8c6f82f69652707dd |
| b3-samples-20261105T142748040840Z/report.json | 56a0c565c6836a3504df935fb467cf06d8ab9822bc06a0a2ab8e717cdfd6c5eb |
| b3-confirm-20261105T143055228120Z/report.json | 7db99da2483af341adb3d4a3444e6cb3d6197ae620eade66b6b9f1027d4121a4 |
| b3-inspection-20261105T143103662594Z/report.json | 9c1e126921cb3d26017bb6ad03338ef70b3aa83c6e53e9883bf522ceb7eda06e |
| b3-final-20261105T145107196805Z/report.json | b0aa66fc722c2769ed448c170d9eeb46127f3c7e0bdfa66f0cfbf8ff38cb59cb |

Capture14:22–14:31UTC (21:22–21:31ICT); last inspection followed offline.
`b3_report final` reconciles quotas, unique prefix cursors and unchanged
manifest/legacy hashes; pins all14 current source modules and input reports.
It corrects an earlier audit's wording to positive-price/zero-quantity deletion,
not zero-price liquidity; prior immutable audit retained, never overwritten.
Final free293,436,702,720 bytes at14:51UTC (21:51ICT), not a disk reservation.
Actual execution log: [tracker](implementation_plan.md#okx-h02-b3-execution-log).
These private artifacts are not consumer import paths.

Final rerun111 PASS/1.863s;115 selected local links/source references, ten
12-field cards, anchors/fences/syntax and whitespace checks PASS. Legacy plan
suffix unchanged from HEAD. Final state audit999 files/673,150,474 bytes in19
directories: Bobby owner,0640 files/0750 directories, no symlinks or violations.

## 12. RAW30 recent-profile qualification — 2026-11-07

Owner approved use of the existing180archives/2026-10-05..11-03 to complete
qualification, numeric pilot and bounded reader before further lookback.
Execution and exact measurements:
[RAW30 numeric/reader report](OKX_RAW30_NUMERIC_READER_QUALIFICATION_20261107.md).
This supersedes earlier NOT_OPEN wording only for the newly approved work.
Original B3 budgets/evidence and historical data facts are not rewritten.

Full-message native numeric validation now replaces prefix-only evidence for
the completed2026-11-01 samples: every source row/level parsed, whole CRC,
physical cursors, exact fixed-scale/Decimal Parquet readback. Five archives
completed first, including all760option members/9,163,774messages. No timestamp
regressions, out-of-day rows or update-first member in those five. This is
not validation of all174other RAW30 dates/files or2025-profile equivalence.

### Real source shape correction: update array size != book state depth

ETH-USDT-SWAP physical member row893391, ts1793505191957, has `action=update`,
287bid/404ask triples;404unique ask prices,147zero quantities. Exact five-field
envelope remains unchanged. Initial numeric parser wrongly capped every side
array at400. Corrected snapshot cap400/update safety cap4096 and4MiB/line;
all native mutations preserved. Neither trim updates to400 nor claim Module5
qualification.26/26 pinned-image tests PASS, including800mutation fixture and
verified completed-result adoption. Same finite pilot resumes last archive;
five complete outputs rehashed/adopted, budgets debited rather than reset.

Final pilot now6/6archives/770members/22,756,257messages: full CRC and exact
numeric readback PASS, zero schema/precision errors after the parser cap fix,
zero timestamp regressions/outside-bucket rows/update-first members. Actual
linear update maxima509asks/480bids; snapshots400/side. Existing H02 source
archive bytes unchanged. These are whole-message numeric validation results,
not full30day stateful acceptance. Final26/26tests +6scope query probes PASS;
full gate disposition and immutable report hashes are in linked report.

### Applicable acceptance boundaries

- Native grammar/numeric preservation is qualified only for fully checked
  source hashes; no float rounding or implicit ctMult/unit conversion.
- Snapshot completeness, absolute/delete-zero mutation and economic units
  still need exact-profile evidence before publishing stateful/executable
  L100. An observed hypothesis fit alone is not that acceptance.
- No sequence/checksum fields: explicitly UNVERIFIABLE_NO_SEQUENCE, not a
  manufactured no-gap certificate or fabricated100ms cadence.
- RAW30 book fields contain no historical ETH-USD point-index. Existing H02
  confirmed index candles are not silently substituted for the required
  causal option reference. Current contract factors are not backdated into
  all expired revisions. Option corridor/release remains blocked by these
  relevant source inputs, not by a missing repeated H02/H03 approval.
- Old2025option capped CRC and broader non-book fixtures remain gates for
  their own future scopes, not invented corruption in the current recent
  sample or reasons to refetch already captured RAW30 book files.

**H02 full source acceptance remains NOT PASS.** Numeric transport PASS is
useful measurement, not a source-proof bypass. Existing release unchanged;
raw retirement requires an actually validated/released replacement and pins/
lifecycle checks. No new lookback, raw deletion or shared endpoint promoted.

## 13. CORE30 whole-source evidence — 2026-11-09

All120 core archives (four products,2026-10-05..11-03UTC) completed numeric
normalization at18:20:59UTC Nov8.393,826,385 native messages; each accepted
receipt records full gzip EOF/CRC and exact every-group numeric readback.
Whole-source candidate diagnostics report no crossed state or missing initial
bootstrap, with all original native mutations retained. These observations
extend the six-file pilot; they do not certify absent venue sequence continuity.

The actual archive has five envelope fields and level triples, with no seqId,
prevSeqId or checksum. Current WebSocket incremental/checksum rules are not
automatically the archive producer contract. The [official historical REST
catalog](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-historical-market-data)
documents locators/modules/dates, not this archive's complete mutation
and historical quantity-unit contract. A subsequent source snapshot is a new
observation, not an independent checksum; candidate agreement/disagreement
alone cannot settle the profile or prove missing messages.

Still required for real L100 acceptance: exact archive producer/profile evidence
for initial/subsequent snapshot completeness, absolute/delete-zero mutation and
native units/effective contract factors for each affected scope. Record accepted
evidence hashes/effective dates; test real replay/pre-roll/resume equivalence
under that profile. Do not create a synthetic REPLAY_QUALIFIED profile for real
files. Option causal-index and expired-contract proofs remain separate; options
are not used as an invented blocker for already separable core-product work.

Private native-message inspection and artifact checks are useful independently.
Their measured results, actual disk and raw-retirement gate disposition are in
[CORE30 execution report](OKX_CORE30_FIRST_EXECUTION_20261108.md). Until relevant
source/replay/release gates actually pass, raw retirement eligibility is zero;
no extra archive download is necessary to retry the completed numeric stage.

## 14. Official archive documentation reviewed — 2026-11-09

Owner requested researching the official sources directly; no owner-supplied
file/link is a prerequisite. Reviewed the [OKX archive download page](https://www.okx.com/historical-data),
its **Field information** UI assets and the [official historical catalog API](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-historical-market-data).
The modal's dictionary is loaded through the page's official localization
configuration; it is not visible in a plain text rendering of the page.
Exact URLs, whole-asset hashes, version and paraphrased field mapping are in
[documentary evidence](configs/okx_archive_documentary_evidence_20261109.json).
The English dictionary body was rechecked:157,381bytes,
SHA256 a4e0621ae7361c67ec7e1722808fded8a6b917d8a9f9861e92dab501fd3cca45.

| Topic | Official finding | Consequence |
| --- | --- | --- |
| Envelope/side entries | Instrument ID; snapshot/update push category; price, quantity and order count triples | Documentary support for the parsed field mapping |
| Archive `ts` | Unix milliseconds when the update was pushed | Label ARCHIVE_PUSH_TIME; not matching-engine time or an observed client receive-time |
| Catalog | Module/date/instrument download discovery is documented | Catalog success does not certify the producer's complete replay algorithm |
| Quantity units and update replacement/deletion | Not specified by that archive field dictionary | Do not silently inherit product units or zero-delete rules from live WebSocket docs |
| Snapshot boundary/completeness | A snapshot label exists, but exact depth-retention/reset contract is not specified there | Existing candidate diagnostics remain observations, not independent continuity/completeness certificates |

Current API WebSocket docs do describe incremental merging and product units,
but this is supporting comparison, not proof that every historical archive
producer/version implements that same contract. No sequence/checksum is present
in these CORE30 records; metadata remains UNVERIFIABLE_NO_SEQUENCE. This is a
fidelity limitation, not a claim that all files are corrupt or unusable.

**Result: partial documentary gap closed (field mapping/time), not full H02
replay qualification.** Exact-profile mutation/completeness/unit evidence is
still required for the affected stateful release. Do not request the same
source documents from Bobby again; continue official-source investigation and
record precise unsupported claims. No new archive fetch, synthetic production
qualification, canonical promotion or raw retirement occurred.

The additive SDK implementation/negative real-release test is recorded in the
[CORE30 handoff](OKX_CORE30_FIRST_EXECUTION_20261108.md#public-sdk-contract-check--2026-11-09).

## 15. Real archive hypothesis audit — 2026-11-09 Asia/Saigon

Owner requested continuing immediately. Checked the official English and
Chinese Field information dictionaries and the official catalog/live-book
documentation; the Chinese body SHA10a2f502.../149862bytes gives no additional
archive-specific unit or mutation rule. A separate candlestick-volume field
does mention contract/base quantities; it is NOT orderbook quantity evidence.
No broker account, trading API, new archive capture or external support
message was used. Documentary hashes are in the existing evidence JSON.

The finite offline runner additionally inspected real retained Parquet,
without constructing a synthetic REPLAY_QUALIFIED production profile:

- Whole30 BETH days:122,380messages. Other three core products: first4096
  messages on each of2026-10-05/10-20/11-03UTC,12,288messages/product.
- Total39parts/159,244messages; full touched-part hashes reverified over
  1,955,970,115bytes. Daily receipts pin the prior whole-source CRC/logical
  readback, not a new whole-source gzip scan in this audit.
- Independent reference maps and optimized BookEvidence agree after every
  inspected source event under the explicit absolute/delete-zero hypothesis;
  per-day projection hashes and source mutation witnesses retained.
- For BETH, prior candidate equals a later source snapshot2847/2850 times
  under absolute/delete-zero,262/2850 under additive/delete-zero and2136/2850
  under absolute/ignore-zero. This denominator includes all later snapshots,
  unlike the earlier2612/2615 diagnostic that counts barriers AFTER updates.
  These comparisons favor one hypothesis; snapshots are NEW EVENTS, not
  independent checksums or proof that any of the three differences is lost data.
- BETH has15,545zero-quantity entries referring to existing candidate levels
  and91,089positive changes at existing prices. Source witnesses bind each
  example to exact part/result SHA and physical member/row, without an
  invented venue sequence or historical quantity conversion.

Prior whole-source diagnostic receipts across393,826,385messages record
exactly the same number of zero quantities and deletions of existing levels:
BETH15,545; spot168,807,792; inverse185,513,655; linear116,059,820. No candidate
crossing/bootstrap failure was recorded, and candidate state stayed≤400/side
on the three large markets (BETH max47bids/28asks). These are observations
under a hypothesis, not proof of hidden venue depth or economic-unit mapping.

**Disposition:** implementation consistency and stronger empirical evidence,
not source-contract acceptance. No production profile, source unit or consumer
release was invented. The actual canonical gate remains OKX_NOT_RELEASED.
If a separate opt-in research-preview based on declared assumptions is wanted,
it needs an explicit quality-policy decision; it must not weaken or relabel
the strict endpoint. That choice was presented to Bobby, not silently applied.

Exact evidence, resource numbers and cursor bug fix:
[bounded real audit handoff](OKX_CORE30_FIRST_EXECUTION_20261108.md#real-source-audit-and-release-cursor-fix--2026-11-09).

## 16. Owner-accepted native archive mapping — 2026-11-09

Bobby approved the concrete versioned-profile/capability-separation proposal
and requested implementation immediately. This supersedes the previous
all-or-nothing disposition for CORE30 native-price-level replay only. No
separate preview endpoint or invented producer certification is introduced.

- Profile `okx_archive_l400_absolute_v1`; exact policy and evidence pins in
  configs/okx_native_profile_20261109.json. Four existing products and120
  exact captured days only. This is not acceptance of delivery/options,
  another date bucket, Module5, historical economic factors or engine H05.
- Snapshot replaces the complete supplied declared-depth state. Updates use
  absolute quantities by side/price, zero removes, unmentioned levels stay.
  All supplied deeper levels remain until L100 projection; no artificial depth.
- Units: BETH and ETH for the two spot books; contracts for both swaps. This
  is the accepted mapping from OKX product-unit documentation to the observed
  archive, explicitly not an archive-specific producer statement. The current
  API guide's explicit merge recipe is located in its spread-book section;
  do not cite that placement as direct archive documentation.
- Missing sequence is `UNVERIFIABLE_NO_SEQUENCE`, not a demonstrated data
  gap or a reason by itself to disable deterministic native-price-level replay.
  Historical factor conversion, queue position, exchange/receive timestamps
  and multi-leg execution claims remain unavailable, with capability errors.
- Whole-source numeric/CRC evidence and159244-message independent audit stay
  separate. The owner policy accepts the empirical mapping; it does not change
  what those tests measured or establish missing-message absence.

Technical release still requires pinned installed-reader tests,120part
hash/footer checks and real production-reader/reference/resume checks. An
uncommitted reviewed source packet is recorded honestly; no clean tag or
unchanged consumer environment is claimed to contain the new reader.

See [accepted detailed policy](<QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md#33-accepted-native-book-source-profile--2026-11-09>)
and [scoped release card](implementation_plan.md#okx-core30-native-profile-release).

Technical gate subsequently PASS:96installed-wheel tests, all120part hashes,
real production/reference159244events and all-four cross-day/resume checks;
canonical/public smoke and reader-group ACL PASS. Native scope released via
run20261109T060223Z; full evidence is in the
[current handoff](OKX_CORE30_FIRST_EXECUTION_20261108.md#native-profile-release--2026-11-09).
H02's broader delivery/options/historical-economic-factor work is not silently
marked complete by this native-only acceptance.
