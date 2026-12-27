# Packet L — công bố RFQ/Nitro hữu hạn

## Quyết định hiện hành — OWNER APPROVED, 11/11/2026

### Executed23:28:51VN — PUBLISHED_RFQ_NITRO

- v3 finished successfully in38.821s;61 installed regressions PASS, zero skips.
  Five bounded shadow queries plus five per actual user PASS; cursor pages
  disjoint, exact Decimal/native units retained. Thanhvuong write/private-state
  denial PASS. No user environments changed.
- Exactly two datasets added; all13 prior entries/build identities preserved.
  Current canonical SHA256:
  `506121fc3aafbeed7ef75e67e05b0606c6d99a92061ee7267d585d1a7b57319f`.
-5457 parts/1361637 rows,148256642 payload bytes reused; all fresh part hashes
  match accepted full-row audit. No new Parquet, refetch, image or raw deletion.
- Total conservative CPU debit209.767s/900; metadata across all attempts
  177401432bytes/256MiB. Original failures retained, not erased.
- Runtime receipt: state/okx_historical/phase_liquidity_release/20261111-L-v3/
  publication.json. Public SDK/wheel/examples:
  [consumer guide](OKX_RFQ_NITRO_PUBLIC_CONSUMER_GUIDE_20261111.md).
-4519 pending source rows remain outside this immutable release. Pilot resume
  and permanent operations are distinct from this completed publication.

### Latest owner approval — one final 600-second window

Owner explicitly approved all five continuation steps and ONE new L window
of 10 minutes from actual execution start, because the old21:56:07VN deadline
expired. This supersedes only that deadline: 900CPU-s TOTAL,192CPU-s prior
debit,1CPU/1GiB/no-network and256MiB metadata across ALL attempts remain.
Reuse the accepted wheel/index/Parquet/all-row audit; fresh hashes, regression,
bounded queries and both actual-user checks are still required. No retry loop,
refetch, conversion, image, user-venv install or raw deletion. The finalizer
requires BOTH catalogue-finalization and ten-minute-window approval flags.
Pilot recovery/H06/H07/H10/H09 are separately scoped work after L, not L IO.

### Actual status21:50VN — full audit PASS; publication BLOCKED before CAS

- v2 offline wheel PASS;58installed tests PASS/zero skips2.273s.
- All5457parts/1361637rows exact full readback PASS;148256642Parquet bytes,
  immutable index164716544bytes. Pending4519rows excluded; no market-data rewrite.
- v2 stopped21:42:47VN/noOOM before CAS: **11071RFQ leg series** made
  the release descriptor1434087bytes, exceeding reader1MiB guard. This is a
  metadata layout issue, not a failed financial-data/readback audit.
- Canonical prior2f899dd6... unchanged. Source audit7b4b29e8...,
  failure51e17e92..., rc9wheel846188f9... retained; v2 unit190.860961CPU-s,
  prior+conservative total debit192CPU-s for any separately approved finalizer.
- Fix prepared: small descriptor + hash-pinned streaming coverage.jsonl;
  SQLite per-series index/Parquet/wheel unchanged.6stdlib tests PASS0.126s,
  including8000instrument universe; expanded installed suite NOT_RUN yet.
- A separate ONE finalization permission was requested: same21:56:07VN
  deadline/900TOTAL CPU/256MiB across ALL attempts,1CPU/1GiB/no-network,
  reuse audit/index/wheel/data, fresh part hashes, tests/shadow/user checks,
  exactly2dataset CAS. Historical request: subsequently approved above.
  Candidate runner tools/liquidity_pilot/finalize_public_20261111.py requires
  PRIMUS_HMD_L_CATALOGUE_FINALIZE_20261111_APPROVED=approved.

Owner đã duyệt gói thực thi L một lần: test + wheel code-only offline +
snapshot/audit + công bố đúng hai dataset nếu tất cả gate pass.
Các phần DRAFT bên dưới là lịch sử đề xuất, không phải giới hạn hiện hành.

1. **Status:** OWNER_APPROVED backend recovery after v1 STOPPED_RETAINED;
   v1 failed before tests/snapshot/publication,0.40631unitCPU-s/noOOM,
   missing jaraco from zip-imported pinned setuptools. Original evidence kept.
   Owner explicitly approved ONE v2 with old deadline21:56:07VN and900TOTAL
   CPU-s (conservative1CPU-s prior debit); BOTH attempts share256MiB output.
   Backend extraction + Python -I -S isolates it from user site packages.
   v2 requires additional PRIMUS_HMD_L_BACKEND_RECOVERY_20261111_APPROVED=approved;
   no automatic later retry. Not a permanent updater grant.
2. **Goal:** canonical immutable RFQ/Nitro + bounded public SDK.
3. **Scope:** phần Parquet đã materialize trong pilot ETH20261111-v1; loại
   mẫu Tardis chưa qualified, không fetch/BTC/QuantBT hay sửa user venv.
4. **Inputs:** prior manifest SHA256
   `2f899dd6b8ada84c66c57e13ca8737218dcfa95da7f69c21e9a29bad03f9cd8f`;
   source packet89c9ac3c..., mount policy40da865d..., offline build lock.
5. **Guide:** guide unified§8.5/9/44–45; contract candidate và public fixtures.
6. **Artifacts:** source pins, rc9 wheel, immutable public locator/release,
   all-row readback, coverage/disposition, actual-user and CAS receipts.
7. **Order:** isolated wheel -> installed regressions -> snapshot/audit ->
   bounded shadow queries -> locks/ACL/files -> additive CAS -> actual users.
8. **Tests:** 28previous fixtures PASS baseline; expanded public/privacy/
   export/manifest tests + legacy regression must pass inside this execution.
9. **Resources:** one unit under primus-build.slice,1CPU/1GiB/noSwap/no-network,
   128tasks,1200wall seconds from start/900aggregate CPU-seconds;256MiB ALL
   new metadata/index/source/wheel/reports, excluding verified payload hardlinks.
   Index240MiB leaves metadata headroom. Volume305GiB/local105GiB/100k inodes,
   host MemAvailable6GiB and fresh passing monitor. This is a one-use explicit
   exception while the legitimate Git slot remains occupied; never touch it.
10. **Exit:** only IDs okx_rfq_public_executions_v1 and
    okx_nitro_market_history_v1 added; old13dataset/build/git identities exact.
11. **Stop:** retain any failure/partial/evidence, no automatic retry/repin/
    rollback. No images, market network, raw deletion or permanent updater.
12. **Handoff:** pinned wheel is supplied, not installed into Bobby/Thanhvuong
    venvs. Finite pilot stopped20:54:12VN due monitor gate/noOOM; do NOT restart
    under L. Current monitor is fresh/pass; pending capture remains private.

Exact one-use runner: `tools/liquidity_pilot/release_public_20261111.py`, no
arguments, Bobby UID1000, PRIMUS_HMD_L_RELEASE_20261111_APPROVED=approved,
only the approved dedicated `primus-hmd-liquidity-l-20261111-v1.service`.

## Historical proposal (superseded by the decision above)

**DRAFT — CHƯA DUYỆT THỰC THI.** Chuẩn bị theo yêu cầu owner sau khi
13reader fixtures và5bounded real queries pass. Đây không phải packet R
native derivatives, không phải quyền publisher/updater hoặc pin mới.

## 1. Phạm vi và dữ liệu được đề xuất

Chỉ snapshot đã materialize từ finite ETH pilot `20261111-v1`; không fetch,
mở thêm BTC/đợt archive hay reset accounting. Hai dataset ID dưới đây là đề
xuất, chưa tồn tại như public exports:

- `okx_rfq_public_executions_v1`: public ETH packages, **mọi leg** của package
  kể cả mixed-underlying, cùng cursor/source anomaly. Public executions không
  phải quotes/eligibility/fill hay lịch sử RFQ firm bid/ask.
- `okx_nitro_market_history_v1`: confirmed native1m/UTCdaily candles, observed
  native L5/trades (chỉ khi có), catalogue observations và connection gaps.
  Không dùng candles để giả lập historical book. L5 chỉ từ capture thực tế;
  chưa có đường full historical Nitro book miễn phí đã qualified.

Loại mẫu Tardis đang SOURCE_QUALIFICATION_BLOCKED khỏi reader/release.
Không gọi subscription ACK là trade observation. Giữ signed spread prices,
Decimal128(38,18), source quantity/price units, package ratios và source IDs.
Không tự đổi coin/contract thành ETH/USD bằng rule hiện tại áp ngược lịch sử.

RFQ knowledge-time vẫn modeled execution+15minutes, không phải observed
publication. Giữ event/received/ingested/modeled timestamps riêng và quality
flags; không biến print thành quote khả dụng ở execution time. Metadata hiện
tại không chứng minh tick/lot/rules vintage. Consumer không được silently
forward-fill gap hoặc bỏ leg/anomaly chỉ để tạo backtest thuận tiện.

## 2. Kiến trúc storage/index/query

Một bản canonical typed Zstd Parquet; ưu tiên hardlink cùng filesystem những
part đã qualified thay vì copy/re-encode toàn bộ. Full SHA/schema/footer/
exact-readback receipt phải khớp. Giữ metadata writer-origin của file; public
capability envelope phải phân biệt origin PRIVATE với release acceptance,
không xoá/sửa metadata nhằm làm file private trông như đã public từ trước.

Public immutable locator index + root-relative receipts/coverage/profile nằm
dưới canonical storage, không symlink vào private state. Không cấp ACL cho
researcher đọc operator ledger, logs hoặc raw. Index chỉ các row thực sự có
trong snapshot materialization watermark; pending/source capture tiếp tục
được báo riêng. Index/row locator phải khớp toàn bộ Parquet, không chỉ5mẫu.

Public index đề xuất:

- Bounded SQLite read-only hoặc equivalent typed locator, không chứa secrets,
  đường dẫn host tuyệt đối hay private authority. Không dùng public reader để
  đọc mutable collector DB.
- Index `(dataset,instrument,bar,event_ts_ms,row_id)`; `bar` là column typed,
  không JSON scan. Catalogue coverage per-series/day có row count/min/max,
  quality/gap và part hashes, không quét hết history chỉ để tìm first/last.
- Parquet partition dataset/day; part statistics/locator để prune đúng phần
  cần đọc. Không eager-concat datetime range vào RAM. Không bắt buộc DuckDB
  scan full files cho truy vấn một vài event; nếu có SQL analytics path thì
  parameterized/time+instrument+bar pushdown,1thread/64MiB/spill bounded.
- Giữ giới hạn candidate: default512rows/1MiB, max4096rows/8MiB output,
  selected part32MiB/Arrow16MiB,128MiB full checksums/page, cooperative10s.
  Cursor keyset gắn immutable snapshot/query/index revision, range UTC `[a,b)`.
  Mở query mới để thấy batch incremental mới, không thay snapshot giữa trang.
- Không arbitrary SQL input, implicit resampling, dùng ingest order làm
  event/availability order hay tự chọn revision mới nhất mà không policy.

ABI dự kiến là bounded Arrow `page`/`iter_batches` qua class public RFQ và
Nitro riêng; tên class/export và chữ ký sẽ chốt trong implementation trước
release, chưa được quảng cáo là `from data_loader import ...` đã dùng được.
Contract/schema/provenance là ranh giới với QuantBT; không sửa code QuantBT.

## 3. Acceptance bắt buộc trước publication

1. Chốt immutable watermark/inventory/source/wheel/prior manifest hashes,
   actual coverage/EOF-vs-cap/gaps/zero-trade disposition. Dùng snapshot hữu
   hạn; không yêu cầu pilot live phải dừng hay biến pending thành mất data.
2. Full selected-part integrity/schema/footer/readback receipts, index-to-row
   completeness/uniqueness, native financial/level validation. Audit public
   payload/provenance để không lộ private path/credentials; giữ public raw
   provider JSON chỉ khi privacy/schema gate pass.
3.13candidate fixtures đã pass là baseline, KHÔNG thay thế public reader
   fixtures trên immutable index, additive exports và pinned installed wheel.
   Test cursor qua nhiều part/day/ties, checksum/index mutation/corruption,
   concurrent capture không đổi snapshot, empty/gap/revision semantics.
4. Bounded actual public queries đo cả discovery/page/RSS, đối chiếu nguồn;
   legacy loader regression và actual Bobby/Thanhvuong read/deny. Không cài
   wheel hay sửa venv/kernel của user trong publication packet.
5. Chỉ thêm đúng2dataset nếu tất cả gate pass, manifest lock/CAS từ exact
   prior được duyệt; giữ mọi old entry/build identity. Source/manifest drift
   thì stop, không auto-repin/rollback hay dùng pin của packet R cũ.

## 4. Phối hợp với R, tài nguyên và dừng lỗi

R vẫn chạy theo scope cũ. Chuẩn bị source/index offline có thể song song,
nhưng publisher mới phải chờ R settle; khi đó trình **hash prior thực tế**
và exact additive diff cho owner duyệt, không bind mù vào “latest”.

Giới hạn đề xuất cho một public-release packet tương lai:1CPU/1GiB/noSwap,
128tasks,300s/240CPU-s,128MiB metadata mới không gồm verified hardlinks,
volume free305GiB/local105GiB/100k inodes, fresh passing monitor. Chỉ dùng
deps/image hiện có, offline/no build/pull/install. Đây là QUOTA ĐỀ XUẤT,
chưa cấp quyền và chưa đảm bảo full integrity scan sẽ vừa; phải stat exact
inventory và giảm scope hoặc xin điều chỉnh hữu hạn nếu không vừa.

Failure giữ source/raw/parts/receipts, không xoá để ép fit; publication
post-CAS lỗi thì điều tra, không restore manifest cũ. Không automatic retry,
nguồn mới, raw retirement hay chỉnh worker/policy của project khác.

Updater dài hạn là packet riêng: cadence/rate/backoff, persisted request/
output quota, overlap/anomaly/cursor transaction, mount/disk/health guards,
observed WS gap/reconnect, checkpoint-before-incremental-publication và
retention được duyệt. Pilot hiện tại tiếp tục đến deadline cũ, không tự thành
service vĩnh viễn.

## 5. Tình trạng duyệt

Chỉ private operator acceptance tại
[báo cáo11/11](OKX_RFQ_NITRO_READER_ACCEPTANCE_20261111.md) đã hoàn tất.
Public index/export/wheel/ACL acceptance và CAS **NOT_RUN**. Owner duyệt
gói test một lần không đồng nghĩa duyệt packet L hoặc permanent updater.
Implementation/real immutable hashes sẽ được trình trước lần thực thi.
