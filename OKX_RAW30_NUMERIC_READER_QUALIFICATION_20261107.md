# OKX RAW30 — Numeric Parquet, bounded reader và release disposition

Ngày thực hiện: 2026-11-07 UTC. Scope: repo historical-market-data duy nhất.
Tracker: [H02/H03/H04 và execution card](implementation_plan.md#okx-phase-h02).
Authority: [guide §31](<QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md#okx-raw30-qualification>).

## 1. Kết luận hiện tại

**Numeric pilot và candidate-reader checks hoàn tất; H02/H03/H04 toàn bộ
CHƯA PASS, CHƯA full30 normalized/released.** Bộ30ngày đã capture đủ180archives;
lần này không tải thêm archive nào. Pilot đọc đầy đủ
sáu archive ngày2026-11-01, giữ mọi native message/level, không biến update
thành snapshot độc lập và không chỉ cắt lấy100levels.

6/6archives,770members,22,756,257messages: whole gzip CRC và exact numeric
readback PASS.26/26candidate tests + queries6scopes PASS, zero skipped.
Numeric baseline Zstd6 lớn hơn raw gzip30.8%; measured mix dùng hai layout
tuned và bốn baseline còn lớn hơn26.0%. Không gọi đây là disk-saving release.

Numeric roundtrip, source semantics và consumer release là ba gate khác nhau.
Parquet đọc được không có nghĩa đã chứng minh book L100 hay option ATM đúng.
Chưa có source-complete replacement được release cho180inputs nên **raw
retirement chưa eligible, đã xoá0file/0byte**. Không mở lookback mới.

## 2. Raw thực có và phạm vi phép đo

- Capture:180/180files, UTC2026-10-05..2026-11-03 inclusive,6scope/day.
- Tổng compressed raw:31,063,854,968bytes =31.064GB =28.93GiB, đếm object một lần.
-174file mới và6reuse từH02; receipt/inventory/hash đã đối chiếu. Sáu fileH02
  là shared evidence, không được xoá chỉ vì pilot dùng xong.
- Inventory SHA256:
  `e11882e63158274407964966ea5e4702e57070887578793897501aba73498120`.
- RAW30 capture không tự chứng minh whole gzip CRC/replay của180files.
  CRC/readback trong bảng dưới chỉ áp dụng archive đã encode đầy đủ.

| Scope | Raw của30ngày, bytes |
|---|---:|
| ETH-USDT | 3,281,371,612 |
| BETH-ETH | 1,163,957 |
| ETH-USDT-SWAP | 11,853,885,091 |
| ETH-USD-SWAP | 2,826,556,948 |
| ETH-USD delivery family | 2,041,417,975 |
| ETH-USD option family | 11,059,459,385 |

Đơn vị: MB/GB decimal; MiB/GiB binary. Không so Parquet compressed với JSON
expanded rồi gọi đó là tỷ lệ giảm so với raw gzip đã nén.

## 3. Numeric encoding và layout đã làm

[numeric_archive.py](collectors/okx/numeric_archive.py) dùng safe sequential
gzip/tar, không giải nén ra disk, không network. Schema typed nested:

```text
member_ordinal, row_offset, instrument, action, event_ts_ms,
bids/asks: list<struct<price,quantity,order_count>>
```

Price/quantity: int64 scale9 hoặc Decimal128(38,18), exact, reject precision/
overflow thay vì round; order_count integer. Scale encoding không phải tick
size hay contract factor. Giữ all native levels, zeros/padding, member/row
order; không claim quantity đã đổi thành base coin/USD. Metadata ghi rõ
`UNQUALIFIED_NATIVE_NO_ECONOMIC_CONVERSION`.

Mỗi archive: input SHA, safe members, whole gzip EOF/CRC, count/schema,
all-group exact logical Arrow readback trước rename part, fsync/hash/result.
Digest canonicalizes nested Arrow schema: Parquet có thể đổi child name
`item` thành `element` dù values không đổi. Initial tiny BETH attempt phát hiện
khác schema-label này; evidence giữ nguyên, đã sửa và selftest trước rerun.
Không phải dữ liệu nguồn bị hỏng; rerun đã debit prior time/expanded/output.

Finite baseline: i64/Zstd1,3,6 và Decimal/Zstd3. Decode group hard32MiB;
chunk <=4MiB source /8192rows. Follow-up chỉ đọc Parquet đã SHA-verified,
coalesce <=8MiB Arrow/group; không concat lịch sử vào RAM.

### Kết quả baseline — sáu scope đã hoàn tất

| 2026-11-01 | Messages | Raw gzip MB | i64/Zstd6 MB | CRC + exact readback |
|---|---:|---:|---:|---|
| BETH-ETH | 800 | 0.010884 | 0.018818 | PASS |
| ETH-USD-SWAP | 1,875,016 | 40.539 | 51.291 | PASS |
| ETH-USDT | 1,896,470 | 50.345 | 58.905 | PASS |
| ETH-USD delivery family | 4,550,867 | 52.806 | 74.239 | PASS |
| ETH-USD option family | 9,163,774 | 98.695 | 147.667 | PASS |
| ETH-USDT-SWAP | 5,269,330 | 192.691 | 236.792 | PASS |
| **Tổng** | **22,756,257** | **435.088** | **568.913** | **6/6PASS** |

Expanded stream tổng4,064,673,792bytes (~4.065GB); zero timestamp regressions,
zero out-of-UTC-bucket rows, zero update-first members across770members.
Không có source sequence để suy ra venue gap-free. Các số này chỉ scope6file.

### Layout comparison đã đo đủ

| Scope | Small-group Zstd6 MB | 8MiB group + time/cursor delta Zstd6 MB | So raw gzip | Row groups |
|---|---:|---:|---:|---:|
| ETH-USDT | 58.905 | 48.397 | 0.9613× | 232 →38 |
| ETH-USD-SWAP | 51.291 | 40.993 | 1.0112× | 229 →41 |

Selective delta chỉ cho member/row/time; nested numeric levels dùng plain,
dictionary cho instrument/action. Delta mọi cột hoặc byte-stream-split đã đo
và lớn hơn baseline ở hai scope lớn, không chọn vì nghe có vẻ tối ưu.
All-group exact readback PASS cho mọi variant hoàn tất. Sparse BETH có
fixed Parquet/footer overhead; không ép cùng một compression ratio mọi scope.

Measured mix (hai tuned files ở bảng trên + Zstd6 baseline của bốn scope còn
lại):548,107,017bytes =548.107MB, raw435,087,629bytes =435.088MB. Mix lớn hơn
raw gzip25.98%, nhưng nhỏ hơn expanded stream86.52%. Đây là tổng lựa chọn đã
đo, chưa phải một canonical release gồm selected parts. Không giữ nhiều
variants mãi như thiết kế production; pilot hiện giữ để audit/quyết định.

**Chưa có số normalized30ngày đo thực.** Một ngày/scope chỉ cho estimate
conditional, không thay coverage/size audit của toàn bộ180archives; chưa
extrapolate tỷ lệ này ngược về2025. Sample2026-11-01 là Chủ nhật; không gọi nó
là representative stress-day hoặc statistical forecast cho tháng/năm.

### Actual parser cap fault, corrected without losing completed work

Linear-swap member physical row893391, ts1793505191957: exact five-field
`action=update`,287bid mutations/404ask mutations,404unique ask prices,
147ask quantities0. It is not a malformed triple schema or proof of corrupt
raw: the initial parser incorrectly applied400state depth to an update array.

Correction: snapshot array cap400; update mutation safety cap4096 plus existing
4MiB/line and32MiB/decode bounds. Preserve all404mutations, no truncation or
Module5/L5000 qualification. New regression preserves800mixed mutations and
rejects excessive/invalid snapshot/update shapes.

Resume through the same registered runner; five completed results and all
their part SHA/readback flags reverified/adopted, never re-encoded. Last archive
restarts from raw because partial footer/progress is not a durable accepted
archive checkpoint. Original raw and failed attempt remain untouched.
Resume packet debits prior2,973,999,104expanded bytes,1,576,593,025output bytes,
conservative1,792.29CPU-s; remaining1,507CPU-s/1,515wall-s. No reset/extension
of original16GiB/10GiB/3300CPU-s/3600wall budget and no additional GET.
Resume completed successfully, exit0:5,269,330linear-swap messages, snapshot
arrays max400/side, observed update arrays max509asks/480bids. Five wide
update examples retained in result. No mutations discarded; no source data
overwritten. Actual unique expanded bytes4,064,673,792; cumulatively charged
4,295,335,936bytes including failed prefix/re-read, below16GiB.

## 4. Reader và kiểm thử

[CandidateArchiveReader](loaders/okx_archive.py) là operator-private numeric
message inspector, KHÔNG export qua data_loader hay wheel. Nó:

- Pin result/file SHA, explicit parts/row groups; không glob dữ liệu ở query
  hay global ORDER BY, không materialize historical DataFrame.
- Prune instrument/[T0,T1), decode <=32MiB/group, output <=caller target
  (max8MiB), pull-based/no prefetch, cancel/context close.
- Cursor bound result hash + filters + projection + physical group/row;
  không dùng timestamp-only nên không bỏ message cùng millisecond.
- Chặn mutated input và chặn `open_stateful_archive` khi profile/release chưa
  qualified. Không có flag bypass public release.

State primitive giữ đúng một current full native book; synthetic tests cover
bootstrap, empty update, snapshot replacement, crossed rejection atomic,
level101→100, immutable output, exact integer/no float và bounded full-book
checkpoint/hash/binding/restore. Checkpoint helper không tự ghi disk hay
advance collector cursor: future writer phải commit part/manifest trước.
Synthetic replay correctness KHÔNG tự qualify actual OKX archive profile.

Final pinned-image run26/26tests PASS/1.344s, zero skipped, including wide-update
and verified-resume cases; real probes6scopes PASS. Host regression82tests:
75PASS/7Arrow-dependent skipped; all7cases PASS in the pinned-image26-case
suite. Across the appropriate environments all82selected cases are covered.
Không gọi skipped là PASS. First/repeat queries không flush OS cache, không
claim cold-cache SLA; TTFB bao gồm hash verification đầu lần mở reader.

Final one-minute native-message query includes both bids/asks and metadata:

| Scope (first member) | Rows | Groups read / total | First batch ms, first/repeat | DuckDB count/filter ms |
|---|---:|---:|---:|---:|
| BETH-ETH | 1 | 1/1 | 2.3 /4.7 | 4.2 |
| ETH-USD-SWAP | 1,388 | 1/229 | 383.0 /320.8 | 22.3 |
| ETH-USD delivery | 1,451 | 2/556 | 508.5 /589.4 | 83.3 |
| ETH-USD option | 2 | 1/1,119 | 1,115.0 /1,165.6 | 113.2 |
| ETH-USDT | 1,333 | 1/232 | 467.5 /392.2 | 63.9 |
| ETH-USDT-SWAP | 4,117 | 1/644 | 1,434.6 /1,560.2 | 83.4 |

First-batch time includes full candidate-file SHA verification; query selects
one explicit instrument/[first_ts,first_ts+60s), not whole chain or warm-only
book execution. Max decoded input1,844,612bytes; max emitted batch120,904bytes
at1MiB target. PeakRSS182.93MiB under768MiB cap. No OS cache flush, no SLA.
Tuned layout count/filter also matches baseline: inverse4.70ms/spot3.29ms.
Đây là bounded transport/analytical query, không phải full L100 state replay
hay QuantBT end-to-end benchmark. Full-state pre-roll/durable checkpoint and
qualified real-market acceptance remain unfinished; unit primitives alone
do not meet full H04 exit criteria.

## 5. Source-proof và release gate còn thiếu

| Gate | Đã chứng minh | Không được tự claim |
|---|---|---|
| H02 raw identity/schema | Catalog/hash/member shape, exact5fields, action, native order | Quantity mutation/unit/snapshot completeness của mọi profile/date |
| H03 numeric transport/layout | Full archive numeric readback và actual codec/layout bytes cho completed samples | Full-state equivalence, full30 migration, final capacity acceptance |
| H04 candidate | Byte-bounded native iterator, cursor/projection/cancel, synthetic state/checkpoint | Qualified real-market L100 seek/pre-roll/resume across files/days |
| H07 option band | Existing causal-policy guards fail closed | Actual ±20% selection without historical eligible index/revisions |
| H10 release | Accepted manifest remains unchanged, legacy readers unaffected | New shared endpoint/consumer cutover without gates |
| Raw retirement | Conditional policy recorded in guide§31 | Delete unconverted/unreleased/shared inputs |

Recent fixtures hỗ trợ giả thuyết absolute price-level quantity/delete-zero;
đó không tự chứng minh mọi archive profile hoặc sequence completeness.
Không có venue sequence/checksum trong exact five-field envelope; giữ
`UNVERIFIABLE_NO_SEQUENCE`, không bịa seq/gap/cadence100ms.

RAW30 orderbook chỉ có instId/action/ts/bids/asks, không có historical ETH-USD
point-index để chọn option band tại từng thời điểm. Existing H02 index data
là1m candles, không phải qualified point-index history; không dùng current
price hay candle proxy trái guide. Current instruments snapshot không tự
chứng minh toàn bộ expired contract revisions đã biết ở thời điểm lịch sử.

Đã đối chiếu [official OKX option specification summary](https://www.okx.com/help/get-started-with-okx-options):
current ETH option multiplier0.1, không mặc định1. Tài liệu current này không
tự thành archive-specific historical revision/known-time proof. Cần đủ proof
trước conversion/executable option release, tránh sai economic size10×.

Không phát hiện numeric/CRC defect ở completed pilot; còn thiếu qualification
không được mô tả thành source corruption. Owner choice core-first versus wait
for option remains pending, không coi preselected async option là đã duyệt.

## 6. Tài nguyên, evidence và an toàn

- Existing image only:
  `sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45`.
  No build/pull/install/source bind. Reviewed worker qua stdin/source zip.
- Main pilot2CPU/4GiB/128PIDs, tmpfs128MiB,3600wall/3300CPU-s,
  expanded16GiB/output10GiB/floor105GiB. Một heavy job, project locks.
- Small tuning/check:0.5CPU/768MiB, no network, inputRO; tuning≤300s/run,
  aggregate2GiB output gồm cả prior variants. Reader≤120s. Timeout dừng đúng
  named helper container, không để test chạy mồ côi.
- Measured baseline peak259.62MiB; final reader check182.93MiB;
  layout comparison146.2MiB. Đây là
  measured high-water, không phải cap hay estimate cả30ngày.
- Retained experiment outputs/reports:2,582,584,257bytes main pilot +
  747,826,153bytes tuning +50,358bytes reader evidence at audit. Includes
  allfinite variants and preserved failures, not production selected size.
  Free218,191,847,424bytes (~203.21GiB) at11:53UTC; no disk quota purchased.
- Accepted manifest SHA remains
  `7227a1b09fb53a0ef6599afe5c9a8f82d643e748491b1b42d87d8b36de330ac1`:
  eleven existing datasets,zeroOKX. Legacy loader/storage/Deribit source hashes
  và old implementation_plan suffix byte-identical HEAD.
- No Git commit/push/merge, secrets, unrelated project or consumer environment
  changes. No new date fetched. Raw deleted0; no accepted-data mutation.

Operator-private evidence (root `/srv/primus/historical-market-data/state/okx_historical`):

```text
phase_h09_raw30/20261005-20261103/{inventory,progress}.json + ledger.sqlite
phase_h03_numeric30/run-20261107T110352Z/   # initial schema-label failure retained
phase_h03_numeric30/run-20261107T110514Z/   # five complete + preserved linear partial
phase_h03_numeric30/run-20261107T113837Z/   # adopt five, resume last archive
phase_h03_numeric30_tuning/run-20261107T111308Z/ # delta/split comparison
phase_h03_numeric30_tuning/run-20261107T112039Z/ # byte-sized layout comparison
phase_h04_numeric30/run-20261107T111138Z/  # initial20-test/query report
phase_h04_numeric30/run-20261107T113301Z/  # 24tests,5scopes,native/layout queries
phase_h04_numeric30/run-20261107T113823Z/  # 26tests,wide-update/adoption regression
phase_h04_numeric30/run-20261107T115252Z/  # final26tests,6scopes,full native queries
```

Final pilot result SHA256:
`be156fd7e2c00c6c8755fc69b1db82bf1d7b2310af30238f24dbf964fceb4d51`.
Final reader result SHA256:
`d013813ffe9eddd90d4f861f97a483f3155b8bf30c566433796a6a58ae38287e`.
Fresh Discord monitor11:53:08UTC:status pass,blocked_checks=[]; B0 remains
pass_with_accepted_waivers, not a new unconditional full-release approval.

Do not give readers access to private state/logs or point them at draft parts.
No copy/paste public endpoint is advertised before release.
