# OKX offline disk estimate — narrow owner-requested retest

## Approval and boundary — 2026-11-07

Owner: “Bạn test lại và báo cáo con số estimate cho tôi nhé”. This admits
only the offline eight-archive encoding/resource pilot below, not full H03,
bulk acquisition, source qualification, reader publication or raw deletion.
Guide references: §§22.2, 23.9.3; plan: OKX-H03. Existing qualified decoder
gates remain unresolved; this experiment transports every native message,
level and padding value without interpreting snapshot/update semantics.

Exact operator command, as Bobby from the repository:

```bash
PRIMUS_HMD_OKX_DISK_ESTIMATE_APPROVED=approved python3 tools/okx_disk_estimate.py --run-approved
```

The runner records its exact source SHA, dirty diff SHA, Git HEAD, input hashes,
literal Docker argv and limits in `packet.json` before starting the worker.
It feeds reviewed code through stdin; there is no source-code bind mount.
Existing pinned image `sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45`
is reused with `--pull never`; no new image, dependency installation or network.

- Inputs: only the eight existing H02 content-hashed archives (651,875,753 bytes).
- Writes: new private `state/okx_historical/phase_h03_estimate/run-UTC/` only.
- Guard: exact approval variable; branch, accepted manifest/input hashes,
  one-project-pilot lock and no running project historical phase service.
- Limits: 2 CPU, 4 GiB memory/no swap, 128 PIDs, 64 MiB tmpfs, 1,800s wall,
  1,500 CPU-s, 10 GiB expanded input cumulative, 10 GiB output, 105 GiB free
  floor and 100k free inodes at start. No archive extraction to disk.
- Candidate: nested Arrow columns, exact lexical triples (no float conversion),
  physical member/row cursors, Zstd3/dictionary, 8 MiB source-input batches.
  This is a lossless transport sizing baseline, not the final normalized
  integer/Decimal schema or full-state/checkpoint design.
- Validation: raw SHA; strict message shape; full gzip CRC/EOF; every Arrow
  row-group logical digest after Parquet readback; footer/row counts; accepted
  release manifest unchanged. State replay/depth correctness is not asserted.
- Stop/recovery: fail closed on bounds/shape/hash/readback errors; stop only
  this named container on timeout. Retain partial outputs and all raw. No
  automatic retry, budget reset, deletion or production repair.

Results and scope-weighted extrapolation will be appended after execution.

Preflight caught a changed manifest before any container started. Read-only
review: current manifest is `status=pass`, updated `2026-11-07T01:12:29+00:00`,
contains the existing eleven legacy datasets and no OKX dataset. Pin the actual
current SHA `7227a1b09fb53a0ef6599afe5c9a8f82d643e748491b1b42d87d8b36de330ac1`
for before/after comparison; do not restore the old H02-time manifest. The
existing monitor `expected_heartbeats` exception remains reported, not passed.

## Kết quả thực đo — 2026-11-07

**PARTIAL_BUDGET_STOP, không phải H03 PASS.** 7/8 archive hoàn tất, bao gồm
đủ sáu nhóm của ngày 2026-11-01 và BETH đầu 2025. Mỗi archive hoàn tất đã qua
SHA input, gzip EOF/CRC, schema/cursor và đối chiếu mọi row group sau đọc lại.
Tổng **22,767,562 messages** được kiểm tra. Không khẳng định replay/state L100.

MB/GB trong các bảng bên dưới là decimal; MiB/GiB ghi riêng khi dùng binary.

| Nhóm / ngày | Raw `.tar.gz` MB | Giải nén MB | Parquet Zstd3 MB |
|---|---:|---:|---:|
| BETH-ETH / 2025-01-02 | 0.193 | 21.002 | 0.193 |
| ETH-USDT / 2026-11-01 | 50.345 | 363.004 | 59.084 |
| ETH-USDT-SWAP / 2026-11-01 | 192.691 | 1,321.337 | 216.789 |
| ETH-USD-SWAP / 2026-11-01 | 40.539 | 357.761 | 48.399 |
| ETH-USD delivery / 2026-11-01 | 52.806 | 750.453 | 71.419 |
| ETH-USD options / 2026-11-01 | 98.695 | 1,271.857 | 131.387 |
| BETH-ETH / 2026-11-01 | 0.011 | 0.262 | 0.019 |
| **Tổng đã hoàn tất** | **435.281** | **4,085.676** | **527.290** |

Parquet nhỏ hơn JSON giải nén khoảng **87.1%**, nhưng lớn hơn raw gzip khoảng
**21.1%** trong candidate này. Không thể lấy tỷ lệ JSON→Parquet để suy ra
gzip→Parquet. Source depth, padding, mọi message và exact lexical numbers đều
được giữ lại; đây chưa phải schema normalized int64/Decimal và L100/checkpoint
tối ưu của guide. Partitioning không tự bảo đảm tỷ lệ nén tốt hơn archive.

### Mẫu chưa hoàn tất và tài nguyên

- Options 2025-01-02 raw **216,594,788 bytes** dừng với
  `RuntimeError: expanded-byte ceiling`, worker exit1, không phải OOM/CPU cap.
- Bảy mẫu hoàn tất đã dùng 4,085,676,032 expanded bytes. Mẫu cũ còn lại đã
  vượt **6,651,742,208 bytes** giải nén, chạm trần cumulative **10 GiB**.
  Chưa tới gzip EOF/CRC; không suy actual expanded size từ gzip ISIZE vì
  trường đó modulo 2^32 ([RFC1952 §2.3.1](https://www.rfc-editor.org/rfc/rfc1952)).
  Full CRC/old-profile equivalence vẫn chưa đóng.
- File `.partial.parquet` **318,226,160 bytes** giữ nguyên/quarantine trong
  vùng pilot, không dùng để tính ratio, không publish hay xoá source.
- Wall time theo packet/host-after mtime khoảng **1,475s / 24m35s**.
  VmHWM quan sát trước kết thúc **294,788 KiB (~288 MiB)**; Docker memory
  snapshots khoảng166–670 MiB. Không có số cgroup peak end-to-end được chứng
  nhận (cgroup peak file không exposed), không gọi snapshot là peak cuối.
- Riêng thư mục pilot khoảng **845.7 MB** logical/allocated, gồm candidate
  hoàn tất và file dở. Không có extracted JSON/temp archive copy trên disk.
  Tám raw đầu vào651,875,753 bytes vốn đã có từ H02, không phải tải mới.
- Host free lúc host-after **252,971,614,208 bytes / 235.60 GiB**. Host có
  live writers khác; không lấy chênh free toàn host làm dung lượng pilot.
- Container pilot đã kết thúc; không tự retry/reset budget hoặc tăng cap.

## Estimate dung lượng — scenario, không phải chứng nhận capacity

Catalog H02: 4,028 listed archives trong 2025-01-01–2026-11-03 (query tới
2026-11-04; vài ngày không listed chưa đồng nghĩa confirmed-empty).
Kích thước catalog ghi “MB”, nhưng cả7 mẫu đối chiếu khớp MiB làm tròn2dp.
Vì vậy dùng **1,048,576 bytes/unit** làm inference chính, không giả làm vendor
guarantee. Cách tính: `Σ catalog_bytes_của_nhóm × measured_Parquet/raw_của_nhóm`.
Không dùng tỷ lệ trung bình không trọng số hay một ngày để nhân cả năm.

| Nhóm | Raw full catalog GB | Parquet theo profile gần đây GB |
|---|---:|---:|
| ETH-USDT spot | 146.52 | 171.95 |
| BETH-ETH | 0.73 | 1.26 |
| ETH-USDT-SWAP | 368.81 | 414.93 |
| ETH-USD-SWAP | 133.44 | 159.32 |
| ETH-USD delivery | 116.68 | 157.80 |
| ETH-USD option chain | 243.65 | 324.35 |
| **Tổng** | **1,009.83** | **1,229.61** |

Nếu giữ cả raw và candidate Parquet: **~2.24 TB** trước phần phụ trợ. Đây
không phải dự báo cuối của canonical L100 tối ưu. Chỉ BETH có early/recent
profiles hoàn tất; năm nhóm còn lại thiếu early equivalence. Không đưa một
confidence interval giả từ bảy mẫu. Ngay cả bỏ options khỏi scenario này,
Parquet của các nhóm còn lại vẫn khoảng905.26 GB; không quy lỗi disk chỉ
cho option chain.

Các cửa sổ đóng kết thúc2026-11-03, dùng đúng tổng bytes catalog từng ngày:

| Cửa sổ | Raw GB | Parquet GB | Giữ raw + Parquet GB |
|---|---:|---:|---:|
| 14 ngày, từ2026-10-21 | 14.65 | 17.92 | 32.57 |
| 30 ngày, từ2026-10-05 | 31.06 | 38.05 | 69.11 |
| 60 ngày, từ2026-09-05 | 60.56 | 74.41 | 134.97 |
| 90 ngày, từ2026-08-06 | 92.47 | 113.55 | 206.02 |

**Chưa gồm:** checkpoint/replay state/index/retained revisions và các nguồn
non-book khác. Giữ full native levels và full option chain trong phép đo;
**chưa áp ±20% ATM** vì cần point-in-time reference đã qualified. Không được
giả filter band tiết kiệm một tỷ lệ cố định. Ngày capture/volume/profile
khác có thể thay đổi ratio đáng kể; BETH recent chỉ800 messages nên footer
overhead tương đối lớn. Các số full-history là scenario, không worst-case.

### Cuốn chiếu giải quyết được gì?

Đã đo được việc tránh extracted-file disk spike: stream archive trực tiếp,
buffer bounded, ghi part. Nó **không** làm raw đã retain biến mất hoặc làm
canonical ngừng cộng dồn. Nếu sau này owner duyệt raw pruning, cột Parquet
là phần durable của baseline đó, còn raw đang tải/chưa verified phải tính
riêng; hiện policy `raw_prune_enabled=false` giữ nguyên.

Largest catalog archive khoảng1,501.85 MiB (~1.575 GB), không phải actual
download worst-case đã kiểm chứng. Có thể đề xuất working cap nhỏ hơn40 GiB
cho streaming ingest (ví dụ10 GiB, thêm kiểm soát raw+part/revision), nhưng
chưa deploy cap đó cho bulk và chưa đo compaction/checkpoint worst-case.

**Đề xuất:** cửa sổ30 ngày làm candidate ban đầu phù hợp hơn ngân sách
100 GiB durable, vẫn phải dự phòng metadata/state/revisions. Đây chỉ đề xuất,
không tự thay scope2025+ đã chốt. Muốn quyết full-history fit khi bỏ raw,
cần gate kế tiếp đo numeric encoding + qualified stateful L100/checkpoint
và historical stress profiles, không dùng baseline lexical này làm kết luận
mọi encoding đều cần1.23 TB. Chưa mở H04/H09 hay source bulk.

## Evidence, tái lập và handoff

- Runtime root: `/srv/primus/historical-market-data/state/okx_historical/phase_h03_estimate/run-20261107T091344421826Z/`.
- `packet.json`: exact stdin worker source SHA
  `1b746ed598f56955a72f15f82de545b4eb7b8b9d525b9806dd343fab060f8a77`,
  existing image/mounts/argv/budgets/input hashes before execution.
- Per-archive JSON + Parquet + `worker.log`; `host_after.json` confirms
  accepted manifest SHA unchanged. Incomplete part is not a validated result.
- `forecast.v2.json`: corrected explicit list of five missing early profiles;
  preserve first `forecast.json` as prior evidence. Reproduction analysis
  command: `python3 tools/okx_disk_forecast.py --partial-budget-stop` (existing
  output is immutable/open-exclusive; do not rerun over it or reset pilot).
- Local test commands: `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover
  -s tests -p 'test_okx*.py'` (88 PASS), plus
  `PYTHONDONTWRITEBYTECODE=1 python3 -m unittest tests.test_collector_entrypoint`
  (17 PASS). Exact Parquet readback is additionally the seven runtime results.
- No network requests, builds/pulls, dependency installs, canonical writes,
  reader changes, source deletion, release promotion or Git push/merge.
- B0 remains recorded `pass_with_accepted_waivers`; existing heartbeat health
  exception was not repaired or promoted to healthy by this experiment.
