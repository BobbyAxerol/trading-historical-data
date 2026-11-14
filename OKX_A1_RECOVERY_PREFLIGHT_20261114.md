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
  <=60processCPU/120wall/512MiB/1CPU/64MiB JSON, báo toàn-process rchar/CPU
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
