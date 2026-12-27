# H10-A — chuẩn bị native delivery/options release

Status: **OWNER_APPROVED / IMPLEMENTED_AND_FIXTURE_TESTED**.
At H10-A handoff, Shared R: **NOT_APPROVED / NOT_EXECUTED**.
Latest11Nov2026: owner đã duyệt R; runner/queue được làm theo
[H10-R](OKX_H10R_NATIVE_RELEASE_20261111.md), vẫn phải đủ60/60 và acceptance.
H10-A fixture result dưới đây không phải release30ngày.

## 1. Phạm vi và kết quả

Bobby duyệt H10-A ngày10/11/2026: chuẩn bị release additive, regression và
consumer docs song song batch đang chạy. Không sửa worker/source ZIP đang
chạy, không thêm job nặng, không fetch/build/pull/install/publish/prune/Git.
Repo HEAD `1e1c29735872a2a74537a8d94b20c114ed2d0ff9` trên
`feat/option-ingestion`, ahead6, với dirty source có sẵn được giữ nguyên.
Không mô tả checkout này thành clean/tagged artifact.

- `collectors/okx/derivative_release.py`: kiểm readiness và lập metadata/link
  plan trong memory, không có writer/promotion/ACL/install/network client.
- `tools/plan_okx_derivatives30_release.py`: CLI chỉ đọc. Không có `--publish`
  hay `--run`. Batch chưa settled đủ60/60 thì chỉ đọc ledger và trả NOT_READY.
- `tests/test_okx_derivative_release.py`:15 test mới với fixture nhỏ60files;
  không phải đã scan/accept thêm60 file production.

Dataset chuẩn bị: `okx_eth_coin_derivatives_v1`, contract
`hmd-okx-books-v1`. Dated FUTURES và coin OPTION ETH-USD, UTC05/10–03/11/2026.
Các endpoint/class/schema reader hiện có không bị sửa trong H10-A.

## 2. Các gate của planner

1. Ledger settled `COMPLETE` đủ60checkpoint, progressCOMPLETE, đúng60 input
   family/day đã capture; original packet/ledger binding không đổi.
2. Có `candidate-result.json` native acceptance,3 public-reader smoke C/P/
   delivery và observed BBO/as-of, không economic conversion/publication.
3. Kiểm SHA metadata receipt/qualified/index/bundle/proof, totals và đủ member
   days; public day index phải đúng bản sanitized của qualification đã pin.
4. JSON≤16MiB/file,≤64MiB aggregate reads/proposed metadata; từ chối path
   traversal/symlink, part sai size/type, thay đổi control pin trong lúc plan.
5. Tạo proposed root-relative day/proof/bundle metadata; phần operator raw
   path không lộ sang public. Layout dự kiến:

```text
storage/crypto/okx/eth_coin_derivatives/version=v1/snapshot=<reviewed-id>/
  family=ETH-USD-futureschain/year=YYYY/month=MM/day=DD/messages.parquet
  family=ETH-USD-optionchain/year=YYYY/month=MM/day=DD/messages.parquet
  indexes/<family-day>.json
  indexes/qualification.json
  indexes/bundle.json
```

6. Plan hardlink cùng filesystem vào existing exact parts; không re-encode,
   unzip-to-disk hay tạo full-state tape. Planner KHÔNG thực hiện hardlink.
7. Proposed manifest chỉ append dataset mới; giữ nguyên CORE30, mọi dataset/
   build/git/storage identity cũ. Chỉ thêm contract nếu chưa có và planned
   updated_at. Exact serialized manifest/document hash có thể tái lập.

`METADATA_PLAN_ONLY_NOT_RELEASE_APPROVAL` luôn có `payload_rehashed=false`,
`runtime_writes=0`, `shared_release_approved=false`. Stat/SHA metadata không
thay cho toàn bộ hash/footer/schema và actual-reader acceptance trước R.

## 3. Test thực tế

Final focused suite after aggregate-budget recheck hardening:
**87tests PASS,0failure/error/skip**, runner6.462s
(unittest5.890s), peak169696KiB≈165.72MiB. Python3.12.13,
PyArrow24.0.0/DuckDB1.5.5/pandas2.3.3; existing interpreter được dùng read-only,
không cài/sửa consumer venv. CPU affinity1core,240CPU-s/300wall-s ceilings;
OpenBLAS/OMP/MKL1thread. Test chỉ ghi TemporaryDirectory rồi tự cleanup.

Các module đã chạy:

```text
tests.test_okx_derivative_release
tests.test_okx_derivative_books
tests.test_okx_option_contracts
tests.test_okx_derivative_batch
tests.test_okx_native_release
tests.test_storage_manifest
tests.test_package_namespace
tests.test_data_loader_parquet
tests.test_okx_incremental
```

Bao gồm tiny60-file pipeline/shadow hardlinks, reader schema/native units,
same-ms/cross-day continuation, gap/bootstrap/expiry rejection, BBO/as-of,
old import/OHLCV/default discovery, CORE native and incremental ACK regression.
Test mới kiểm thêm canonical manifest giữ nguyên, CLI không có publish,
no payload open, exact serialization hash và control-pin drift rejection.
Negative `--publish` intentionally nhận argparse rejection, không lỗi runtime.

Lượt đầu fixture mới thiếu3 CAPTURED/consumer/replay flags của packet thật,
gây10fixture errors/13tests; đã bổ sung fixture, không nới source gate.
Rerun13/13PASS trước khi bổ sung2case và chạy final87/87PASS.
Không dùng kết quả fixture thay bằng claim actual30day acceptance.

## 4. Operator: readiness chỉ đọc

CLI đã implement, không phải lệnh launch batch/release:

```bash
cd /srv/primus/src/historical-market-data
/usr/bin/python3 -I -B tools/plan_okx_derivatives30_release.py
```

Thực tế tại lúc kiểm: `committed=10,total=60,ledger_status=RUNNING`,
`NOT_READY_BATCH_INCOMPLETE`, `shared_release_approved=false`.
Không tạo output runtime, scan payload hoặc chiếm heavy locks của batch.
Khi60/60settled, CLI chỉ lập bounded metadata proposal; vẫn không có R.
Status đầy đủ của batch nằm ở ledger/progress/candidate-result và controller
receipts hiện có, không suy hoàn tất từ số container started.

## 5. Consumer contract, giới hạn và bước kế tiếp

[Consumer guide§7](OKX_INCREMENTAL_CONSUMER_CONTRACT.md#7-h10-a-release-readiness-and-consumer-handoff)
mô tả native book/BBO, pagination/cursor và ví dụ dùng sau approved R.
Option price=ETH premium; delivery price=USD; quantity=CONTRACTS, int64scale9.
Không backdate ctVal/ctMult/rules, không gọi native quantity thành ETH/USD
notional. Automatic ATM±20%, historical factor conversion, full non-book and
derivative multi-leg merge chưa được cấp khả năng bằng native subset này.
QuantBT tự theo contract; không cần sửa/deploy repo QuantBT ở Historical Data.

Sau actual60/60+acceptancePASS: chốt candidate/ledger/packet/input/source/
wheel/prior+proposed manifest hashes; trình packet B/R thật với literal
reviewed runner, offline shadow/full part hashes+footers/schema, byte/RSS/
DuckDB/temp/disk/inode caps, exact UUID/both binds/reserves/healthy monitor,
single-heavy/manifest locks, scoped ACL và actual user read/deny checks.
CAS phải từ chối authority drift, không restore/refresh latest ngầm. R runner
chưa được implement/duyệt ở H10-A; không cung cấp lệnh activation giả.
Consumer wheel install/live tail/lookback/raw retirement/Git vẫn riêng phạm vi.

B0 vẫn `pass_with_accepted_waivers`. Không có production dataset writes,
duplicate retained storage, image/test container hay venv mới cần dọn ở lượt này.
Temporary fixtures đã cleanup; source/docs và evidence cũ được giữ nguyên.

## 6. Final read-only snapshot và source pins

10Nov2026 **12:40:50UTC**: derivative attempt5 RUNNING,11/60committed,
no OOM/restarts; Discord monitorpass/blocked_checks=[]; exact UUID/both binds/
both-filesystem reserves guardPASS. Attempt4→5 là cooperative checkpoint
lease controller đã duyệt, không phải Docker auto-restart hay H10-A relaunch.
CLI cũng đã chạy bằng `/usr/bin/python3` đúng lệnh docs, trả11/60 NOT_READY.

Shared manifest vẫn12datasets, `pass`, SHA
`37e2dcbc41aac00fda3320a6ee910d2bc27b86d9a21c6dab58faf57d8cfc3cde`;
không có `okx_eth_coin_derivatives_v1`. Frozen implementation-plan suffix SHA
`1079944409c72e2414feb523fa3f04a34cecfc20fbd9ae7b3cb30750ba58101d`
giữ nguyên. git diff --check và syntax parse của3file mớiPASS.

Measured physical filesystem free at that snapshot:

- `/dev/vda1`:215,498,174,464bytes≈200.70GiB.
- Volume:931,932,909,568bytes≈867.93GiB.

Đây là df snapshot toàn filesystem có các job khác chạy; không quy biến
động free-space toàn host cho H10-A. Ba file code/test mới chiếm40KiB
allocated, ngoài report mới và delta docs cũ; không tạo market-data payload,
image, container hay Python environment. Fixtures auto-cleaned sau mỗi run.

Source SHA256 đã test:

| File | SHA256 |
| --- | --- |
| collectors/okx/derivative_release.py | b29fc64b3270f89e8d74dde9c4359cfbfa62c68adf755e2bab319752e5a92767 |
| tools/plan_okx_derivatives30_release.py | 6018e9996533b12001cd3802f730f6db083ade023a286d8e10a18b6811403969 |
| tests/test_okx_derivative_release.py | cdf5c3a1d886caf0ad2edb757fbe2ab4c87e40aa17d7e1a7e54da24720a0e396 |

Không có newly built wheel/source ZIP cho production trong A này; actual R
artifact phải ghi đúng dirty-source/module hashes và installed-wheel tests.
