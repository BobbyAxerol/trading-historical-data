# H07 — phần còn lại của ETH option/delivery 30 ngày

Trạng thái tại lúc chuẩn bị packet: A implemented/tested PASS, B chưa chạy.
**Update09/11/2026: owner đã duyệt đúng packet; B STARTED08:46:38UTC
(15:46:38VN), xem§5. R không nằm trong packet này.**
Không chờ QuantBT: Historical Data tự chịu trách nhiệm kiểm định/công bố
contract; QuantBT/researcher đọc contract đó ở workstream riêng.

## 1. Còn gì, và phần đã làm trong lượt này

- Đã capture đủ180 raw của6 nhóm cho05/10–03/11/2026 UTC. CORE30 đã có
  release riêng. Hai nhóm ETH-USD optionchain/futureschain còn60 file,
  trong đó hai file01/11 đã được normalize/qualify toàn bộ ở lượt trước.
  Còn **58 file cần normalize + qualify**, không phải tải lại.
- Lượt này hoàn thiện `collectors/okx/derivative_batch.py` và
  `tools/run_okx_derivatives30.py`: gzip/tar streaming → một part typed
  int64-scale9/Zstd6 mỗi family/ngày; không ghi dữ liệu giải nén ra disk,
  không nhân bản thành full-state L100 tape. Hai part pilot tái dùng bằng
  hardlink sau kiểm tra hash/proof.
- Kiểm tra đầy đủ EOF/CRC, schema/precision, physical member/row order,
  timestamp, source bootstrap, native deletes/replacements/crossed states,
  SHA và exact logical readback **mọi row group**. So production/reference
  reconstruction ở tối đa512 hàng đầu của **từng member**, không chỉ chọn
  hợp đồng đang sống. Giữ snapshot reset diagnostics; không biến chúng
  thành chứng nhận sequence/checksum mà archive không có.
- Chỉ giữ một member state đang audit, index/snapshot metadata cho các
  member trước. Group decoded tối đa8MiB, split trước khi ghi nếu vượt;
  không cắt bớt mutation hay làm tròn native numeric.
- Checkpoint chỉ commit sau part/result/qualification fsync + validate.
  Resume phải rehash đúng receipt/part và cùng packet/source/deadline;
  giữ cộng dồn CPU/wall/expanded/output. Partial được giữ/quarantine, không
  xoá raw. OOM/crash để lại RUNNING mà thiếu receipt sẽ **chặn resume**,
  không tự cấp lại ngân sách; cần điều tra/accounting riêng.
- Reader được sửa cho coverage nhiều ngày theo từng hợp đồng:
  `coverage_intervals`, query phải nằm trọn một interval. Một ngày member
  vắng không khoá các interval hợp lệ khác, cũng không cho stitch xuyên
  gap hoặc lấy snapshot cũ trước gap làm bootstrap. Endpoint/schema cột
  book giữ nguyên; patch còn candidate, chưa cài vào môi trường consumer.

Sau B còn: causal ETH/USD intraday index và lịch sử rule phù hợp cho tự
chọn ATM±20%; full non-book completeness; R native subset theo candidate
thực tế. Dated economic factors chỉ cần khi bật economic conversion,
**không phải lý do chặn native-unit release**. Full2025/BTC/lookback trước
2025 không thuộc batch này. Không tuyên bố auto-ATM đã sẵn sàng chỉ vì
explicit-ID observed BBO chạy được; không backdate current metadata.

## 2. Kiểm thử thực tế, phạm vi và tài nguyên

Final run: `state/okx_historical/phase_h05_h10/20261109T083627Z`.

- **206/206 installed-wheel tests PASS**, zero skip/failure/error. Có
  fixture tổng hợp60 family/day files để kiểm normalize → day index →
  candidate bundle → public reader; đây là fixture, không phải đã kiểm
  xong58 archive thật.
- Có test group split/physical cursor, same-ms/cross-day continuation,
  gap/expiry/bootstrap rejection, native crossed rejection, CRC truncation,
  tampered part, hardlink pilot adoption, cumulative CPU/wall/deadline,
  unclean RUNNING marker và old generic approval không mở được batch mới.
- Real CORE30 two-leg246 events: chunk/ACK/resume PASS; real existing
  C/P/delivery59/51/680 events, continuation27/19/667 và observed BBO/as-of
  PASS. Reuse whole-source qualification13,714,641 hàng từ lượt trước,
  **không scan lại toàn bộ raw hay gọi exchange ở lượt này**.
- Python3.12.13 / PyArrow24.0.0 / DuckDB1.5.5 / pandas2.3.3; reader import
  từ clean `site-packages`, không từ source bind. Test worker21.705s,
  host43.264s, peak291776KiB≈284.94MiB; Arrow allocated0 sau cleanup.
- First check `20261109T082912Z` có2 lỗi mới, giữ nguyên evidence: public
  fail-closed exception khác expectation của fixture và reference model
  chặn crossed state trước khi thu receipt rejection. Đã sửa; các lượt
  `083117Z`, `083340Z`, final`083627Z` pass. Không xoá failed evidence.
- Bốn thư mục kiểm tra của lượt này thêm **3,788,800 allocated bytes
  ≈3.61MiB**, đo inode/blocks thực dưới `/srv`, không suy từ symlink.
  Không có part lịch sử mới. Filesystem free ở cuối final check
  `176,942,256,128bytes≈176.94GB`; đây là ảnh chụp filesystem, không quy
  mọi biến động disk của các collector khác cho job kiểm tra này.
- Monitor tiếp tục pass/blocked_checks=[]; B0 operational status giữ
  `pass_with_accepted_waivers`. Shared manifest12 entries/SHA giữ nguyên;
  rc7 CORE30 và mọi dataset cũ vẫn dùng như trước. Không có image mới,
  collector restart, consumer install, raw delete, Git push hay QuantBT edit.

Reader candidate wheel SHA:
`39ea676234113d33d70ef0f421512451a372328aa94c3738934cff810ae00ab6`.
Final test source ZIP SHA:
`82f5933e04fb01a8aa4fe1a0d45fbf1c4377ebc15e861799bfc58ba6a9f906f9`.

## 3. Packet B đề nghị duyệt — offline58 file, không R

Config: [okx_derivatives30.packet.json](configs/okx_derivatives30.packet.json).
Runner hiện đã implement; `--plan` chỉ đọc và trình full60 input pins,
không tạo runtime directory. Không ghi thêm AGENTS approval lâu dài.

| Hạng mục | Packet cố định |
|---|---|
| Source | `feat/option-ingestion`, HEAD`1e1c29735872a2a74537a8d94b20c114ed2d0ff9` + reviewed dirty source ZIP |
| Input |60 file ETH-USD futureschain/optionchain,05/10–03/11/2026 UTC;2adopt+58normalize |
| Provider/network |0request,0newarchive; Docker networknone; không credential/envfile |
| CPU/RAM |2vCPU,4GiB RAM=swap limit,128PIDs;1normalization worker;768MiB/tmp tmpfs |
| Time |48,000 cumulative container CPU-s;43,200 cumulative wall-s, setup≤240s; deadline10/11/2026 12:00UTC (19:00VN) |
| Disk |≤32GiB output kể cả partial/metadata,≤512GiB cumulative expanded **read**,≥105GiB free; không ghi expanded tar ra disk |
| Input/output memory |≤8MiB decoded input group; existing bounded reader/chunk/cursor contracts, không full-range DataFrame |
| Safety |One-heavy locks trong container; healthy monitor≤180s; pause≤300s/10s poll, hard gates vẫn kiểm khi pause |
| Publication |Private candidate + validation only; không shared manifest/canonical mutation, không install/writer/prune |

Expanded-read cap không có nghĩa là cần512GiB disk. Raw vẫn giữ nguyên;
writer đọc gzip/tar cuốn chiếu và chỉ giữ group/member state hữu hạn. Hai
nhóm raw hiện **13,100,877,360bytes≈13.10GB**. Nov1 pilot numeric
221,906,289bytes so raw151,501,684bytes: **Parquet lớn hơn gzip** ở mẫu này.
Không hứa Parquet luôn nhỏ hơn raw. Ngoại suy thô theo mẫu này≈19.2GB
numeric cho30ngày, chưa phải đo thực cả tháng; packet chặn ở32GiB và
cần đo tốc độ/tỷ lệ từ các file weekday thật trước khi chốt ETA.

Free hiện tại đủ floor105GiB + cap32GiB; runner kiểm lại trước khi chạy,
trước mỗi group và khi monitor pause. Không tải thêm lookback để lấp disk.
Không đặt deadline tự trượt theo lần chạy, không tái sử dụng budget CORE30
đã hết hạn. Nếu packet hết hạn/cạn CPU/output, dừng giữ dữ liệu và review.

Read-only mounts:

- `/srv/primus/historical-market-data/state/okx_historical` → `/input`;
  chương trình chỉ đọc60 input pins và2 source qualification/receipt đã chỉ rõ.
- `/srv/primus/historical-market-data/storage` → `/storage`.
- `/srv/primus/historical-market-data/state/monitoring` → `/monitor`.
- `/srv/primus/historical-market-data/releases/okx-core30/20261109T055910Z/wheelhouse`
  → `/wheelhouse`; pip offline/hash-locked, chỉ ephemeral venv `/tmp`.

RW chỉ output:
`/srv/primus/historical-market-data/state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1`
→ `/output`, và5 exact lock files hiện có: numeric30/estimate pilot locks,
RAW30 batch lock,H02 metadata lock,`maintenance__single_heavy.lock`.
Host hardlink2 old accepted candidate parts vào output, không copy payload.
Canonical storage RO; không cần partition writer lock vì không ghi canonical.

Existing image, no build/pull:
`sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45`.
Container read-only/cap-dropALL/no-new-privileges/user1000:1000,
local Docker log rotation16MiB×3; mỗi attempt có host log riêng.
Bootstrap giữ heavy locks suốt thời gian job, kể cả shell launcher rớt.
Fresh container CPU cgroup được charge gồm dependency setup/child worker.

### Pins và literal command sau khi owner duyệt

- Plan SHA256:
  `7aeaf1b0db580e6f28a2cff18fd9665468bd05c5084eb7db555fa4068727d511`.
- Runtime source ZIP:
  `430d14b48ce4fbd7f51363bf6b9ffe22b981dddbce03fbc2048226321a933cc0`.
- Config SHA:
  `e30a170fbe4eb76709780dae36350f44c8621a6ea4c205818cc15d208b388a88`.
- Inventory SHA:
  `e11882e63158274407964966ea5e4702e57070887578793897501aba73498120`.
- Existing Nov1 full-source result SHA:
  `f356752830120a1237b8de911dee58b033eed2ab3a066fceb34ba46722c05e1b`.
- Prior shared manifest SHA:
  `7e5564278c5df24a115c5c4d3887a5eaf0f96bd4084e5d81d84949e1c311be63`.

Lệnh review chỉ đọc, có thể chạy ngay:

```bash
cd /srv/primus/src/historical-market-data
/usr/bin/python3 -I -B tools/run_okx_derivatives30.py --plan
```

**Lệnh B dưới đây được owner duyệt và đã bật ở§5.** Đây là full packet mới,
không phải continuation của240HTTPrequests hay budget CORE30 cũ:

```bash
cd /srv/primus/src/historical-market-data
PRIMUS_HMD_OKX_DERIVATIVES30_APPROVED=7aeaf1b0db580e6f28a2cff18fd9665468bd05c5084eb7db555fa4068727d511 \
  /usr/bin/python3 -I -B tools/run_okx_derivatives30.py --run \
  --expected-plan-sha256 7aeaf1b0db580e6f28a2cff18fd9665468bd05c5084eb7db555fa4068727d511
```

Đây là job nhiều giờ, không phải terminal smoke<1phút. Sau duyệt có thể
chạy Docker foreground từ terminal riêng; container hoạt động background
so với cuộc trò chuyện. Không tự chạy thêm batch khi kết thúc60/60.

Expected PASS: ledgerCOMPLETE,60/60qualified file receipts, exact all-group
readback, no rejected/crossed/missing-bootstrap member; private bundle +
`candidate-result.json` status`PRIVATE_NATIVE_ETH_DERIVATIVES30_PASS` và
public C/P/delivery chunk/resume/BBO smokes PASS. Những điều này **chưa có
evidence chạy thực30ngày** ở thời điểm viết báo cáo.

Operator evidence tại output: immutable`packet.json`/`source.zip`,
`launch-attempt-N.json`, `attempt-N.log`, `ledger.json`, `progress.json`,
`days/<family-day>/progress.json`, exact Parquet/result/qualified receipts,
private`indexes`/manifest/bundle và cuối cùng`candidate-result.json`.
Container attempt1 dự kiến:
`primus-hmd-okx-derivatives30-7aeaf1b0db-a1`.

Healthy failure: ledgerSTOPPED + resource receipt, có thể resume đúng
source/packet/deadline còn ngân sách; completed files chỉ verify/reuse.
OOM/kill không receipt: giữ RUNNING, inspect container CPU/OOM/log trước,
không tự sửa marker. Giữ container và partial evidence, không auto-prune.
Không cài wheel/update manifest vì native candidate pass; R là packet
riêng phải pin actual completed bundle/wheel/ACL/previous manifest và CAS.

## 4. Nguồn thật và lịch sử rule còn thiếu

Auto-ATM±20% cần causal ETH-USD reference cùng thời điểm, không close tương
lai hoặc current spot proxy. Official history-index-candles dùng pagination
bounded; timestamp là **bar-open**, confirmed close chỉ được known sau
bar-end với assumption được ghi rõ. Chưa có packet public mới được duyệt
để lấy đủ43,201minute bars từ04/10/2026 23:59UTC qua03/11/2026.
Không mở request mới bằng cách reset packet184/240requests đã đóng.
[Official OKX market API](https://www.okx.com/docs-v5/en/#order-book-trading-market-data-get-index-candlesticks-history).

Historical native ID/strike/expiry quan sát được không đồng nghĩa có đầy đủ
dated tick/ctVal/ctMult vintages. Contract đã phân biệt native book/BBO với
economic conversion, sequence/queue/fill observability. Có thể release
native subset riêng sau gate R mà không chờ QuantBT hay full2025.

Plan liên kết:
[H07-A30 card](implementation_plan.md#okx-h07-derivatives30-preparation-20261109).
Chi tiết kiến trúc/policy:
[guide§36](QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md#okx-h07-derivatives30-continuation).

## 5. Owner-approved B launch —09/11/2026

Owner xác nhận: “Duyệt nhé: Bạn duyệt packet này để mình bật batch nhé”.
Chỉ áp dụng packet SHA`7aeaf1b0db580e6f28a2cff18fd9665468bd05c5084eb7db555fa4068727d511`
đã trình ở§3. Không sửa frozen config/source/limits hay cấp AGENTS quyền
chung; config vẫn giữ nguyên hash đã duyệt, approval được record riêng.

Preflight trước launch: source/packet/image đúng pins, HEAD/branch/identity
đúng;206tests đã pass, tested Python source drift=[]; shared manifest giữ
nguyên7e556427..., monitor pass/blocked_checks=[]/age28.511s, cả5heavy locks
free. Free176,938,274,816bytes≈176.94GB/164.79GiB,77,231,532free inodes;
đủ105GiBreserve +32GiBoutputcap. Không rehash/scan lại13.1GB raw ở preflight:
normalizer kiểm từng exact raw ngay trước xử lý.

Đã chạy literal command§3 bằng detached host launcher (PID3213484), stdin
closed/session riêng. Container bắt đầu `2026-11-09T08:46:38.779756224Z`:
`primus-hmd-okx-derivatives30-7aeaf1b0db-a1`.
Inspect initial: running=true,OOMKilled=false,RAM4294967296bytes,
NanoCPUs2000000000,networknone. Ledger attempt1 RUNNING; bootstrap cài
hash-locked dependencies từ cache local vào ephemeral/tmp; không imagebuild,
không network hay install vào consumer environment.

Log launcher (host):
`/srv/primus/historical-market-data/logs/okx_historical/h07-derivatives30-7aeaf1b0db-launcher.log`.
Output/checkpoints/log detailed giữ đúng root§3. Đây là launch evidence,
không phải60/60PASS hoặc shared endpoint release. Sau batch sẽ đọc actual
candidate result/receipts/quality và duyệt R riêng; không auto chạy lookback.

Theo dõi chỉ đọc:

```bash
sudo -n docker logs --tail 30 -f primus-hmd-okx-derivatives30-7aeaf1b0db-a1
```

Hoặc mở `attempt-1.log` / `progress.json` trong output root§3. Job tiếp tục
trong background khi cuộc trò chuyện kết thúc; không phụ thuộc terminal app.

Initial forward-progress check08:48:05UTC: worker đã qua dependency setup,
đang normalize `ETH-USD-futureschain-2026-10-05`; group progress1,376,256
messages/210,442,240expanded-read bytes, pending Parquet23,748,136bytes.
**0/60 day receipts committed lúc chụp này**: chưa có gzip EOF/all-group
readback cho file đầu, không gọi dữ liệu pending là completed/consumer-ready.
Container running/OOMfalse,CPU98.81%,RAM543.9MiB/4GiB,PIDs3; disk free
176,897,875,968bytes≈176.90GB. Chưa ghi nhận runtime error ở initial log.
Theo dõi tiến độ mới qua group progress/ledger/log, không suy từ snapshot này
rằng cả30ngày đã pass. Không auto-start packet kế tiếp sau completion.
