# Bàn giao agent — OKX-first Historical Market Data, 01/12/2026

**Điểm bàn giao: F4 `STOP_RETAINED`.** Snapshot OKX đã công bố vẫn có trong manifest; incremental chưa nghiệm thu. Lượt gần nhất dừng offline. Bản sửa đã commit nhưng ZIP mới chưa được chạy. Người dùng đã clear goal phiên cũ để bàn giao. Tài liệu này **không phải quyền chạy job**. Số liệu live là ảnh chụp khoảng **04:38–04:40 UTC, 01/12/2026**; kiểm lại trước khi hành động. Giờ gốc UTC; giờ Việt Nam = UTC+7.

## Prompt để dán cho agent mới

```text
Tiếp nhận upgrade OKX-first Historical Market Data, chỉ trong repo
/srv/primus/src/historical-market-data, branch feat/option-ingestion, worktree
chính. Đọc OKX_UPGRADE_AGENT_HANDOFF_20261201.md, AGENTS.md và plan/guide
được link. Không đụng worktree VN30 hay Portal/QuantBT trên cùng host.

Ưu tiên chốt F4/H10 incremental cho dataset OKX đã release: qualification
đúng source, canary thật, scheduled cycle độc lập, reader/CAS và quyền
Bobby–Thanhvuong, heartbeat/alert, xác nhận đủ ba mode updater thật sự tự
chạy. F5/H09 backfill lịch sử là luồng riêng, không bắt đầu trong F4.

Mốc source 2f390b0. Dispatcher 01/12 terminal sau native 146/147 PASS:
finite matching fail trước scan vì dùng bridge 28/11 cho pin 01/12. Đã sửa
bridge/PREP hold, 128 test pass và đối chiếu manifest/ledger thật chỉ đọc.
Không có native/matching PASS cho ZIP đã sửa.

Bắt đầu kiểm Git, manifest/mount, systemd/Docker và ledger query-only.
Không chạy lại dispatcher cũ, sửa STOP hoặc các khoản đã ghi, reset quota/
clock, tự pin SHA mới hay dùng PASS ZIP cũ cho ZIP sửa. Khi cần quyền hoặc
clock mới, báo một gói đủ ngân sách, số lượt, thời hạn và điều kiện dừng.
Trong gói được duyệt, tự chuyển gate khi PASS, không xin lại từng bước nhỏ.

Không build/pull image, xoá raw/receipt, đổi venv/ACL, push/merge hay
bypass primus-build. Giữ A1 BLOCKED_RETAINED, 70 daily quarantines và
giới hạn coverage. Commit local theo nhóm, chỉ stage file mình thay đổi.
```

## 1. Goal của upgrade

Nâng HMD cho **backtest arbitrage và multi-leg execution trên OKX**, thêm **venue OKX cạnh Binance**. HMD công bố schema, quality/coverage và reader contract để QuantBT tự tích hợp; không sửa QuantBT hoặc Portal.

- **CLOB/replay:** ưu tiên ETH, cặp chiến lược **BETH-ETH ↔ ETH-USDT**. Giữ snapshot/update theo từng level và nhịp gốc, tới L100 nơi nguồn hỗ trợ. Sáu nhóm: BETH-ETH, ETH-USDT, ETH-USD-SWAP, ETH-USDT-SWAP, ETH-USD futures chain và ETH-USD option chain coin-margin.
- **Disk/RAM:** một kho canonical full-chain cho 30 ngày đã tải; không nhân đôi payload ATM. Dùng typed Parquet/Zstd, partition ngày/instrument, public immutable index, DuckDB projection/range, Arrow chunk/cursor theo byte. Chọn explicit instrument/legs hoặc **ATM ±20% theo close index 1m đã hoàn tất và khả dụng lúc quyết định**; giữ held-leg ngoài corridor. Không hạ tần suất replay. Pilot lọc sớm và đổi retention/backfill nhiều năm là quyết định riêng.
- **Venue data và liquidity:** OHLCV 1m với native/base/quote volume, metrics 5m native, daily multi-universe/lifecycle/expiry; ưu tiên perpetual BTC/ETH/SOL/BNB/DOGE. Spot/delivery 1m và xa hơn cần source proof. Không chế feature thiếu để giống Binance. Public RFQ là executions, không phải quotes/guaranteed fills; observed Nitro L5 không thay archive.
- **Operations:** incremental có overlap/checkpoint, dedupe/revision/gap, rate/backoff, CAS, heartbeat và Discord. Không đợi tải nhiều năm mới cập nhật. Backfill ETH từ 2025 là bước F5/H09A độc lập; BTC và trước 2025 chưa mở.

Đọc theo thứ tự: [AGENTS](AGENTS.md) → [implementation plan](implementation_plan.md) và [guide OKX-first](<QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md>) (H06/H07/H09A/H10; guide mục 22, 26–29, 35, 38, 43–44) → [gói F](OKX_FINISH_F_APPROVED_PACKET_20261115.md) → [STOP mới nhất](OKX_F4_FAST_REENTRY_STOP_20261201.md). [Runbook VPS](PRIMUS_NEW_VPS_CLEAN_REBUILD_AND_PACKAGE_RUNBOOK.md) và [plan Deribit](DERIBIT_BTC_OPTIONS_HISTORICAL_DATA_V1_OFFICIAL_PLAN.md) là tài liệu nền theo rules; không mở lại Deribit. Khi plan có nhiều bản ghi cũ, ưu tiên actual terminal receipt muộn nhất và manifest live.

## 2. Repo, worktree và môi trường

| Mục | Giá trị |
| --- | --- |
| Worktree chính | `/srv/primus/src/historical-market-data`; shortcut `/home/bobby/historical_market_data` trỏ đúng checkout này |
| Branch / mốc source | `feat/option-ingestion`; `2f390b009b978d6251afd437fcdf0aec70b60931` trước commit handoff |
| Tracking | Cached `origin/feat/option-ingestion` ở `22a3dcd86cace18c4d0fbdffbd1a9d682870b62e`; **ahead 1.040 / behind 0** trước commit handoff. Không fetch, không khẳng định remote live |
| Worktree không đụng | `/home/bobby/historical-market-data-vn30-stitch`, `feat/vn30f1m-csv-stitch`, HEAD `5ca667c` |
| Bootstrap / identity | `primus-historical-market-data-bootstrap-v0.1.0rc1` → `bdda4b28b302424a6c682893a9cc966cad59a17a`. Local Git: `BobbyAxerol <vugioan11022002@gmail.com>` |
| Runtime / canonical | `/srv/primus/historical-market-data`; `storage` bind từ `/mnt/primus_market_data_01/primus/historical-market-data/storage`, ext4 `/dev/sda`. Không nhầm với repo hoặc CI trên volume |
| Headroom khi đo | `df -h`: 1007G trống data volume, 115G trống system root `/dev/vda1`; không phải dung lượng riêng của HMD |
| Slot chuẩn | Heavy build/test bằng Bobby qua `/usr/local/bin/primus-build -- COMMAND`, không sudo. Chung 3 CPU, memory.high 6 GiB / max 8 GiB. Exit 75 là chưa start; không bypass hoặc dừng job khác |
| Reader | Bobby `/home/bobby/pool_alpha/.venv/bin/python` và `.venv-hmd-reader/bin/python`; Thanhvuong `/home/thanhvuong/pool_alpha/.venv/bin/python` dưới user riêng. Reader không được ghi canonical/đọc private state |

Worktree **dirty từ trước**: VN/VNDIRECT collectors/tests, compose, AGENTS/README/CONSUMER_ENDPOINTS, runbook/plan, `implementation.md` bị xóa trong working tree và nhiều file untracked (gồm guide OKX-first). Không stash/reset/clean hay commit hộ. Freeze từ Git object và exact allowlist, không blanket-stage. Rules tài nguyên ở `/home/bobby/setup/resource_control_20261110/README.md`. Không mở/in `.env`, SSH/private key và credential.

## 3. Dữ liệu và các chặng đã làm

Canonical manifest khi kiểm: `status=pass`, `updated_at=2026-12-01T01:13:13+00:00`, SHA256 `c309c9e2fb9c6b41741141469db4d2da336a87326942cfdb73325e8b879b47df`; **19 entries, 8 OKX**. Binance Daily Matrix có thể làm hash đổi hợp lệ; không auto-repin hay sửa manifest để khôi phục hash cũ.

| Luồng | Đã công bố/chứng minh | Giới hạn |
| --- | --- | --- |
| CORE30 + H10-R | `okx_orderbook_v1` 4 nhóm CORE30 + `okx_eth_coin_derivatives_v1` native ETH option/delivery, 60/60 phần. Cả sáu nhóm có cửa sổ **05/10–03/11/2026 UTC**; `HistoricalOrderBook` và coverage reader | Không phải full venue history. Modeled khác executable quote |
| Packet L | `okx_rfq_public_executions_v1` + `okx_nitro_market_history_v1`. RFQ 36.538 packages từ 10/06/2022 đến 11/11/2026; primary Nitro 1m từ 23/06/2024 đến 11/11/2026, daily từ 25/04/2024, depth chỉ observed L5 trong đoạn công bố | Chưa có đường archive Nitro depth miễn phí đã chứng nhận; không fetch Tardis ngoài scope |
| QR/F3 | `okx_core_history_v1`, hai khoảng index rời, ATM causal/held-leg trên support đã kiểm. F3X CAS/install rc13; F3Y PASS 3 môi trường và Thanhvuong deny-write/private | Không certify full H07, factor vintages hay quote continuity; **70 daily quarantine (66 spot, 4 delivery)** vẫn giữ |
| Venue V06/F2 | `okx_ohlcv_1m_v1` (`CryptoOKX1m`) **12.623.268 rows/3.155 parts/5 perpetual** sau F2; SOL vẫn 38 ngày. `okx_futures_metrics_5m_v1`: 7.190 rows join/5 IDs, 08–13/11/2026 ở release gốc. `okx_daily_universe_v1`: 531 series/500.452 rows, tổng span 01/01/2020–12/11/2026, 6 presets | Coverage theo từng ID. Spot/delivery **1m venue** chưa public tương đương Binance; khác native delivery orderbook R |
| F1/A1 — S1/T1 | T1 capture **248/248 file**, ~144,85 triệu rows theo metadata; có S1 REST/reference. F2–F4 được đi độc lập | **BLOCKED_RETAINED**, chưa có `okx_nonbook_history_v1`; không retry/publish trong F4 |
| F4/H10 | Source và offline qualification đã có; native cuối PASS rồi finite dừng **01/12** | Chưa commissioning; không có job F4/updater OKX chạy lúc bàn giao |
| F5/H09A | Đo 30 ngày/sáu nhóm: **28,93 GiB raw nén + 35,67 GiB Parquet = 64,60 GiB**, logical size, không nhân hardlink | Chưa backfill. Đo lại capacity/reserve trước pilot **01/01/2025** sáu file; chỉ xét tới 07/01 sau PASS/grant. Không mặc định cả 2025 sẽ fit hoặc Parquet bé hơn ZIP |

Biên bản gốc: [CORE30](OKX_CORE30_FIRST_EXECUTION_20261108.md), [R native ETH](OKX_H10R_NATIVE_RELEASE_20261111.md), [RFQ/Nitro](OKX_RFQ_NITRO_PUBLIC_CONSUMER_GUIDE_20261111.md), [venue gốc](OKX_N2_VENUE_CONSUMER_GUIDE_20261114.md), [F2 actual](OKX_N3_F3_RECOVERY_REQUIRED_20261117.md#actual-outcome), [F3Y installed](OKX_F3Y_EXECUTION_20261117.md), [A1/S1/T1](OKX_A1_FULL_EXECUTION_PACKET_20261114.md), [quyết định tách A1](OKX_F_PREDECESSOR_DECISION_REQUIRED_20261115.md), [H09 capacity](OKX_H09_SIX_GROUP_CAPACITY_RECHECK_20261114.md), [consumer contract](CONSUMER_ENDPOINTS.md). Không coi số snapshot lịch sử là đo mới hôm nay.

## 4. Các mốc commit

| Commit | Vai trò |
| --- | --- |
| `ca3235a`, `109f482` | Nền CORE30 numeric/replay; công bố native ETH derivatives |
| `fc5e354`, `c6de78f`, `af2d1cf` | RFQ/Nitro release; QR acceptance; venue rc12 |
| `6c1439b`, `2210711` | Gói F; giữ A1 fail riêng, F2 đi độc lập |
| `f66f914`, `755c2f0`, `efaf895` | F2 public; F3X CAS/install; F3Y PASS 3 môi trường |
| `6e58d6f`, `7180261`, `e2cf643`, `01b1370` | Compose sáu family F4, user/CAS, scheduled identity, ownership/cursor |
| `da6a8e6` | Canary **20/11** dừng vì BNB metrics source-empty, có **9 GET thật**; không nhầm với **0 GET** lượt 01/12 |
| `f3aaa37`, `88d40d4`, `007ef6d` | Closeout 28/11: native 144 PASS, 145 chưa admit vì RAM floor; giữ hai STOP |
| `54211c4`, `4c72362`, `376ab8b` | Card re-entry 01/12, append-only authority, dispatcher |
| `3ada42c`, `588e896`, `9483280`, `228f2ed`, `8ca7570` | Daily read-pin, actual scheduled exit/settlement, observer, installer fit, steady-state accounting |
| `af685ec`, `946e8fc`, `8e2ea78` | Pin audit/manifest 01/12; pin config 146/147/HOST riêng |
| **`2f390b0`** | Sửa bridge/PREP hold, kiểm input trước start và clean exit trước đọc result; 128 regression PASS |

Toàn bộ chuỗi local tại mốc source: `git log --reverse --oneline 22a3dcd..2f390b0`. Xem một thay đổi bằng `git show <commit> -- <path>`, không checkout/reset. Đây không phải danh sách commit đã push.

## 5. F4 kẹt ở đâu và bằng chứng nào chứng minh?

- **01/12 01:30 UTC:** one-shot trigger; pin đọc chốt sau independent Binance audit PASS, chỉ đổi `updated_at` và `datasets[5].audit_sha256`. Native 146 (2 GiB) và 147 (1 GiB) đều **1.808/1.808 PASS**, 0 skip, Docker exit0/no OOM/no restart/network none. ZIP chung SHA256 `3524575bfd724de6a7c787dc1f37620267b267d13743a1ccbe4b4dc7ddbbf18c`.
- **01:35:46 UTC:** finite matching CID `3c33fe38bfa4` exit1/no OOM/no restart/network none. Lỗi gốc `F4C28_EXACT_PIN_PREIMAGES` tại `f4guard_measure.Guard.__init__`: fallback bridge Nov28 nhưng manifest Dec1. Lớp ngoài thiếu `result.json` vì guard chết trước khi ghi. Chưa quét inventory/Parquet, chưa matching ongoing/CREATE/canary/publication.
- **Bản sửa:** [bridge](tools/okx_overnight/f4reentry.py) xác thực chuỗi 28/11 → 30/11 → 01/12; [guard](tools/okx_overnight/f4guard_measure.py) so đúng immutable PREP hold **6.000**, không so với **6.500** gồm allocation; [admission](tools/okx_overnight/f4reentry_control.py) kiểm input dưới manifest lock/SQLite query-only; [matching](tools/okx_overnight/f4full_measure.py) kiểm exit trước đọc result. PASS trên actual manifest/ledger chỉ đọc và **128 source regression**, chưa có native/matching PASS cho ZIP sửa.
- **Terminal lúc bàn giao:** `primus-hmd-okx-f4-reentry-dispatch-20261201.service` failed/MainPID0/restart0; timer đã hết, `primus-hmd-okx-f4-reentry-waiter-20261201.service` not found. Không có container F4 đang chạy hoặc `f4-stage-10`. HOST/WORKER giữ trước đó vẫn **PENDING, 0 GET, 0 response**; finite 9 pending holds, shared-day 0 pending, stop_reason null. PENDING là khoản giữ, không phải worker đang chạy.
- **Quyền chạy là blocker:** card 01/12 cấm retry lượt đã admit. Đã đăng **1.380 CPU-s / 21.743.271.936 B read / 713.031.680 B output** trên action intents, wait tích lũy **18.298 giây**. Forecast sàn **6.205 + 1.380 = 7.585 CPU-s** so với PREP **6.500**. Headroom còn lại finite **9,633**, F4 **455,188**, whole-F **698,527** CPU-s (dấu phẩy thập phân). Không hoàn lại dự toán đã ghi hay mượn market hold. Host rảnh không thay quyền chạy.

### Đường dẫn operator và source flow

```text
F = /mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1
F/budget.sqlite                                      finite ledger (query-only)
F/f4-shared/ledger.sqlite                            shared UTC-day ledger (query-only)
F/f4-fast-reentry-20261201-v1/STOP.json               root STOP
F/f4-fast-reentry-20261201-v1-controller/STOP.json    controller STOP
F/f4-fast-reentry-20261201-v1/{read-manifest,read-handoff,source-audit}.json
F/f4-fast-reentry-20261201-v1/native-{146-2g,147-1g}/{config,result,inspect}.json
F/f4-fast-reentry-20261201-v1/full-density-clock-corrected/finite/{terminal,inspect}.json
F/f4-fast-reentry-20261201-v1/full-density-clock-corrected/finite/output.log
/mnt/primus_market_data_01/primus/historical-market-data/storage/_primus_metadata/release_manifest.json
```

Root STOP SHA256 `90250827465983c708342db2dba401c469809517de322c411edd7ed6745c235a`; controller STOP SHA256 `50dc02627f880d75041f6fb7301c9fc2f78638dc46bccb8b2766ab2b9b92ba45`. Actual native CIDs `5fe43c97a7f4` / `5c87d9ba6d95`, finite `3c33fe38bfa4`. Chỉ lấy field cần từ `docker inspect --format`, không in environment. Không cấp private state cho researcher.

[Dispatcher cũ](tools/run_f4_fast_reentry_20261201.py) → [READY/GO slot](tools/f4_cpu_chain_20261126.py) → [freeze/native](tools/okx_overnight/f4_production18_native.py) → [matching](tools/okx_overnight/f4full_measure.py) → [HOST renewal/canary](tools/f4_dated_host_20261126.py) → [waiter/settlement](tools/okx_overnight/f4now_waiter.py) → [install/foreman](tools/okx_overnight/f4_production18_install.py), [three-mode ledger](tools/okx_overnight/f4now_day.py). **Dispatcher cũ là tham chiếu, không phải lệnh resume.**

## 6. Việc tiếp theo và điều kiện đóng F4

1. **Kiểm trạng thái thật.** Đối chiếu branch/worktree, pin + audit, mount/inode/disk floor, actual units/CIDs, heartbeat, slot và ledger read-only. `f4reentry_control.locked_transition()` chỉ đọc/lock shared, riêng pin Dec1; sẽ từ chối đúng thiết kế nếu Binance audit đã tiến. Với ngày mới cần handoff hai trường và independent audit được duyệt; không tự cắm latest SHA.
2. **Chốt một gói nếu thiếu quyền.** [Đề xuất chưa activate](OKX_F4_FAST_REENTRY_STOP_20261201.md#recommended-successor--not-admitted): thêm **1.700 CPU-s** vào PREP và các trần tương ứng: PREP **8.200**, finite **289.000**, F4 **215.000**, whole-F **447.000**. Giá bảo thủ 8.085 gồm 7.585 + 500 control reserve. Tối đa **4 offline starts** (native 2 GiB → 1 GiB → finite → ongoing), 1 CPU, zero swap/no-network/slot chuẩn; giữ PREP read 128 GiB/output 8 GiB, wait, GET/response. Forecast cũ: admit trước **01/12 08:00 UTC**, PREP trước **09:45 UTC**, hard end **02/12 09:00 UTC** (lần lượt 15:00, 16:45, 16:00 VN). Nếu không đủ thời gian, tính lại toàn pipeline/lịch archive và xin một cửa sổ mới; không start rồi chờ hết.
3. **Freeze source/config riêng; một nhóm offline.** Giữ receipts/debits cũ, không mượn native PASS cho ZIP khác. Cần actual exit0/no OOM/restart0, exact profile/inventory, finite và ongoing matching receipts trước CREATE. Định giá tất cả chiều tài nguyên và source lifetime bằng matching thật; card cũ finite component 5.600 CPU-s trong combined 12.000, HOST ≤20 GET, WORKER ≤3.110 GET. Mở PREP không cấp thêm market authority.
4. **Canary thật → scheduled cycle độc lập → publication/reader.** Kiểm native overlap/gap/revision, checkpoints và provenance. Nếu `SOURCE_EMPTY_UNRESOLVED` như BNB lần trước, không fill zero, bỏ window hoặc nhảy frontier. Kiểm private candidate, ba môi trường, user ACL, CAS chính xác và post-release theo thứ tự đã duyệt. Scheduled phải exit sạch và settlement đúng cùng invocation, không chỉ có `result.json`.
5. **Nghiệm thu updater tự chạy.** Heartbeat, Discord alert theo policy, timer thật và đủ ba mode `venue`, `eth-rest`, `eth-archive`. Chứng minh source SHA, actual terminal/cycle, day caps và sổ settle; `f4now_day.DONE` join đủ 3 observations và trở về steady caps. Archive tham chiếu **03:00 UTC / 10:00 VN** trong ngày đủ điều kiện; không chạy tay để giả natural invocation.
6. **Sau F4 PASS:** báo commit/pin, receipts/user/timer, gap còn lại. F5/H09 backfill cần gói capacity riêng; A1 và 70 quarantines vẫn là luồng độc lập. Không claim toàn H01–H10 đã xong chỉ vì F4 chạy được.

Cách làm gọn: **một preflight với input thật, một lần tính đủ toàn pipeline, một gói chuyển bước khi PASS**. Không thêm card chỉ để lặp bằng chứng, không bỏ gate để ép PASS.

## 7. Lệnh kiểm khi vào ca

Chỉ đọc; nếu quyền sandbox không xem systemd/Docker thì xin đúng quyền đọc. Giữ ledger `mode=ro` và `PRAGMA query_only=ON`.

```bash
cd /srv/primus/src/historical-market-data
git status --short --branch
git worktree list --porcelain
git log -15 --oneline
git rev-list --left-right --count '@{upstream}...HEAD'
findmnt -no SOURCE,TARGET,FSTYPE --target /srv/primus/historical-market-data/storage
df -h /srv/primus/historical-market-data/storage /
sha256sum /srv/primus/historical-market-data/storage/_primus_metadata/release_manifest.json
systemctl show primus-hmd-okx-f4-reentry-dispatch-20261201.service \
  primus-hmd-okx-f4-reentry-waiter-20261201.service \
  -p LoadState -p ActiveState -p MainPID -p ExecMainStatus -p NRestarts
systemctl list-timers --all --no-pager 'primus*hmd*okx*'
sudo -n docker ps --filter name=primus-hmd-okx-f4 --filter name=primus-hmd-f4 \
  --format '{{.Names}} {{.Status}}'
```

Bộ source regression cuối đã chạy **128/128 PASS** qua slot chuẩn. Lệnh tham chiếu, không start Docker/production:

```bash
/usr/local/bin/primus-build -- /home/bobby/pool_alpha/.venv-hmd-reader/bin/python \
  -B -m unittest tests.test_okx_f4reentry tests.test_okx_f4_guard_path \
  tests.test_okx_f4full tests.test_okx_f4closeout28 tests.test_okx_f4_production18_phase \
  tests.test_okx_f4cpuclock tests.test_okx_f4_origin_bridge tests.test_okx_f4dated_manifest
```
