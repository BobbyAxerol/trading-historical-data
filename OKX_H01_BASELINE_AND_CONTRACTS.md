# OKX-H01 — Baseline, contracts và reuse/gap map

Status: COMPLETED_WITH_RECORDED_BASELINE_EXCEPTIONS, 2026-11-05 UTC.
Approval: Bobby duyệt riêng H01: “Baseline, scope, contracts và phần code tái
sử dụng … làm ngay, bám sát plan, guide chi tiết”. Phạm vi A + metadata checks
read-only; không phải approval H02, collection, deployment hay release.

Tracker: [H01](implementation_plan.md#okx-phase-h01).
Authority: [guide H01](<QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md#okx-h01>)
và [approved scope §29](<QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md#okx-approved-eth-scope>).
Design freeze: [non-executable JSON](configs/okx_historical_v1.contract.json).
Operator evidence: `/srv/primus/historical-market-data/state/okx_historical/phase_h01/baseline_20261105.json`.
Đây là baseline evidence, không phải tracker thứ hai hoặc consumer release.

## 1. Checkout, roots và identities thực tế

- Repo real: `/srv/primus/src/historical-market-data`; shortcut
  `/home/bobby/historical_market_data` trỏ cùng repo.
- Branch `feat/option-ingestion`, upstream `origin/feat/option-ingestion`;
  HEAD `1e1c29735872a2a74537a8d94b20c114ed2d0ff9`. Ahead 6 theo LOCAL
  remote-tracking ref; không fetch nên không khẳng định remote hiện tại khớp.
- Bootstrap tag resolves `bdda4b28b302424a6c682893a9cc966cad59a17a`.
- Repo identity: BobbyAxerol / vugioan11022002@gmail.com. Không đổi Git config.
- Giữ nguyên owner deletion `implementation.md`, các edits plan và guide
  untracked đã có. Không stage, commit, push, merge hoặc reset.
- Runtime duy nhất `/srv/primus/historical-market-data`, với `storage/`,
  `state/`, `logs/`, `releases/`; không tạo DB/broker/root khác.

Accepted manifest: `storage/_primus_metadata/release_manifest.json`, status
`pass`, schema 1, contract `hmd-loader-v1`, 11 datasets, chưa có OKX.
SHA256 `cfa80eca1fef80648e06c1ba02116a9936dbcf124f7f49484fff22180cc8187b`.
Manifest ghi source commit `18d6ec6502b34ab7c6f1d36f428578486726292b`, tag
`primus-historical-market-data-deribit-quantbt-v1.0.0rc1`; đây không phải HEAD.
Metadata build cũ được bảo toàn, không dùng nó để khẳng định reader lock mới
đã được cài trên tất cả consumers.

Reader wheel `primus_historical_market_data-0.1.0rc6-py3-none-any.whl`, 43,012
bytes, tại `releases/` và `releases/reader/`, cùng SHA256
`8ac277cbcb61d065d5b2527d29436614dbbc58b425747a2434cab3510ca6af2e`.
Wheel METADATA: Python >=3.12,<3.14; pandas 2.3.3, PyArrow 24.0.0, DuckDB 1.5.5.
Bốn members `data_loader.py`, `storage_manifest.py`,
`loaders/deribit_options.py`, `primus/historical_market_data/__init__.py`
byte-identical với checkout. Không inspect/cài lại venv/kernel của project khác.

Deployed images được pin bằng container/image metadata, không suy từ moving tag:

| Runtime sample | Image SHA256 | Giới hạn / quan sát |
| --- | --- | --- |
| BTC/ETH metrics + monitor, maintenance-20261012 | `3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45` | Metrics 0.5 CPU/512 MiB; monitor 0.25 CPU/256 MiB; OCI revision label absent |
| VNDIRECT 1m, phase-e image | `1f0cade5a1b657fc1f94accdd8eaf67ce6f45f64c1284397e0a21ce5e3b5cb82` | 0.5 CPU/512 MiB, OOM/restarting; OCI revision label absent |
| Maintenance VN daily/stitch running containers | `6c969586f48e36050f83f9f844accb8587fae7cda51e1cd0be42a87fccf51ca8` | Daily 1 CPU/1536 MiB; image inspect không tìm thấy image object; không pull/rebuild để sửa baseline |

Hai running collector samples Python 3.12.13/pandas 2.2.3/PyArrow 20.0.0/
DuckDB 1.5.5: dependency layer legacy, KHÔNG phải reader lock pandas2.3.3/
Arrow24. Source/test hashes cần cho reader smoke trong VN-daily container đã
đối chiếu checkout trước khi chạy. Full deployed source/config/env của mọi
container NOT_INSPECTED; không đọc `.Config.Env` hoặc secret.

## 2. Resources, ACL và health exceptions

Snapshot 2026-11-05T12:02:55Z: 8 CPUs; RAM total 33,651,220,480 bytes,
available 17,741,565,952 bytes; swap 0; load1/5/15 ≈3.63/3.46/3.47.
Filesystem runtime available 297,463,857,152 bytes = 297.464 GB / 277.035 GiB;
77,970,101 free inodes. Shared host snapshot, không reservation, không chứng
minh ETH/2025 hay full horizon fit. Không recursive scan/decompress lake.

Effective ACL check qua `sudo -n -u thanhvuong test` lúc 12:14:00Z:

| Path dưới runtime | Thanhvuong đọc | ghi | traverse |
| --- | --- | --- | --- |
| root | Không list | Không | Có |
| storage | Có | Không | Có |
| storage/_primus_metadata/release_manifest.json | Có | Không | N/A (file) |
| state, logs, releases | Không | Không | Không |

Actual ACL GID 996 đúng `primus-market-data-readers`; owner Bobby UID/GID1000.
Sandbox hiển thị GID4294967295 ở một check không-escalated là mapping artifact,
không phải ACL host hỏng. Không đổi ACL. Root/Bobby admin boundary giữ nguyên.

Existing exceptions, KHÔNG repair trong H01:

1. `vn30f1m-vndirect-1m-1`: restarting, exit137, OOMKilled=true,
   RestartCount41,942 tại snapshot; heartbeat10:55:37Z stale. Không kết luận
   canonical VN30F1M tail thiếu theo một container này; không full row audit.
2. Monitor state12:14:40Z: delivery/control loop status `pass` nhưng
   `operational_status=blocked`, `blocked_checks=[expected_heartbeats]`.
   Monitor sống không đồng nghĩa mọi source healthy; chưa quy mọi missing
   heartbeat về cùng một container nếu chưa có audit chi tiết.
3. Collector dependency layer khác reader lock; pinned-reader-env execution
   NOT_RUN. Image metadata6c... không inspect được; không chứng minh rebuild
   reproducibility bằng container đang chạy.

BTC/ETH metrics heartbeat mẫu status `ok`, peak~157/161 MB. Không có OKX service
hoặc active Deribit heavy job trong project-container snapshot; không đặt
reservation hoặc sửa scheduler. B0 recorded `pass_with_accepted_waivers`,
KHÔNG fresh B0 pass; existing health exceptions phải được xét trước B runtime.

## 3. Frozen logical contract — chưa có public OKX endpoint

JSON design-freeze có SHA256
`7a240b4b6e5ee0c3711fcec4b9a9cc801304cc8bfeb55129f741babbcc3fe451`.
`executable`, `runtime_enabled`, `network_enabled`, `release_enabled` đều false.

- Book interval `[2025-01-01T00:00:00Z, last verified published boundary)`.
  SPOT ETH-USDT/BETH-ETH; SWAP ETH-USDT-SWAP/ETH-USD-SWAP; FUTURES/OPTION
  family ETH-USD settle ETH với actual dated/expired IDs. Không BTC,
  pre-2025, BETH-USDT, extra settlement family hoặc new Deribit books.
- Option cả C/P và mọi eligible expiry: inclusive `0.80*S(t) <= K <= 1.20*S(t)`
  bằng Decimal, S là causal OKX ETH-USD index. Không premium/today-price index,
  DTE cap hay expiry cap. Missing/stale/future reference phải block; freshness
  threshold và historical known-time evidence còn H02 qualify.
- Entry cần qualified past bootstrap; held leg ngoài corridor phải preflight
  extended coverage hoặc block affected run. Không fake quotes/forced close.
- Identity venue/entity/type/provider ID + instrument revision; giữ raw
  ctVal/ctValCcy/ctMult, quote/premium/strike/settlement/native quantity units,
  effective/known intervals. Chưa qualify scale thì không default1 hoặc
  convert notional. Không đồng nhất USD với USDT hay premium với strike.
- New book logical time UTC epoch-ms, preserve higher source precision/order
  nếu có; query `[start,end)`. Giữ source kind/hash/profile/selection revision,
  known-time assumptions, ingested_at/quality. Không fabricate receive-time.
- Complete post-message L100 mỗi side tại actual source observations, counts/
  masks cho thin book, không tạo level hay resample ngầm. Physical decoder,
  available source depth và encoding còn H02/H03, chưa qualified.
- Immutable file manifest; cursor pin snapshot/hash/segment/member/ordinal,
  không timestamp-only hoặc SQL OFFSET. Checkpoint không chữa missing events.
  Consumer read-only, không network trong backtest loop.
- Raw một compressed copy/content revision, chưa prune. Full-chain raw archive
  không tự nhỏ đi vì corridor. Parquet + bounded DuckDB/Arrow, không thêm DB.
- Legacy `hmd-loader-v1`, signatures/import aliases, naive UTC/VN-local time,
  inclusive legacy end_date và frozen Deribit V1 giữ nguyên. New `[start,end)`
  không silently đổi legacy semantics. New OKX public API NOT_IMPLEMENTED.
- H09B/C chỉ mở theo owner request sau; additive immutable revisions dùng cùng
  identity/schema/reader. Non-book full qualified history có gates riêng.

## 4. Actual file:function:line reuse/gap map

Lines dưới pin theo H01 checkout; owner là workstream, không permission sửa
project ngoài repo. Không coi tên module đề xuất trong guide là code đã có.

| Existing code anchor | Reuse / gap | Owner / phase |
| --- | --- | --- |
| [data_loader.py:313](data_loader.py#L313) `MarketDataLoaderBase`, `load:384`, `load_resampled:655` | Preserve legacy façade/schema/TZ; fetchdf whole-query không phải L100 streaming | THD H04/H10 |
| [data_loader.py:878](data_loader.py#L878) crypto loaders/discovery | Preserve perpetual/quarterly disjoint discovery; không mix OKX symbols | THD H04/H10 |
| [data_loader.py:988](data_loader.py#L988) `BinanceOrderBookSnapshot1h` | Hourly depth/features, KHÔNG raw level-by-level L2 authority | THD H01/H10 docs |
| [storage_manifest.py:47](storage_manifest.py#L47) `validate_release_manifest`, `assert_loader_compatible:144` | Existing accepted gate; thiếu immutable per-file snapshot/hash/profile inventory | THD H04/H10 |
| [storage_manifest.py:106](storage_manifest.py#L106) `write_release_manifest` | Atomic replace + file fsync; add durable directory/pinned-file guarantees trong new scoped path, không mutate old release | THD H04/H10 |
| [collectors/common/storage.py:209](collectors/common/storage.py#L209) `PartitionedParquetStore.append:253` | Lock/dedupe pattern; whole-month concat/rewrite không phù hợp high-rate books | THD H03 |
| [collectors/deribit/parquet_parts.py:12](collectors/deribit/parquet_parts.py#L12) `write_parquet_atomic`, `file_checksum:37` | Reuse atomic Parquet/fsync/checksum pattern; không import BTC-specific schema assumptions | THD H03/H04 |
| [collectors/common/locks.py:10](collectors/common/locks.py#L10) `FileLock` | Namespaced flock; chưa shared-IP rate budget | THD H02/H03 |
| [collectors/common/manifest.py:19](collectors/common/manifest.py#L19) `JsonState`, `Manifest.update_symbol:55` | Generic operational state; constructor/read có side effects, write không đủ durable-before-checkpoint guarantee | THD H02/H03 |
| [collectors/common/manifest.py:70](collectors/common/manifest.py#L70) `Heartbeat.beat:75` | Reuse per-job heartbeat; register active source sau accepted first cycle | THD H10 |
| [collectors/common/retry.py:12](collectors/common/retry.py#L12) `retry_sync`, `SlidingWindowRateLimiter:45` | Process-local only; cần typed OKX envelope/retry/Retry-After/global budget policy | THD H02 |
| [collectors/deribit/client.py:70](collectors/deribit/client.py#L70) `DeribitHistoryClient.public_get:85` | Session/error handling pattern; JSON-RPC semantics không dùng nguyên cho OKX | THD H02 |
| [collectors/deribit/checkpoints.py:21](collectors/deribit/checkpoints.py#L21) `DeribitCheckpointStore.commit_success_range:159` | Durable coverage ledger idea; trade_seq schema frozen không phải book cursor | THD H03/H09 |
| [collectors/deribit/instruments.py:129](collectors/deribit/instruments.py#L129) `normalize_instrument`, `DeribitInstrumentDiscovery:205` | Extend provider-independent dimension contract/version; không reuse Deribit name grammar cho OKX hoặc infer expired universe từ current list | THD H02/H07 |
| [collectors/deribit/config.py:158](collectors/deribit/config.py#L158) `validate_deribit_config` | Strict scoped config/profile validation pattern; BTC V1 giữ nguyên | THD H02 |
| [loaders/deribit_options.py:170](loaders/deribit_options.py#L170) `_duckdb_settings`, `_files:375`, `_query:414` | Projection/date-pruning/memory settings reuse; global ORDER BY/fetchdf chưa byte-bounded | THD H03/H04 |
| [loaders/deribit_options.py:1292](loaders/deribit_options.py#L1292) `DeribitQuantBTAdapter.prepare_tape:1429` | Legacy whole-frame adapter; không evidence incremental engine ACK/run-resume | THD H05 + external QuantBT owner |
| [primus/historical_market_data/__init__.py:8](primus/historical_market_data/__init__.py#L8) reexports; [pyproject.toml](pyproject.toml) | Preserve dual import surface/code-only wheel; new reader pin acceptance cần own env/release | THD H04/H10 |
| [docker/entrypoint.sh:78](docker/entrypoint.sh#L78), [docker-compose.yml](docker-compose.yml), [docker/Dockerfile](docker/Dockerfile) | Exact-command opt-in/resource mounts reusable; chưa OKX guard/service/image. Không build H01 | THD H02/H09/H10 |
| [collectors/production_preflight.py:467](collectors/production_preflight.py#L467) `_status`, [collectors/b0_discord_monitor.py:155](collectors/b0_discord_monitor.py#L155) `run_cycle` | Existing gate/monitor, metadata-only H01; không call helpers có write/secret/network side effects | THD H10 |

Actual QDL Rust normalizer/SDK và QuantBT incremental API NOT_INSPECTED,
external scope. H05 phải có counterpart evidence; không claim engine-ready.

## 5. Commands, tests và dispositions

Host Python3.10.12 chỉ dùng stdlib/PyYAML tests, không cài dependency:

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest tests.test_storage_manifest tests.test_reader_dependency_contract tests.test_production_preflight tests.test_collector_entrypoint tests.test_okx_h01_contracts
```

PASS: 40 tests / 0.619s; gồm 13 H01 design/scope assertions. Đây không phải
HDT decoder/replay/capacity acceptance. Initial baseline run25 tests phát hiện
1 stale metrics guard fixture dùng1d/1h/21600s; guard/config thực đã approved
29d/24h/300s. Chỉ sync fixture và thêm negative tests reject old parameters;
không đổi collector/guard/runtime hoặc weaken approvals.

Read-only exec vào existing container, sanitized environment, temp fixtures:

```bash
sudo -n docker exec --user 1000:1000 --workdir /app primus-historical-market-data-maintenance-vn-daily-live-1 env -i PATH=/usr/local/bin:/usr/bin:/bin PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 python -B -m unittest tests.test_package_namespace tests.test_reader_release_scope tests.test_data_loader_parquet
```

PASS:20 tests /1.227s, matching source hashes, legacy collector dependencies
as §1. NOT a fresh pinned-reader install/smoke. No new Docker container/image.
Git/config/manifest/wheel hashes, project-filtered Docker ps/selected inspect,
sanitized heartbeat/monitor metadata, stdlib wheel ZIP comparison và effective
ACL tests đều read-only. No `.env`/webhook contents được đọc/in evidence.

NOT_RUN: OKX network/archives/decoder fixtures; source/cadence/units proof;
Parquet codec/RSS/query benchmarks; integrated engine tests; whole-lake quality
scan; fresh B0; installed consumer environments; remote synchronization.
No existing endpoints/schema/data/release manifest changed.
Documentation checks PASS: 93 local links, ten cards với đủ12 mandatory
fields/card, explicit anchors unique/fences balanced, historical plan suffix
byte-identical với HEAD. `git diff --check` PASS; manifest/wheel/contract hashes
match operator JSON. Evidence directory0750/file0640, operator-private.

## 6. H02 handoff — proposal only, STOP_PENDING_OWNER_APPROVAL

H01 đã đóng baseline/design task, không tuyên bố existing workload healthy.
Review H02-A trước: implement small source/catalog/profile/instrument modules
và offline fixtures; không build image-per-test. B chỉ mở khi A reviewed và
literal runner/config hash/source/image (nếu dùng) packet đã có.

Proposed B limits để owner review, CHƯA có executable runner:

| Dimension | Proposed hard bound |
| --- | --- |
| Public metadata | <=40 total HTTP attempts including retries, concurrency1, <=1 request/s; narrower endpoint limit thắng; timeout10s/attempt, <=2 attempts/request, wall<=10min |
| Source/entity | One explicit qualified OKX entity/host; catalog modules1/2/3/4/11 grammar; initial §29 IDs/families only. Download URLs validate approved allowlist/no credentials/redirect escape |
| Samples | <=6 archives, <=512 MiB aggregate compressed, <=2 GiB expanded/file and <=4 GiB aggregate expanded; reject unknown/excess size before staging expansion |
| Sample dates | Early2025/recent published/stress candidates theo catalog evidence; exact IDs/dates/hashes/URLs phải được ghi trước B sample approval. Không suy toàn history từ vài samples |
| Download budget | <=12 total download HTTP attempts including redirects/retries, concurrency1, <=2 attempts/file, bounded backoff<=30s; wall<=30min; unsafe member/path/link/expansion => quarantine/stop |
| Runtime | Proposal2 CPU/4 GiB process cap; cumulative H02/H03 pilot growth<=10 GiB; free>=100 GiB+measured host-growth allowance; stop if health/headroom invalid |
| Writes | Only dedicated state/logs + proposed OKX raw/staging subtree within runtime storage, exact paths/locks approved in B; no accepted manifest/canonical rewrite/live activation |
| Acceptance | Catalog error/empty/unpublished/revision distinct; headers/magic/hash/order/action/depth/scale fixtures; expired universe and causal ETH-USD reference evidence or explicit blocked profile |

Nếu archive cần thiết không fit512MiB/expanded cap, report blocked sample và
xin revised packet; không silently nâng budget hoặc gọi nó qualified.
Initial metadata limit có thể chỉ qualify grammar/sample, KHÔNG claim complete
2025 inventory. Full-horizon catalog pagination cần own reviewed exact bound.
H03 so sánh codecs/checkpoints/capacity sau source qualification. Candidates
8MiB batch/32MiB output/512MiB reader working set và disk envelopes chưa passed.
H02 B/R runner/service/argv/config/image: NOT_IMPLEMENTED / NOT_APPROVED.
