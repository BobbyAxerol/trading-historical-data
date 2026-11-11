# H07 — native ETH option/delivery và contract chung

Thực hiện09/11/2026. Job timestamps dùng UTC;075201Z là14:52:01 và080021Z
là15:00:21 giờ Việt Nam. **Phạm vi: ngày01/11/2026**, không phải toàn30 ngày
option/delivery hay full2025.

## 1. Kết luận và ownership

PASS kiểm định13.714.641 messages/766 contracts đã có trên disk; candidate
cuối PASS188/188 tests, không skip/error/failure. Không tải thêm archive,
không tạo Docker image, không chỉnh QuantBT, không cài consumer và không mở
shared manifest mới.

Theo clarification của Bobby: **Historical Data công bố/test contract;
QuantBT tự triển khai theo contract**. Không tích hợp hai repo, không lấy
version/deployment/PnL của QuantBT làm gate nghiệm thu dữ liệu. Producer
không chứng nhận fill/PnL/queue của consumer. Các gate nguồn, coverage, tài
nguyên và publish dữ liệu vẫn giữ nguyên.

- [Contract máy đọc được](configs/okx_consumer_contract_v1.json).
- [API/schema/time/units/cursor và ví dụ](OKX_INCREMENTAL_CONSUMER_CONTRACT.md).
- [Guide §35](<QUANTBT_HISTORICAL_DATA_REQUIREMENTS_ARB_EXECUTION_V1_1_OKX_FIRST_VI(1).md#okx-contract-ownership-native-qualification>).
- [Phase card12 trường](implementation_plan.md#okx-h07-native-qualification-20261109).

## 2. Nguồn và kiểm định thực tế

| Ngày01/11 UTC | Contracts | Messages | Snapshots / updates | Khoảng quan sát UTC | Max native bid / ask depth |
|---|---:|---:|---:|---|---:|
| ETH-USD delivery | 6 | 4.550.867 | 576 /4.550.291 | 00:00:00.002–23:59:59.832 | 221 /164 |
| ETH-USD coin options | 760 | 9.163.774 | 67.600 /9.096.174 | 00:00:00.000–23:59:59.972 | 18 /28 |

Bao gồm cả expired IDs, không lọc theo chain hiện tại. Khoảng quan sát family
không có nghĩa mọi contract tồn tại cả ngày. Coverage bắt đầu từ snapshot
từng contract và chặn tại expiry danh nghĩa08UTC; control messages sau expiry
không trở thành executable quote sau expiry.

Đã kiểm tra **toàn1.675 row groups**:556 delivery +1.119 option; SHA toàn file,
footer/counts và mọi logical group digest khớp receipt numeric gốc. Gzip CRC
đã PASS trong receipt được pin; không giải nén lại archive lần này. Toàn bộ
member/row offsets, native order, clocks, bootstrap, snapshots, padding,
absolute replacement/delete-zero, depth và crossed-state diagnostics được đọc.

Không phát hiện crossed state, missing bootstrap hay member bị loại.
375.351 observations đầu được đối chiếu state/reference độc lập, tối đa512
cho **mỗi member**, đủ766/766 members. Không nhận vơ rằng cả13,7triệu states
đã được replay độc lập hai lần.

### Snapshot differences không được giấu

| Family | Snapshot barriers sau updates | Khớp trước reset | Khác trước reset |
|---|---:|---:|---:|
| Delivery | 570 | 526 | **44** |
| Option | 61.715 | 61.683 | **32** |

Đây là76 khác biệt quan sát được, không phải kết luận “zero anomaly”. Snapshot
mới thay thế state cũ nguyên tử. Không có venue sequence/checksum để phân
biệt gap với khác biệt tại barrier: không tự kết luận corruption, cũng không
chứng nhận continuous matching-engine feed. Public quality report có
`snapshot_barrier_comparisons`, `snapshot_barrier_differences` và
`snapshot_difference_policy="AUTHORITATIVE_RESET_NOT_A_SEQUENCE_CHECKSUM"`
cho toàn accepted segments của instrument, không phải thống kê riêng range.

Profile giữ `UNVERIFIABLE_NO_SEQUENCE`, `producer_certified=False`, không
queue observability/economic conversion. Alpha cần continuity/queue/latency
chính xác không được coi native qualification này là bằng chứng đủ.

## 3. Contract endpoint

Không đổi loader cũ. Candidate thêm dated ETH delivery/options vào
`HistoricalOrderBook.open_replay`, cùng schema book native int64 scale9.
Giữ đầy đủ source state trước khi chiếu tối đa100 levels; option mỏng không
được đệm level/liquidity giả.

- Option price/premium:ETH; delivery price:USD. Quantity cả hai:CONTRACTS,
  settlement:ETH. Không backdate `ctVal/ctMult`/tick band hiện tại.
- `HistoricalOptionEvents.iter_batches(event_kind="book"|"quote")` stream
  riêng từng ID, tối đa64 options, không tự global merge.
- Quote schema `okx.observed_option_bbo.v1`, Decimal128(38,18). Đây là BBO
  **derived from reconstructed observed native book**, không giả là ticker/
  trade source độc lập. Side trống trả null/non-executable, không trả giá0.
- `HistoricalOptionChain.load_asof(selection_policy="explicit_instruments",
  instruments=[...],...)`: latest source order không vượt as-of, bắt buộc
  max quote age; giữ các observation cùng millisecond bằng physical cursor.
- `known_from_ms=event_ts_ms` là giả định availability theo archive push time,
  không phải receive/publication vintage thực đo.
- Auto +/-20% cần accepted causal intraday ETH/USD index và dated rules;
  explicit-ID view không được mạo nhận đã hoàn tất ATM universe/holding tape.
- `OkxIncrementalAdapter` hiện vẫn CORE-only; không tự mở derivative multi-leg.

Đơn vị/expiry tham chiếu [tài liệu OKX chính thức](https://www.okx.com/docs-v5/en/).
Archive mapping được qualify empirical với provenance nêu trên, không nhận
vơ vendor certification hay suy sequence từ WebSocket hiện tại.

## 4. Tests và public reader smoke

Build/install sạch reviewed wheel trong image có sẵn, networknone:
Python3.12.13, PyArrow24.0.0, DuckDB1.5.5, pandas2.3.3.
**188/188 PASS;0 skip/errors/failures**, bao gồm source/manifest rejection,
units/thin/null sides, nhiều snapshot cùngT0, same-ms resume, cursor sai
member/range/type, expiry, stale/future as-of và legacy regressions.

Smoke cuối chọn C/P nhiều messages ngày nhất; mỗi request đọc phút đầu từ
first snapshot, không dùng current universe hoặc sampling-cap tie:

| Instrument thật | Book / quote events | Resume còn lại | Kết quả |
|---|---:|---:|---|
| ETH-USD-261102-2275-C | 59 /59 | 27 | Book, quote, as-of, chunk/cursor PASS |
| ETH-USD-261102-2250-P | 51 /51 | 19 | Book, quote, as-of, chunk/cursor PASS |
| ETH-USD-261225 | 680 /N/A | 667 | Delivery, chunk/cursor PASS |

Digest64KiB và1MiB khớp; first batch + resumed rows khớp whole input. Đây là
smoke hữu hạn, không phải query mọi option suốt30 ngày. First full-source
installed suite PASS187; final reader thêm quality-summary test PASS188.
Attempt đầu có một expectation cũ cho quote route bị fail; evidence giữ lại,
không giấu failure hay tải dữ liệu mới để sửa test.

## 5. Kiến trúc, RAM và disk đo thực

Reuse immutable i64/Zstd6 Parquet + member/group/snapshot index, prune nhóm
và bootstrap phù hợp. Pull Arrow backing-byte/row bounds, không OFFSET,
timestamp-only cursor, concat toàn range vào pandas, dense L100 history copy
hay DuckDB global sort/spill cho state-dependent reconstruction. Numeric
schema vẫn query được bằng DuckDB; không rewrite kho đã accept.

| Payload tái sử dụng | Raw gzip bytes | Parquet bytes |
|---|---:|---:|
| Delivery | 52.806.239 | 74.239.472 |
| Option | 98.695.445 | 147.666.817 |

**Parquet lớn hơn raw gzip ở hai file này**:221.906.289 so với151.501.684 bytes.
Lợi ích là numeric query/pruning/bounded replay, không phải lời hứa luôn nén
nhỏ hơn gzip. Hardlink cùng inode với đầu vào, không ghi thêm222MB payload.

- Full-source qualifier308,78s; worker316,53s; host338,56s. Peak RSS388.072KiB
  ≈379MiB, dưới4GiB cap.
- Final reader recheck18,43s worker/39,35s host; peak293.972KiB ≈287MiB.
  Arrow allocation sau cleanup:0 bytes cả hai lượt.
- New regular-file allocation ba jobs, loại reused Parquet hardlinks:
  **11.177.984 bytes ≈10,66MiB** artifact/log/index/proof; chưa tính ít
  directory-entry blocks. Không phải222MB data copy mới.
- Free disk snapshot177.657.974.784 bytes ≈177,66GB; cao hơn reserve105GiB
  khoảng64,92GB. Đây là snapshot, host khác vẫn có thể thay đổi disk.
-2CPU/4GiB/128PIDs, shared heavy locks, monitorpass/blocked_checks=[];
  B0 giữ `pass_with_accepted_waivers` như trước.
-0 requests/new images/archive downloads/raw deleted; không sửa consumer
  `.venv`/kernel/home/QuantBT, không Git commit/push.

## 6. Evidence và artifact pins

Root chung:`/srv/primus/historical-market-data/state/okx_historical/phase_h05_h10`.

- `20261109T075201Z`: full-source `packet.json`, `tests.json`,
  `derivative-progress.json`, `derivative-result.json`, `result.json`,
  `host-result.json`, log, `derivatives-shadow` indexes/proof.
- `20261109T080021Z`: final installed reader, `derivative-recheck.json`,
  `tests.json`, source ZIP, wheel, results/log.
- Prior receipts:`state/okx_historical/phase_h03_numeric30/run-20261107T110514Z`.

| Reference | SHA256 |
|---|---|
| Delivery receipt | `523504e41327dc148a3ae7534dba925548bbfa06f3a9d13bcaa8f79bd91bf5cf` |
| Option receipt | `71ffa2bb8cdc2a4cf1d73ad2bff303367bbf05aabec0f36a858bc860c01efaf1` |
| Delivery Parquet | `8987a77220daae03810780ea4b5d382b38948146401c460864c827d1aac2d601` |
| Option Parquet | `4095e09e59e04ca989bbcb4896c5e4296683ced9a154f5f9d736b52128019d3f` |
| Full-source result | `f356752830120a1237b8de911dee58b033eed2ab3a066fceb34ba46722c05e1b` |
| Isolated bundle | `f53e39990a4f48e1f32b3a85177d60a03688ce40099b89ed4d953c274e073b5d` |
| Published JSON contract | `f1c6b691308fd7b62a4f007dbb290eab240ac1f9b570377963656747aeb0549e` |
| Final reviewed ZIP | `de5f2882bf4a0acf2d13111369d31c981862585424b83ce3b345da2fbe8441fd` |
| Final rc8 candidate wheel | `d41b5ea6d2f6396a2807ac1f8e750108b926342a6197e902fb8e86dff785f9f2` |
| Unchanged shared manifest | `7e5564278c5df24a115c5c4d3887a5eaf0f96bd4084e5d81d84949e1c311be63` |

Shared manifest vẫn12 entries/statuspass, chưa thêm
`okx_eth_coin_derivatives_v1`. rc7 CORE30 vẫn dùng như trước. Private shadow
không phải đường bypass cho user. Final tested Python sources khớp source
hiện tại; docs kết quả được viết sau đó. Frozen Deribit plan-tail SHA giữ
`1079944409c72e2414feb523fa3f04a34cecfc20fbd9ae7b3cb30750ba58101d`.

## 7. Còn gì, không còn chờ gì

Đã xong contract producer và native source/reader/observed BBO/as-of conformance
ngày01/11. **Không chờ QuantBT và không có hạng mục sửa QuantBT ở repo này.**

Còn theo scope thật: normalize/qualify các ngày option/delivery còn lại;
causal intraday index/rules cho ATM/holding selection; dated factors nếu cần
economic conversion; full non-book completeness; H09 capacity cho2025.
Native endpoints không bắt buộc đợi economic conversion/toàn2025, có thể
release từng subset đúng capability.

Lượt này công bố **contract**, chưa publish **data release** mới. Packet gần
nhất loại trừ R, nên shared authority giữ nguyên. R hữu hạn phải pin candidate/
previous manifest, wheel/scope/quality limitations, atomic additive promotion
và reader smoke. Đó là gate hệ thống dữ liệu, không phải engine integration.
