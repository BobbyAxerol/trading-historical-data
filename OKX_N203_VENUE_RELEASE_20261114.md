# N203 venue release — execution record

Authority: toàn bộ N2 đã được Bobby duyệt, không xin lại quyền phase.
**PUBLISHED01:57VN14Nov2026** sau tất cả gate. Các đoạn candidate/chưa-public
bên dưới giữ lịch sử thực thi, không thay trạng thái hiện tại này.
[Consumer guide/artifact/coverage](OKX_N2_VENUE_CONSUMER_GUIDE_20261114.md).

## Phạm vi và đồng hồ

Chỉ ba dataset đã có acceptance thật: `okx_ohlcv_1m_v1` core5, native
`okx_futures_metrics_5m_v1`, `okx_daily_universe_v1` accepted subset. Non-book
248file vẫn FIT_STOP, không được thêm accepted entry.

Clock N203 dùng lower bound **01:10VN14Nov2026** trước contract review;
deadline **02:10VN14Nov**, epoch1794597000.1CPU/2GiB,3600TOTALCPU-s,
128GiBread/1GiBtemp/1GiBALLoutput. Preparation180CPU-s/1GiBread/64MiBoutput
debit bảo thủ; mọi failed output/retry tiếp tục cùng clock/caps. Source wheel
candidate `0.1.0rc12` phải chưa có trong accepted manifest. Không cài venv.

## Projection và provenance

Reuse canonical profile `loaders.okx_venue.expected_schema`, không đổi scale:
daily18, minute/metrics24, prices18. Đổi `volume_unit` sang dimension
`base_currency`; giữ nguyên native contracts/base/quote và source values.
Phần candles dùng modeled closed-bar availability đã được contract khai báo.

Metrics outer-join theo native instrument/time; absent vẫn NULL. Common
`source=okx_native_metric_feature_join_v1` và `source_sha256` address canonical
lineage object, **không giả là một native response**. Public `provenance.jsonl`
giữ mọi feature's native response SHA/source/known-time/ingestion/definition
và availability. Descriptor quality pin cả sidecar. Taker ratio chưa qualified
luôn NULL. Giữ private/raw evidence; researcher không cần đọc private state.

Daily một long table, không nhân sáu feature stores. Một sorted scan, day-sized
ranking state tạo sáu preset; previous closed UTC day, `proof_verified=0`.
Strict PIT phải fail-closed. Giữ toàn bộ70 whole-series quarantine ngoài index.

## Gates bắt buộc

Freeze **committed** source/README/backend lock, không lẫn dirty backlog →
offline code-only wheel → installed-target regression → exact all-row canonical
readback/private SDK query → existing Bobby codec24 installed-target regression
→ physical same-volume links/scoped GID996 ACL/full rehash → actual two-user
ACL/read/private-state denied → reviewed exact three-entry CAS → both actual
users' endpoint/cursor/resample/features/PIT-refusal smoke. Chỉ PASS toàn chuỗi
mới ghi completion. Không rollback/CAS lại để che post-publication smoke fail.

Hai user dùng `/home/<user>/pool_alpha/.venv` của chính mình. Native probes
import đúng wheel artifact/scratch target, không pip install vào môi trường,
không dùng Bobby venv cho Thanhvuong. PrivateNetwork và common1CPU/2GiB child
slice; normal `primus-build` slot giữ suốt heavy preparation và publication.

Runtime evidence: `state/okx_historical/phase_n2_overnight/20261114-N2-v1/n203-v1`.
Payload candidate/private receipts/source ZIP được giữ nếu gate dừng. Không
download/build image/prune/raw deletion/timer activation trong N203.

Bootstrapv1 dừng trước registration/controller: `dict` nhận trùng `version`
từ bundle metadata; chỉ source ZIP/base manifest đã ghi,0worker/0GET/0CAS.
GiữsourceSHA `d34b8180bf4baf56f0701ceed85aac01b6c1c969e4c9c95ae17d167cc0a56242`.
V2 sửa đúng metadata composition, thêm10CPU/32MiBread debit vào cùng cap;
clock02:10VN không đổi. Runtime tiếp `n203-v2`; không tiêu worker retry vì
chưa có một worker nào bắt đầu. Actual installed regressions vẫn là gate sau.

## Worker1 và corrective cuối — cùng deadline, không reset

Worker1 `5558d2c0…` exit1/noOOM/restart0 trước projection: harness kiểm
pandas2.3.3 trong image collector2.2.3. Wheel rc12/build/install đã hoàn tất,
giữ nguyên để tái dùng. Native consumer24/pandas2.3.3 sau đó chạy84test:
83PASS,1importERROR do namespace fixture ZIP; chưa phải regression PASS.

Corrective duy nhất dùng `n203-v3`, worker ordinal2, khai báo rõ namespace
fixture và các module import động; không bỏ test. Giữ v1/v2/logs, source pin
92ad939f…, terminal thật và mọi debit. Conservative cumulative prep/history
500CPU-s/20GiBread/64MiB+allocated predecessor output, bao gồm các child read
reservations và native preflight; không hoàn trả reservation khi fail sớm.
Không rebuild/reinstall wheel đã hoàn tất; hash từng installed reader module
và audit wheel cũ trước dùng. Cùng02:10VN hard deadline, không có worker3.

Worker2 actual **exit0/noOOM/restart0 lúc01:50:29VN**, hoàn tất private canonical
projection và real SDK queries. Controller trước đó stop ở metadata allocation
race (`A1_METER_IMMUTABLE_FILE_DISAPPEARED`); nguyên lỗi/receipt được giữ.
Controller handoff chỉ sau actual terminal0: reuse prepared/source/index/wheel,
không tạo Docker worker, GET, convert hay build nữa. Debit giữ full worker
measurement +50CPU prep reserve; deadline/caps unchanged. Bốn tiny metadata
fixtures PASS kiểm no-reset/nonfinite/exhaustion/wrong-terminal refusal.
Native user/CAS/public smoke vẫn phải PASS trước gọi publication hoàn tất.

Finalizer metadata lần đầu đo allocation ở mỗi chunk1MiB, dẫn tới quét lặp
hàng trăm shards. Đã dừng sạch bằng Python `KeyboardInterrupt` trước CPU soft
limit35s; receipt giữ nguyên, systemd terminal không signal/OOM, worker2 vẫn
exit0. Không worker3. Handoff tiếp chỉ nhận đúng terminal/controller receipt:
guard nặng tối đa1Hz (deadline/read fence kiểm mọi call), rehash/reuse same
physical inode links; không bypass hash/ACL. Giữ103 native consumer fixtures
đã PASS với code SHA khớp; không chạy lại phần đã hoàn tất. Retained worker CPU
+100s total prep/controller reserve, thêm8GiBread cho toàn lượt finalizer cũ;
mọi output cũ trong cùng namespace. Nội bộ controller240CPU/250hard vẫn dưới
phase3600TOTALCPU và1CPU/2GiB aggregate; không tăng phase/deadline.

## Final actual PASS

Same worker2/source4a1aa0c6… actual exit0/noOOM/restart0. Offline103tests và
consumer-codec24 installed103tests đều PASS. Public same-inode Parquet/index,
ACL rehash và native UID1000/1001 checks PASS; Thanhvuong có12write denials
mỗi probe, private state EACCES, own venv không đổi. Exact three-entry CAS giữ
nguyên16dataset cũ; cả hai user query/page/cursor/15min/features/PIT-refusal PASS.

Manifest `c90db937643c344d084f6cff6f48ab7e0fa1233072f3238385268e3b34727b89`;
completion `9de6f01e081503678b2c6696804723f3f141ae0c5fef102ad7189cbbc909af1d`.
Resource cumulative/debit757,814CPU-s/56.022.349.116readB/302.104.576outputB,
final temp0. Canonical shadow225.943.552allocatedB, hardlinked not copied;
worker processpeak536.920KiB, sampled cgroup values are not exact kernel peak.
NoGET/raw deletion/user install/image build/push. Daily500.452rows/531series/
1.036.421 causal memberships, joined metrics7.190rows, core5 minute273.600rows.
Non-book chưa released. N204 chưa commissioned, N205 chưa fetch.
