# F3U actual terminal and F3V proposal —17November2026

This records a failed finite execution, NOT a completed F3 release. The
successor below is **PROPOSED ONLY: NOT APPROVED, NOT REGISTERED, NOT RUNNING**.
No new worker or budget is activated by writing this document.

## 1. Actual outcome

Runtime root:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-F3U-v1`.

| Evidence | Observed result |
| --- | --- |
| Normal slot admitted |17Nov09:11:39UTC /16:11:39VN |
| Preparation |284 tests PASS,0skip; actual2.470788CPU-s; full100CPU reserve charged |
| Exact native CID |`d7488b9211621bf239ceb2708b14afccb17a28532cead2686db2819f94bf67af` |
| Native interval |09:12:36.801222793–09:17:18.174244155UTC |
| Matching worker tests |243 PASS,0skip; repeated qualification, not527 distinct tests |
| Late causal query |03Nov2026 23:59UTC;352 instruments; full30-day metadata264,577,092bytes;0book payload bytes;5.764053529CPU-s |
| Original refusal |`QualificationError: F3_WHOLE_REMAINING_NATIVE_PIPELINE_DOES_NOT_FIT` |
| Actual terminal |exit1,Runningfalse,Pid0,OOMKilledfalse,RestartCount0 |
| Controller |failed/exit1,MainPID0; no automatic retry |
| Consumer publication / installed environments |UNCHANGED / NOT UPGRADED |
| Provider GET / raw deletion |0 /0 |

The late query proves the reader's corrected metadata budget can handle the
actual full causal prefix. It is NOT full-period policy/replay acceptance.

The outer completion's missing `out/result.json` is secondary; it must not
replace the original fit refusal. `remaining_fit()` combines CPU and read
limits in one assertion, and this worker wrote the fit receipt only AFTER
passing. Its actual first-day policy CPU, payload CPU, complete pilot decode
plan and charged read-at-fit were therefore not retained. We cannot prove
which cap failed or reconstruct the exact rejected estimate from saved data.
Previous T measurements are NOT replacement measurements for this U run.

Last resource sample:269.948693CPU-s and1,052,274,688current-memory bytes.
Memory peak was unavailable. The worker settlement uses a288CPU-s terminal
upper bound, not an exact final cgroup counter. Neither number is a full
acceptance cost forecast.

## 2. Immutable evidence and accounting

| Relative receipt | SHA256 |
| --- | --- |
|`stage-1/completion.json`|`f996bfbe4a54869939870833e871e3ab3d6cc80120e9cea92193691c37ff89a7`|
|`stage-1/out/native-failure.json`|`0e180e5f06f33d2c21953284aa23fa63651b5547c511bf5099ecc17ff0e5f4a5`|
|`stage-1/out/late-selection-pilot.json`|`62be66b9fbe6620b537073ba243d6b97128fd263964ed2aa42952aee3a919b16`|

Original source ZIP remains
`649ea6b93eec0674040d5a9b60aaff18a83df4c93941a0aaa10f72b7f71c2a38`.
SQL was inspected with `mode=ro`: preparation PASS, worker FAILED, no PENDING
reservation, stop reason FAILED_RETAINED. No SQL/authority/clock was reset.

F3U worker settlement retains318.509CPU-s, the FULL352.5GiB read reservation
and3GiB+8MiB output reservation, including unused finalization reservations.
These are conservative accounting debits, NOT measured disk growth.

A separate terminal-closeout preparation reserves and fully charges60CPU-s,
64MiB read and1MiB output within existing headroom. It authorizes only tiny
stdlib source/tests/docs, no data read or worker. Receipts are under
`closeout-preparation-1/`; old worker evidence remains unchanged.

After that closeout debit, all historical F3 costs total:

| Resource | Cumulative debit | Existing ceiling | Remaining |
| --- | ---: | ---: | ---: |
| CPU |7,036.379s |30,000s |22,963.621s |
| Read, including conservative reservations |1,772.5GiB |1,773GiB |512MiB |
| Output, including conservative reservations |16,514,023,424bytes |16GiB |635MiB |
| GET / response |0 /0 |unchanged |no new traffic authorized |

The expired/used worker grant cannot be reused merely because its fixed
absolute deadline has not arrived. Read headroom cannot support another
native measurement or finalization. No failed reservation is refunded.

Canonical manifest remains
`9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1`.
F2 stays published; F3 is NOT fully accepted/released; F4/F5 remain unstarted.
A1 stays BLOCKED_RETAINED. B0 status is unchanged:pass_with_accepted_waivers.

## 3. Prepared correction, not deployed

New additive `tools/okx_overnight/f3_fit_capture.py` persists the exact bounded
actual inputs and explicit limits BEFORE calling the unchanged evaluator.
It preserves a refusal and registration binding even when no estimate is
returned; secondary diagnostic-write failure cannot mask the original fault.
It has no file/provider/launcher/ledger API or authority to admit a worker.
Source/test commit:`9da4d41` (local only; not pushed or deployed).

The stopped U closure is NOT edited. A separately frozen successor must wire
this helper into its own worker, persist through exclusive/fsynced private
receipts, and retain detailed component estimates before every fit assertion.
Native integration is NOT yet tested; no runtime fix is claimed.

26tiny stdlib fixtures PASS,0skip on Python3.12.13,0.093673CPU-s,
1,694,964rchar bytes. This covers the new helper and original prefix-cost
arithmetic, NOT market data or a consumer release. Initial source fixture run
had1error because Python3.10 lacks exception.add_note; that receipt remains.
The helper now avoids that optional API; no failed evidence was deleted.

At09:29UTC, allocated native output was210,092,032bytes (about200.36MiB),
NOT3GiB of actual new market data. At09:29UTC checks the root filesystem had
190,253,780,992available bytes and the market-data volume1,089,753,374,720.
These are point-in-time availability, not reserved capacity. Retain stopped
private wheel/dependency/failure evidence; no validated redundant payload copy
was found within this closeout scope. No Docker-wide cleanup or raw deletion.

## 4. One successor packet for approval — NOT ACTIVATED

Do not request another blind retry with the same unpriced pipeline. Proposed
F3V combines implementation, fresh qualification/pilot, full fit, acceptance,
two-user release and HMD-only environment checks under ONE explicit packet.
Inside it, steps auto-transition only after PASS; zero automatic worker retry.
Its resource allowances are ceilings, NOT a claim the missing U estimate fits.

| Card field | Proposed bounded scope |
| --- | --- |
|1. Objective/data|Same retained30-day F3 daily/causal ATM/held/replay scope; no new provider/instruments/dates; no blanket quarantine clearance |
|2. Implementation/entry|Implement separate F3V source/config/launcher after approval; reviewed functional source then separate exact config commits BEFORE activation; publish the exact entrypoint/pins; never execute an unpinned or old U worker |
|3. Predecessors/pins|Authenticate every old settlement/side receipt, actual stopped CID/controller, exact existing canonical manifest and original source/payload bindings; no adoption of latest |
|4. Whole new CPU|27,750CPU-s INCLUDING250prep+18,000native+9,000finalization+500controller; keep old7,036.379s; worst new cumulative34,786.379s |
|5. Read/output/temp|385.5GiB total read=1prep+256native+128finalization+0.5controller; output3GiB+40MiB total; native1GiB temp, finalization at most2GiB, sequential/normal slot; no payload copy |
|6. Explicit cap amendments|F3 cumulative35,000CPU/2,159GiB read/20GiB output; whole-F CPU185,000s/read5,487GiB; other whole-F caps unchanged; no borrowing/reset of old stage costs |
|7. CPU/RAM/slot|Native and user/finalization phase1CPU/2GiB, no swap/network; controller0.25CPU/256MiB; shared normal primus-build slot/3CPU8GiB aggregate; no extra parallel heavy worker |
|8. Fixed clocks|Record ONE approval epoch; native absolute end=approval+10h, phase end=approval+12h, native active maximum8h; preserve original first-prep and22Nov whole-F end; queue cannot renew clocks |
|9. Starts|ONE new data worker,zero retries; finite prep/user units included in CPU/read/output and sequential; failure retains receipts, never reuse a consumed start |
|10. Before bulk|Matching native tests, exact fresh wheel, actual host/kernel/monitor/disk floors, original payload/footer/policy/late pilot; persist complete measured inputs AND CPU/read/wall estimates/failed limit BEFORE assertion; unchanged2x uncertainty, original-file proof and separate6,300s finalization wall reserve |
|11. Conditional release|Only whole remaining work fits THEN full native acceptance; actual exit0/noOOM/restart0 THEN same-wheel Bobby/Thanhvuong shadow queries/ACL/hash gates THEN exact reader-only CAS/post-probes; HMD-only offline/no-deps installation and actual default-import checks in Bobby pool_alpha/.venv and .venv-hmd-reader, Thanhvuong pool_alpha/.venv; verify configuration hashes via apply_patch; publication alone is not completion |
|12. Stops/exclusions|Any test/data/hash/schema/native/health/resource/fit/clock/user/CAS failure stops with evidence; no GET/image build/pull/raw delete/A1 retry/other-project change/timer/push/merge/broad dependency sync; F4/F5 need their own unchanged remaining gates/quota |

Worst read after proposed reservation is2,158GiB; worst output is
19,777,191,936bytes (about18.419GiB), both below the explicitly PROPOSED caps.
This is reservation arithmetic, not newly measured acceptance runtime or a
waiver of any actual fit gate. Before any future activation, independently
authenticate aggregate whole-F costs including all side receipts/UNKNOWN;
stop if the full remaining reservation does not fit those proposed caps.

Until Bobby explicitly approves this NEW start/cap/clock amendment, only
read-only status and already covered tiny preparation are allowed. No worker,
controller waiting to auto-launch, publication or environment change exists
for F3V. Do not turn a continuation message into that missing new authority.
