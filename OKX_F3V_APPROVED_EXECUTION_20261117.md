# F3V approved execution —17November2026

This supersedes ONLY the proposed/unactivated status of F3V in
[the immutable proposal](OKX_F3U_TERMINAL_AND_F3V_PROPOSAL_20261117.md).
It is not full acceptance, publication, another provider fetch, or F4/F5 PASS.

## Owner approval and accounting correction

Approval was recorded once at17Nov12:05:29UTC /19:05:29Asia/Saigon.
Authority SHA256:
`5ca0dd081d04dcef2f117f3a9644c69ec82bf3727a5934539fa0ad648d052791`.

The proposal erroneously printed whole-F CPU185,000seconds. Historical
whole-F cost was already216,349.954seconds. Execution correctly stopped
BEFORE any data worker instead of hiding that inconsistency. N3 had already
approved316,000seconds. Bobby explicitly confirmed:
“Giữ trần cũ 316.000, sửa dòng ghi nhầm”.

This is a clarification, NOT a new316k budget or an accounting reset. Keep
the original proposal, authority and failed preflight immutable. The additive
`whole-cpu-clarification-1.json` has SHA256
`ded9aa4cdbc1dc75a0564f8537455f4e2519cca5d274217cc373014f378a4678`.
Its original N3 authority pin is
`e18e7a836b4369666b5ba038ac7956639e35ee09704734cdb6591ba0d65d2af4`.

The independent ledger authenticates all seven original SQL reservation
tables read-only; replaces the SQL F3 subset with its inclusive historical
total once; then includes distinct F2P and N3 non-SQL settlements once each.
Nested historical snapshot copies and N3 failed preparations are NOT new
charges on top of their already charged packet. No FAILED/UNKNOWN is refunded.

| Whole F | Historical debit | With full F3V | Effective cap |
| --- | ---: | ---: | ---: |
| CPU seconds |216,349.954 |244,099.954 |316,000 |
| Read bytes |4,532,364,902,400 |4,946,292,375,552 |5,487GiB |
| Output bytes |197,873,631,232 |201,136,799,744 |284GiB |

Read/output above are conservative accounting, NOT actual disk growth.
All old stage/global/traffic costs and the original whole-F deadline remain.

## Fixed clocks and finite reservations

| Field | Approved value |
| --- | --- |
| Original first prep |17Nov04:07:13.319444UTC; never reset |
| Native absolute end |17Nov22:05:29UTC /18Nov05:05:29VN |
| Whole F3V absolute end |18Nov00:05:29UTC /07:05:29VN |
| Native active maximum |8hours, also bounded by native absolute end |
| New starts |ONE data worker, zero automatic retries |
| New CPU, including prep |250prep +18,000native +9,000finalization +500controller =27,750seconds |
| New read |1prep +256native +128finalization +0.5controller =385.5GiB |
| New output |32MiB prep +1GiB native +2GiB finalization +8MiB controller |
| Native/user phase |1CPU/2GiB, no swap/network, sequential |
| Controller |0.25CPU/256MiB after actual ordinary-slot admission |
| Temp |1GiB native; at most2GiB sequential finalization; global cap unchanged |
| F3 cumulative caps |35,000CPU-seconds,2,159GiB read,20GiB output |

Queueing, source corrections and qualification do not renew any deadline.
The existing pending250CPU prep reservation includes the source work and
fixtures, not a second allowance. Two preparation-only schema failures were
retained: old F2 R/M SQL lacks traffic columns; F2P/N3 receipts use CPU seconds.
Unit normalization does not change any historical debit. No data start used.

## Frozen implementation and gate order

- Functional source/test commit:`1d55405`.
- Separately committed config:`1eea147`,
  `configs/okx_finish_f3v_20261117.json`, SHA256
  `7b21d30767939291f9541fe739c3bad8493a4c943cc21ef1b1f8bd1249a5ff5a`.
- Frozen source ZIP:317members,1,204,364bytes, SHA256
  `57c280e40f4af4f0759467f4312fae78bdf1ed009a56a8f6df43eb25632c6a27`.
- Canonical read pin stays
  `9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1`.
- Runtime root:
  `/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-F3V-v1`.

1. Normal Bobby `primus-build --wait` slot; do not bypass a busy slot.
2. Fresh offline matching native qualification:283 worker +41 host fixtures,
   expected324, zero skips. Tiny source-only subset50 already PASS; it is
   NOT native/full-period acceptance.
3. Authenticate actual stopped U CID/controller, original source and every
   historical receipt; exact host/kernel/mount/monitor/storage/resource gates.
4. ONE fresh native worker, same pinned image, original payload/footer and
   replay proofs, actual first-day and late-prefix pilots. Persist complete
   actual inputs FIRST; persist component CPU/read/wall estimates and all
   exceeded limits BEFORE refusing. Preserve2x uncertainty,24 original replay
   passes,40GiB metadata reserve and6,300seconds finalization wall reserve.
5. Only full remaining fit permits full native acceptance. Actual exit0,
   noOOM/restart0 precedes actual Bobby/Thanhvuong shadow/post/hash/ACL probes
   and exact reader-pointer-only CAS. No quarantined data is unmasked.
6. Prepare exact HMD-only pyproject/uv.lock plans; apply with `apply_patch`;
   verify hashes; offline/no-deps install and actual default-import queries
   for Bobby `.venv`, `.venv-hmd-reader`, Thanhvuong `.venv`. Same pending
   reservation/deadline: publication alone does NOT finish F3V.

Entrypoint (the finite recorded dispatcher owns the normal slot):
`python -B -m tools.okx_overnight.f3v_dispatch`.
Only launch with the recorded approval environment, exact committed config
and immutable queue intent; imports/writing this document are not launch.

No GET, image build/pull, raw cleanup, A1 retry, other-project edit, timer,
push/merge or broad dependency sync. Stop with evidence on any failed gate.
B0 stays `pass_with_accepted_waivers`; F2 remains public, F3 not yet released,
A1 remains BLOCKED_RETAINED, and F4/F5 retain separate remaining gates.

## Subsequent preparation correction and actual qualification

The first dispatcher stopped before any fixture/data worker. A historical
F2 result validator incorrectly applied its old publication deadline to NOW.
It is not data loss or a reason to renew that predecessor's clock. Retained
original F3V source/config/failure live in `retained-preparation-1/`.

Correction commit:`1aa3925`. F3V now checks the SAME complete original result
and actual exact Docker profile, using the immutable old completion timestamp
only for historical timeliness. It pins old registration/result/terminal/
completion bytes, confirms the terminal again NOW, and independently enforces
the new F3V clocks NOW. No old worker/source/manifest/SQL was modified.

The pending ORIGINAL250CPU prep was reused without resetting costs; no
fixture or data start had yet occurred. The separately committed NEW config
is `3f21c88`, `configs/okx_finish_f3v_20261117_r1.json`, SHA256
`b11a8a83cb54c276185758811ea0c7953c4ccadc0f7dc09ecdde7d454abb5a5a`.
Its317-member frozen ZIP SHA256 is
`af424e7b9071db85ca660e2485dd346591cb84303ef23dd7db7975f7dd83335a`.
The original config above remains immutable; it is no longer the active one.

Dispatcher:`primus-hmd-okx-f3v-control-20261117-r1.service`;
actual admission uses the ordinary `primus-build` slot.
Fresh offline native qualification PASS:324tests,0errors,0failures,0skips;
2.582762CPU-seconds,29,602,597rchar bytes,139,668KiB peak RSS. This is NOT
market-data acceptance. Full conservative250CPU/1GiB-read/32MiB-output prep
debit includes ALL source preparation and failed technical preflight costs.
Receipt:`prep-1/qualification-1/result.json`; prep settled PASS exactly once.
The data-worker's own matching283tests and actual full fit/acceptance/user/
CAS/environment gates still have to run; no publication PASS is claimed here.

## Actual native start and full-remaining fit

The single approved data worker is now CONSUMED and active, not a retry:
`b15a3e5df284d34b47a79c4b1e2f27608e5b9096ba74d130a2052c9f4f644339`,
`primus-hmd-okx-f3v-native-20261117-1`. Actual kernel/controller profile
qualification passed; normal slot retained,1CPU/2GiB/no network/no swap.
Fresh wheel native suite:283tests PASS,0skip. These repeat the worker subset
of the324preparation tests; they are NOT607distinct tests.

Actual late causal query selects352instruments and authenticates264,577,092
metadata bytes from the30pinned daily indexes, with0book payload bytes read.
Actual first-day population736; policy6.900448411CPU-seconds;
late-selection6.303131939CPU-seconds; original-file payload/replay pilot
26.791229029CPU-seconds. Original first/two-day payload sizes remain
540,294,525 /907,417,313bytes. Inputs were persisted BEFORE evaluation.

At17Nov12:35:42UTC /19:35:42VN, full-remaining fit passed all four CPU/read/
native-wall/finalization-wall checks, with NO exceeded limits:

| Fit component | Conservative estimate/reserve |
| --- | ---: |
| Native total CPU estimate |10,498seconds, below18,000 |
| Native total read estimate |173,181,324,314bytes (~161.29GiB), below256GiB |
| Remaining native CPU estimate |10,212seconds |
| Measured pilot wall/CPU ratio |1.3587577064 |
| Remaining native wall estimate |13,875.634seconds (~3h51m), NOT a guaranteed ETA |
| Uncertainty multiplier |2, unchanged |
| Separate finalization reserve |9,000CPU-seconds /128GiB read /6,300wall-seconds |

Receipts: `stage-1/out/fit-inputs.json`, `fit-estimates.json` and
`whole-remaining-fit.json`. The active8-hour end is the earlier
17Nov20:31:50.593UTC /18Nov03:31:50.593VN; the later absolute native deadline
does not extend it. The full phase deadline remains18Nov07:05:29VN.

This is fit qualification, NOT full native policy/held/replay acceptance or
publication. The controller keeps full acceptance -> actual clean terminal
-> both-user shadow/post/CAS -> exact HMD environment finalization gated.
At this record, canonical manifest and all three installed environments are
unchanged. No extra worker, fetch, image, raw deletion or timer was started.

## Actual terminal: native PASS, publication STOPPED

The preceding active-worker statements are historical. The sole native worker
ran17Nov12:31:52.309823–12:50:25.538568UTC /19:31:52–19:50:25VN, then exited0,
OOMKilledfalse,RestartCount0. It is NOT still running and must NOT be retried.

Actual native acceptance completed all30days/43,200reference minutes,
23,910member-days,120causal reader views,30held-leg pairs, midnight bootstrap
and3original-file cursor/replay witnesses. Native result CPU1,101.317962s;
read/decode charged75,706,618,690bytes; allocated output208,809,984bytes;
temp0; native-process peak RSS334,020KiB. Cgroup memory peak is unavailable,
not invented. Actual host/kernel/clean-terminal settlement also passed.

| Immutable evidence | SHA256 |
| --- | --- |
| `out/native-result.json` |`633b12ac5b2bd8466518624b909e399f44065242da8bcb3e2749b237f385ab37` |
| `control/native-settlement.json` |`ae8f5603750673267a54dd88d2c72dbd7ad231fa80ba4aaf0d1147642f265ae0` |
| `control/actual-terminal.json` |`5130c91dae968406359003275f8f6bcf1b30433246c0cd149458b1a173aef5b9` |
| `completion.json` |`2c8a499721e2581bc9699cb674dd4c0b477063ab8e7bc4787b9279cfaf8d452d` |

Publication preparation then failed with
`TypeError: Object of type Decimal is not JSON serializable`.
The read-only reproduction locates it at `f_finish_f3_projection.py:68`.
`strict_json` parses six existing Deribit quantile metadata values as Decimal
(default0.75, supported0.5/0.6/0.75/0.9/0.95). The standard manifest JSON
writer cannot encode these objects. This is controller serialization of
UNCHANGED unrelated manifest fields, NOT option price/data precision damage.
No public candidate directory was created; no shadow user unit, CAS, consumer
environment edit, timer, fetch or raw deletion occurred. Canonical pin stays
`9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1`.

Controller is terminal/MainPID0. Its ledger correctly settled FAILED, rather
than retaining a fictitious active lease: worker CPU debit1,162.855seconds
(1,108native terminal upper bound +controller/rounding), FULL384.5GiB read
and3GiB+8MiB output; original250CPU/1GiB/32MiB prep remains fully charged.
These are conservative accounting, not actual disk growth. No old debit is
refunded and no settled SQL/receipt/source is reopened or overwritten.

Cumulative F3 is now8,449.234CPU-seconds /2,158GiB read /
19,777,191,936output bytes. Whole F is217,762.809CPU-seconds. Only1GiB of F3
read headroom remains; it cannot fund the previously priced128GiB user/env
finalization. Therefore publication cannot be silently restarted under the
now-settled lease. The successful native work and qualified rc13 wheel are
retained for a publication-only successor, not repeated downloading/testing.

## Proposed publication-only closeout — NOT APPROVED / NOT RUNNING

This card requests only a finite closeout of the saved native PASS. It does
NOT authorize another native data-worker or reuse a consumed/settled start.

| Card field | Proposed value |
| --- | --- |
|1. Objective |Fix manifest representation/serialization; finish exact F3 reader publication and three HMD-only installed-environment checks from retained native PASS |
|2. Source/entry |New independent closeout source/context, functional then separate exact config commits; publish exact entrypoint before activation; no editing frozen predecessor source |
|3. Proof/input pins |Exact four terminal receipts above, qualified wheel SHA`f72ffa72b836796caf444edbac4e082558fccee9ade22b0c94bf1467edcb8a20`, old source ZIP`af424e7b…`, unchanged canonical pin`9933bdc7…`, original core/book/payload bindings |
|4. Implementation/fixtures |Strict duplicate/nonfinite validation plus writer-compatible original manifest representation; preserve all unrelated fields/types and native price precision; regression uses real fractional quantile metadata; fresh offline matching source/wheel/user-profile tests |
|5. Starts |ZERO data-worker starts; ONE publication/closeout attempt, no automatic retry; authenticate actual exited CID again; no native rebuild/backfill/acceptance rerun |
|6. CPU/RAM/slot |New9,750CPU-seconds total=250prep+9,000finalization+500controller; user phase1CPU/2GiB, controller0.25CPU/256MiB; normal exclusive slot, aggregate3CPU/8GiB/no swap/network |
|7. IO/temp |New129GiB read=0.5prep+128finalization+0.5controller;2GiB+40MiB output; temp at most2GiB sequential; no payload copy |
|8. Cap amendments |F3 read2,159→2,288GiB and output20→21GiB ONLY; F3 CPU35,000 unchanged; whole-F316,000CPU/5,487GiB read/284GiB output unchanged; old FAILED costs retained in full |
|9. Clocks |At most4hours INCLUDING prep/queue, and no later than existing18Nov07:05:29VN phase end; record one approval instant, no renewal on wait/recovery |
|10. Conditional release |Native/source/wheel pins -> both real-user shadow/hash/ACL -> exact two-pointer CAS -> both post probes -> exact apply_patch HMD-only plans/offline no-deps installs/default-import checks; genuine PASS only |
|11. Exclusions |No GET, image or wheel build/pull, raw deletion, A1 recovery, source/latest-manifest adoption, broad uv sync, other-project edit, timer, push/merge; F4/F5 remain separately gated |
|12. Stops |Any fixture/hash/identity/native/health/resource/clock/user/CAS failure stops with evidence and full conservative debits; do not repeat the native PASS or reset SQL |

With full proposed reservation: F3 CPU18,199.234seconds/read2,287GiB/output
21,966,618,624bytes; whole F CPU227,512.809seconds/read5,084,805,070,848bytes/
output203,326,226,432bytes. All fit the expressly proposed ceilings without
refunding V or increasing the already approved whole-F316,000CPU ceiling.
This is reservation arithmetic, NOT approval or an executed release.
