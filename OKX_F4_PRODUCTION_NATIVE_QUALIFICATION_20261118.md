# F4 production: frozen offline qualification card

Owner-approved source PREP only, inside the fixed 18–19 November production
window and its original 1,500 CPU-seconds/8 GiB reads/256 MiB output budget.
At most three native starts including technical corrections. No market GET,
canonical mount, publication, environment change, image build or updater.

## Attempt 1 — 1 CPU / 2 GiB

- Source commit: `fc39562c30605fd175012b3c7c3851be81338445`.
- Frozen ZIP SHA256: `b06974dd7e82bb290c58d4c8c37f85ae83010d3d29d834765feb94caed477b2f`.
- Configuration SHA256: `0ee1085b6c9d58555428035780496039e5c76cfc0decedeec97d03130fd1efb3`.
- Exact ordered test-ID SHA256: `2824955fce66a52585043bb62d3b11c3d637000e0c7937134d5486c03d0f5e73`.
- Frozen inventory: 321 source members, 646 ordered test IDs. No test may skip.
- Native limits: 250 CPU-seconds soft/255 hard, 600 wall-seconds, 2 GiB
  read/decode, 128 MiB tmpfs, no network/swap/capabilities, readonly root.
- Parent/controller: 60 CPU-seconds maximum; retained output at most16 MiB.
- Fixed packet deadline: `1795084434` (19Nov10:33:54 UTC).

The second explicit 1-GiB profile must use the exact same source ZIP and
ordered IDs after a genuine 2-GiB PASS. Native PASS is not actual host
commissioning, source EOF, publication or permission to skip whole-fit.

The original OLD figure3,528,086,653 bytes is its measured rchar subtotal,
not an assertion that the previous measurement included a512-MiB codec
reserve. The new worker's cumulative OLD source fence includes that reserve
once **inside its enforced limit**; an actual overrun stops rather than
changing or refunding any original cost. All four old-read floors remain.

Status at card creation: **FROZEN / NOT_RUN**.

### Unstarted source freeze superseded, not a native retry

The build slot refused with75; the subsequent own waiting process was stopped
before any native-start intent, container launch or GET. Its frozen files are
retained under `native-1-2g-superseded-unstarted-output-cost`. The cost model
now explicitly includes twelve host-side user probes at4 MiB each,48 MiB
before the unchanged2x margin. No original cap/debit/start is reset or raised.
The corrected source/config/test-ID pins must be committed below before the
first actual native start. Earlier hashes above remain historical evidence,
not the corrected-source qualification.

### Corrected attempt1 configuration — current, still before first start

- Source commit: `c5020047bfacf60f61eb7f92e6230a79880ebe13`.
- ZIP SHA256: `ca93871c05792967f823b08436da18dee5e2e4d9e7bdb5ac32422664bae7e800`.
- Configuration SHA256: `0fac9af4580e48f9406f48f4e927a50bffa1a33a7acbff9e126a6bea28feb25a`.
- Ordered test-ID SHA256 remains `2824955fce66a52585043bb62d3b11c3d637000e0c7937134d5486c03d0f5e73`:
  the same646 IDs/321 members; correction/native arithmetic11 tiny testsPASS.
- Identical approved profiles/caps/deadline, parent PREP and maximum3 actual
  starts. This entry does not claim a native test or commissioning PASS.

## Actual attempt1 STOP retained — two harness errors, no market

646 tests ran,0 skips/0 assertion failures/2 errors. Actual80.210 CPU-s,
81.066 wall-s,1,349,283,874 read/decode bytes and285,524 KiB peak RSS;
exit1/no OOM/restart0. Original log/config/container evidence is retained.
The first source error was the timing fixture auditing RFQ twice, although
production `CycleLiquidity.stage` already performs the original physical audit
once; the other was a test-only `/usr/bin/python3` assumption absent in the
slim image. No read/CPU fence, source audit, total quota or gate is relaxed.
The fixture now measures the exact one-audit production path and checks that
returned physical audit; its tiny child uses the interpreter actually running
the test. Corrected source must PASS attempt2 at2GiB and then the identical
ZIP in attempt3 at1GiB. Those are the two remaining starts, not a reset.

## Corrected attempt2 — 1 CPU / 2 GiB, frozen before launch

- Source commit: `7fcb5e50ce4f7d7fdcbcf29e631e107e9b41f270`.
- ZIP SHA256: `849c781d40d3c20dd309c809bf6a81b0903b56ea536057a3ee4171d9898359a6`.
- Configuration SHA256: `1279aa8fcae002a80760f6a737d82279cbd23b46665b36893067042ce4aecc33`.
- Ordered test-ID SHA256: `2824955fce66a52585043bb62d3b11c3d637000e0c7937134d5486c03d0f5e73`.
- Same321 source members/646 exact ordered tests, zero skips required. The
  actual attempt1 STOP and its full costs remain retained, not refunded.
- Same original PREP, fixed deadline1795084434 and approved native limits;
  this is the second of at most three actual starts. No market GET or
  commissioning is authorized by a fixture PASS alone.

Status at this configuration-card commit: **FROZEN / NOT_RUN**.

### Actual attempt2 PASS — not host commissioning

646/646 tests PASS, zero errors/failures/skips. Actual73.032 CPU-s,
73.483 wall-s,1,403,581,597 read/decode bytes,307,324 KiB peak RSS;
exit0/no OOM/restart0. The RFQ many-small cumulative source phase stayed
within its unchanged256-MiB fence at255,716,065 bytes. Actual native
container/terminal/source/kernel receipts remain retained. No market GET,
publication or updater is claimed by this offline qualification.

## Attempt3 — identical frozen source, 1 CPU / 1 GiB

- Source commit: `c6e30102686837fa96f8c2b05599c03f42fbcbc3` (only the card changed).
- Exact same ZIP SHA256: `849c781d40d3c20dd309c809bf6a81b0903b56ea536057a3ee4171d9898359a6`.
- Configuration SHA256: `63dfd09cb4e9aa2e6bc9f0420a5a8bc7db1b9452eaf073430e2e684d6bf92951`.
- Exact same ordered test-ID SHA256: `2824955fce66a52585043bb62d3b11c3d637000e0c7937134d5486c03d0f5e73`.
- Same321 members/646 tests, no skips; original PREP, fixed deadline and
  all original native caps retained. This is the third and final approved
  offline start, not a fresh quota or a market start.

Status at this card commit: **FROZEN / NOT_RUN**. Actual1-GiB PASS and
whole-pipeline cost FIT are still required before market admission.

### Attempt3 cancelled before start — production preflight correction

While the ordinary build slot was occupied by another project, a read-only
preflight found obsolete native-folder literals in the independent root
verifier and a nonexistent physical-volume path for Discord credentials.
Only this own waiting wrapper was stopped, after rechecking UID/command and
absence of a native-start intent. Its exit143 is a cancelled **wrapper**,
not a failed/started native container; no other project's job was signalled.

Original config/ZIP are retained unchanged under
`native-3-1g-superseded-unstarted-root-preflight`. Actual offline starts used
remain2of3; no market start, GET, production CAS or timer was performed.
Source correction `d16558e` has27 tiny Python3.12 tests PASS/zero skips.
An initial invocation with system Python3.10 failed on missing `tomllib`;
no dependency was installed and no native result was claimed from that run.

The corrected functional ZIP requires both native profiles again; the old
source's2GiB PASS is retained but cannot qualify changed code. One further
total offline start is proposed separately in
[the exact count-only card](OKX_F4_NATIVE_PREFLIGHT_CORRECTION_PROPOSAL_20261118.md).
That numerical change is not yet approved or implemented. All original
caps/debits/deadline remain; the original card and receipts are not rewritten.

## Count-only amendment APPROVED — corrected attempt3 at2GiB

Owner answer: “Duyệt riêng tổng 4 lượt offline, giữ mọi giới hạn khác”.
This supersedes only the proposal-only status of the count card at SHA256
`ff49c9ab931691cdb9f3b0002558308937b7fd40e97d2b16b366ffc9132a59ca`.
Original ledger additive record SHA256:
`31ebaf4ab76813cd6a5dfa5730b36b627f668e35bf6d8d9f9a8533bc28fa5886`.
The original max3 approval, costs, pending PREP and market0 remain unchanged;
the effective offline maximum is4, no fifth start.67tiny source testsPASS/0skip.

Corrected source/config frozen before launch:

- Source commit: `4f8bffa2265288864ecebc5bf51e8d2322592388`.
- ZIP SHA256: `b3b4dc671f929d58eac231d8607545d48ce56a4001a7be76290fbcec6387c681`.
- Configuration SHA256: `cba0e076345a5b9c722c63851bfbd2cec492a5d66b35695569394ba2784a58a7`.
- Ordered654-test ID SHA256: `12be406722b18446f8ac6b92e9f6c78fa3f52f98fd3490b70ce3a130b952a4da`.
-323members,1CPU/2GiB; same original native resource caps, PREP and deadline.
- Physical folder `native-3-2g`; the superseded unstarted1GiB folder stays intact.

Status at this configuration commit: **FROZEN / NOT_RUN**. Only after genuine
attempt3PASS may identical-source attempt4 qualify1GiB; no market admission
until both actual profiles and original whole-cost FIT pass.

### Actual corrected attempt3 PASS

654/654PASS,0errors/failures/skips; actual63.139CPU-s/63.448wall-s,
1,403,605,444read/decode bytes,309,036KiB peak RSS. Actual container
`f71a9bccc9c7a5877738a87aa3ed8e98b5ccd1c278f9cc492680186226e3e0fa`
exited0/noOOM/restart0. This is source qualification, not commissioning.

## Corrected attempt4 — same ZIP at1CPU/1GiB, frozen before launch

- Source commit: `ab8d86f372d971c0387d5ed7d401728ee8959617` (only docs changed).
- Same ZIP SHA256: `b3b4dc671f929d58eac231d8607545d48ce56a4001a7be76290fbcec6387c681`.
- Configuration SHA256: `33dca6a223c5dc5d48e82fc9ba5f2326b404afc0931ec5dbcd17355a8535f0ef`.
- Same654 ordered-test-ID SHA256: `12be406722b18446f8ac6b92e9f6c78fa3f52f98fd3490b70ce3a130b952a4da`.
- Same323members; physical `native-4-1g`; same original native caps,
  PREP1500CPU/8GiBread/256MiBout/512MiBtemp and deadline1795084434.
- Effective maximum4 from the count-only amendment, no fifth start/retry.

Status at configuration commit: **FROZEN / NOT_RUN**. The source map/ZIP/
selector inventory has been compared byte-for-byte to actual attempt3.

### Actual corrected attempt4 PASS; all4 offline starts consumed

654/654PASS,0errors/failures/skips,60.444CPU-s/60.782wall-s,
1,403,599,105read/decode bytes,308,648KiB peak RSS. Actual container
`3e410d1aa6f0692550ac3e1e5cf636f6e76f1ff9c8480770d6ec1db2b5f4d6e1`
exited0/noOOM/restart0. Its result SHA256 is
`b85295dcde073959d9814b90ce0a21dae551645d55d9335f439b4d21cf62a12f`;
attempt3 result SHA256 is
`843a7aab543791478ac2080a408856dd33f8958fd8ec1589f440ca21937ef8ab`.
Both qualified identical corrected ZIP/test IDs. Native all4 subtotal
276.825CPU-s/5,560,070,020read bytes is not total PREP consumption.

Production prepare subsequently stopped before market on per-work day-wall
cap. Actual system3.10 import-only compatibility exposed missing `tomllib`
in the planned root ongoing closure. These do not negate the actual native
test results, but DO prevent commissioning. No fifth start/retry is allowed.
See the [complete unapproved recovery proposal](OKX_F4_POST_QUALIFICATION_RECOVERY_PROPOSAL_20261118.md).

### Successor source only, NOT native-qualified

Commit `b551700` corrects root metadata dependency isolation and complete
shared-day wall accounting, with cumulative source STOP envelopes.122tiny
tests PASS and the same5protocol tests PASS under system3.10.12; neither is
a new native profile result. Original configs/ZIPs/results remain unchanged.
Native count authority is still4: no fifth start or new PREP was activated.
Explicit quota confirmation is pending safety review; see the separate
[execution record](OKX_F4_POST_QUALIFICATION_RECOVERY_EXECUTION_20261118.md).

## Overnight correction — explicit total6 authority, attempt5 frozen NOT_RUN

Owner explicitly approved800CPU/5GiB/two additional offline starts, then
the fixed night window ending19Nov10:00Vietnam, epoch1795057200. Old PREP
settled FULL BLOCKED, distinct800PREP reserved in SAME original ledger;
immutable additive authority SHA927e43b76d6360b5949f197ed375b7a40d7ee5adb62139a155ec77eb01c39aaf.
No market/GET/CAS/timer change. Source regression138PASS/0skip; system3.10
protocol5PASS/0skip. Native predecessor results are not adopted for this ZIP.

Frozen attempt5,1CPU/2GiB:

- Source commit `fa567695b2e5bf5ab21327e805f4ec7e67650148`.
-330 members,674 exact ordered tests.
- ZIP `1b0382e20837ef8dd2a52324211076a6113525483de0879179bd6d2f335c809a`.
- Configuration `e8c79805a7f25f9a6e9da19dfaf9386dde1693765d5076490ddba6cad4daa89f`.
- Ordered test IDs `242e9eb384921d9443022db34bfac930c8b78443f0fc7431712fdebe24c36799`.
- Actual frozen-ZIP system3.10 preflight is mandatory BEFORE native intent.
- This card precedes start; profile6 may run only after5PASS, SAME ZIP/suite.

Status at configuration commit: **FROZEN / NOT_RUN**, not commissioning.

### Actual attempt5 STOP, not OOM or market failure

Actual frozen systemPython3.10 preflight PASS,9 metadata modules and protected
config validation. Actual674-test suite:673PASS/1ERROR/0skip. The failing
generated pacing fixture constructed Cycle without a cycle ID and used a
generic DB mock, incompatible with the new same-cycle durable wall meter.
This fixture was missing from the138-test pre-freeze selection; this was an
agent verification omission, not a provider/data/server fault.

Container `89616b2529df33a6a109f64247f54d61b3ed741eb9f2da1a2bd02f503c3fc433`
actually exited1/Pid0/noOOM/restart0.69.410560native CPU-seconds,
1,407,417,431native read/decode bytes,303,872KiB peak RSS; these are NOT the
total preparation costs. Both RFQ envelope shapes and ongoing Nitro original
path passed. Original result/log/source/config/system3.10 receipt retained.
Attempt5 is consumed;6 was NOT started. No successor native qualification.

After terminal confirmation, the fixture now uses generated real SQLite
with original last_get_ms and explicit cycle ID. Expanded155stdlib tests
PASS/0skip in2.200seconds. No production relaxation or old result relabel.
The failed pair cannot admit production; no seventh start is authorized by
the explicit total6 quota or the automatic in-scope overnight transitions.

## Explicit successor700 — attempt6 frozen BEFORE start

Owner answer: “Duyệt gói 700 CPU-giây/5 GiB, hai lượt 6→7; giữ mọi giới hạn khác”.
Approved immutable card: OKX_F4_OVERNIGHT_NATIVE_PAIR_RECOVERY_PROPOSAL_20261119.md,
SHA8373aa86ce1c1886641af2743b892da26ba86bb3d02353d4bda58f4cb23415f5.
Distinct700CPU/5GiBread/128MiB ALLoutput/512MiBtemp reservation in SAME ledger;
old1500 and800 remain FULL BLOCKED. Additive authority
4698d77c80d797530a373778ce0430410c9c1b597a6384ae1b4630775953b67a.
Total max7: unstarted6 explicitly2GiB, then7at1GiB SAME ZIP; no retry/eighth.
Original fixed cutoff1795057200,19Nov03:00UTC/10:00Vietnam; no extra GET/market.

Pre-freeze161generated stdlib regression PASS/0skip in1.898s. One initial
freeze CLI argument-validation refusal created no freeze/start; its small
preparation cost stays included, not refunded. Correct positional CLI succeeded.

Frozen attempt6,1CPU/2GiB,332members/680exact ordered tests:

- Source commit `d84d1e3a192925d363002f2599c8665e777349ca`.
- ZIP `a011720f77827cb2de9cc593b7d9a1eac0807b065313278d7de9eea13a04b9e3`.
- Configuration `86eaa9fc42190aa1e37f341424c0553609fdb8c18dc22fb49a6153f3c7c816fe`.
- Ordered test IDs `8039f27a97be5df909f7775ac685218f0dbf0c5e9a43065f2d21caeac72b6e35`.
- Native255CPU/600wall/2GiBread/128MiBtmp,networknone,read-onlyroot/noSwap.
- Actual frozen-ZIP system3.10 metadata preflight MUST PASS before start intent.

Status at this separate configuration commit: FROZEN / NOT_RUN. No new
native PASS or commissioning claimed; manifest and all old proofs unchanged.

### Actual attempt6 PASS / attempt7 frozen BEFORE start

Attempt6 actual680/680PASS,0failure/error/skip;64.082808CPU-s,
1,407,397,331read/decode bytes,304,236KiB peak RSS. Actual container
`e45334f86eb04bf6b36cb96bd74f290d4cfa24e5cf0c0261bb48dee2fbf3fbfe`
exited0/noOOM/restart0. Result
`2a55f5b57269a9a4bfd76caf3d6592da0212bfae192e3abc225fab87831d074b`.
Actual frozen-ZIP system3.10 preflight passed before start. Build slot was
busy initially; normal --wait acquired it without bypass/interruption.

Attempt7,1CPU/1GiB,332members/680tests; source commit
`887e120b7bd21ac44a747757ed9633eaf9047709` (only configuration docs changed).

- Same ZIP `a011720f77827cb2de9cc593b7d9a1eac0807b065313278d7de9eea13a04b9e3`.
- Configuration `7ea2be3416d0418e6383e9d6aa97db8eaa3da79c698759360e6eaa145b030dd3`.
- Same ordered IDs `8039f27a97be5df909f7775ac685218f0dbf0c5e9a43065f2d21caeac72b6e35`.
- Same original700 reservation, native caps and fixed1795057200 cutoff.
- Profile7 is the last approved start; no retry/eighth or new GET/market.

Attempt7 status at configuration commit: FROZEN / NOT_RUN. Native PASS
does not mean production FIT, consumer CAS or updater commissioning.

### Actual attempt7 PASS; lifetime7 offline starts consumed

680/680PASS,0error/failure/skip,61.277300native CPU-s,
1,407,393,921read/decode bytes,304,200KiB peak RSS. Actual container
eb76f3274993f9e70620f191dd4c1ed0599de55689f1e57646d03a73b92b9d6d
exited0/Pid0/noOOM/restart0; result
8ee814dcc1ff481173b95087359edbe47e584897aa8182815d19a4ad66281367.
Same native6 ZIP/full IDs; actual system3.10 preflight PASS. Full original
fourteen-term FIT passed, but canary then stopped BEFORE Docker create/GET
on Decimal-vs-float registration clock deserialization. Manifest unchanged.
Source fixf67713a/185stdlibPASS is NOT native6/7-qualified. No eighth start,
retry or installed updater. See complete actual facts/accounting/next gate:
[pair700 result and canary STOP](OKX_F4_PAIR700_RESULT_AND_CANARY_STOP_20261119.md).
