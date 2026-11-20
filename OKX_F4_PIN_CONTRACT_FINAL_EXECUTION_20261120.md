# F4 PIN-CONTRACT FINAL — actual execution

**Latest status, 20 November 2026 21:18 VN: STOP_SOURCE_EMPTY_RETAINED;
F4 NOT COMPLETE.** Native qualification and complete FIT passed, but the
actual stage7 canary exited1 on unresolved BNB native metrics. Both financial
ledgers are closed with zero pending reservations; canonical manifest and
consumer environments are unchanged. The earlier running/queue observations
below are historical, not current state. See the final closeout section.

Owner explicitly approved `Duyệt F4 PIN-CONTRACT FINAL đúng card`.
Immutable card: commitac8de2355aa47b6eef705732a63eb8662de65979;
SHAf5e1c2327cb1ee5e61a5ea752f6264a89728bb7c47883dddb9dba7456a9759fc.
PREP hard end20Nov2026 07:44:34UTC /14:44:34VN, no reset. Pipeline hard
end22Nov03UTC /10VN; whole-F deadline and all preceding costs retained.

## Source repair and initial checks

Commit94271e4 repairs the exact five/six-pin arithmetic contract and adds
FULL six-pin same-source matching authentication at both control prepare and
runtime re-FIT. No arbitrary extras, matching-pin removal, old-PASS relabel,
scope/margin/phase change or market retry. Original bridge IO is extracted
unchanged into a helper so the actual full builder branch can be tested.

New11 regressions plus25 existing focused regressions: **36PASS**, zero
skip/failure/error,1.858s. Tests include real builder→six-pin FIT→strict JSON
persisted roundtrip→recompute, legacy five-pin builder, bad/missing pins,
host downgrade/source/matching mutation refusals, and runtime reauthentication
BEFORE arithmetic. They are generated/source tests, not actual commissioning.

Append-only authority/source handles approved PREP3500CPU/64GiBread/2GiBout,
whole CPU320000/read6742024912896B, finite read2497GiB, inclusive
74300CPU/1216GiB/52GiBout; keeps both FAILED old PREPs5100CPU/96GiBread/3GiBout.
Same stage7 token, native50/51 and optional correction52/53 only. Ordinary
source/config freezes, new matching receipts and full FIT remain required.

## Admission queue — no qualification start yet

First ordinary `primus-build` activation attempt returned75: **no job
started**. A normal `--wait` invocation is queued; it refuses activation if
fewer than2340s remain to fixed PREP end, rather than starting too late to
qualify. No launcher bypass or exception requested/used.

Read-only inspection at~07:00UTC: slot holder PID975621, Python in
`/home/bobby/portal-ai-native-integration`, elapsed~2min,0CPU-s at that
observation. Own waiting launcher PID986223. No other session stopped,
arguments/secrets/application data read, or other-project mutation.

At this checkpoint: authority/PREP not yet activated, no native/matching/
CREATE/stage7 start, provider request, CAS, timer or environment change by
this packet. The card is approved, but actual F4 remains incomplete.

## Persisted-input replay and external-slot block

The retained actual old-source `whole-cost-observation-pair700.json`
(SHAb6287133aa6ef75809e35d53f8f36ac769c19d565168d884926ed66112748519)
now replays through the repaired pure FIT and strict-JSON recomputation with
**six pins/all14 terms**, no exceeded fields: `ARITHMETIC_FIT_NOT_ADMISSION`.
Its source pin remains **OLD**59c6593e…; it is not current-source native/
matching qualification, full pipeline/calendar FIT, permission or admission.
This was a tiny read-only arithmetic diagnostic, not a build-slot bypass.

At07:11UTC the external slot holder PID975621 still exists,~12min elapsed,
0CPU-s observed. Own first waiting launcher986223 was cancelled after its
startup cutoff; replacement1040727 used a35min pre-start guard without any
deadline/quota extension. It too remained WAITING, then was cancelled after
that cutoff. Both own sessions terminated143, no activation or child start.
Holder975621 and every other-project process remained untouched. No idle
F4 waiter is left to acquire the slot and start work late.

Final read-only check07:11:26UTC:

- New control root absent, new authority table absent, new PREP row absent.
- Stage7 row absent; finite pending0; no live F4 Docker worker.
- Finite charged remains150047961CPU-ms /2457047628076readB /
  118549905408outputB /2historicalGET /54147historicalresponseB.
- Canonical unchanged exactbed43ab1eec7f7297093e529ba833823f86946a0f702cdb7141f745b382add5e.
- New-packet native/matching/CREATE/GET/CAS/updater starts0. Source/test/
  planning work is retained, not claimed to have zero CPU cost; no financial
  PREP activation/debit or resource admission is fabricated by this report.

**BLOCKED_EXTERNAL_BUILD_SLOT_NO_ACTIVATION; F4 NOT COMPLETE.** Source is
committed and36 focused regressions PASS. Full qualification/market work
requires the external holder to release the ordinary slot AND fresh clock/
resource/accounting checks inside the approved fixed window. No approval
reset, automatic late execution, new quota request or success claim here.

## Owner-approved clock-only continuation — 20 November, evening VN

The earlier BLOCKED/no-activation checkpoint above is historical. At
20:48 VN the ordinary slot was observed free, but PREP had expired. Bobby
explicitly approved only extending PREP to **21 November 00:30 VN /
20 November 17:30 UTC**, replying “Duyệt, làm luôn đì”. Immutable amendment
commit `7a9f5a1a7421a53bf8157f724b7472b08233f221`, SHA
`fdc3ab323a22138c598ca979ef30ebde6f0041a8bcd25e30fe62f9cbe8467a97`.
All caps, starts, old costs and pipeline deadline remain unchanged.

Source `af77ffa` authenticates both committed documents, records both hashes
and the previous/new fixed clocks in the one authority record. No old record
was rewritten and no second PREP was created. All36 focused tests PASS again.
Actual normal-slot activation returned
`PIN_PREP_ACTIVATED_OLD_FULL_DEBITS_RETAINED`; no provider request/stage7 start.

Native50/2GiB and native51/1GiB each actually PASS **1,011 executions**, zero
failures/errors/skips, clean exit0/noOOM/restart0. Both use ZIP
`19eb883fc55da85fee393351af213f0f949ee7567cdc4242ee19e0e3ab143f16`,
416 members, execution-ID SHA
`3d232ddd9ee7fd724a94a4993750492143d33c8de8756a1ca96051c148963347`.
All original1,000 execution IDs retained; configs separately frozen/committed.
Actual CPU71.643708/76.776027s, peak RSS311,024/313,164KiB. No old48/49 PASS
was relabelled. Exact configuration/container hashes are in the native card.

The new-source finite matching measurement is now running through the normal
slot and existing image, offline1CPU/2GiB; ongoing1GiB follows only on PASS.
This is not canary, publication, updater commissioning or F4 completion.

## Fresh density / CREATE / complete FIT and actual canary launch

Both new-source matching profiles actually PASS, clean exit0/noOOM/restart0,
each with full physical SHA checking of **9,752 files / 1,412,234,859 bytes**.

| Profile | Actual CPU seconds | Wall seconds | Read/decode bytes | Peak RSS KiB | Peak scratch bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Finite 1CPU/2GiB |82.087886|99.316861|5,609,697,260|267,940|271,491,072|
| Ongoing 1CPU/1GiB |118.250737|119.154586|8,121,149,852|266,532|402,145,280|

Finite CID `599a35dda5400d0777d57c30de33a798984a940fc806b7370ba6f097c9dc9773`;
ongoing CID `e1de347b7f5c386482711c44e72edc32ad6bdc07a4c5c0ccc821a7f3da289509`.
Actual CREATE/inspect NO START PASS, CID
`c3c4c693c22d3163be4735f1420fd3b191c02e1e0718df906ea0325c0aa53469`.
Fresh matching-pair pin
`da51549c6cdd948d7fcf61dafa239ebffbb220156989f50e336dfca024c0a2c3`.
Authority pin `7b766a3cf99dcf9f05a65e7f5757198d9eedc7cb3c76b02b0ce11e561d1b97f8`.

`control prepare` actually returned **READY_FOR_ONE_REAL_CANARY** after closed
six-pin/all14-term recomputation, fresh same-source native/density/CREATE,
complete price/modes/calendar/day/finite/F4/whole FIT. Arithmetic/FIT documents
retain their NOT_ADMISSION labels; separate `market-admission.json` reserves
exactly the original stage7 WORKER. New PREP3500 is conservatively settled
PASS once; both preceding FAILED PREPs5100 remain charged/FAILED unchanged.
No optional correction52/53 was used.

Inclusive card price15,873.362CPU-s /317,382,663,684readB /12,316,573,696outB,
including all8,600PREP CPU-s (old+new), not extra spend. Remaining original
stage7 reservation7,273.362CPU-s /145,583,971,844readB /6,947,864,576outB /
3,110GET /1,162,611,750responseB. Fixed2x margin and original clocks retained.

One frozen controller actually launched as
`primus-hmd-okx-f4-full-waiter-20261119.service`, PID3189373 at initial check,
0.25CPU/512MiB/swap0, no idle build slot, Restart=no, original pipeline end.
Actual canary host unit `primus-hmd-okx-f4-full-canary-1-20261119.service`
PID3189728 entered through ordinary `primus-build`, not an exception/bypass.
Actual canary container
`05d6d3deffc897225ac24d090a9544a7d940e0228d19b8e79bb686b0fe390cb8`
was observed **running/noOOM/restart0**, with genuine kernel/registration/
worker-progress receipts. Initial bounded progress29.52983CPU-s /
1,873,615,127readB; not terminal and not acceptance/publication.

Physical new control root679,882,752allocatedB (~648.4MiB) at the post-FIT
measurement; physical volume available1,083,367,186,432B (~1.083TB). This is
not total dataset size or future growth. Current matching scratch/evidence is
retained for live qualification/closeout; no raw, payload, image or older
evidence deleted. No environment, other project, push/merge or image change.

**Current disposition: QUALIFICATION_AND_COMPLETE_FIT_PASS;
ACTUAL_STAGE7_CANARY_RUNNING; F4_NOT_YET_COMPLETE.** Controller automatically
handles gated canary -> genuine scheduled successor -> user/root/alert/CAS ->
installation -> actual three-mode scheduled observation -> steady-cap
restoration/closeout. Any failure stops with evidence, no market retry.
The original archive calendar remains03:00UTC/10:00VN; a descriptor/active
unit/fixture is never substituted for a genuine scheduled-cycle result.

## Actual source failure and conservative closeout — 20 November 21:18 VN

The actual canary stopped **exit1/noOOM/restart0**. Its container identity is
unchanged `05d6d3deffc897225ac24d090a9544a7d940e0228d19b8e79bb686b0fe390cb8`.
Both waiter and canary host units are failed/MainPID0/NRestarts0. The waiter
retains `STOP_RETAINED_NO_RETRY`; the production failure retains
`F4_SUPERVISOR_NONZERO_ACTUAL_EXIT_RETAIN_NO_RETRY`. No further market start.

Exactly **9 real public GETs /137,521 response bytes** were authenticated
against all nine original fsynced request/response/receipt SHA joins:

- Five native OHLCV pages for BTC/ETH/SOL/BNB/DOGE perpetual, 300 rows each:
  **1,500 fetched native rows**, private and not consumer accepted/published.
- Four BNB-USDT-SWAP metrics requests: open interest, account long/short,
  top-trader account ratio and top-trader position ratio. All four returned
  HTTP200, code0, `data=[]`, 31 bytes each. Requested 5m window was
  13 November 2026 08:35–16:55 UTC (15:35–23:55 VN), exclusive upper end.

The native journal correctly retains `SOURCE_EMPTY_UNRESOLVED`, not EOF,
zero-valued metrics, a complete gap-free interval or an accepted frontier.
The subsequent full source audit refuses this incomplete window at
`F4_AUDIT_ONE_COMPLETED_WINDOW_AND_BOUNDED_CURRENT`, stopping the transaction.
The bounded planner resumes at the old certified frontier with overlap; it
does not jump a historical gap. This source/coverage problem is not an OOM,
resource refusal or a passing commissioning result.

Official [OKX Trading Statistics documentation](https://www.okx.com/docs-v5/en/#trading-statistics-rest-api-get-contract-open-interest-history)
describes the latest1,440 entries for these contract statistics endpoints.
At5m that represents five days of dense samples; the requested window was
about seven days old. A rolling-history limit is a plausible explanation,
**not proven solely by this empty response**: the same documentation also
mentions historical availability dates and pagination. No additional latest/
older probe was made, and permanent BNB unavailability is not inferred.

Closeout source commit `aee54b4` has six generated terminal-proof refusal
tests, all PASS, and ran once through the ordinary Bobby `primus-build`
slot. It checked exact source/cycle/container/unit/manifest identities before
settling the original shared work and finite stage7 reservations. All prior
failed PREPs and other costs remain unchanged. The finite stage7 row is now
FAILED with fault `SOURCE_EMPTY_BNB_NATIVE_METRICS_RETAINED`; both ledgers
have **zero pending reservations**. No token, clock, stop or quota was reset.

Closeout receipt SHA-256:
`911036735cc75c5d2e31e6e7199914f40785119a00a218aba6957d64245c2003`.
It is retained at `f4-pin-contract-final-20261120-v1/failed-canary-closeout.json`
under the existing physical F control root. Full reserved non-network costs
were conservatively charged, **not labelled actual measured CPU/read/disk**;
network charges retain the real9GET/137,521B. Finite cumulative charged CPU
160,821.323s/read2,671,351,076,656B/output127,645,253,632B includes previous
work and conservative debits, not the observed cost of this canary alone.

Read-only post-closeout physical disk measurement: PIN control679,911,424B;
stage7 control143,921,152B allocated. Volume `/dev/sda` available
1,083,223,056,384B; system `/dev/vda1` available164,188,356,608B at that
observation. All raw/partial/candidate/checkpoint/qualification/failure
evidence is retained; no payload/image deletion or duplicate canonical copy.

Canonical manifest remains exact
`bed43ab1eec7f7297093e529ba833823f86946a0f702cdb7141f745b382add5e`.
No CAS, scheduled successor, three-environment publication, root install,
updater timer or real three-mode scheduled acceptance occurred. Existing
consumer endpoints/environments are untouched. No image build/pull,
other-project change, push or merge occurred.

**Current disposition: STOP_SOURCE_EMPTY_RETAINED_NO_MARKET_RETRY;
QUALIFICATION_AND_FIT_PASS; ACTUAL_CANARY_FAILED; F4_NOT_COMPLETE.**
The pre-market correction52/53 is not a post-market retry allowance. Any
recovery must first resolve the stale-source/gap policy without filling or
silently certifying missing metrics, and needs separately bounded execution
authority; it cannot reuse this consumed stage7 start or relabel receipts.
