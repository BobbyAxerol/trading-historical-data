# F4 DATED-DAY source successor — actual execution journal

Owner approved the complete card `OKX_F4_DATED_DAY_SOURCE_COMPLETION_20261126.md`
with “Duyệt F4 DATED-DAY SOURCE COMPLETION đúng card”. The immutable card at
commit `2f9ffd7` retains its original proposal wording; this journal records
the later approval and actual execution, not a rewrite of the approved bytes.

## Current gate: source preparation, not commissioning

26 November 2026, 04:38 UTC: 40 generated/tiny regression tests PASS, zero
skips (dated policy/authority/handoff, legacy context and prefreeze tests).
No new native/container/market start or provider GET yet. Source qualification
must precede activating the new executable binding or the existing market chain.

The previous metadata waiter is actually terminal: failed/exit1/MainPID0,
restart0, end 26Nov00:00:30 UTC, cumulative 0.551372 CPU-seconds. Its error
is `F4SINGLE_CHAIN_INITIAL_HARD_FIT`: the idle parent lowered RLIMIT_CPU HARD
to30, which the unprivileged commissioning child cannot raise to its already
approved enforcement ceiling6000. This is not an expired market request,
provider error, busy slot or OOM. Keep its old intent/error/unit unchanged.

The successor has an explicit context, private root and `f4-stage-10` path;
native124 (2GiB) and125 (1GiB) are the ONLY permitted new native starts. The
financial WORKER token and original ZIP remain unchanged. An append-only join
must name ONE genuinely qualified executable ZIP before any worker admission.
Ordinary daily caps remain unchanged; the additive day witness is scoped to
the exact UTC dates and reverts on expiry or commissioning completion.

PREP cutoff remains fixed at26Nov11:00UTC (18:00Vietnam); whole hard end
29Nov07:05:08UTC (14:05:08Vietnam). All prior FULL costs, UNKNOWN and holds
remain charged. No image build/pull, payload copy/delete, manifest repin,
consumer installation, A1/F5 expansion, push or merge is authorized here.

## Pending gates

Reserve the single approved PREP with both-ledger additive authority; commit
source; freeze exact committed bytes and commit config pins separately; run
both native profiles followed by one finite/ongoing matching pair and one
CREATE/noSTART audit. Then fresh whole/global/day/lifetime/freshness admission
before the original unused renewal/canary/scheduled chain. A failure retains
evidence and stops; this card grants no runtime retries.

## Actual preflight stop — 26Nov04:41UTC, before authority/reservation

Source commit `35b7afb` contains the successor's core authority/context/day/
financial-source hooks, offline qualification routing and handoff fixtures.
72 tiny/generated regressions PASS/0skip in1.675seconds, using the installed
reader Python. This is NOT native qualification or completed commissioning.

The single preparation invocation used the ordinary `primus-build` launcher
and narrowed its OWN scope to1CPU/1GiB/noSwap. It stopped at
`F4DATED_NO_MANIFEST_REPIN`, BEFORE creating the new private root, additive
SQL witnesses or PREP reservation. Preserve a conservative FULL100CPU-second
bootstrap debit inside the approved3600CPU-second PREP, not a refund/reset.
No container start, provider GET, market admission, retry or payload IO ran.
No further execution after this failed gate is claimed or scheduled.

Read-only reconciliation at04:42:52UTC:

- Original financial WORKER and HOST PREP remain PENDING with0GET/0response.
- Shared pending reservations0; no new finite/shared authority table and no
  new PREP row; new private root absent. Old unit/intent/error retained.
- Approved read manifest remains privately retained at
  `f4-utc-cache-prefreeze-20261125-v1/read-manifest.json`, hash
  `f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52`.
- Actual global manifest hash is
  `fa7db6b2793b30458d78245560b00002a1c11f9e8da9ab71cd153cc6dfdab41c`,
  mtime26Nov01:12:32UTC. Both documents contain19datasets. Exact semantic
  diff is ONLY `datasets/binance_daily_matrix/audit_sha256` from
  `600796b5d0d7f20dc1a0bd3715cdaebb7c631253e97dfbef28c5ce869a75222f`
  to `3b0602bbf1a0bdc3bb87aa6e1d44d5c3c300b0e2b3b670840953c0ab81be4b4b`,
  plus global `updated_at`25Nov01:12:37→26Nov01:12:32UTC.
- Every OKX dataset entry is semantically identical. The new audit hash also
  matches `/srv/primus/historical-market-data/state/audits/binance_daily_matrix_phase_e.json`
  (4393bytes). `collectors/data_health_maintenance.py:publish_references`
  updates exactly these fields for the normal `binance_daily` maintenance job.
  This supports a routine maintenance change; it is NOT an OKX data failure.
- Actual available disk: root129651769344bytes (~120.75GiB), data volume
  1082935209984bytes (~1008.56GiB). No deletion, migration or image build.

The approved card explicitly excludes manifest repinning, so unchanged OKX
entries alone do NOT authorize changing the read pin or ignoring this stop.
See the narrowly scoped reconciliation proposal below; NOT activated.

## Read reconciliation approved and independently checked —26Nov2026

The owner subsequently approved the narrow reconciliation card with
“duyệt hết nhé”. Keep the card at`2bf84bf` immutable; this entry records the
approval, not an alteration of its historical proposed wording.

Actual full19-dataset JSON comparison and independent4393-byte audit hash
PASS for the exact f2f41597→fa7db6b2 transition. The6OKX entries are unchanged.
The successor now names financial_manifest and read_manifest separately;
dated terms still bind the ORIGINAL financial manifest/token/ZIP. No original
reservation or manifest has been updated. New witnesses are append-only.

124tiny/generated and prior host contract regressions PASS/0skip in1.849s.
An initial fixture assertion used ValueError instead of the system's Refused;
it was corrected before runtime activation, without changing a gate.
An additional read-only diagnostic copied the348160-byte original finite DB
to an IN-MEMORY SQLite clone: full additive-authority/reserve/pending admission
PASS with exactly3clone holds. Original reservation rows stayed identical;
this is not claimed as actual runtime admission or qualification.

Bootstrap now checks matching container names and includes the existing
physical-file bootstrap contract. Stage10 has distinct container/precreate/
waiter names and origin selection, avoiding historical stage9 collisions.
The financial executable join requires ACTUAL native, matching and CREATE
receipts and leaves every financial reservation row unchanged. No new native,
matching, market or provider start is claimed at this source-preparation point.
The100CPU-second failed-preflight debit remains inside the original3600PREP;
all other bounds and clocks remain unchanged.

## Activated preparation and separately pinned native124 configuration

26Nov04:55UTC: ordinary-launcher begin returned
`DATED_SOURCE_PREP_RESERVED_NO_MARKET`. The additive authority/read witness
is recorded in both ledgers; original financial rows stayed unchanged.

Source freeze124 completed from functional commit
`479fd622dbfd8f3136ee5dad8271ebc180569edf`;539members,1615tests:

- Source ZIP:`98b5d03441f99f4ad57bcbd896cda88b73269c4a8dd9c745e2ce90d282883f10`.
- Config124:`d6e8da35b8288afc3f1bc21767fbf39ae19176e67fd6c63e983227cc69663f48`.
- Exact test-ID inventory:`7a188af06fc969c76062ad1af361a196718291593fc23a495f80f19f733d99f0`.

Native124 is the single2GiB/1CPU/offline/noSwap qualification; native125
may run only after124actuallyPASS and must reuse the identicalZIP/test IDs.
This separately committed configuration pin is NOT a native PASS claim.

## Actual native124 STOP —26Nov05:00:27UTC; no retry

Container`9149919332e90c8da0553b59ba5f28629a573dcf218561827e9f68e54f313510`
started04:58:09UTC and exited1 at05:00:26.998UTC:1615tests run,
1614PASS/1FAIL/0ERROR/0SKIP. OOMKilled=false, restart0. The host metadata
unit is terminal failed/MainPID0/restart0; no worker remains to interrupt.

The inherited`tests.test_okx_f4commission.CommissioningTests.test_new_stage9_not_stage8_retry`
iterated all commissioning contexts but hard-coded stage9 for all of them.
The approved dated context correctly uses stage10. This is our fixture
omission, not insufficient host CPU/RAM, a provider failure or a data defect.
Do NOT change production back to stage9 or waive the failing test.

Actual container CPU133.840357s, wall135.680972s, read/decode1533566578bytes,
peakRSS314372KiB (~307MiB). Cgroup peak is unavailable, not invented. The
FULL posted315CPU-s/2GiB-read/136MiB-output/660s-wall remains retained;
actual lower consumption is NOT a refund. Earlier100CPU bootstrap debit
and60CPU freeze debit also remain. Native125 was NOT started.

Immutable evidence under
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1/f4-dated-day-source-20261126-v1`:

- `STOP.json` SHA`b4e7486f8a9b4b111b5f8ffd7bccdedfd868a5d7bc8b6e2b9ee3473f9f520b3a`.
- `native-124-2g/result.json` SHA`b8635ce80274e3fcece3a4ae1fb138c71444892f8c286e026932867e733eb7d4`.
- Keep source ZIP/config,1615-ID inventory, output, launch/inspect/result,
  action intents and full posted charges; no overwrite or in-place patch.

Read-only recheck: ALL original financial reservation rows hash-identical
to activation; exactly the same3pending holds, each0GET/0response. Shared
pending0, stage10 absent, native125 absent, read manifest still`fa7db6b2…`.
No finite/ongoing matching, CREATE, renewal, canary, scheduled/publication
or updater start followed the failure. No payload was copied/deleted.
Current packet root allocated2572288bytes (~2.45MiB), not market-data growth.
Available disk at the check: root129643307008B (~120.74GiB), volume
1082932604928B (~1008.56GiB). No cleanup or image build/pull was performed.

## Correction prepared only; frozen failed source unchanged

The fixture now asserts stage10 ONLY for the dated context, retains exact
stage9 expectations for EVERY historical context, and checks stage path,
pattern and last live/allocation stage. Test ID is retained.49affected
generated regressions PASS/0skip in0.747s.

A separately prepared HOST-only renewal adapter preserves the original
HOST PREP token and original financial WORKER/ZIP while naming the new
executable/read snapshot separately. It reuses the existing dual-debit wire
meter, authenticates journal prefixes/native bytes, rejects a STOP root,
consumed renewal, dirty config and expired clock before network admission.
57combined tiny/generated tests PASS/0skip in0.848s, including8new adapter
fixtures. This does NOT qualify the adapter for real market execution;
controller/config integration, full matching and all real gates remain.

These are source preparation only. No new frozen ZIP, runtime authority,
container, GET or financial join has been created after STOP. The original
card prohibits runtime retries; see the separate
`OKX_F4_DATED_QUALIFICATION_RECOVERY_20261126.md` proposal. It is NOT active
until specifically approved. F4 is NOT complete and updater is NOT on.
## Actual native126 PASS; separately pinned127 —26Nov06:20UTC

Actual126 completed1641tests/0fail/0error/0skip, container exit0/noOOM/restart0,
host unit inactive/MainPID0. Measured119.448038CPU-s, RSS312156KiB. Preserve
FULL315CPU/2GiB-read/136MiB-output posted upper, never refund lower actuals.
No provider GET/market/CAS/updater yet. Freeze127 PASS and identical ZIP/IDs:

- Config127:`9266003665b73611f7e805ab969ec89960e1d82371db3374a21563153bc74b2b`.
- Source ZIP:`59e000dea564caea0db227a97f86c0a2ba491e9085f4bf5a1f202f59a6b39a60`.
- Exact IDs:`90001991bc0e229775721015b59bbba82f387a1a63c487080726ab5a1455866a`.

127 is the SINGLE1GiB offline profile; its actual result is NOT_RUN at this
pin commit. Both profiles must PASS before real-density matching/CREATE.

## Actual corrected bootstrap/freeze PASS —26Nov06:14UTC

The ONE additional begin under routing approval returned
`CORRECTION_WITNESS_NO_NEW_HOLDS_OR_GET`, normal Bobby launcher, source
`e4fc8d16487977411b9a7e30e72a124a7abb317b`. Both correction witnesses were
appended, original financial rows unchanged, no new hold/GET/stage10.
Failed124 and failed first recovery-bootstrap receipts/costs remain retained.

Freeze126 actual PASS; source547members/1641test IDs (all original1615retained):

- ZIP:`59e000dea564caea0db227a97f86c0a2ba491e9085f4bf5a1f202f59a6b39a60`.
- Config126:`1c8627a66da3955ff83c314d62b1cc5458f5eb7457ec3e53e024924d07d20758`.
- Exact IDs:`90001991bc0e229775721015b59bbba82f387a1a63c487080726ab5a1455866a`.

This is the separately committed source/config pin, NOT native PASS or
commissioning.126/127 remain one each,127 only after actual126PASS and SAME
ZIP/IDs. Preserve fixed clocks/all posted costs; no new market work yet.

## Bootstrap routing explicitly approved —26Nov2026

Owner approved `Duyệt F4 DATED BOOTSTRAP ROUTING đúng card`, committed card
`9f6a24d`, SHA`cd28e18ee9b749b82fa8b8d01217a9c6b3e69b6776435742081008470c7d007d`.
Source routes ONLY unregistered recovery to its exact authenticated existing
DATED parent; a present/new invalid witness cannot fall back. Other context
selection, policy digest, clocks, financial rows and limits stay unchanged.
The not-yet-installed correction body additionally binds this approval and
retains failed bootstrap100CPU/128MiB-read/16MiB-output. Whole posted upper
3565CPU/55.5GiB-read/1536MiB-output, within original3600CPU/64GiB/2GiB.

103generated/stdlib fixtures PASS/zero skips. READ-ONLY original budget DBs
356352+442368bytes were copied only into memory; old pending→install new
correction in memory→new pending/deadline and same shared witness PASS.
Original DB writes/witness installs/provider requests all0; full original
rows SHA still6fb2225bcf5ef9547a671d1e58b7ed966cdae89fdc097cf65a3b865d45ba961a.
First diagnostic incorrectly applied a full finite-ancestry validator to the
shared subset and refused on its deliberately absent older finite table;
corrected harness uses production's shared-record comparison. Both diagnostic
costs remain within source PREP; neither was a runtime bootstrap/native start.
The one additional actual begin and native126/127 remain NOT_RUN here.

## DATED qualification recovery bootstrap STOP —26Nov06:06:54UTC

Actual source commit `6b5c20b` retains every1615old test ID; prospective closure
547members/1637IDs and81tiny/generated tests PASS/0skip. Via the NORMAL Bobby
`primus-build --wait` slot, exactly one approved recovery `begin` was attempted.
It exited1 at `f4dated_recovery_control.begin`, line47, BEFORE root creation,
authority/witness installation, native/matching/CREATE, provider GET or market.
Reason: `F_FIXED_DEADLINE` in `f_finish_budget._meta`.

Read-only diagnosis at26Nov06:07:45UTC proves selected recovery has no new
witness yet, so `effective_deadline` falls back to the older commissioning
authority epoch1795417200. The EXACT authenticated existing DATED parent
instead returns1795935908, equal to the approved hard end. This is a source
bootstrap routing defect, NOT expiry of the owner's current card or an OOM.

Both correction witnesses absent; new qualification root and stage10 absent;
three original financial holds remain PENDING with0GET/0response. All older
financial rows match the original activation snapshot. Full current rows SHA:
`6fb2225bcf5ef9547a671d1e58b7ed966cdae89fdc097cf65a3b865d45ba961a`.
Native124 remains FAILED, old STOP SHA
`b4e7486f8a9b4b111b5f8ffd7bccdedfd868a5d7bc8b6e2b9ee3473f9f520b3a`;
125barred;126/127 both NOT_RUN. No manifest/environment/service/data change.

The card says ANY new failed gate stops/no retry. Therefore no second begin,
native, source freeze, renewal or market launch is authorized by this run.
Auto-review also refused the proposed source correction AFTER this failure;
that patch and its new fixtures were NOT applied. Existing81fixture result
does not certify the missing bootstrap route. No bypass/workaround was used.
Retain a FULL100CPU-s/128MiB-read/16MiB-output bootstrap upper, not zero cost
because no container started. A proposed narrow successor must preserve that
cost, the original holds/caps/clocks and all failed receipts. See
`OKX_F4_DATED_BOOTSTRAP_ROUTING_PROPOSAL_20261126.md`. F4 remains INCOMPLETE;
no new updater has been enabled by this correction.

## Approved qualification correction — source preparation 26Nov2026

Owner explicitly approved `Duyệt F4 DATED QUALIFICATION RECOVERY đúng card`,
immutable card `0661263` / SHA
`d7d927fd9f7480238c3e572541182a11e70230e1741c7ec49b8bd72969f6c54c`.
Correction has its own context/root and native126/127, with append-only
witnesses and the SAME original three financial holds. Native124 remains
FAILED and125 unused/barred. Original clocks, limits and all costs stay.
HOST plumbing reuses original pricing/calendar/live-window, dual-meter renewal,
canary/scheduled/user/CAS/operations code; no provider or reader algorithm edit.
81 generated/stdlib fixtures PASS/zero skips, including final HOST contracts;
static closure547modules/1637test IDs retains every original1615ID unchanged.
this is NOT native qualification, market work or commissioning. New native,
matching and CREATE remain NOT_RUN at this source-preparation point.

## Actual native126 and127 PASS; renewal config separately reviewed

26Nov06:25UTC: both actual containers are terminal exit0/PID0, OOMKilled=false,
restart0; both metadata units inactive/MainPID0. Each ran1641tests, with
zero failures/errors/skips, from the SAME547-member source ZIP
`59e000dea564caea0db227a97f86c0a2ba491e9085f4bf5a1f202f59a6b39a60`.
Native126 used119.448038CPU-s/312156KiB peakRSS; native127 used107.211299CPU-s/
314792KiB peakRSS. Full posted315CPU-s per action remains charged, no refund.
Native127 container1923f5f03b1b finished26Nov06:23:28.377UTC. This is actual
offline qualification, NOT commissioning. Old failed124/125bar remain intact.

One finite matching action has now entered the normal Bobby build slot;
no matching result is claimed yet. Ongoing and CREATE remain gated behind it.
No provider GET, market admission, publication or updater start has run.

Separately reviewed HOST renewal config
`configs/okx_f4_dated_host_renewal_20261126.json` is10291bytes, SHA
`786632ad2dc7df4d808c7978ca7a8ecdd98b2384101a5ebfc245089ca46f1004`.
Its full JSON equals the frozen adapter's generated candidate: exactly20GET,
same original financial PREP/WORKER tokens and financial ZIP, new qualified
executable ZIP and already-approved read snapshot. Candidate generation and
comparison sent0GET. Committing this pin is NOT renewal execution or a FIT
waiver; matching/CREATE and full fresh pipeline admission must PASS first.

## Actual finite matching STOP —26Nov06:32:41UTC; no retry

Native126/127 PASS remains valid for its exact frozen source. The ONE finite
matching container `c2ffb906c7f7032e19f76a52916425e6db5c059859aa7f532831b02362f9396a`
started06:26:25.930UTC and exited1 at06:32:41.276UTC. Actual terminal
Pid0/OOMKilled=false/restart0. No ongoing, CREATE, renewal or market followed.

The independent SHA stage completed9752physical files,1412234859referenced
bytes, with full hashes checked. The subsequent cumulative `worker_old`
phase stopped at240.060532CPU-s against its unchanged240CPU-s limit;
phase reads3125774933bytes were below6442450944. Primary retained location:
`f_finish_f4_liquidity_union.union_locators`, event-copy guard, then
`f4_production18_phase.SourcePhase.check` line80. Cleanup retained the same
failed-phase condition; it must not replace the primary CPU-stop diagnosis.

Whole worker actual331.112573CPU-s/373.960725wall/8535155666read-decode bytes,
peakRSS186032KiB. This is not OOM, a provider response failure or an observed
canonical data defect. Guard diagnostics recorded105177quick checks:
quick173.095343CPU-s INCLUDING ledger_meta110.134393CPU-s. These nested
numbers must NOT be added. They identify a substantial measured hot path;
the exact corrective optimization still needs source review/qualification.
Do not raise the240phase cap, skip mutable ACK/stop/budget checks, cache a
failed PASS, or claim reduced overhead without a new matching measurement.

The outer action correctly retained STOP and the FULL630CPU-s/16GiB-read/
376MiB-output/900s-wall posted upper, no refund for the lower actual use.
Both action and inner terminal evidence are preserved, including their
different conservative output-accounting envelopes. Immutable hashes:

- `STOP.json`: `91ae7db16e8033b923c58b3059b395c9cddc1e6fc82b5076eb7e6486aa2e0b20`.
- `full-density-clock-corrected/finite/result.json`:
  `a1cce4e67dc5af6e428dc9e0096cf049c530241cf2032c1b2901b00b6a551cb3`.
- `full-density-clock-corrected/finite/terminal.json`:
  `d02c6b85b0dba6b59d863fce93dc95fb7811a3aa78765d1a3f1e619cbd065e38`.

Read-only post-stop reconciliation: SAME three original financial holds are
PENDING/0GET/0response; shared pending0 and historical OVERRUN_STOP retained,
not relabeled or reset. Stage10, ongoing intent and commission intent absent.
Manifest remains exactly`fa7db6b2…`; old failed124 STOP remains`b4e7486f…`.
No source patch, new test/container/matching retry, GET, publication, updater,
payload cleanup or environment change follows this new failed gate. The
current approved card requires STOP; any corrective runtime needs a new
explicitly bounded grant with every full old cost retained.

Actual available space after stop: vda1122342768640bytes (~113.94GiB), data
volume1082788483072bytes (~1008.43GiB). No disk reclamation is authorized by
this card; retained evidence/scratch is not disposable download duplication.
F4 is still INCOMPLETE and no new updater has been commissioned by this run.

## Owner-approved guard source repair —26Nov2026; no new runtime

Following owner “Duyệt, bạn làm tiếp nhé”, prepared exact-byte witness fence
for the failed ledger hot path. Every call reads all11original body/hash rows
in ONE bounded SQLite statement and refuses any changed bytes/row count;
only repeated JSON/hash work on unchanged authenticated bytes is avoided.
Full original validator still runs initially/every15s with before/after
snapshots. Live STOP/clock/lease/ACK/resources and240s phase cap unchanged.
The old failed source/ZIP/STOPs and both126/127PASS receipts stay exact.

154generated/stdlib regressions PASS/0skip in7.587seconds. Includes12new
tests: raw/rehash mutation, missing/duplicate/drop, oversize/BLOB/NULL,
mutation during full validation, failed validation, clock rewind/nonfinite,
TTL, four-connection isolation and mutable meta STOP/clock/policy. An earlier
selection used nonexistent `tests.test_f_finish_budget`:80real tests PASS
plus one import error; corrected name `tests.test_okx_finish_f_budget` yields
the full result above. Both source-prep attempts stay charged, not a native
qualification failure or an excuse to skip a test.

READ-ONLY original finite metadata368640bytes copied ONLY into memory;
1000identical `_meta` calls per implementation: old0.969425931CPU-s,
candidate0.170467783CPU-s. Median200-call ratio5.8604514866x. Initial cProfile
500calls recorded5500JSON raw decodes,5500witness hash calls and7000SQLite
execute calls, explaining the old measured ledger cost. No original write,
GET, payload DB access, native/container start, source freeze or publication.
This is a bounded hot-path measurement, NOT proof full density now fits.

The old3600CPU PREP and one-use matching cannot be silently reused/reset for
another full source/native/matching chain. The whole numerical successor,
retaining every full old charge, is PROPOSED separately in
`OKX_F4_WITNESS_FASTPATH_COMPLETION_PROPOSAL_20261126.md`. Nothing in this
source commit activates its proposed5000CPU/read/output/clock amendments.

Final helper adds explicit SQL ORDER BY ordinal, avoiding reliance on compound
query row order. Helper SHA
`49863722138270afdcd0cc0e7fb0ca3af66a83c786ca11ab1e1d8daff0f3fdfd`.
Final154fixtures PASS/0skip in6.447s. Repeated SAME1000-call measurement on
this exact helper: old0.820354502CPU-s/new0.203680939CPU-s; median200-call
ratio4.3993723811x. Keep the earlier5.86x prototype evidence as historical,
not the final-code timing. No full-density speedup is claimed.

Static closure549members/1653test IDs retains every1641old ID plus12new.
The first ad-hoc inventory harness treated class selectors as module paths
and refused before any freeze; corrected harness uses production's longest
existing module-prefix resolution. Both preparation costs remain included.
Old ZIP still exactly59e000dea564caea0db227a97f86c0a2ba491e9085f4bf5a1f202f59a6b39a60.
No new native/container or financial/runtime activation occurred.
# WITNESS-FASTPATH approval and preparation — 26Nov2026

Bobby explicitly approved the entire immutable card `79eb1e0` with
“Duyệt F4 WITNESS-FASTPATH COMPLETE đúng card”. Card SHA
`fd53d2fc23af5e0adbf609cbdb52aae899c69516c7b7574b36a696dfa1c59ec2`.
Actual approval processing began07:35:45UTC; source PREP is bounded to1800s,
with the full new5000CPU/64GiB/4GiB allowance and all old costs retained.
The old failed630CPU matching debit and old3600CPU PREP are not refunded.
The card's PREP ends16:00UTC; hard end29Nov07:05:08UTC is unchanged.

New additive authority/controller source is being qualified. A read-only
copy of the original metadata ledger into RAM successfully authenticated
all predecessor witnesses and added exactly ONE new offline PREP in RAM:
112old rows unchanged, four exact pending holds, zero original writes/GET.
This is not runtime activation, native PASS, matching PASS or publication.
The normal source regression launcher initially returned75 (busy slot;
no command started); its bounded `--wait` successor remains pending. No
heavy test bypass or interruption of another project's holder is permitted.

07:58UTC: normal-slot successor actually completed181source regressions,
all PASS/0skip in5.102s, with post-launcher1CPU/2GiB/noSwap/128PID profile.
Initial wait is conservatively charged736seconds (07:45:45–07:58:01,
including the small actual fixture runtime); at most1064seconds ordinary
slot wait remain, not a renewed1800s allowance. Source/runtime preparation
and idle slot wait are separate components inside the same9000s fixed-end
qualification upper; idle wait is not a launch-relative PREP clock reset.

Read-only original headroom check PASS for finite/F4/whole ceilings plus
the new PREP. Original112rows and the approved read pinfa7db6b2… are exact;
new context/stage10/native128/native129 remain unused. AST-only closure
retains all1641old execution IDs. These source/metadata proofs are not new
native, full-density, FIT or commissioning acceptance.

08:11UTC: actual activation PASS, authority
`7fa8196676aab7cef0771ff4d303441c8a04fe21d2afa959c460513060891749`;
same exact witness in both original ledgers. All112old reservation rows
remain unchanged; ONE new offline PREP makes four pending holds. No new
financial WORKER, provider request, manifest write or container start.

08:15UTC: action freeze_a PASS, committed source
`cdcaa3e6a8b935aab23941157001d80d5971d0cc`; native128config
`0cdbb9063cbfe7bf1a56b8ee9c0e86fcef15f24da3e5aa3f2755195f6af20ca6`;
source ZIP
`9a241c4adcbab3d03f5549ffc4089b120261d1df5b6f9b2b3c27763d65a35c3f`;
552members/1665test IDs; IDs SHA
`e92a8c118521e846157779cb37a796ac03cbd4a43060903ca26f4b003d694814`.
Every1641previous ID is retained. This is a separately committed config
pin, NOT an actual native PASS. Source/config bytes must remain exact.

08:23UTC closeout: the ONE idle memory unit
`primus-hmd-f4-fastpath-memory128-20261126.service` actually timed out after
80.056seconds before three qualifying samples, CPU0.367355s/TERM15/MainPID0/
restart0. There is no native start intent or memory PASS receipt, no matching
intent/stage10/provider request. All four exact holds remain pending/0GET,
with full old/new financial costs retained and no settlement/refund.
Runtime `resource-admission-retained.json` records STOP_RETAINED resource
admission (not a failed native/data audit). No automatic worker retry exists.

Conservative cumulative normal-slot+memory wait1792/1800seconds, remaining8.
Fixed PREP and whole hard end remain unchanged. Original native128/129,
matching/CREATE/renewal/market rights are still unused, not consumed again.
HOST config exact candidate PASS/0GET at commit44839f3, SHA
`11b12f499091cac351aef5839c1695f89fa0197ae4fdee263d7ec8a02ca1e304`.
Only further resource-wait time and one metadata-admission attempt require
supplementary approval; proposal `OKX_F4_RESOURCE_WAIT_SUPPLEMENT_PROPOSAL_20261126.md`
is NOT activated. B0 remains pass_with_accepted_waivers; this F4 native gate
is blocked by shared-slot/memory availability, not certified complete.
