# VN daily — scoped recovery, 21 November 2026

Owner approval: “bạn làm tiếp nhé, duyệt”, following the specific request to
repair VN daily before a fresh matching admission. This does not reopen the
failed SQLITE-VERIFIED MATCHING admission or change its clock/costs/pins.

## Observed defect

The FPT-only staged `vn-daily` container runs vnstock 4.0.5 /vnai 2.5.6.
On 21 November at 09:34 UTC its VCI call failed JSON decoding on all five
provider attempts. The collector nevertheless set `last_run_date` to today.
It then slept until the following day. The shared heartbeat helper correctly
preserved the error; the global monitor correctly blocked. Not an OOM.

A single read-only POST using the same VCI endpoint/source/payload family
subsequently returned HTTP200/application-json, 644 bytes, one list item:
SHA256 `52cd5226708ed29d766f768f18a2f26df45db7e7734dafb5691b246e20f95800`.
This proves the endpoint responded during that probe, not permanent stability.
No provider switch, adjusted-price substitution or vnstock upgrade is needed.

## Narrow fix and execution

- Persist an attempted cycle before provider IO, including same-day counters.
- Retry failed cycles after 5 then 15 minutes, at most three daily cycles;
  retain the old failed cycle as attempt1 during the legacy migration.
- Only complete success marks the day complete. Empty/unusable source data
  fails before append. A later symbol success cannot hide an earlier error.
- Preserve error heartbeat until genuine successful source/write work.
- Same symbol FPT, schedule16:30, `--skip-derived`, container/image/entrypoint,
  0.5CPU/512MiB, storage path, schema, dedupe and partition locks.
- Freeze only the small delta against exact deployed source hash
  `ff26ad3aa30720498c97876e21f5614ba0af92cf3d5ea091eba75a4e5bd1fe08`.
  Add one helper; do not deploy the unrelated newer collector/dependencies.
- Test candidate offline in the existing container with network denied;
  retain original source/schedule/heartbeat and test/deployment evidence under
  `releases/vn-daily-retry/20261121-v1`. Stop/start only that idle container
  after PASS; verify actual source hashes, identity, genuine heartbeat and monitor.
- Host preparation uses ordinary `primus-build` and its own1CPU/1GiB profile.
  Self-imposed repair window: first1795255619 (10:06:59UTC), end1795259219
  (11:06:59UTC); no matching budget or failed start is borrowed/reopened.

No image build/pull, dependency install, monitor/registry/threshold waiver,
manifest publication, user environment, other service/project or raw deletion.
The immutable released manifest remains
`f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad`.
The global monitor will recover only from real successful collector work.

## Verification status

11 tiny stdlib scheduling tests PASS. Installed-candidate integration and
deployment have not run at the time of this source commit; actual results
will be appended. Fixing this prerequisite alone is not F4 commissioning.

## Actual result — recovered, no monitor waiver

Source commit `cf616ab`. Candidate installed-image fixtures: **15/15 PASS**,
0 failure/error/skip, network denied, 2.919339417s wall. Artifact SHA256
`385058ddecf390009d43632dde85436009ef5977237f41c1a0e7d6cfa0dc86d1`;
ZIP `4ae67781f28a35d78a42129afb2ae2abaeb6f1f640ae74f62ea12251a81593a8`.

Only container `8237c5cb52ce909b597f634e33212b117a6f88c3ccec2e520d08c360a7b10fed`
was stopped/started, same image/mounts/entrypoint/command/resources.
Started 10:16:35.538533707 UTC; source hashes checked after deployment.
Actual collector success at **10:16:45 UTC /17:16:45 VN**:
`FPT daily wrote 6 rows latest=2026-11-20T00:00:00`.
These are overlap-upsert rows, not six guaranteed new unique dates.
Schedule retains failed cycle1 and successful cycle2; no attempt reset.
Heartbeat `ok`, `cycle_complete=true`; schedule `cycle_status=ok`.
The genuine monitor observation at10:17UTC had `status=pass`,
`operational_status=pass_with_accepted_waivers`, `blocked_checks=[]`.

One bounded physical Parquet audit PASS in the existing service profile:

| FPT2026 part | Actual |
|---|---|
| Physical file | `storage/vn/equity/1d/symbol=FPT/year=2026/part.parquet` |
| Rows/range |219; 2026-01-05–2026-11-20 |
| Physical bytes |12,235 |
| Duplicate `(symbol,time)` |0 |
| Source |`vnstock_vci` |
|13–20November overlap |6 rows |
| Schema |time/ingested_at timestamp[ns], symbol/source string, OHLC double, volume int64 |
| OHLCV/time/source validation |PASS, no invalid rows |
| SHA256 |`d49a9e4c1bac8155b8eec061632442ceb2f0b052bdce3a57d3378b5e0c43140a` |
| Audit peak RSS |111252KiB |

This is a one-part validation, not a full VN-universe coverage certificate.
Retained repair artifact directory:29,108B at observation, no image build,
new container, dependency install or redundant payload copy. Original source,
failed heartbeat/schedule, patch and test evidence remain recoverable there.

The optional verification helper initially rejected Docker's nanosecond
timestamp on host Python3.10; corrected to compare the numeric retained
pre-stop intent with the post-start heartbeat. This was a reporting error,
not a failed collector, second deployment or extra data request. Its next
metadata-only invocation queued behind the ordinary shared build slot;
no slot bypass or interference with the holder. The observations above are
direct collector/Parquet/heartbeat/monitor evidence, not assumed queue PASS.

Manifest and all OKX/F4 ledgers/caps/failed starts remain unchanged. No native
or matching successor was started. The prior matching admission remains STOP;
it requires a fresh explicit window, not automatic reopening after this fix.

Final housekeeping: interrupted only our optional metadata waiter while it
was still blocked acquiring `primus-build` (exit130/KeyboardInterrupt at
`flock`); it never started the verification command. No slot holder was
stopped or bypassed. No repair job is intentionally left queued.
Final direct check: VN container running/noOOM/restart0, same0.5CPU/512MiB;
monitor updated10:22UTC with no blocked check; original F ledger pending0.

This is a retained writable-layer patch in the same immutable base image:
it survives same-container restart, not `--force-recreate`. The canonical
repository collector/helper contain the fix for the next reviewed release;
do not force-recreate the old image and assume the patch is still present.
Docker stop requested30s. Its old terminal exit code was not retained in a
separate receipt, so this report does not certify an exit0/graceful old stop.
The subsequent real write, complete affected-part audit and current noOOM
state are the observed recovery evidence.

## Later observation — separate maintenance job now blocks globally

At10:22:32UTC, **after** the FPT repair, the distinct existing
`maintenance-vn-daily-live` job completed with `requires_repair`:
339/398 configured symbols checkpointed;59 early symbols had ConnectionError
during the prior VCI outage. Raw integrity audit itself PASS,398 resolved,
no failed symbols; CBB/KDF/DXR have explicit source-no-data evidence.
The five matrices were produced, shape2719×396; this does not make the59
failed source updates successful. Monitor at10:27:01UTC correctly became
blocked again (`expected_heartbeats`, `collector_exit_alert`). FPT remained
healthy/sleeping, its successful cycle2 and all original data unchanged.

The optional corrected helper observed this new block and returned
`WAIT_OR_SOURCE_FAILURE`; no verification-PASS receipt was fabricated.
Read-only inspection found the same scheduler defect in maintenance: a
failed report's `requested_end` suppresses retry even though339 completed
checkpoints would let it resume only the59 failures.

A proposed executable patch was rejected by automatic permission review:
approval covered the FPT service, not restarting a second maintenance
service and initiating59-symbol provider work/writes. The patch did not
apply; no maintenance restart, new provider request or partial script/test
was created. That rejection is not being bypassed. Current global readiness
is BLOCKED, not the earlier transient healthy observation.

## VN-M1 — original proposal (subsequently approved; actual result below)

Requested scope: repair/restart only
`primus-historical-market-data-maintenance-vn-daily-live-1`, same CID/image
`sha256:6c969586f48e36050f83f9f844accb8587fae7cda51e1cd0be42a87fccf51ca8`,
literal gated `python -m collectors.data_health_maintenance --job vn_daily
--mode live`. Preserve1CPU/1536MiB. Keep all339 done checkpoint entries and
retry only the59 failed configured symbols through the existing provider,
partition/manifest locks and shared heavy-maintenance lock. No new universe.

One corrective data cycle, no second automatic current-day recovery.
Proposed new finite envelope:30minutes from first planning after exact VN-M1
approval,600 inclusive CPU-seconds/8GiB read/1GiB output/1GiB scratch;
at most295 provider history attempts (59×existing5 retries), rate-limited
at the configured18/minute,128MiB responses. Source/test/controller included;
fit must be checked before restart, and any cap/failure stops with evidence.
No quota is borrowed from F4 or its failed admission.

Sequence: freeze exact maintenance source/delta and original339-prefix
evidence → ordinary-slot offline fixtures/network denied → one same-container
restart/resume → raw398 integrity/coverage and five-matrix validation → genuine
heartbeat/monitor check and report. Do not edit the user-owned dirty local
`collectors/data_health_maintenance.py` or unrelated locks/compose changes.
Retain old artifacts and failed source reports. Test/correction work before
data start may be fixed within this envelope; no data-cycle retry.

No image build/pull, source fallback/provenance substitution, fake data,
manifest publication/repin, monitor/registry/threshold waiver, another service,
environment/global/permission change, raw deletion, Git push/merge or F4 start.
After this full maintenance recovery PASS, a fresh matching window remains
a separate approval; the V2 matching proposal has not been activated.

Requested exact approval: **Duyệt VN-M1 đúng phạm vi và giới hạn trên**.

### VN-M1 approved execution — 21 November, 19:53 VN

Owner explicitly approved: “Duyệt VN-M1 đúng card.” Only that grant is active;
F4 matching remains inactive. First tool output was truncated, so execution
uses an intentionally earlier conservative clock12:40UTC and fixed hard end
**20:10 Asia/Saigon**, not a refreshed thirty-minute window. The first retained
clock is19:48:20VN. Preparation and offline tests are inside this window.

Freeze original source SHA `bac3e0c0558c48d378d5a193f29ff125f44eec8147e844b59ae15d811f208818`;
never replace it with the user-owned dirty repository maintenance file.
Candidate is an exact delta plus a standalone one-use grant guard. Preserve
all339 done entries; only59 failed symbols can reach the provider. One claim
before IO prevents another corrective cycle after failure/restart. Ordinary
future-day live scheduling remains unchanged; this is not a grant for new
permanent automatic retry cycles.

Actual configured rate is **15/minute**, below the proposed18/minute ceiling;
retain15. Narrow this execution to **100 attempts maximum**, below295, so
provider work plus the previously measured~170s derived phase and closeout
fits the remaining window (minimum720s required before deployment). A failed
or cap-limited cycle is retained, not retried. CPU is conservatively split:
160s prep/test/controller allowance +440s cycle, total≤600. Cycle has a7GiB
logical-read cap and896MiB logical-output cap, leaving1GiB/128MiB for prep
within8GiB/1GiB. No new temporary payload copies; no scratch-heavy operation.
Response streaming is bounded per call and cumulatively, transport restricted
to the same VCI daily-history endpoint/symbol, redirects denied. Existing
five provider retries and limiter remain in place inside the lower total cap.

Candidate offline tests in the existing image through ordinary build slot:
**12/12 PASS**,0error/failure/skip; socket network denied. They cover same-day
failure eligibility, one-use claim,339-prefix identity, symbol/provider scope,
CPU/time/request/response caps, preserving failed heartbeat and preventing
manifest publication. Original source/report/progress and candidate/test
receipts retained in `releases/vn-daily-maintenance-retry/20261121-v1`.
This section records candidate validation, not a successful real data cycle.

### Actual VN-M1 activation — bootstrap failed, no data work

Implementation commit `c49088a`. Same-container start at19:55:02VN,
same image/command/mounts/resources, restart counter0. The first correction
failed at19:55:04VN **before claim reservation, Guard creation or provider
transport**: `/app/releases` is intentionally mounted read-only. The helper
incorrectly placed its mutable `claimed.json` there. This was an implementation
error, not a VCI outage, RAM issue, missing data, or permission to remount it.

The339-entry progress file remains byte-identical to the preserved original;
**0 provider attempts**,59 symbols still outstanding. Do not report398/398,
raw audit renewal, matrix renewal or global readiness PASS for this attempt.
Old pre-stop exit137 was retained; `OOMKilled=false`. Docker stop reached its
30s timeout; it is not a certified graceful exit0.

Corrected candidate keeps immutable authority/code under read-only releases
and puts mutable grant claim/result under
`state/maintenance/vn_m1_20261121`. No mount/ACL change. Original artifact and
failure logs retained; candidate revision has a new ZIP/hash, not an overwritten
successful receipt. **13/13 corrected offline fixtures PASS**,0error/failure/skip,
including a regression preventing mutable checkpoint paths under releases.
This is candidate PASS, **not deployment or real provider recovery PASS**.

The one permitted start was consumed. An additional same-container restart
was requested separately; it has **not** been assumed from the original card.
The failed scoped recovery is stopped with preserved evidence rather than
left repeatedly failing in its loop. No second data cycle, F4 matching,
manifest change, new image/container, provider substitution or quota reset.
An extra activation still requires a fresh FIT check against the fixed20:10VN
end; an approval received too late cannot silently refresh that clock.

### VN-M1-R1 — proposal (explicitly approved; execution below)

This is needed because my first activation failed at the read-only artifact
path, not because the owner omitted approval. Request **one additional start**
of the exact same now-stopped container, with only the corrected candidate
helper from `code-r1.zip`; preserve tested main-module delta, CID/image,
literal gated command, mounts and1CPU/1536MiB. Verify deployed/candidate hashes,
339 byte-identical checkpoints, read-write state bind and manifest pin before
activation. Do not recreate, rebuild, install or change permissions.

Extend only the execution window to **20minutes from first planning after
explicit VN-M1-R1 approval**, including slot wait, preparation and closeout.
No budget reset: total original **600CPU-seconds/8GiB read/1GiB output/1GiB
scratch/128MiB responses** remains; all prior work stays charged within the
conservative160CPU-second prep allocation, including further activation and
closeout. The actual data cycle remains≤440CPU-seconds/7GiB logical read/
896MiB logical output, **100 total provider attempts at existing15/minute**.
Prior attempts consumed0 provider calls; preserve that fact, not a new quota.
At least720s must remain before the sole additional start, otherwise STOP.

Reuse corrected13/13 offline fixtures and immutable artifacts; no extra
unbudgeted test/build loop. Run only the still-unstarted59-symbol corrective
cycle, then existing full raw398 audit, universe/five matrices and genuine
heartbeat/monitor verification. Keep339-prefix outcomes identical. Fail/cap
means retained evidence and stop, **no second data cycle/retry or start**.
No manifest publication/repin, F4 matching, another service, new universe,
fallback, raw deletion, push/merge or host/global change. Exact requested
approval: **Duyệt VN-M1-R1 đúng card**.

### VN-M1-R1 approved activation window

Owner: “duyệt: Duyệt VN-M1-R1 đúng card”. First retained planning clock:
**21:44:43 Asia/Saigon**,21November; hard end **22:04:43**, including all prep,
slot waiting and closeout. No CPU/read/output/request budget reset. Reuse the
13/13 offline-candidate fixtures; no extra fixture/image/test loop is started.

Preflight found same container had been externally started at19:58:11VN
after the retained stopped receipt at19:58:02. Caller is unknown; do not claim
it remained stopped. It is idle with the expired original grant, unchanged
deployed source hashes, no claim/provider IO,339 byte-identical checkpoints.
The approved extra activation includes stopping this idle instance, retaining
its terminal state, installing only the exact tested helper, verifying it,
and one start. Same CID/image/gated command/user/mounts/resources. Old and new
authority documents are retained separately; the extended grant becomes
visible only after corrected-helper verification while the container is stopped.

The activation controller also records intent before mutation, rejects reuse,
source/config/mount/manifest drift and insufficient720s remaining time.
Consumer/manifest publication and F4 remain outside this recovery.

### VN-M1-R1 actual result — PASS, 21 November 21:54 VN

Activation controller commit `e6b652c`; corrected candidate `4795544` reused
the retained **13/13 offline fixtures PASS**, without another fixture/image
loop. Actual same-container start21:47:53.901VN; one claim at21:47:55.578VN,
genuine completed cycle21:53:44VN. Approximate corrective-cycle wall348.738s.
No other start or data-cycle retry in R1. Container still running normally,
same immutable base image, literal gated command/mounts/user/1CPU/1536MiB;
noOOM, Docker restart counter0. Old terminal stops were137, not graceful0.

| Check | Actual result |
|---|---|
| Configured progress |398/398 resolved; all339 original outcome entries identical |
| Recovered source work |59 original failed symbols;59 native VCI history requests, no retries |
| Provider response bytes |33,048 |
| Whole raw audit |PASS, validated21:52:40VN;395 data-bearing symbols,0 failed |
| Explicit source-no-data |CBB/KDF/DXR retained, not fabricated bars |
| Matrix |All5 OHLCV features PASS;2719 dates ×396 columns |
| Matrix date range |2016-01-04 through2026-11-20; not a uniform per-symbol start |
| Physical matrix files |13,593,804B total; all5 SHA256 checked against current cycle report |
|339-prefix preservation |PASS independently checked after the data cycle |
| Cycle CPU /logical read /logical output |157.493309s /402,044,538B /23,694,660B |
| Peak process RSS |390.16MiB, inside unchanged1536MiB profile |
| Final monitor |21:54:05VN:pass, operational `pass_with_accepted_waivers`, blocked_checks=[] |
| Release manifest |Unchanged `f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad` |

The measured CPU above is the corrective cycle, **not** a claim that old prep
costs disappeared: the original160CPU-second prep/controller/closeout allocation
and all prior failed-start evidence remain. No quota or failed attempt was
refunded. Original600CPU/8GiB/1GiB/1GiB caps retained, with no extra fetch loop.

The five matrix payload hashes are identical to the pre-recovery snapshot.
This was native overlap-upsert/verification and checkpoint recovery; the59
successful calls do **not** prove59 new symbols or354 new unique bars were
added. Source availability/listings/calendar remain explicit audit facts;
PASS is not a fabricated assertion that every symbol trades on every date.

Final deployed module SHA256 confirmed from inside the running container:
maintenance `cfdc226d0d074db9d240d7b8caf33bece8d6dc43935094f623ef5a6d80929b86`;
helper `9e7c3f91a1e3f8a82c3d42da52a6d1e3ca381a60e3c869c060df12c6df029688`.
Independent FPT-only service remains healthy/sleeping, not restarted in R1.
Retained recovery artifacts106,281B at21:55:33VN, no new image, redundant raw
payload copy or cleanup/deletion. Runtime evidence:
`releases/vn-daily-maintenance-retry/20261121-v1/verification-r1.json` and
`state/maintenance/vn_m1_20261121/cycle-result.json`.

**VN-M1-R1 is complete.** Existing ordinary future daily scheduling continues;
the one-use grant cannot run another corrective cycle. This same-container
writable-layer fix survives restart, not recreation of the old immutable image;
retain the reviewed deployment recipe for the next release. No user-owned
dirty maintenance source, dependency environment, ACL, other service or F4
ledger was changed. B0 monitor is back to its accepted-waiver operational
status; this is not a new full B0 test run or F4 acceptance. Next allowed gate
is a separately approved fresh F4 matching admission, not an automatic start.
