# F4 incremental source preparation —15Nov2026

1. **Authority/status:** SOURCE_PREPARATION_ONLY under approved
   OKX_FINISH_F_APPROVED_PACKET_20261115.md; original22Nov09:50:38UTC deadline.
   Not a new grant, actual native commissioning, publication or updater.
2. **Objective:** finish the pinned-container updater path while unchanged A1
   runs; preserve contracts, exact native amounts/units and original costs.
3. **Scope:** published venue minute spot/core5/qualified BTC–ETH delivery,
   supported native metrics and accepted daily series; ETH core/non-book and
   released RFQ/Nitro. No new universe, quarantine unmask, synthetic features,
   max-observed frontier, autonomous history expansion, book GET outside F5,
   raw deletion or QuantBT changes.
4. **Prerequisites:** actual successful A1→F2→F3 chain, current exact manifest,
   accepted snapshot/certificate/lifecycle/membership pins. Required eventual
   datasets: okx_nonbook_history_v1, okx_core_history_v1, okx_ohlcv_1m_v1,
   okx_futures_metrics_5m_v1, okx_daily_universe_v1,
   okx_rfq_public_executions_v1, okx_nitro_market_history_v1. Supplied SHA
   strings alone are not authenticated coverage or quarantine proof.
5. **Guides/reuse:** F card§6–11, implementation_plan H10, unified guide§28.11,
   existing incremental/service contracts. Reuse VenueJournal/native requests,
   JsonWire/DailyLedger, finite dual meter and existing native normalizers.
   Neither withdrawn native N204 entry point/receipt/ledger is activated.
6. **Deliverables now:** f_finish_f4_venue.py/f_finish_f4_wire.py/
   f_finish_f4_stage.py/f_finish_f4_supervisor.py/f_finish_f4_worker.py/
   f_finish_f4_acceptance.py/f_finish_f4_provenance.py and generated tests. Existing
   F4 meter/profile unchanged. No import-time GET/launch/write. Supervisor
   implements actual-ID lifecycle/watchdog/ACK/terminal collection, but is NOT
   activated and does not itself authenticate F3, settle or commission F4.
7. **Order:** source fixtures/commit → complete controller/worker/watchdog and
   freeze config → genuine predecessor/native gates → canary/reconciliation/
   actual scheduled-cycle/alert gates → only then ongoing services.
8. **Venue behavior:** certified end-exclusive coverage,2min closed-bar lag,
  5min overlap (one UTC day for daily), max300minute/daily or100metric points,
   expiry fencing and bounded older-first catchup. Preserve base/quote volume,
   native supported metrics; no taker-volume merely because a route exists.
   Empty/page-cap results are not EOF/continuity or an advanced public frontier.
9. **Recovery:** before another GET, adopt bounded exact same-cycle hashed/
   fsynced evidence. Unknowns stay reserved, changed hashes fail, different
   successful bodies are revisions. Identical successes retain the first
   observation. Known errors remain charged/backed off, not automatic retries.
   Wire adoption is not journal/overlap/data acceptance or publication.
10. **Tests:** initial65PASS, then71PASS/0skip/0errors/0fail with replay cases;
    CPU2.559692419s/peakRSS30876KiB,Python3.12.13/1CPU/512MiB/60CPU/native
    imports and real network denied. All186A1/206F2/216F3 frozen pins match.
    Final hardening rerun71PASS/0skip/0errors/0fail; CPU10.127541960s/
    peakRSS44528KiB INCLUDING fresh immutable A1/F2/F3 closure checks.
    Stage/boundary14additional generated fixtures PASS/0skip/0errors/0fail;
    CPU0.411971668s/RSS26980KiB. The journal fixture models orchestration,
    deliberately does not claim actual source/Parquet/coverage qualification.
    Combined85PASS/0skip/0errors/0fail after order regression; CPU11.430648305s/
    RSS44712KiB INCLUDING fresh A1/F2/F3 frozen closure/config checks, unchanged.
    Supervisor12generated lifecycle/ledger/watchdog-protocol tests PASS. Full
    combined97PASS/0skip/0errors/0fail;CPU14.361358878s/RSS45124KiB including
    fresh A1/F2/F3 frozen closure/config checks, unchanged. Actual read-only
    systemctl probe of unused F4 timer returned LoadState=not-found/exit0;
    Docker binary /usr/bin/docker exists. No timer/container was created.
    Worker15additional generated content/session tests PASS; combined112PASS/
    0skip/0error/0fail,CPU14.214763116s/RSS45128KiB INCLUDING fresh unchanged
    A1/F2/F3 frozen closure checks. Separate portability run from/tmp passed
    worker13(at that revision)+supervisor12,CPU0.910809854s/RSS35624KiB.
    Initial new-input fixture exposed an FD-close/type issue; corrected before
    the successful reruns. No previous failure/cost/start is reset or waived.
    Acceptance14new generated cases PASS (9raw/current/grid +5physical/control
    models with MOCKED native footer/value calls). Combined126PASS/0skip/
    0error/0fail;CPU10.399837654s/RSS45628KiB INCLUDING fresh unchanged frozen
    A1/F2/F3 checks. Seven separate native codec cases written/syntax-checked,
    NOT_RUN. Initial new acceptance fixture confused native ratio request
    kinds with public column names; fixed fixture only, no API/scope change.
    Provenance10new generated dual-ledger/retained-response tests PASS. Combined
    136PASS/0skip/0error/0fail;CPU11.753675291s/RSS45560KiB including fresh
    unchanged A1/F2/F3 pins. Initial missing-attempt fixture hit the ledger's
    original unique constraint; corrected fixture only, no index waiver.
    Matching-image/profile/payload/users/actual canary/scheduled/alerts NOT_RUN.
11. **Resources:** sole pending F4 prep2=1000CPU/512MiBread/32MiBout, token
    a84ae513bd8e29422440a673be7d1e59b14450e67bf10fbe890685d12b15e78a.
    Retain FULL prior F4 prep1=1000CPU/256MiBread/16MiBout. Remaining planned
    F4 execution13000CPU is not another grant. GET0/new data workers0.
    Actual commissioning must debit BOTH finite F and ONE capped day ledger.
12. **Coordination/next/cleanup:** ONLY metadata queue r6 was cooperatively
    stopped after exactPID2580604/WAIT verification; actualMainPID0/restart0/
    CPU9.068324s. Retain FULL900CPU/8GiBread/4MiBout, source/failure receipts.
    A1 untouched. F0 remaining400CPU is for final lighter queue prep/restore,
    not another900CPU. Finish independent source prep before restoring it.
    At epoch1794761804.721 volume free1085039796224B/root206326431744B;
    ownF491520allocatedB/56files/temp0 (+12288B from prior479232B), A1 live.
    Generated test directories were disposable; no raw/partial/evidence deleted.

Supervisor preserves one create/start intent, same-ID observation recovery and
UNKNOWN on continued metadata failure. Requires actual pending F4 WORKER lease,
original source/registration, real independent finite watchdog before start,
fresh kernel+exact Docker profile before ACK, actual clean exit and bound result.
Only a ONE-CPU last-sample+elapsed upper bound is reported if final cgroup is
gone; no clamp/refund or running ExitCode0 claim. Whole F/day settlement, full
source/coverage/release chain, worker stale-ACK/resource guards, native canary,
actual scheduled updater cycle and alert acceptance remain mandatory pending
work; this source commit does not install services or advance any frontier.

Worker Session now joins the frozen registration, actual kernel facts and fresh
host ACK before opening either existing ledger. Requires original same-day
pending work/finite leases, immutable baseline/plan/manifest, physical readonly
storage identity and disk/inode floors. Bounded FD reads include before/after
identity/hash checks; a mutable oversized ACK cannot cause an unbounded read.
Every forward guard checks fresh exact ACK even between heavier host checks.
Retained/growth highwaters cannot be renewed by removing files. CPU uses own
cgroup, reads conservatively add process rchar+logical decode+512MiB reserve;
worker source forbids child processes/exec, keeps native codecs in-process.
This source constraint is not a hostile-native-extension security boundary.
Only frozen venue/catalogue/spread plans can construct live wire; offline
fixtures cannot. No automatic job body/entrypoint/controller configuration,
work settlement, actual source coverage, service or timer is added by Session.
Caller still owes all accepted-source/predecessor/user/alert/scheduling gates,
healthy root/memory/monitor admission before fresh ACK and whole-pipeline fit.

The bounded venue acceptance adapter now calls the exact original class
Arrow/native value auditor, plus full raw-cursor/current locator/cardinality/
revision/grid reconciliation for ONE private window of at most3pages/300unique
rows/8MiB normalized buffer. It supports minute, four native metric request
kinds and daily V2's exact amount18 schema. No widening of frozen V06's
minute/core5-metrics-only auditor. Checks physical FD/root/path/hash identity,
an actual idempotent flock on the original writer lock, exact eight journal/
control tables and read-transaction/no-mutation evidence. Footer preflight
bounds original native decode; native value comparison is original unbound
class code, not an instance-supplied green callback. Physical identities are
rechecked afterward. Raw/current/grid proof alone explicitly still requires
the native audit; neither helper return advances public coverage/frontiers.

Remaining integration includes actual accepted frontiers and pinned plan,
exact retained wire receipt↔journal response/observation joins (explicitly
marked required even after native value audit),
whole worker job/controller, publication/reconciliation for all source
families and a cross-cycle global pause on a revised series. A per-window
private pause cannot by itself qualify ongoing incremental operation. No
actual helper/native/canary/scheduled/alert/service is claimed executed here.

Provenance source is now connected: optional wire= on the private native
adapter invokes exact retained request/response/first-observation joining and
requires the original CommissionLedger finite link RESPONSE_DEBITED plus
shared GET SETTLED, before final physical recheck. It invokes original retained
implementation only; absent/unknown/revised evidence refuses, no GET fallback.
No wire leaves the explicit required gate TRUE, so the future whole worker
must supply its real Session wire before qualification/publication. Fixture
integration uses actual temporary ledgers/files and simulated transport but
MOCKED codec; actual kernel/native/canary/user/source/whole-F gates NOT_RUN.

## Durable shared series stop — same F4 prep2, no activation

1. **State/authority:** source-only continuation under the SAME sole pending
   F4 prep2 token/caps above; no new worker, GET, timer or phase start.
2. **Input:** exact new-F4-scope original DailyLedger, activation/scope policy,
   bounded original series identity, first cycle/time and retained evidence SHA.
3. **Contract:** one f4_series_pauses table in that SAME ledger; no per-cycle,
   per-day, per-journal or separate replacement budget DB. Keys exclude window,
   snapshot, cycle and day; registry is STOP state, not accepted membership.
4. **Reuse:** original DailyLedger FULL-sync transaction/clock/binding; original
   API allowlists still run before legacy route-to-series mapping. No scope
   expansion, old ledger migration or withdrawn updater entry point.
5. **Boundary:** venue/core/non-book/liquidity identities only; first stop is
   immutable, independent safe series remain open. No automatic unpause/repair.
6. **Runtime:** Session constructs registry only AFTER original kernel/ACK and
   both ledger checks. VenueWire checks it before recovery/GET admission;
   native stage checks before touching a new journal or recovering pending IO.
7. **Revision:** native private revision persists its original local stop plus
   bounded fsynced evidence and shared registry stop. A crash between local and
   shared commits resumes that SAME evidence, before any GET, never re-observes
   or overwrites it. Full economic/native/public audit remains separately owed.
8. **Integrity:** bounded <=4096 stop rows, exact columns/PK/no trigger, original
   scope/binding/clock/global stop. Reopening validates all retained keys so a
   damaged key cannot masquerade as an unpaused series. No eviction/reset.
9. **Recovery:** next day/restart retains both series stop and UNKNOWN pending
   GET/costs. Registry writes grant no work/network reservation or refund.
10. **Tests:** 16 new generated cases; combined152PASS/0skip/0error/0fail,
    CPU10.593864258s/peakRSS45500KiB INCLUDING fresh unchanged frozen A1/F2/F3
    checks,1CPU/512MiB/60CPU/native imports and real network denied. Actual temp
    SQLite/fsync/files; transport/kernel/native codec remain modeled/NOT_RUN.
    Two initial new fixtures expected QualificationError where original ETH
    allowlist raises liquidity.Stop; fixtures now assert original exception,
    no production exception/allowlist waiver. Earlier151PASS also retained.
11. **Resources:** same prep2 reservation1000CPU/512MiBread/32MiBout pending;
    no reset/refund. Prior source errors/costs remain. No market payload written.
12. **Next/cleanup:** complete actual accepted-frontier plan and whole job/
    controller, source/public-overlap/reader/actual-terminal/user/alert/schedule
    gates before commissioning. Wire-source and public-overlap revision sites
    still need to persist their own original evidence through this shared API;
    this native-stage connection does NOT claim all source families complete.
    Test temporary directories disposed; raw/partials/acceptance retained.

## Original wire revision → shared pause — same prep2, still no activation

The exact VenueWire retained path and independent provenance join now invoke
f_finish_f4_revision.retained. It invokes ORIGINAL ReplayWire.retained, never
an injected green callback or GET fallback. ONLY its exact two-successful-
responses/changed-bytes error is classified as a wire source revision. Both
original request/receipt/response/SETTLED attempts are physically rechecked
through the existing bounded-FD reader. The <=64KiB stop body uses original
receipt times, not a new detection timestamp. Exclusive fsync then same shared
Registry.pause retains first evidence; a crash in between recovers identical
bytes before any GET. Unknown/tampered evidence keeps its original failure/
cost, not a manufactured revision or a request retry. An identical second
success preserves first observation and does not pause a healthy series.

Five new generated cases PASS; combined157PASS/0skip/0error/0fail,
CPU12.912881226s/peakRSS45740KiB INCLUDING fresh unchanged A1/F2/F3 frozen
checks,1CPU/512MiB/60CPU/native imports+real network denied. Actual temporary
files/fsync/SQLite ledgers, simulated transport; actual native/profile/canary/
scheduled/user/alert/whole-job gate NOT_RUN. Same pending prep2/caps/clock and
all earlier failures/costs retained. Public-overlap revision evidence and
all-family native capture/release/controller integration remain unfinished;
no timer, new stage, GET, manifest, environment or market payload change.

## Venue group capture/audit/projection + pinned public overlap — source only

1. **Authority/state:** SAME sole F4 prep2 token/caps/clock pending, no new
   stage start, API call, matching native execution, timer or release.
2. **Inputs:** exact original one-window journals, dual-metered VenueWire and
   shared pause Registry; frozen group/cycle/deadline/pages. Public inputs are
   the exact CURRENT manifest/snapshot/index and original SDK physical shards.
3. **Contract:** minute/daily is one source; metrics is ALL four supported
   native kinds at one native identity/lifecycle/snapshot/range. Never project
   one partial feature into a replacement public joined row.
4. **Reuse:** f_finish_f4_venue_group calls original stage -> complete original
   native/raw/current/grid/wire audit for EVERY feature -> existing N203
   projection/validators. No replacement codec, float tolerance or taker field.
5. **Boundary:** exact current same-snapshot group, full grids, native buffer
   <=16MiB/canonical<=8MiB/feature-lineage<=4MiB. Source certificates are still
   subject to actual F predecessor/scope/lifecycle/profile admission.
6. **Capture/recovery:** check all group pauses before any forward stage; exact
   original journal classes/own-phase physical roots/active leases. Original
   stage retains cycle/deadline/pages/observations. One incomplete feature
   defers the whole group, no partial canonical join or automatic retry.
7. **Projection:** retain base/quote/contract quantities and daily18/minute24
   profiles. All six supported metric values plus exact per-feature original
   lineage; unqualified taker remains NULL. Both lineage and source audits are
   returned privately; they do not advance any public frontier.
8. **Public proof:** f_finish_f4_public uses original unbound SDK page, not an
   instance green callback. Last indexed time proposes only <=5minute/1day
   query; EVERY actual grid row/native feature must then pass. New bounded-tail
   certificate binds current descriptor/index/metadata/rows/physical witness,
   not full-history continuity. Frozen certificates must reproduce exactly;
   no retained/latest re-pin. Four feature overlaps reuse ONE public SDK read.
9. **Resources/integrity:** physical same-volume pinned FD shards, exact schema
   and all footer groups checked before decode; <=300refs/64MiB compressed per
   pass/64MiB conservative touched decode/8MiB owned output. Preflight and SDK
   each read their own copy and BOTH reads are charged; actual Session rchar/
   logical decode/codec reserve and whole quota remain mandatory. Final shard/
   index/manifest identities checked. No full month/universe materialization.
10. **Tests:** 23new generated cases (13group/capture +10public-tail models).
    Combined180PASS/0skip/0error/0fail;CPU10.777473553s/peakRSS45840KiB INCLUDING
    fresh unchanged frozen A1/F2/F3 checks,1CPU/512MiB/60CPU/native imports+real
    network denied. Actual temporary SQLite/flock for capture models, but
    stage/native/source/projection-schema/SDK physical calls are explicitly
    modeled in stdlib cases. Nine new matching-native cases written/syntax
    PASS, NOT_RUN; with earlier7,16new-F4 native cases await their real gate.
    Prior166/174/176 passes retained, no previous failure/cost reset.
11. **Actual progress/quota:** A1 at epoch1794769799.211 remains original CID/
    PID3773137/noOOM/restart0, FORWARD_RECONCILIATION;40233.180777CPU-s/
    82728881082readB/27929894912tempB, acceptance=false/release=false. Whole F
    charged/reserved17500CPU, pending1, new data starts0, GET0. This is not ETA.
12. **Next/cleanup:** whole job/controller, canonical snapshot writer/old-union,
    original public-overlap revision evidence/shared pause, all-family capture/
    acceptance/publication and actual user/alert/scheduled/settlement remain.
    Match-native/upstream/whole-fit gates cannot be waived by180 model tests.
    Disposable temp fixtures cleaned; all market raw/partials/evidence retained.

## Canonical tail + atomic public-revision stops — source preparation only

1. **Authority/state:** SAME sole pending F4 prep2, original fixed F clock and
   reservation; no new work grant, GET, native worker, timer or release.
2. **Inputs:** frozen minute/daily/all-four-metric windows and exact projected
   new tail; original shared F4 DailyLedger and genuine source/public evidence
   are caller prerequisites, not inferred from helper return values.
3. **Contract:** <=300 new contiguous rows only, never rewrite old overlap.
   Daily amount18, minute/joined metrics24; preserve all native quantities,
   causal time, quality, source hashes and unsupported taker NULL.
4. **Reuse:** unchanged original minute writer; daily/metrics reuse its anchored
   same-device exclusive-file/fsync/full-native-readback/hash pattern and
   existing public Arrow schema/row validators. No frozen A1/F2/F3 edit.
5. **Boundary:** new helper has no provider, entrypoint, snapshot promotion or
   release authority. Source audit, full old overlap and actual reader/user/
   terminal gates remain separately mandatory before any frontier advances.
6. **IO:** one <=16MiB shard/native buffer, <=8MiB encoded tail, exact schema
   metadata, ZSTD6, same original FD full readback/hash, final inode/path checks.
   Guard/accounting callbacks remain mandatory; partials are not overwritten.
7. **Revision stop:** shared ledger can atomically store <=64KiB canonical JSON
   evidence and all <=4 group stops in ONE FULL-sync transaction. This avoids
   a filesystem-evidence/DB crash gap; no next cycle can clear the first stop.
8. **Schema/recovery:** this is the not-yet-activated F4 registry's own source
   schema, NOT an old service DB migration. Wrong existing columns refuse.
   Reopen verifies inline evidence SHA/bytes; first external-only evidence also
   remains immutable. Group-cap overflow refuses before partial insertion.
9. **Resources:** same pending prep2 1000CPU/512MiB read/32MiB output; no reset,
   refund, environment change or market payload IO. Generated fixtures dispose
   only their own temporary SQLite/files, retaining all host evidence.
10. **Tests:** six new stdlib inline-stop cases and five tail contract cases;
    combined191PASS/0skip/0error/0fail, CPU12.769976557s/peakRSS43004KiB
    including fresh unchanged A1/F2/F3 source/config checks;1CPU/512MiB/60CPU,
    native imports and real network DENIED. Three new native writer cases are written but
    NOT_RUN; no codec/source/kernel/user/scheduled success is claimed.
11. **Cleanup/safety:** no raw, accepted data, journal, image or other project
    changed/deleted. A1 remains its original live controller/container.
12. **Next:** original physical public/source overlap -> atomic revision stop
    -> new tail shard -> immutable index preserving ALL old part references,
    then whole worker/controller, actual native/user/alert/schedule/settlement.
    Daily rankings cannot be fabricated from a partial updated universe.

## Original venue audit → public overlap → immutable tail/index — source only

1. **Authority/state:** SAME F4 prep2 reservation/clock; no new F worker start,
   provider call, matching-native execution, publication, timer or environment
   change. Original live A1 is untouched; released endpoints remain unchanged.
2. **Inputs:** exact original native journals + dual-metered wire/shared pause
   registry + frozen group; original current manifest/SDK certificate/index;
   own physical private generation and original Session guard/accounting.
3. **Contract:** original native/raw/current/grid/wire audit for EVERY feature
   -> original pinned SDK overlap -> exact full economic/causal/quality match
   -> one NEW tail shard -> append to one private old-preserving index.
4. **Reuse:** existing original auditors, retained receipt joins, projections,
   public SDK/schema/row validators, canonical writer and standard SQLite
   backup. No new provider semantics, decimal rounding or old codec mutation.
5. **Index layout:** copy immutable metadata ONCE per dataset/cycle, <=256MiB,
   256pages/step; stream hashes in <=1MiB. Preserve all old products, shard
   paths, coverage and universe memberships; never copy old market payload.
6. **Coverage:** append only the exact contiguous NEW tail; do not rewrite old
   overlap. Merge only adjacent previously complete coverage; retain declared
   old gaps. Keep source_history_complete false and explicit unsupported scope.
7. **Universe/provenance:** do not extend daily ranks/membership from a partial
   updated universe. Preserve full old membership metadata and report its
   coverage not extended. Store exact joined feature lineage in a bounded,
   hash-addressed fsynced new file; keep old source references untouched.
8. **Revision/recovery:** only the original exact economic/causal/quality
   comparison failure records a public revision stop. Bind old/new typed-row
   hashes, changed fields, actual original native audits/wire receipts and
   pinned public witness; atomically stop ALL group features in the SAME day
   ledger using original observation times. Gap/pin/invalid-source errors are
   not manufactured revisions. No repair/unpause/GET fallback or overwrite.
9. **Integrity/resources:** exact original four-table schema/cardinality caps,
   immutable source identities before/after, full SQLite integrity check,
   verified native tail hash/identity, all old row counts plus new rows, exact
   existing index certificate. Guard before/through/after IO; account metadata
   backup/hash/output/journal high-water inside the SAME whole pending lease.
10. **Tests:** seven real temporary SQLite/model-codec tests plus six generated
    reconciliation/real shared-ledger stop cases PASS (13, CPU1.27224034s,
    peakRSS32612KiB, native imports/network denied). Initial new fixture import
    failed once (CPU0.372377739s); fixed the fixture, kept the failure cost.
    Three actual-native full-chain fixtures written/syntax checked, NOT_RUN;
    together with earlier19 there are22 new F4 native cases awaiting the slot.
    No generated test proves actual exchange/source/profile/user/commissioning.
11. **Actual status:** at epoch1794771398.788 A1 originalCID/PID3773137 remains
    running/noOOM/restart0, FORWARD_RECONCILIATION, CPU41931.465491s,
    read83447446189B/temp29009408000B, acceptance=false/release=false. F charges/
    reservations remain17500CPU/39460012032readB/289406976outB, pending1/GET0/
    new data starts0; volume1070601920512B/root206206185472B free. No ETA claim.
12. **Next/cleanup:** fresh combined204PASS/0skip/0error/0fail, CPU12.491042659s/
    peakRSS44232KiB INCLUDING unchanged A1/F2/F3 frozen checks,1CPU/512MiB/
    60CPU, native imports/network denied; new native fixture syntax PASS only.
    Focused local commit; whole pinned plan/job/controller, all other family
    incremental/source/publication gates, actual native/users/alerts/scheduled
    cycle/settlement remain. All host raw/partials/evidence retained; disposable
    generated fixtures cleaned. No actual clone/canonical payload job ran.

## Original H06/N04 journal observation bridge — same source preparation

1. **Authority/state:** SAME sole pending F4 prep2, no fresh reserve/GET/worker,
   matching-native run, daemon, timer, publication or environment change.
2. **Inputs:** exact original HistoryRequest, one own-phase original journal,
   frozen cycle and actual new-scope dual-metered VenueWire/shared Registry.
   Accepted predecessor/frontier/scope and whole-fit remain host prerequisites.
3. **Contract:** original eleven ETH REST series only, <=300-minute window;
   no autonomous history expansion. Original N04 CycleLimits/cycle rows remain
   the caller's persisted caps/deadline, not replaced by this protocol adapter.
4. **Reuse:** original n04_cycle capture/event stage and HistoryJournal for
   index/funding/borrow; original IncrementalNonbookJournal amount24 for six
   bars/mark series. No changed frozen default schema or old DB migration.
5. **Observation:** retain/replay original wire before any fresh GET; pass the
   first actual original receipt time into journal ingest, not the generic
   capture callback's new current time. Exact original response rows and BOTH
   accounting settlements are required before raw/Parquet/cursor advancement.
6. **Recovery:** pending raw must join the same original response/observation
   BEFORE original journal recovery. Rehashed raw/new observation, missing
   original receipt or UNKNOWN cannot fall back to a new request or new clock.
7. **Integrity:** exact original journal classes/profiles; own physical root/
   original regular same-inode writer lock and actual flock checked before
   forward IO. Instance-supplied green journal method overrides refuse.
8. **Boundary:** bridge is protocol wiring, not a source/grid/current/public
   auditor or scheduler. Empty remains unresolved; native and global source
   revision integration, public overlap, canonical snapshot and release remain
   required. No bridge result becomes an accepted frontier or commissioning.
9. **Resources:** same1000CPU/512MiB read/32MiB output pending; original F and
   day counters retained, no reset/refund. Pending raw read uses conservative
   MAX_PAGE_BYTES accounting; guard and same finite/global backoff stay in use.
10. **Tests:** nine new stdlib cases include all11 scope identities, real empty
    temp journals/SQLite/dual-wire files, original-observation recovery, UNKNOWN,
    real lock identity and original N04 stage routing. Combined213PASS/0skip/
    0error/0fail, CPU13.75178813s/peakRSS44132KiB INCLUDING fresh unchanged
    frozen A1/F2/F3 checks,1CPU/512MiB/60CPU, native+real network denied.
    Empty fixtures do NOT test codecs; three new nonempty native cases are
    written/syntax PASS/NOT_RUN. New F4 native total25, none claimed executed.
11. **Actual progress:** at epoch1794772100.990 original A1 remains running/
    noOOM/restart0, FORWARD_RECONCILIATION, CPU42675.488691s,
    read83756969643B/temp29523210240B; acceptance/release false. F still17500CPU
    charged/reserved, pending1, GET0/new data starts0, no global stop.
12. **Next/cleanup:** commit this source; continue whole plan/job/controller and
    full core/non-book/liquidity source/public/canonical gates. Actual native,
    source/profile/users/alert/genuine scheduled cycle/settlement precede any
    updater. Disposable fixtures cleaned; host raw/partials/evidence untouched.

## Original H06 core source auditor — source-only after A1 terminal failure

1. **Authority/state:** SAME pending F4 prep2 SOURCE_ONLY reservation and F
   deadline. No native run, new reservation, A1 retry, actual worker, GET,
   canary, timer, environment or publication. A1 is now genuinely failed;
   exact terminal disposition is in OKX_F_A1_TERMINAL_FAILURE_20261115.md.
2. **Objective:** complete original core raw/cursor/current/typed-observation
   verification rather than treating N04's legacy audit as full F4 source
   acceptance. This preparation does not remove any predecessor gate.
3. **Inputs/scope:** original Bridge/HistoryRequest, same capture cycle,
   original CycleLimits/operation policy, at most3pages/300minutes; original
   eleven ETH core identities only. Funding/borrow remain sparse event
   histories, never fabricated minute calendars or EOF certificates.
4. **Reuse:** original normalizer/fingerprint/numeric profiles, journals,
   N04 counters/policy, bounded physical reader and dual-accounted first-wire
   receipt verifier. Frozen A1/F2/F3 modules/configs and old journals unchanged.
5. **Deliverable:** f_finish_f4_core_acceptance.py plus Bridge.audit_source.
   Reconcile every original raw/cursor/binding/count/current locator; minute
   grids are exact, and a min/max range cannot hide a gap. Original native
   callback remains unchanged and is not the new source gate.
6. **Observation/precision:** typed values compare against normalization
   using the RAW DOCUMENT observation, then join the ORIGINAL first successful
   wire receipt and both actual accounting settlements. A typed row may not
   attest its own observation; Decimal/amount24/rates24 and exact types remain.
7. **Physical/control gates:** owned original writer lock/bridge, one own
   window, original columns/primary keys, no unknown tables/views/triggers,
   pending or revision, exact operation policy/counters, bounded footer/native
   schema/readback, read-transaction stability and final physical identities.
   Original unbound native auditor runs as an additional check, not a callback
   override. Both hash/read/decode passes are conservatively charged.
8. **Safety:** retained original wire only, never GET fallback. Empty/source
   boundary or missing rows cannot advance a published frontier. Exact public
   overlap, native runtime/profile, settlement, users/CAS and genuinely
   scheduled commissioning still remain mandatory outside this module.
9. **Tests:** nine new generated/raw/current/Decimal/real-temp-SQLite control
   cases PASS, CPU0.656660389s/RSS30772KiB. Combined222PASS/0skip/0error/0fail,
    CPU13.014124519s/RSS46268KiB INCLUDING fresh unchanged frozen186A1/206F2/
   216F3 source/config checks; Python3.12.13/1CPU/512MiB/60CPU, native imports
   and real network denied. Three new native cases syntax PASS/NOT_RUN;
    new F4 matching-native total28, not claimed executed or commissioned.
    Final SQLite internal-name filter hardening rerun:222PASS/0skip/0error/
    0fail, CPU12.711530959s/RSS46268KiB including the same fresh frozen checks.
    All earlier test costs retained; no original native fixture was executed.
10. **Resources:** retain SAME pending1000CPU/512MiBread/32MiBout plus FULL
    previous prep1000CPU/256MiBread/16MiBout and every F/old cost/UNKNOWN.
    Total F remains17500CPU/39460012032readB/289406976outB charged/reserved,
    pending1, GET0/new data starts0. No budget/refund/reset or queue restore.
11. **Next:** whole frozen job/controller and all other-family incremental/
    canonical/public gates still incomplete. Actual matching native fixtures
    need appropriate admission; this source-only reservation does not grant
    them. A1 cannot restart or be published under F, and success-dependent
    F2–F5 work cannot admit from its failed terminal.
12. **Handoff/cleanup:** focused local source/test/evidence commit, no push/
    merge. Tiny disposable generated fixture files cleaned; no market raw,
    staging database, partial, image, volume or failure evidence was deleted.
