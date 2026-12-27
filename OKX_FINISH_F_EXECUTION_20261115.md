# F — execution evidence,15Nov2026

Authority: [approved twelve-field packet](OKX_FINISH_F_APPROVED_PACKET_20261115.md).
Fixed goal clock15Nov09:50:38UTC ->22Nov09:50:38UTC. This is an execution
log, not an amendment to source pins, budgets or quality gates.

## Actual activation and F1

- Goal created and active; first focused authority/ledger commit6c1439b.
- Activation source dac9430, exact JSON correction723e86d, separately pinned
  config462cc6b. One successful metadata registration, no worker start:
  `state/okx_historical/phase_f_finish/20261115-F-v1/activation.json`.
- Config bindingc1984a7231ad53b4559ab9fc75f8d6079d44418bc05fd83c472e3aff2a6c12f1;
  policy8fb3660fa551ff3cd3ac11a6868c698db0e278800ac0855751d8b3550c505fe7.
  Source19members; initial prep reserve300CPU/64MiBread/8MiBout retained.
- Actual A1 at10:04:29UTC remains running, noOOM/restart0, same full CID and
  actual2CPU/4GiB/noSwap/networknone/read-onlyroot. Controller3768968 active;
  all186checkout/frozen members and original source ZIP match. No signal,
  adoption, second full, quota transfer or manifest change.
- Physical volume available1078383931392B and root206446764032B at that
  observation, above floors. This is a timestamped measurement, not a promise
  of exclusive space or allocation to F. No original market data was deleted.

## F2 — bounded canonical writer source

Reuse MinuteBatches, original native normalizer and `_bar`, published
`expected_schema('bars',24)`, existing bar_projection and reader row validator.
New `collectors/okx/venue_canonical_writer.py` consumes<=4096rows/8MiB encoded
per callback, not a full instrument/month. Native Arrow buffers<=16MiB,
physical shard<=16MiB, Zstd6/statistics/one bounded rowgroup. A new private
same-device file is opened exclusive via anchored directory FDs; fsync,
every typed value/schema/full readback and same-inode SHA remain required.
No overwrite/delete, quantity conversion, schema change or release side effect.

Mandatory caller gates remain original physical source/current reconciliation,
lifecycle/quarantine/pending disposition, final complete window, global
overlap/duplicates/revisions, immutable index, actual reader/RAM/two-user
queries and publication CAS. A writer readback does not prove these.

-107tiny generated regression tests PASS/zero skips, wall0.703254s,
  processCPU0.566069s, peakRSS30996KiB. Native imports and network denied.
  Includes F accounting/actual-state classification plus old current/window/
  coverage/batching and new canonical contract tests.
- Native writer tests are present but NOT_RUN at this record. They must use
  the ordinary heavy slot after A1 yields it, not an exception/bypass. No
  actual canonical payload, new endpoint or Parquet speed/compression claim.
- F2 prep reserved600CPU/64MiBread/8MiBout separately inside F2. Retain full
  conservative source-prep reservation at settlement, not just test CPU.

## F2 — streaming candidate index follow-up

The private candidate uses the EXISTING public series/parts/coverage layout,
plus explicitly private window/batch checkpoint metadata. It records each
bounded shard immediately, but only a complete original window and matching
batch close can advance accepted-subset counters/coverage. Full native
row/provenance input hashes bind each writer receipt. Partial/reversed/
overlapping/duplicate window chains never become clean coverage; source-proof,
lifecycle, global-original and consumer-release flags remain false.

The native writer Arrow/rowgroup ceiling is now16MiB, matching the existing
public reader's decode ceiling, not merely its16MiB compressed-file limit.
No existing loader or active A1 source changed. Candidate index contains
private checkpoint tables: a publisher must export ONLY documented public
tables to a NEW immutable public index; never expose this working DB.

Second F2 source-prep reserve600CPU/64MiBread/8MiBout is separately debited
inside F2. Native/actual-data gates remain deferred to the normal build slot.

The additive `venue_canonical_pipeline.py` now wires that private sink to the
UNCHANGED original `audit_committed_windows` current/global/grid checks. It
audits every committed minute window, emits only exact nominated bindings,
and rejects whole-series quarantine, unknown listing and any pending page in
a selected series before payload emission. Both written locators and unchanged
overlaps remain checked. Global orphan/current-count drift still fails even
after a private window has closed. No original source module was hotpatched.

-119 tiny generated fixtures PASS/zero skips, wall1.224871s,
 processCPU0.828376s/peakRSS31756KiB; native imports and networking denied.
- Initial extended119-case fixture run117PASS/1FAIL/1ERROR: sink SQLite was put in the
 generated source directory. The unchanged original root-identity guard
 refused that mutation. The fixture now uses a separate sink directory;
 no source guard was weakened. Earlier114-case suite also passed.
- Four native codec/candidate tests prepared, NOT_RUN: no ordinary heavy slot
 admission while A1 owns it. These generated fixtures are not real captured
 data, source acceptance, lifecycle certification, installed-user queries,
 capacity/speed qualification or a public release.

## F2 — native qualification entrypoint/factory preparation

`OKX_F2_NATIVE_CANONICAL_QUALIFICATION_20261115.md` records the exact contained
scope, not a new approval or activated worker. New worker/factory reuse frozen
source ZIP, actual kernel/profile ACK protocol, same original page/current/
grid checks, source DB hash before/after and full witness-stream hash/identity
recheck. No live A1/original audit module changed. New native query is PRIVATE,
not an installed-reader/real-user endpoint gate.

Actual retained-metadata nomination:289 eligible windows/12,349,668rows. Picked
largest whole31-day window per eligible native product, four windows/178,560
rows; source/canonical/data acceptance still false. This read touched only
bounded metadata, not originalSQLite/raw/Parquet, and did not grant new EOF,
remove quarantines or fetch missing spot/delivery.

127 tiny stdlib/generated-SQLite/source-profile tests PASS/0skip,
wall1.247942s/processCPU0.840619s/RSS32048KiB, native imports/network denied.
Four native codec/candidate/query tests NOT_RUN. The unexecuted fourth fixture
now asserts the existing public field`symbol`, not nonexistent`instrument`.
Qualification factory has exact2CPU4GiB/noSwap/offline/readonly/mount/UID/
no-new-privileges/profile checks, but command intent/generated checks are NOT
actual attestation. Registration/admission controller and separately frozen
config are still required; no F2 worker, waiter or endpoint is active.

Third F2 source-prep600CPU/64MiBread/8MiBout is charged separately INSIDE F2;
conservative prep debits are not represented as measured native CPU/time.

## F2 — single-worker stage and predecessor-admission correction

The parent F ledger intentionally refuses a second worker after PASS. Before
any F2 start, the prepared qualification-only factory is therefore superseded
by ONE worker context: native qualification -> actual remaining fit -> original
full minute/current/global audit -> ALL289 eligible-window canonical/readback
queries. No frozen ledger/activation/A1 source changed and no old costs/start
or config were reset. The four-window output stays qualification evidence,
not a full release or a separate successful worker grant.

New stage context50,000CPU/700GiBread/32GiB scratch/48GiBout/24h includes the
qualification substep2000CPU/32GiBread/256MiBscratch/1GiBout/2h. Together with
2400prep/600controller/6000publication,59,000CPU fits existing F2 allocation;
read/output remain inside768/56GiB. No additional quota was granted/spent.
Full pipeline publication preparation/reserves must be frozen before admission;
currently no executable config, controller, bulk or publication was activated.

New predecessor admission authenticates the genuine approved successful A1,
original full/native benchmark result and actual container/controller clean
terminal, four real-user receipts, CAS and exact one-dataset addition. A live
A1 is WAIT; external drift is never adopted. The actual post-completion chain
cannot be proved now because A1 is still running. This is source preparation,
not acceptance or installation of a new endpoint.

138tiny generated tests PASS/zero skips, wall2.201529s/processCPU1.159998s/
peakRSS33092KiB, with native imports and network denied. Native codec/full
source/reader/user gates are NOT_RUN for this new context. Fourth F2 prep
600CPU/128MiBread/8MiBout retains the full conservative debit INSIDE F2.
An earlier supplemental tiny-suite invocation returned no terminal/output and
is NOT counted as PASS; its bounded60CPU allowance remains covered by the
same full prep reservation. The successful138-case run has actual exit0.
Actual new admission inspection at11:11:40UTC returned WAIT for exact A1 CID,
PID3773137/controller3768968 still live; no manifest adoption/reservation/start.

## F2 — preserve existing public coverage and exact overlap

New `venue_canonical_union.py` compares bounded sorted streams. Every old
key must either match ALL economic/causal/schema fields exactly in the new
complete-window subset, or be retained unchanged. Only source label/hash and
acquisition ingestion time may differ; BOTH values are recorded and hashed.
No rounded Decimal comparison, unit/known-time/quality relaxation or revision
auto-acceptance. Retained batches split at covered intervals AND missing
timestamps, so no old shard can straddle a new shard and violate reader
overlap checks. SOL and the existing tail cannot disappear silently.

Native helper `f_finish_f2_union.py` uses the current manifest-authorized
reader and verified-shard IO, anchored lossless writer and existing index
schema. New payload is same-inode linked, not recopied. Old uncovered rows
are bounded rewrites; only series/parts/coverage/universe enter the NEW index,
never private f_* checkpoint tables. The single F2 stage now calls this helper
and requires all five old products/273600 old rows preserved. This source path
has NOT run on actual data: installed-reader/user/CAS flags remain false.

The whole remaining-fit model includes8GiB for old-tail/provenance output
INSIDE the existing48GiB worker ceiling, plus read allowance in the same
700GiB worker cap and existing1500CPU finalization reserve. It does not
increase F2/whole F caps or grant another successful worker. Full controller
and publication preparation/separate executable config are still required.

-155 generated stdlib tests PASS/0skip on existingPython3.12.13;
 wall1.596301s/processCPU1.128485s/peakRSS42880KiB, actual exit0. Includes
 explicit retained-byte ceiling flush before the4096-row ceiling.
- First supplementary invocation used systemPython3.10 and accidentally
 included native-codec fixtures under the native-denial harness:1 assertion
 failure/15 errors, NOT a native run or PASS. Fixture now tests exact Decimal
 value independent of scientific notation; original SQLite guards unchanged.
 ProperPython3.12/std-only150/154-case and final155-case runs passed.
- Eight changed pure/native modules AST PASS. Four new real codec/SDK union
 fixtures PREPARED, NOT_RUN; existing four writer and four codec fixtures
 also wait for ordinary heavy admission. No native slot bypass.
- Shared F0 prep600CPU/128MiBread/8MiBout reserved separately for this
 cross-cutting publication preservation work, not borrowed from F2 or A1.
 All actual tests/prep/failed harness costs are included in this full debit.

At15Nov11:39:34UTC the SAME A1 container/controller remain live, restart0,
noOOM;186frozen checkout/source members and original ZIP match. Worker stage
now FORWARD_RECONCILIATION, charged11049.2698CPU-s/read66413902083B,
peakRSS1532400KiB/temp6228557824B. This is NOT final acceptance/publication.
Volume free1116316536832B/root206813167616B; exact volume guard PASS. Private
F runtime remains6metadata files/104493logicalB/118784allocatedB, no F2 run
directory or worker. No raw/temp evidence deleted; reduced A1 scratch is its
own engine lifecycle, not a claimed cleanup of original market payload.

## F2 — exact published-reader release preparation and real-user probe source

Prepared `f_finish_f2_release.py`: require the exact inspected clean F2
terminal, all matching native tests/zero skips/errors, original global counts,
all289 window queries and preservation of all5 old products/273600 rows.
Independently reconcile the four-table public index, including the EXACT gap
locations from contiguous part runs; equal row totals/min/max cannot move a
gap. Private f_* tables, orphan/duplicate paths and false full-history claims
are refused. Only the existing venue dataset catalogue/current pointer may
advance; every prior snapshot reference and existing wheel remains unchanged.

The existing wheel is audited directly. Reusing the old generic non-book
additive-manifest helper after A1 publication would incorrectly try to add an
already published dataset; F2 does not use that shortcut or build/install a
replacement wheel. Metadata remains a PRIVATE candidate until actual pinned
wheel regression, all post-ACL shard hashes, both real users and CAS pass.

Prepared `f_finish_f2_probe.py`: frozen stdlib-only probe code, exact own-user
pool/venv/UID/groups and published wheel origin, native Decimal/causal six
bounded queries across all5 old products plus ETH tail, cursor mismatch and
owned-page checks. Require actual offline kernel/cgroup caps and Thanhvuong's
native EACCES/private-state denial, not a missing path or manufactured EROFS.
Command/config/kernel fixtures are NOT real Linux-user execution or authority.

Final correct-Python3.12 run:167 generated stdlib tests PASS/0skip/0error,
wall1.647253s/processCPU1.232977s/peakRSS43124KiB; actual exit0/session96531.
Native imports/network denied, one CPU/512MiB/60CPU-s bounds. Earlier166-case
run also PASS. Existing12 native writer/codec/union fixtures and ALL real
source/SDK/user/publication gates remain NOT_RUN for F2. No F2 worker,
controller, waiter, source config or native publication has been activated.
Shared F0 preparation6 retains600CPU/128MiBread/8MiBout conservative charge;
after settlement total F prep3900CPU/640MiBread/56MiBout, starts0/GET0.

Fresh read-only observation15Nov12:03:31UTC: unchanged A1 CID/PID3773137 and
controller3768968 active, noOOM/restart0; all186 frozen source members/ZIP
match. FORWARD_RECONCILIATION at12634.857853CPU-s/read67392073615B,
temp7438352384B/peakRSS1532400KiB; still NOT acceptance/publication. Exact
mount guard PASS; volume free1113505148928B/root206806384640B. No original
raw, Parquet or checkpoint deleted; no provider request, slot bypass, manifest
change, environment edit, image build, timer or push/merge.

## F2 — native package, post-ACL hashes and immutable reader shadow source

Focused source adds `f_finish_f2_package.py` and `f_finish_f2_publish.py`.
The package uses ONLY explicit public-index part paths, never recursive
self-discovery. A private reader-shadow root hardlinks the new indexed
payload/metadata before final ACLs; no second market-data copy. Bound all
shard/path/node metadata, refuse unindexed extras or symlinks, and grant read/X
only on NEW Bobby-owned generation nodes via the existing ACL projector.

All hardlink/ACL ctime changes occur BEFORE the final full shard SHA pass and
native schema/row-key/readback audit. Keep a private bounded physical-witness
stream. A later same-volume generation rename preserves shard identities;
any inode/size/mtime/ctime or witness drift stops CAS, never becomes an excuse
to trust a stale hash. The exact old wheel gets fresh namespace, storage,
venue-reader and retained-catalogue regressions using native consumer codecs;
no build, pip/uv install or modification of either user's environment.

The native-package entrypoint requires its actual UID1000/offline/noCaps/NNP,
own+aggregate1CPU/2GiB/noSwap kernel profile in primus-build.slice3CPU/8GiB,
pinned source/worker/result/actual-terminal bytes and fresh actual-controller
ACKs. It can write private F2 work/out only, not canonical storage. Reserve
6000CPU/32GiBread/4GiBout for whole publication inside F2; package itself
stops before5400CPU,3h/256MiB extra scratch. Retain original worker output/
scratch in allocation checks; add own rchar to logical/child reservations.
It never invokes Docker, actual user units, manifest CAS or any provider.

179 generated stdlib tests PASS/0skip/0error, Python3.12.13, actual exit0
session20603; wall2.511871s/CPU1.561249s/peakRSS44336KiB. A preceding173-case
run had1 fixture failure: same-sized immediate rewrite could share filesystem
timestamp granularity with creation. The fixture now makes an observable
size change; identity guards are unchanged. Corrected173-case run and final
179-case run PASS. Five new modules AST PASS;3 native Arrow/Parquet+ACL fixtures
PREPARED/NOT_RUN, bringing F2 native writer/codec/union/package cases to15,
and the future matching worker suite to194. Published-wheel42-case regression
and real-user/actual source gates have NOT run. No native qualification claim.

Code-only source-closure inspection:200members/2144076expandedB/740115ZIPB
before final source-only cleanup. The ONLY dirty/untracked closure members
were this focused F2 group; no unrelated user changes were copied. This is
not the separately frozen executable source/config or a worker start.
F0 prep7 retains600CPU/128MiBread/8MiBout INSIDE the shared allocation;
after settlement total prep4500CPU/768MiBread/64MiBout, all worker starts0,
GET0, no pending reservation. Finite controller/config and real ordered
publication orchestration still need completion before F2 admission.

Read-only15Nov12:17:52UTC observation: same live A1/container/controller,
noOOM/restart0 and all186 source/ZIP pins unchanged. Forward reconciliation
charged13571.833658CPU-s/read67966475614B/temp8173666304B; no final acceptance
or consumer release yet. Volume free1112060538880B/root206800195584B;
active bindings/floors PASS. No raw/checkpoint cleanup or new background job.

## F2 — finite controller source complete; actual execution still gated

`f_finish_f2_control.py` now wires the existing original-source worker and
native publication modules into ONE finite, normal-slot lifecycle. An actual
live A1 returns WAIT before F2 reservation/registration/start. Only its
authenticated successful publication can supply the F2 predecessor pin;
external manifest drift is never adopted. F2 reserves before the existing
wheel/original-input preparation and starts at most one new data container.

The whole reservation is56600CPU/732.5GiBread/(52GiB+16MiB)output inside
F2's60000CPU/768GiB/56GiB, including600controller and6000publicationCPU.
With2400CPU of prior F2 preparation,59000CPU fits. The same worker performs
qualification and, only if measured whole remaining fit passes, the complete
original-source canonical stage. Worker24h/publication27h clocks remain
inside F's fixed seven-day deadline; no renewed A1 or capture quota.

Publication uses one aggregate offline1CPU/2GiB slice, exact installed wheel,
post-ACL physical witnesses, same-volume rename, both actual users' shadow
queries, a one-dataset CAS, and both post-CAS queries. The controller retains
unknown terminal reservations pending rather than manufacturing a clean
exit/refund; it stops only its own admitted work on an unsafe gate. Fixture
receipts never stand in for actual Docker/kernel/user/publication evidence.

188 generated stdlib tests PASS/zero skips/failures/errors, Python3.12.13,
actual session43871 exit0; wall2.140381s/CPU1.345956s/peakRSS45088KiB.
The first harness attempt stopped before tests because replacing socket's
class broke stdlib ssl import; an audit-hook network denial corrected only
the harness. An earlier187-case run and the final188-case run both PASS.
15 native fixtures and42 published-wheel regressions remain NOT_RUN; the
future complete matching worker suite contains203 cases. No heavy-slot
exception, original market-payload read, native acceptance or release claim.

Code-only closure remains206 members and below the4MiB expansion bound;
only this focused controller/publish/stage/test group intersects dirty source.
Functional source and exact execution config are committed separately before
activation. F0 prep8 retains600CPU/128MiBread/8MiBout, leaving total prep
5100CPU/896MiBread/72MiBout after settlement, worker starts0/GET0. No F2
worker/controller/runtime generation has started; A1 remains untouched.

## F2 automatic transfer — finite metadata queue, not another data start

`f_finish_f2_waiter.py` is a separate metadata-only queue with generated
fixtures, not a replacement A1 controller or a heavy-slot exception. Its
own transient unit stays in the shared build aggregate with0.25CPU/256MiB/
noSwap/64PIDs, but does NOT acquire the ordinary build-slot file lock while
observing A1. Source and a separately committed config must match before
its new private registration and F0 PROBE reservation.

Queue ceiling300CPU/256MiBread/4MiBout is INSIDE F0, not a new approval.
It reserves and ultimately retains the full debit. One pending reservation
serializes new F admissions; it does not cap/kill any other session. Actual
metadata observation is once/minute, mount/floors at least every five minutes;
runtime memory floor4GiB. It never opens original raw/Parquet/DB, calls a
provider, publishes, builds/installs or signals A1. A failed/unknown A1 or an
unsafe gate stops this queue with retained evidence, not a new data retry.

Only the authenticated successful A1 chain can complete the queue phase.
Then it settles that phase and execs Bobby's ordinary `primus-build --wait`
with the unchanged frozen F2 controller. The launcher also handles a
different session acquiring the slot during handoff. The F2 controller again
checks actual admission and reserves its own whole pipeline before input work;
source/config/state drift or insufficient remaining window refuses the start.
Queue handoff deadline21Nov06:50:38UTC leaves the whole27h F2 pipeline inside
22Nov09:50:38UTC; neither queue nor handoff renews that clock.

Four generated queue tests PASS/0skip (latest focused actual exit0,
chunk32b8b4), plus the earlier combined96-case stdlib run. These are source
fixtures, NOT actual unit/kernel/handoff evidence. The runtime unit has not
been claimed active by this source commit; actual activation/receipt follows
only after config freeze and prep settlement.

### Queue initial bootstrap failure and bounded client-profile correction

Actual initial unit `primus-hmd-okx-f2-queue-20261115.service` exited1,
MainPID0, invocation34a732c744a745fa87205ea1313c3a09; actual CPU8.459043s.
Systemd's address-family seccomp restriction implied runtime NNP, even though
the displayed NoNewPrivileges setting said no. Thus Bobby's existing sudo
client could not invoke the read-only volume guard. The queue stopped BEFORE
its runtime/reservation/F2 generation; no data worker/GET/CAS occurred. Keep
that failed unit/journal/config, rather than reset or relabel it. A private
failure receipt conservatively retains the FULL300CPU/256MiBread/4MiBout
bootstrap ceiling in F0; unknown actual read accounting is not called zero.

Corrective metadata diagnostic `primus-hmd-okx-fqueue-profile-check-20261115`
actually PASS: UID1000, private-network interfaces onlylo, kernel NNP0 and
exact active volume guard PASS; actual exit0/0.208CPU-s/0.762s runtime. Only
the LOCAL trusted queue/controller drops the address-family restriction; its
private network and fixed CPU/RAM caps remain. Data/native-reader workers
still require NNP1/cap-dropALL/offline/read-only profiles, unchanged.

Queue correction uses NEW `f2-waiter-r1` root, token, separately frozen config
and `primus-hmd-okx-f2-queue-20261115-r1.service`; no old unit/root reset.
Actual kernel NNP0 is now checked before invoking sudo. F0 prep10 reserves
300CPU/128MiBread/8MiBout inside existing caps for correction/diagnostic;
its full debit and all earlier costs remain. F2 matching203 source/config
and A1's186 source/ZIP members remain unchanged. The correction still may
handoff only through the original normal build launcher and authentic A1
success; it is not a new data-worker retry or broader system privilege.

### Actual corrected queue admission — 15Nov13:30UTC

The separately committed correction is NOW active, not merely prepared:
`primus-hmd-okx-f2-queue-20261115-r1.service`, actual MainPID1450565,
active/running, NRestarts0, actual CPU8.295779s and MemoryCurrent29937664B.
The queue's 13:30:09UTC receipt is `F2_QUEUE_WAIT`, actual predecessor
PID3773137 with the original A1 controller active. No F2 generation exists;
the queue explicitly reports worker_started=false/consumer_released=false.
This is metadata orchestration, NOT a native acceptance, a data-worker start
or evidence that F2/F3/F4/F5 have completed.

At the same read-only observation A1 is still FORWARD_RECONCILIATION,
18268.130410CPU-s/read70826527821B/temp11802791936B, peakRSS1532400KiB,
noOOM/restart0. All186 frozen source members and the original ZIP match.
Its own old authority and costs are untouched. Acceptance and release are
false; a running container's ExitCode0 is NOT treated as a clean terminal.

F accounting retains6600CPU/1664MiBread/96MiBout, including the full active
queue reservation. Exactly ONE pending F0 PROBE is expected while waiting;
all new data-worker starts remain0, GET0/response0/tempPeak0. Other new F
reservations remain serialized behind this queue; the queue itself does not
hold the ordinary build slot. On genuine handoff it settles its full debit
and execs the ordinary launcher; the frozen F2 controller performs fresh
admission and its own whole-pipeline reservation. No quota is borrowed from
A1 and no externally changed manifest is adopted.

Real escalated-host mount guard is ACTIVE_BINDINGS_VERIFIED. Available
volume1105174433792B/root206808567808B, free inodes42819530/76026961;
both remain above approved floors. No image, raw or checkpoint was deleted,
no consumer environment changed, no permanent updater enabled and no push
or merge performed. Corrected combined generated-source suite96PASS and
F2 source suite188PASS are retained;15 native F2 fixtures and42 installed
wheel regressions still require the future ordinary-slot execution.

### Whole-wait estimate correction — r1 cooperatively stopped, no A1 change

Read-only LOCAL-client measurement established why response sizes were not
enough for the queue model. Actual `/proc/self/io` rchar deltas were209662B
for docker inspect (18182B response),184395B for systemctl (52B response),
and1423349B for the volume guard (350B response). Reaped child startup IO is
included even with warm filesystem cache. At the original minute/five-minute
cadence,256MiB could expire well before the still-valid A1 horizon.

Only metadata queue r1 received cooperative SIGTERM after fresh actual A1/
queue checks. Its handler settled and retained FULL300CPU/256MiBread/4MiBout.
Actual r1 is terminal MainPID0/exit1/NRestarts0, CPU9.328371s; failure receipt
explicitly says QUEUE_STOP_RETAINED_NO_WORKER. No SIGKILL, state reset, payload
cleanup, A1 signal or new data-worker start. Its original config/unit/logs
and debit remain. F ledger has no global stop_reason; r1 termination is not
used to claim native success or create another A1 attempt.

New r2 controller adds admission-time WHOLE remaining wait fit with2x margin,
including every minute poll and five-minute full mount/ACL/capacity check.
At15Nov13:43UTC the modeled2549polls/511host checks cost834200CPU-ms and
5151653888readB with margin. Its new F0 PROBE reserves900CPU/8GiBread/4MiBout
INSIDE the unchanged10000CPU/64GiB/8GiB shared allocation. This is not an
increase of whole F authority, A1 quota or worker CPU/RAM. Actual queue cap
remains0.25CPU/256MiB/noSwap/64PIDs/private-network, with no build-slot lock.

The new queue handoff window ends17Nov08:11:09UTC: at most five minutes after
the ORIGINAL A1 deadline for observing an already timely receipt. It grants
NO extra A1 execution/publication time: predecessor authentication still
requires completion by17Nov08:06:09UTC. F's22Nov09:50:38UTC clock and the
whole27h F2 reserve are unchanged. Unfitted/late/nonfinite waits refuse before
reservation; no poll or guard is skipped to make the estimate fit.

Generated85-case suite PASS/zero skips/failures/errors, Python3.12.13,
session29744 exit0, wall1.714953324s/CPU0.560446778s/peakRSS35072KiB.
One CPU/512MiB AS/60CPU bounds; native imports/network denied. Includes new
whole-wait/early-unfitted-clock/unchanged-total-cap fixtures and existing
F budget, activation, predecessor, F3/F4 and shared daily/wire regressions.
These are NOT native qualification or actual r2 admission evidence.
All186 A1 pins and the separately frozen206-member F2 source/config still
match. F0 prep11 reserves and retains300CPU/128MiBread/8MiBout. New r2 must
freeze this source and a separately committed config before actual admission;
all prior costs are included, and no old worker or queue generation is reused.

### Actual r2 queue admission — 15Nov13:48UTC

Source31d5c50 and separate config829ae37 are committed; source ZIP
99499690f2285a35296eb75396424672239cb3278aa869660170f432e74474df,
161members, config9811839b75500f013fa615167109bf6d9be88d9f71b7d54fb3e8c1da6124198a.
Actual `primus-hmd-okx-f2-queue-20261115-r2.service` is active/running,
PID1582476/NRestarts0. Kernel cgroup confirms25000/100000CPU,
268435456B memory/noSwap/64PIDs, unchanged shared300000/100000CPU/8GiB;
onlylo is present and no ordinary build-slot FD is held. Its private actual
admission receipt records the real unit/profile, initial2545poll/510host
whole-wait fit,833000CPU-ms/5143265280readB with2x margin and durable budget.

Actual heartbeat is F2_QUEUE_WAIT against live original A1 PID3773137;
no F2 generation, native data worker, acceptance or publication occurred.
F accounting includes7800CPU/9.75GiBread/108MiBout with one expected pending
queue PROBE, GET0/response0/new workers0/no stop_reason. These include FULL
conservative reservations, not claims that7800CPU or9.75GiB was consumed.
Immediately before this receipt the whole F private namespace held19files,
226110logicalB/282624allocatedB/temp0; the additional receipt is small
metadata. Queue read allowance does NOT allocate8GiB on disk. Real mount
guard PASS; available volume1102751694848B/root206427258880B, above floors.
No new raw, image, consumer environment change, updater or push/merge.

## Remaining execution order

### Source-preparation coordination —15Nov2026, after r2 observation

The r2 ACTIVE observation above is historical. Only that metadata queue was
cooperatively stopped to settle its serial PROBE before F3/F4 source work.
Actual r2 is terminal MainPID0/exit1/NRestarts0, CPU7.920223s; its handler
retains the FULL900CPU/8GiBread/4MiBout, no refund/reset. The private append-only
CPU erratum preserves the original erroneous admission literal as non-evidence.
No A1/data-worker signal, raw deletion, manifest or endpoint change occurred.

F3 prep1 reserves1000CPU/256MiBread/16MiBout inside F3, worker starts0.
Four new artifact/reference source and test modules have52 generated tests
PASS, not native or release acceptance; see `OKX_F3_F4_PREPARATION_20261115.md`.
The exact A1 remains running at15Nov14:11:45UTC: FORWARD_RECONCILIATION,
20967.286526CPU-s/72510544527readB/13926420480tempB, peakRSS1532400KiB,
noOOM/restart0, acceptance/releasefalse. Its186 source pins and ZIP match;
F2's separate206-member closure/config remains unchanged.

At this observation F accounting conservatively retains8800CPU/10GiBread/
124MiBout including the pending F3 reservation; these are reservations, not
measured consumption. GET0/new workers0/global stop_reasonNone. F2 automatic
coordination must be restored in a NEW separately pinned queue generation
after source preparation; r2 is not rerun and no consumed authority renewed.

F3 source/test/docs commit1e65eb5 is focused and local, no push/merge.
Fresh matching52 tests PASS/zero skips/errors/failures, wall0.539194s/
CPU0.470039s/peakRSS34652KiB. Immutable f3-prep1-complete records its full
1000CPU/256MiBread/16MiBout debit,52-member source closure and append-only
queue CPU erratum. Native/wheel/user/publication gates remain false.

F4 prep1 then separately reserved1000CPU/256MiBread/16MiBout; the serial
ledger has exactly one pending preparation, no new data worker or provider
request. Its CREATE-only pinned-container profile and reused evidence checks
have77 generated tests PASS; this is not a started container/canary/timer.
See preparation guide for actual test measurements and remaining gates.

### Restore F2 queue after source preparation —r3

F4 source/test/docs commit13021f3 is local and focused; its immutable prep
receipt retains FULL1000CPU/256MiBread/16MiBout. Both F3 and F4 preparations
are source-only, not completed stages. No pending data worker was created.

F0 prep12 reserves300CPU/128MiBread/8MiBout to restore metadata coordination.
NEW r3 root/unit/config/token replaces neither the stopped r2 receipts nor
its costs. Source changes only the queue generation identifiers and adds a
regression against accidentally reusing r2; poll/guard cadence, caps, actual
profile and authenticated-A1/normal-launcher handoff remain unchanged.
Matching137 tiny generated tests PASS/zero skips/errors/failures:
wall1.853639s/CPU1.149085s/peakRSS38600KiB, Python3.12.13, native imports
and networking denied, one CPU/512MiB AS/60CPU. This is not actual admission.

Fresh whole-wait estimate with2x margin is824200CPU-ms/5084545024readB,
2513poll/504host checks, within the unchanged900CPU/8GiB/4MiB F0 queue cap.
The original17Nov08:06:09UTC A1 deadline and17Nov08:11:09UTC observation
cutoff remain fixed; F/old attempt budgets are not renewed. All186 A1 pins
and the frozen206-member F2 closure still match. Actual r3 start requires
this source and a NEW separately committed config, then prep settlement.

### Actual r3 bootstrap failure and explicit r4 launcher correction

r3 was submitted but NEVER reached its queue reservation/root: actual unit
MainPID0/failed/exit1/NRestarts0/CPU1.097257s. Exact unit log reports
F2_QUEUE_APPROVED_BOBBY_EXACT_PROJECT because the caller omitted the
non-secret PRIMUS_HMD_FINISH_F_APPROVED flag. No F2 start, manifest change,
new queue reservation or A1 signal. prep12 remains fully charged; an EXTRA
conservative300CPU/256MiBread/4MiBout failed-bootstrap debit is retained.
The failure unit/log/config/receipt remain; do not reset or relaunch r3.

NEW r4 source adds a pure exact launch_argv descriptor carrying the explicit
flag into both queue and inherited normal-launcher handoff. Config pins that
required environment field; the actual approval gate is not weakened.
NEW root/config/unit/token, unchanged poll/profile/whole-wait caps and clock.
F0 prep13 retains300CPU/128MiBread/8MiBout, inside the same allocation.
Matching139 generated fixtures PASS/zero skips/errors/failures,
wall4.079020s/CPU1.879082s/peakRSS38620KiB, native imports/network denied,
one CPU/512MiB AS/60CPU limits. Both186 A1 and206 F2 closures still match.
No claim of r4 actual admission until its independently observed live receipt.

### Actual r4 restored and verified —15Nov14:27:59UTC

Source e10b2fb and separate config6c829cf are committed. Source ZIP
3424c88be30ddecdcf001ab469f9cca2878ae6d5185595b8a912948a7ace59b4,
161members; config SHA
0db875540698b923b67f9e3c29466c85210f564800d58430212a4e6b2bcdea3b.
Actual r4 is active/running/MainPID1821271/NRestarts0, CPU9.570166s,
MemoryCurrent30969856B. Actual kernel confirms0.25CPU/256MiB/noSwap/64PIDs,
private network onlylo, unchanged aggregate3CPU/8GiB. Heartbeat F2_QUEUE_WAIT
against the exact live A1; private admission receipt records independently
collected unit/kernel/ledger/volume facts. No F2 data generation exists.

A1 still FORWARD_RECONCILIATION,22028.006596CPU-s/read73125291184B/
temp14667501568B, peakRSS1532400KiB/noOOM/restart0; acceptance/releasefalse.
Its186 source members/ZIP and F2's206-member closure/config remain unchanged.
All old queue/bootstrap/prep costs remain: F ledger11600CPU/18.75GiBread/
164MiBout INCLUDING the active queue reservation, not actual resource use.
Expected one pending F0 PROBE, zero new data-worker starts/GET, no stop_reason.

Actual volume guard PASS; free volume1099967741952B/root206419668992B,
free inodes42720609/76011590, comfortably above fixed floors. Before adding
this admission receipt, F's own control namespace held33files/263420logicalB/
360448allocatedB/temp0. No new image/raw/payload/venv or permanent timer;
generated fixture temporary directories were automatically removed. Retain
all original raw/checkpoints/failure/source/acceptance evidence. F remains
ACTIVE: F2 auto-handoff only after authenticated timely A1 success; remaining
F3/F4 actual canary/user/release and conditional F5 gates are not complete.

### Full F3 worker/controller preparation after verified A1 wait

The live r4 observation above is historical: r4 was subsequently stopped
cooperatively, only its main process, so the serial ledger could admit F3
source work without leaving all independent work idle behind a wait lease.
Actual terminal CPU10.285275s/MainPID0/NRestarts0; FULL900CPU/8GiBread/4MiBout
remains charged and all receipts retained. A1 remains unchanged/live; zero
new data-worker starts. Restore coordination with a NEW generation after
worker/controller preparation, never rerun/reset r4 or consumed budgets.

F3 prep2 reserves1500CPU/512MiBread/32MiBout inside its original allocation.
New full-period policy/held/replay pipeline and exact two-dataset reader-only
projection have67 matching generated tests PASS. These are source protocols,
not an actual worker, qualified wheel, source scan, user test or publication.
The F3 native worker/controller and its separate configuration are still
being prepared; no claim of an admissible or completed F3 stage. Details and
actual test/terminal measurements: `OKX_F3_F4_PREPARATION_20261115.md`.

F1 actual terminal/acceptance/publication -> F2 qualified canonical/native
reader -> F3 all70 disposition + causal ATM/held -> F4 actual commissioning
and scheduled cycle -> F5 six-group2025 pilot and capacity-qualified expansion.
Source/fixture preparation continues without changing live A1. No additional
provider requests, permanent updater, consumer install, raw retirement,
image build or Git push/merge has occurred in this initial round.

### F3 native source committed; restore only F2 metadata coordination —r5

Focused source commitcba767c adds the private wheel supervisor, NEW native
reader exec, measured original-group decode plan and exact offline CREATE
descriptor.61matching source fixtures PASS/0skip;124future native cases load.
Native payload/wheel/user gates and F3 host/release controller are NOT_RUN/
pending. F3 prep2 settled with FULL1500CPU/512MiBread/32MiBout, never a claim
that F3 executed or passed. All186 A1/206 F2 frozen members still match.

r4 is terminal and remains immutable. New r5 has a NEW root/unit/token and
separate source/config freeze; unchanged900CPU/8GiBread/4MiBout metadata
queue cap, fixed17Nov08:11:09UTC handoff deadline and actual timely successful
A1-only admission. It inherits the explicit approved F flag into the normal
primus-build --wait handoff. No new A1 or data-worker retry/clock/cap reset.
Preparation conservatively charges300CPU/256MiBread/4MiBout inside F0.
An append-only new receipt records the existing reservation after collision
with the OLD prep13 receipt name; the old receipt and reservation are not
overwritten/repeated. Exact new record: r5-prep-admission.json.

Queue/admission/activation/budget source suite43PASS/zero skips/errors/failures,
Python3.12.13,1CPU/512MiB AS/60CPU, native/network denied:
wall0.733328s/CPU0.852864s/peakRSS31844KiB. This verifies source only; actual
queue admission/guard/progress must be independently observed after launch.
The F3 controller and F4 actual commissioning remain pending, not published
endpoints or an enabled updater. No raw, image or consumer environment changed.

#### Actual r5 admission —15Nov2026 15:22:46UTC

Source9b3faeb/config4ceef89;161frozen members,
ZIP4c36dc55e5f703a0dbb43783f3387d3f29f3c7613465bbe5632642e1709ad0a5,
config9af9e6a0ac63694f45b0dd298a83d0907fd8d5685aee9ff7c9ee3335048947f1.
Actual MainPID2144843/active/running/NRestarts0, CPU7.856806s,
memory.current31019008B. Actual cgroup is the exact child of the shared
primus-build slice; cpu.max25000/100000, memory.max268435456,
memory.swap.max0, pids.max64. Observed F2_QUEUE_WAIT for the original live
A1 CID/PID3773137/controller3768968; no F2 worker started or manifest adopted.
An earlier bootstrap observation had no progress/reservation yet; this later
receipt independently verifies registration/reservation and actual progress.

Ledger has ONE pending F0 queue PROBE; all F2-F5 WORKER starts0, GET0,
stop_reason=null. Conservative total14,300CPU/29,527,900,160readB/
213,909,504outputB includes ALL full preparation/queue reservations, NOT
actual consumption. F0 uses8,400 of10,000CPU; F3 source preparation2,500 of
30,000CPU. Deadline remains22Nov09:50:38UTC; A1's own deadline/caps remain
separate and unchanged. Never borrow/refund old costs or renew the old queue.

Physical free volume1,094,036,824,064B/root206,393,417,728B, above305/105GiB
floors. Before adding this admission receipt, F metadata occupied417,792B
allocated/293,967B logical/42files/temp0. Compared with the earlier34file/
364,544B snapshot this is53,248B more allocated metadata, NOT new market data;
the host-wide disk delta includes the separately running A1 and other jobs.
No image/payload/venv was created by this source/queue round; generated fixture
TemporaryDirectories were removed automatically. Original inputs/checkpoints/
raw and all failure/source receipts remain. Exact private evidence:
r5-actual-admission.json. Goal F remains ACTIVE, not complete.

Read-only status command after activation:

```bash
cd /home/bobby/historical_market_data
python3 -I -B -c 'import json,sys; sys.path.insert(0,"/srv/primus/src/historical-market-data"); from tools.okx_overnight.f_finish_activation import status; print(json.dumps(status(),indent=2))'
```

It inspects the exact A1 and reads F accounting; it does not start work, update
a cursor, refresh a pin, grant acceptance or activate any service.
