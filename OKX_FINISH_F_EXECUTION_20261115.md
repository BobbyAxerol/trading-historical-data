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

## Remaining execution order

F1 actual terminal/acceptance/publication -> F2 qualified canonical/native
reader -> F3 all70 disposition + causal ATM/held -> F4 actual commissioning
and scheduled cycle -> F5 six-group2025 pilot and capacity-qualified expansion.
Source/fixture preparation continues without changing live A1. No additional
provider requests, permanent updater, consumer install, raw retirement,
image build or Git push/merge has occurred in this initial round.

Read-only status command after activation:

```bash
cd /home/bobby/historical_market_data
python3 -I -B -c 'import json,sys; sys.path.insert(0,"/srv/primus/src/historical-market-data"); from tools.okx_overnight.f_finish_activation import status; print(json.dumps(status(),indent=2))'
```

It inspects the exact A1 and reads F accounting; it does not start work, update
a cursor, refresh a pin, grant acceptance or activate any service.
