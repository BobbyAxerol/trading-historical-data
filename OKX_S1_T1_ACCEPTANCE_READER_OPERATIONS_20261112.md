# S1/T1 — acceptance, bounded reader and incremental source

Latest sequence approval and measured quota risk:
[S1/T1 completion packet](OKX_S1_T1_COMPLETION_PACKET_20261112.md).
Precision continuation: [source diagnosis, explicit profile, checkpoint
reuse and approved ONE-r3 card](OKX_T1_PRECISION_RECOVERY_20261112.md). Old 172-test
evidence below belongs to predecessor source, not proof of the new profile.

## Implementation card — owner-approved source-only continuation

1. **Status:** source implemented; matching-source regression **172 PASS**, zero
   skips, 9.872 seconds on 12 November 2026. Runtime acceptance remains separate.
2. **Goal:** remove source-side blockers while the frozen T1-r2 worker runs.
3. **Scope:** immutable candidate acceptance, additive non-book reader and finite
   incremental orchestration. No live payload scan, GET, image, publication,
   environment installation, scheduler activation or raw deletion.
4. **Inputs:** existing HistoryJournal, project_snapshot, exact numeric archive
   candidates, trusted candidate hashes and caller-owned resource/authority guards.
5. **Guide:** [continuation §§4,7–10,17,19](OKX_H06_H10_CONTINUATION_20261112.md),
   [H06/H07/H10 tracker](implementation_plan.md), unified OKX guide §§18,20,22,
   26,28.7–28.11. Existing snapshot_catalog staging/CAS design remains unchanged.
6. **Artifacts:** acceptance module, public-storage-only reader, incremental
   source, synthetic fixtures and consumer instructions in this document.
7. **Order:** fixtures/source → normal-slot regression → focused local commits;
   later, clean writer checkpoint → approved full acceptance/benchmark → release.
8. **Tests:** exact Decimal, gaps, duplicate/revision, schema/unit/provenance,
   immutable pin, keyset cursor, owned byte-bounded chunks, recovery-before-GET,
   finite quotas and sanitized heartbeat/alerts. Fixtures are not source proof.
9. **Resources:** normal primus-build slot for dependency tests. No exception,
   new runtime budget or alteration to r2's 18:00 VN deadline/quota is implied.
10. **Exit:** source/fixtures ready with actual results; private candidates are
    not published releases. Current installed SDK and accepted endpoints unchanged.
11. **Stop:** source/pin drift, unresolved conflicting revision, unsafe path,
    size/time/IO guard or test refusal: retain evidence, never bypass/reset.
12. **Handoff:** full-period acceptance, real benchmark, source proof, two-user
    ACL test and manifest publication must wait for their gated execution.

## Contract decisions

- Additive proposed dataset `okx_nonbook_history_v1`, reader contract
  `hmd-okx-nonbook-history-v1`; no redefinition of released Q/reference endpoints.
- Reuse the existing exact history Arrow schema and Zstd Parquet. Derivatives
  quantity stays CONTRACTS; spot quantity stays base currency. No current ctVal
  backdating, inferred CLOB mechanism, fill simulation or observed-publication claim.
- Reuse fixed-revision `project_snapshot` for API journals. Archive candidates
  need cross-file reconciliation: equal duplicates may share one locator, but
  conflicting values block acceptance rather than silently choosing the last file.
- Prepare one bounded immutable SQLite **public shard index**, not an event-sized
  public index or access to private capture SQLite. Dedupe/sort locators and input
  hardlinks stay private; compact exact rows into sorted Zstd canonical shards.
  Failed shadows/evidence are retained; no source deletion is performed here.
- Only explicit expected 1m intervals can be certified continuous. Trade silence
  and dated-contract listing/expiry boundaries are not fabricated missing minutes.
- Candidate status stays private. A later approved publisher must validate actual
  source/schema/unit overlap proofs, complete inventory, hashes and user ACL, then
  use existing retained-snapshot catalogue + manifest-lock/CAS machinery.

## Execution evidence

- Actual normal-slot regression: **172 PASS / zero skips / 9.872 seconds** via
  `/usr/local/bin/primus-build -- /home/bobby/pool_alpha/.venv/bin/python -B -m unittest`.
  Modules: nonbook_acceptance, nonbook_reader, history_operations, nonbook_contract,
  history_snapshot, nonbook_archive, history_ingest, history_storage,
  history_batching, core_history, reference_reader, reference_release,
  snapshot_catalog, supplement_plan, supplement_s1, storage_manifest,
  data_loader_parquet (all under `tests.test_okx_`, except the last two).
- Focused predecessor: 55 PASS / 5.255 seconds; tiny stdlib checks passed too.
  Initial slot refusals/queued timeouts started no tests; no exceptional unit or
  other-session intervention was used. Existing installed environments unchanged.
- Focused local commits: `abc5c0c` acceptance/schema; `5c3c685` reader/consumer
  contract. Operations, fixtures and this evidence are the next focused commit.
- Collector schema/digest files remain **unchanged**: frozen ZIPs enumerate
  collector-only source. The installed-reader schema mirror has identical factory
  AST/columns and is regression-tested, without a collector import in the wheel.
- Actual background check: r2 **STOPPED_RETAINED_NO_AUTOMATIC_RETRY**, 87/248
  accepted files, 2,865,483 rows; all eight pilot overlap gates PASS. Failure:
  `numeric value needs a new exact precision profile`; container exit1,
  OOM=false, restarts0. 88 raw files captured, accepted87 plus failed partial
  retained. Original source11d336b/ZIP841e7402... and all quota/deadline unchanged.
- This continuation did not scan market payloads, GET, restart capture, create
  runtime market data, build images, install environments, prune or publish.
  No full-period acceptance, actual large-data benchmark or new release claimed.

Next dependency: diagnose the failed native value with bounded source evidence,
choose a reviewed exact precision/schema profile (never silent rounding), then
seek the necessary one-use retry/deadline authority and reuse the 87 checkpoints.
Only after complete source inventory: approved full acceptance/benchmark,
two-user installed-wheel/ACL checks and retained-catalogue + manifest-lock/CAS.

## Consumer and operations handoff

[Bobby/Thanhvuong consumer contract](docs/OKX_NONBOOK_CONSUMER_CONTRACT_V1.md)
describes exact units, availability, query bounds and cursor behavior. Installed
environments stay unchanged; additive source export is not manifest publication.

H10 source uses `incremental_window` from a **certified completed-through boundary**
with 5-minute overlap, closed-minute lag and bounded catchup; it does not advance
from the latest event alone. `gap_windows` proposes bounded missing-minute repair
requests without filling data; trades use closed UTC+8 daily archive planning.
`capture_cycle` reuses HistoryJournal and stable capture IDs, reserves attempts/
response caps durably before GET, recovers pending responses first, records native
revisions and refuses to reset policy or treat source-empty/page-cap as completion.
Network failure emits a sanitized code and defers retry; it does not retry in a loop.
All real fetch/alerts remain caller-supplied and externally authorized; no service,
timer or webhook is activated. Existing fixed snapshots/catalogue remain the only
release path; these primitives do not replace or automatically invoke them.

Future runtime packet must bind transport request/rate/deadline/CPU/disk guards,
durable capture receipts, whole-attempt accounting and a finalization reserve.
Acceptance exposes separate source-read, private-sort, public-index and canonical
payload caps; two-page LRU limits memory but can amplify reads on interleaved
inputs. Measure this amplification and temporary sort space on the completed
dataset before increasing caps or starting longer history. No speed/RSS claim is
made from synthetic fixtures.
