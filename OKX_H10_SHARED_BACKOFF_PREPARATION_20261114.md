# H10 — durable shared backoff source correction,14Nov2026

1. **Status / authority:** SOURCE_FIXED_NOT_ACTIVATED within the owner-approved
   ordered completion goal. No new canary, runtime ledger, worker, provider GET,
   controller registration, timer, publication or permission change. Consumed
   N204's native entry points remain withdrawn and cannot run this code.
2. **Objective:** prevent independent REST/venue/liquidity cycles from ignoring
   another cycle's HTTP429/5xx/business-rate-limit Retry-After. Shared request
   spacing alone is not a shared provider backoff or successful commissioning.
3. **Scope / non-goals:** prepared shared ledger, fsynced JSON wire/recovery and
   dense/event cycle deferral. No reader fix, data migration, catchup, old quota
   reset, raw prune, environment/image or other-project/deployment change.
4. **Inputs / prerequisites:** current source primitives only and generated
   temporary SQLite/injected transports. Runtime use still needs relevant real
   acceptance/publication, actual pinned-image/kernel evidence, finite packet,
   ordinary build slot/leases, exact source/volume/monitor/remaining guards.
5. **Guide / reuse:** implementation_plan H10, N2 card N204 items6–12 and
   OKX_S1_T1_ACCEPTANCE_READER_OPERATIONS_20261112.md. Reuse DailyLedger and
   JsonWire; do not create separate per-service quotas, retry loops, frontier
   registries or a parallel collector. All future services must share this
   ledger for ALL GET admissions, including catalogue/archive paths.
6. **Files / deliverables:** tools/okx_overnight/n04_budget.py, n04_wire.py,
   n04_cycle.py and the corresponding three source-fixture modules. Schema
   policy V2 includes sanitized backoff rows. Old default policy V1 is NOT
   rebound; mismatched-policy or missing-backoff-schema DBs are rejected before DDL/
   journal-mode writes. No existing runtime ledger was opened or upgraded.
7. **Observed defect / execution order:** the retained-source fixture returned
   HTTP429 Retry-After3s, then another ETH route reached injected transport
   after1010ms:two mock calls, pending0. Correction: raw+receipt fsync → persist
   original-observation cooldown → settle original GET. A new GET during the
   shared hold defers before reservation/transport; bounded offline work may
   still proceed under its separate existing caps. No actual network was used.
8. **Coverage / tests:** shared route/cycle/reopen and UTC rollover; exact
   Retry-After rounding; HTTP429/5xx/50011/50040; crash before cooldown commit
   or after commit/before settlement; malformed/sanitized error handling;
   immutable repeat recovery; unchanged old costs/bindings/schema; dense cycle
   deferral without frontier advance; withdrawn native-runner rejection. See
   measured results below. Generated PASS is NOT actual commissioning.
9. **Resources:** stdlib/SQLite/injected-transport fixtures, before imports
   1CPU affinity/512MiB address space/20CPU-s/40wall-s, socket connect denied.
   No shared-heavy slot bypass, market-data payload scan, old DB access or
   background runtime start. All preparation/check costs remain distinct from
   consumed N204/DR3/R1/M1 budgets; no spent reserve is refunded or reused.
10. **Source exit / actual remaining gate:** source regression and focused
    commits only. Actual container-profile canary, published-overlap/revision/
    pending/source acceptance, new policy registration, real user/alert checks,
    backlog/growth simulation and exact unit installation remain NOT_RUN.
    Never use the former unqualified native canary as commissioning evidence.
11. **Stop / recovery:** unknown/incomplete network evidence retains its FULL
    pending reservation. Recovery uses original observed_ms, not now+delay,
    and cannot shorten/extend an existing token's cooldown. Expired hold is
    not EOF, new budget, a cursor advance or authority to restart a worker.
    Policy/schema/binding drift stops before DB mutation. Retain old receipts,
    raw, costs and failure evidence; no automatic migration/deletion/retry.
12. **Handoff:** after actual acceptance/publication and pin-holder quiescence,
    prepare a separately committed finite pinned-container commissioning packet
    with V2 policy and full old-cost preservation. Only successful complete
    runtime commissioning may enable the three approved N2 timers. Current
    source correction neither installs nor enables any service.

## Measured source results and retained harness correction

First79fixture run:78passed/oneERROR from a new fixture referring to nonexistent
HistoryRequest.path; the existing source correctly uses PATHS[request.kind].
No canary/GET/worker failed or retried. The fixture was corrected; source
limits/counters were not loosened. Measured3.983074wall/1.674338CPU-s,
VmHWM31900KiB. Preserve this failed fixture observation, not a runtime failure.

Then80fixtures PASS/zero skips,1.320416wall/0.674873CPU-s,
VmHWM32076KiB/VmPeak54184KiB. An additional policy-digest immutability fixture
is included before the final focused commit; its final81fixture measurement
is recorded separately below. No Arrow/native data/profile acceptance follows.

Legacy read-only diagnostics can report missing backoff as
LEGACY_LEDGER_NOT_COMMISSIONABLE with retry_not_before=None, never fabricated
zero. They must retain the old exact policy digest/source, not rewrite it to
the current policy or open a consumed DB through the new writer constructor.

## Final committed-source qualification and actual runtime observation

Source commit4c86d9f:81generated fixtures PASS/zero skips,
1.393061wall/0.691689CPU-s,VmHWM30408KiB/VmPeak53148KiB. Default V2 policy
SHA256 `3c6fe357b70fa7432150e7f34ebef53fa69f89578f3bc0fb55c26c2f1d744584`.
Future explicit custom policy must separately bind the reviewed V2 source and
backoff semantics; a matching arbitrary digest is not commissioning authority.

After the source change, all126DR3 and128R1 frozen members and both ZIP hashes
independently MATCH. Actual DR3 containered0f49a5... remains running/noOOM/
restart0 in FORWARD_RECONCILIATION, acceptance_pass=false. R1 service remains
active/MainPID3886077. All three exact N2 timers are actually not-found/inactive.
Canonical manifest staysdfdf36ca...; no updater/publication unit was started.

At this observation root available205698727936B and volume1132015620096B.
No large artifact or market data was created/deleted by this preparation;
ongoing DR3 working-space growth is not attributed to these tiny source tests.
