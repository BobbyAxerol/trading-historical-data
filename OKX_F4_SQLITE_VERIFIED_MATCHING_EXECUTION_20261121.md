# F4 SQLITE-VERIFIED MATCHING — execution

Owner approved the exact card at f92e85d. First clock: 1795255137
(2026-11-21 09:58:57 UTC); hard end 1795261137 (11:38:57 UTC).
No clock, debit or consumed start is reset.

Original PREP: 2,000 CPU-seconds /32 GiB read /1 GiB output /1 GiB scratch.
Append-only CPU caps: finite 188,000; stage F4 114,000; whole F 346,000 seconds.
All non-CPU limits and old terminal evidence remain unchanged.

Sequence: exact authority/predecessor checks → context/name preflight and fixtures
→ freeze/native74 (2 GiB) → same-ZIP native75 (1 GiB) → actual finite matching
→ actual ongoing matching → complete 14-term pricing and settlement/report.
At most four container starts, no retry. Every failed gate stops subsequent work.
Offline only: zero GET, market starts, publication or updater activation.

Source repair predecessor: bec24fdb4811646696006d31bb298997058cf6b685418a808ba6dd8a3031b26d.
Failed recovery predecessor: 62ade2c13621a7f9943312b3cbda90537a43fae205a8fb471ecd4577ae88c668.
Native configuration hashes and actual results are appended before/after execution.

## Admission result — BLOCKED before reservation

Source preparation commit: `9a4c7c6`. The single activation command used the
ordinary Bobby `primus-build` slot, then enforced its own 1 CPU/2 GiB profile.
It exited 1 at `F4GUARD_CURRENT_MONITOR_NOT_HEALTHY`, before creating the new
root, installing authority, reserving PREP or starting a container. This is
not a SQLite/native/matching test failure or a qualified source release.
Per card §9, no activation retry or successor execution was performed.

Read-only observation at epoch 1795255466.3324468 (10:04:26 UTC):

- Monitor source SHA256: `105f23752a467dbeb0c21697428bc205a43545381b34c9c3411e18878a4e4324`.
- Sample updated 10:04:00 UTC, age 26.332 s; source captured/stable.
- Channel status `pass`, operational status `blocked`, healthy false.
- Blocked controls: `expected_heartbeats`, `collector_exit_alert`.
- Manifest unchanged: `f3484d82bf50598f31e14d78a6a8bd2b5227bddbfd8aceb80b755a6d7f1d3cad`.
- New root absent; new immutable authority absent; reservation rows for the
  new token = 0; pending original-ledger reservations = 0.
- Finite charged CPU remains 185990.367 s, cap 186000 s; stage F4 remains
  111544.812 s, cap 112000 s. Approved larger caps were NOT activated.

Follow-up bounded heartbeat inspection found 12 active datasets: 11 fresh
`ok`/`sleeping`; `vn_equity_1d` had status `error`, updated
2026-11-21T09:34:29+00:00, about 30.72 minutes old (threshold 20 minutes).
Retained error: `API request failed: Expecting value: line 1 column 1 (char 0)`.
The collector container is Up; that alone does not prove successful API work.
No VN service, heartbeat, registry, monitor threshold or alert was changed.
An auxiliary read-only helper could not import PyYAML in the reader venv;
no dependency was installed. The heartbeat check used stdlib instead.

Native74/75 starts = 0; matching starts = 0; GET = 0; full new pipeline price
UNKNOWN; updater remains uncommissioned. Earlier 119 passing fixtures are
predecessor evidence only, not a test run of this new integration.
Planning/admission CPU was not independently metered, so actual total cost
is UNKNOWN, not zero; no nonexistent reservation was claimed as settled,
and no old cost was refunded/reset. The new source remains unqualified.

Next prerequisite is resolving the genuine VN daily alert, then an explicit
fresh admission window consistent with the no-retry/fixed-clock contract.
Do not reopen this failed admission, reset its first clock or waive monitor
controls to make the offline result green.
