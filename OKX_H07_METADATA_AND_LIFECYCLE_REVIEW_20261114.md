# H07 — actual metadata/expiry review,14Nov2026

## 1. Status and authority

READ_ONLY_METADATA_AUDIT_PASS / BOUNDARY_SOURCE_FIXTURES_PASS under the ordered
auto-approved goal. NOT full H07 acceptance, a new consumer release, factor
vintage certification, executable-chain proof or a runtime retry. Both actual
DR1/V06 workers remain independent and unchanged. No new clock/start/timer.

## 2. Objective

Close measurable published-data readiness before the H07 payload/user gates:
all60 released native day reports, causal index-window coverage and nominal
expiry/held-leg boundaries. Independently research the70 daily exclusions;
do not infer corruption or first-ever listing from the current registry alone.

## 3. Scope and non-goals

Only immutable public JSON metadata, two pinned small retained quarantine
reports and official OKX documentation. No raw/Parquet read, database opening,
provider API capture, current-factor backdating, source rewrite, ACL/CAS,
consumer install, image/build, deletion or change to a live/frozen closure.

## 4. Exact inputs and measured envelope

Full machine-readable receipt:
[OKX_H07_METADATA_INVENTORY_20261114.json](OKX_H07_METADATA_INVENTORY_20261114.json).
It records pins, limits of the claim, actual counts and process measurements.

- Manifest `dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8`,
  readback unchanged after all60 reports.
- Native book bundle `30819a5c6fd804f67a12421fa6d0db2b7750693086d7f24c00351c48069ced84`.
- Reference bundle `fa3b8ad3b99de98fbdeddaac7543848f72a504867daf6596875c5f19631aea3e`.
- Sorted60-path/content-hash inventory
  `1a1eb894202738f109362cda39fabda099ad4a276aa4708bb10ad382361d06f8`.
- Diagnostic hard bounds90wall/45CPU-s/512MiB address space/384MiB metadata
  reads; one stdlib read-only process, no heavy-test slot or market API call.
  Actual6.324wall/5.475CPU-s,95,288KiB peak RSS,275,529,284B logical JSON reads.

All file identities/sizes/times checked before/after bounded reads and every
day's content hash matched the public bundle. These are NEW metadata checks,
not a claim that every Parquet message was freshly re-read in this round.

## 5. Detailed guide

Follow implementation_plan H07/H10 and the unified detailed guide H07,
sections21,24,29. Native versus economic/quote semantics remain those in
[the published Q reference and ATM guide](OKX_Q_REFERENCE_RELEASE_AND_NATIVE_ATM_GUIDE_20261112.md)
and [native R release](OKX_NATIVE_ETH_CONSUMER_RELEASE_20261111.md).
The publication successor is separately pinned in
[DR1-P1](OKX_DR1_PUBLICATION_PACKET_20261114.md); nothing here changes its ZIP.

## 6. All60-day results and deliverables

| Released family | Day reports | Member-days | Rows declared by freshly hash-verified reports |
| --- | ---: | ---: | ---: |
| ETH coin options |30|23,910|1,008,050,524|
| ETH coin delivery |30|181|150,020,715|
| Total |60|24,091|1,158,071,239|

2,649 distinct native IDs across05Oct–03Nov2026 UTC. For BOTH families, the
30 day intervals are adjacent/non-overlapping. Every member is PASS, bound
to the exact public bundle/day reference, with source bounds/snapshot/group
indices and member row totals consistent; rejected-member sets are empty.
This reconciles published metadata, not a new full payload audit.

The accepted ETH-USD1m reference has43,201 rows from04Oct23:59 inclusive to
04Nov00:00 exclusive: complete30-day book window plus past-minute preroll.
The separate10,081-row first2025week remains a distinct interval, never a
continuous2025–2026 bounding box. Reference/book selection pins agree.

Deliverables: the JSON receipt, this review and
`tests/test_okx_h07_expiry_selection_boundaries.py`. No production reader or
layout was changed, and no permanent duplicate ATM lake was created.

## 7. Nominal expiry and held-leg findings

The source clock is archive PUSH time, not exchange execution time. Member
last timestamps extend to/after the native-ID nominal08UTC expiry in2,002
option member-days and1delivery member-day. Maximum tails are16,079ms and62ms
respectively. This is not, by itself, a corruption or post-expiry fill proof.
Retain the original data/clock semantics; do not silently trim/correct it.

Regression confirms native ATM selection stops admitting a contract at its
nominal expiry even if later push messages exist. An outside-band held leg
remains pinned until the requested end, but hold intervals cannot cross expiry
without explicit lifecycle handling. An expired/missing held ID yields an
explicit unavailable condition, never an automatic liquidation order.

Many members' first observed messages are after UTC midnight:20,988 option
and145delivery member-days. Observed presence must not be backdated; a future
bootstrap cannot qualify an earlier held request. Inventory preflight still
does NOT promise continuously fresh/executable quotes. Existing payload
hash/replay/quote-age checks own those decisions at read time.

Whole-month held preflight may need an explicit larger metadata READ budget:
the30 option day JSONs total264,577,092B, exceeding the default64MiB even though
only one day dictionary is retained at a time. `max_metadata_bytes` is an IO
budget, not permission to materialize all month/chain books into RAM; its
existing upper bound is512MiB. Narrow per-strategy intervals/IDs where possible.

## 8. Source regression and actual boundaries

40 tiny stdlib tests PASS/0skip,0.657s, existing Bobby Python3.12. Seven new
fixtures cover inclusive ATM boundaries, both C/P, late expiry tails, held
outside corridor, exact expiry end, no forced close, late first observation
and rejection of future-only bootstrap. Existing native selection, option
contracts, continuation and70-series quarantine regressions are included.
They are synthetic source fixtures, NOT an actual-user/payload certificate.

## 9. Independent official listing evidence — research, not unquarantine

Retained audit SHA `be6561cc85fbcd1bb3132015db5518f770e973cb9dbc217c698c17be01656d36`
and probe SHA `21adc016d0a6e97031c720bbf4695b36cee3fe49c0660f35f8e27e2217830ade`
remain unchanged:66SPOT+4FUTURES exclusions. Current spot listing timestamps
cluster at29Jan2021, but that is not independent historical identity proof.

- **AAVE-USDT:** official OKX announcement specifies spot trading at
  22Oct2020 06:00UTC (`1603346400000`), earlier than the retained conflicting
  page's first23Oct2020 bar and current-registry29Jan2021 time. The same
  announcement describes LEND→AAVE migration; do NOT turn this into authority
  to relabel/rescale earlier LEND history. This is a useful independent
  historical-listing candidate, not a corrected canonical registry yet.
  [Official migration/listing announcement](https://www.okx.com/en-us/help/okx-completed-the-token-migration-from-lend-to-aave).
- **1INCH-USDT:** official25Dec2020 announcement describes the pair, but the
  trading activation is conditional on deposit requirements. Do not invent an
  exact start time from the deposit timestamp or article date. Its26Dec2020
  retained bar is a research lead requiring further reconciliation.
  [Official listing announcement](https://www.okx.com/en-us/help/1inch-1inch-now-available).

These pages were researched14Nov2026, not observed in2020. No HTML/source-body
checksum or continuous legal-entity identity proof is claimed. A search hit,
article date or common listing cluster does not by itself clear all66 masks.
The current API documents `listTime` as listing/auction/pre-open time, not a
historical instrument-vintage archive; do not label a migration hypothesis as
provider-confirmed. [Official instrument semantics](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-instruments).

### Additional official pair-specific candidates —14Nov2026

Read-only parallel research and main-agent verification found two more exact
spot activation schedules; the pinned retained audit SHA above was rechecked.

| Series | Official USDT spot activation | Retained conflicting first bar / count |
| --- | --- | --- |
| SOL-USDT |30Sep2020 10:00UTC (`1601460000000`)|01Oct2020 (`1601510400000`),120conflicting rows |
| UNI-USDT |17Sep2020 02:30UTC (`1600309800000`)|18Sep2020 (`1600387200000`),133conflicting rows |

[Official SOL schedule](https://www.okx.com/en-us/help/solana-sol-now-available)
distinguishes USDT from the later BTC/ETH pair activation. The
[official UNI schedule](https://www.okx.com/en-us/help/uniswap-uni-now-available)
distinguishes spot activation from deposits. Neither is a conditional AVAX-like
deposit-threshold date. These are pair-specific listing candidates, NOT a
provider correction to the current29Jan2021 registry or proof of uninterrupted
native-ID/legal-product validity across the whole conflict interval. No
source-body archive/hash or historical knowledge-time vintage is claimed.
Do not invent valid_to_ms or legal_scope to satisfy the planner. Full-series
reconciliation and evidence qualification remain required; all70masks stay.

## 10. Remaining gates and execution order

1. Keep DR1/V06 running unchanged; genuine full acceptance precedes P1.
2. After publication/admission, actual bounded payload/user checks must verify
   the selected entry+held routes and stale/empty/gap behavior; do not replace
   these with the metadata count or the stricter unqualified auto-chain.
3. Qualify independent listing/lifecycle evidence and reconcile WHOLE affected
   source series with old vintages retained. No dropping pre-listing rows to
   pass. Four delivery conflicts still need actual dated-contract/expiry proof,
   never an alias, another expiry or current registry alone.
4. Then qualified incremental and measured H09A. BTC/pre2025 books stay deferred.

## 11. Exit criteria and stop

This read-only scope passed only the stated metadata/fixture gates. Full H07
still needs the actual checks/evidence above. Wrong/missing pin, report/member
inconsistency, future/stale reference, unresolved held coverage or insufficient
source identity must fail closed; never change existing public authority.

## 12. Handoff and cleanup

70 daily series remain quarantined;0cursor advances/row rewrites/deletions.
No venv/kernel/manifest/timer change, new runtime worker or image. This round
created only small code/docs/evidence files, with temporary fixture files
removed by their test context; no market-data cleanup target was authorized.
