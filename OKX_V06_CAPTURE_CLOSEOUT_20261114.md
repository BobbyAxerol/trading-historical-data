# V06 capture closeout and bounded delivery-source diagnostic

## 1. Status / authority

The owner-auto-approved ordered H06/H07/H10 goal remains active. Capture 3
is genuinely terminal, not accepted: exact container
`796b13d9c13c54e97d0b7d34295f42d41ed9a18e2dec9533561363ff474a4bff`
exited 0 at `2026-11-14T17:55:23.129749368Z`, no OOM, restart count 0.
No fourth capture, old quota reset, publication or timer is authorized here.
This card registers ONE tiny read-only source diagnostic, not full acceptance.

## 2. Objective

Resolve whether suspicious pre-2026 delivery timestamps are merely summary
metadata or actually occur in the retained native responses, before designing
the full V06 audit. A witness does not prove historical instrument identity.

## 3. Scope / non-goals

Exactly eight already-retained JSON pages for four explicit ETH delivery IDs;
zero GET, SQLite/Parquet access, source mutation, compaction, CAS, environment
change or cleanup. No assumed listing date, continuous-alias substitution or
deletion of older rows. DR3 keeps its exact live source, checkpoint and budget.

## 4. Inputs / prerequisites

Private root: `state/okx_historical/phase_venue_compat/20261114-v06-v1`.
Result `attempt-3/result.json` SHA256:
`ad827fb55b8a07577de746d165495dd0bee4977b1f71c7c504692a6d44dab513`.
Registration SHA256:
`4d26ea1da35f57e378fc1a98ed9a554ace002658973b98ce7cd9b246a7098650`.
Frozen full plan SHA256:
`53e67223fd5cd6b4747a247f9d5943b3b42449d6073c06151d03f6c2e98787b9`.
Canonical manifest read pin remains `dfdf36ca6679109f7f6ebe87bdaeab3d0fb81b8c1d21974dc28a332ca9038ef8`.
Require a fresh exact-ID clean terminal check before and after the diagnostic.

## 5. Guide / reuse

Follow [V06 acceptance](OKX_V06_READ_ONLY_ACCEPTANCE_PREPARATION_20261114.md),
the unified guide H02/H06/H07/H10 and the ordered completion goal. Reuse
`MinuteRequest`, `request_binding`, the original JSON envelope and native
normalizer. Do not open a writer or use a current registry as old listing proof.

## 6. Deliverables / exact page allowlist

Paths are `capture/minute/<binding>/page-<six-digit ordinal>.json` only.
Ordinals deliberately include page 0 and the last nonempty candidate before
the retained empty terminal page; these are diagnostic candidates, not a
journal-qualified committed-page inventory.

| Native ID | Binding | Ordinals |
| --- | --- | --- |
| ETH-USD-260828 | `6c552b3dfdc6cd41ccda2ed1957c9664f20af73c1685b57bcdb3d2fb3d09f8ab` | 0, 46 |
| ETH-USD-260904 | `cb86beade97c6a63629aeb320cda7560e9470786ba44a34970c763afa75e1d56` | 0, 7 |
| ETH-USD-260925 | `e1929af63ba2b3046ba7af2d4b0c0964994ed69645b7aec88d99ae6ce392a533` | 0, 83 |
| ETH-USD-261030 | `dba72f1774d99a50993e9964c67b5f7e28a4b28a1dd73df456341792a7df3c89` | 0, 83 |

## 7. Ordered execution

Commit this exact admission after rechecking both frozen source closures/ZIPs
and seven DR3 startup pins. Run one stdlib-only bounded read-only diagnostic:
verify terminal/result/registration/plan/manifest, derive each request binding
from the frozen plan, anchored no-follow regular-file reads and before/after
integer identity checks, decode one <=300-row response at a time, verify its
envelope and native quantities, report actual selected timestamps and bounded
same-time native-row comparisons. Recheck all identities/pins/terminal. Record
fresh raw hashes as diagnostic witnesses, explicitly NOT DB-reconciled hashes.

## 8. Tests / evidence

This is a tiny read-only diagnostic, not a new acceptance implementation or
replacement for the existing 143 source fixtures. Runtime assertions enforce
the input pins, exact eight-path allowlist, bounded native profile and no source
writes. Actual diagnostic results are NOT_RUN at registration and will be
appended below without rewriting the original terminal evidence.

## 9. Finite resources

ONE host diagnostic, one CPU affinity, 512 MiB address space, 20 process CPU
seconds / 60 wall seconds. At most 8 MiB explicit file reads including metadata,
at most 4 MiB per raw envelope / 2 MiB response / 300 native rows. At most 1 MiB
stdout/report, no temporary output; meter process rchar/CPU/peak RSS separately.
This tiny stdlib read-only diagnostic does not occupy or bypass the ordinary
heavy slot held by DR3. No new container or worker, no retry or old quota use.

## 10. Exit criteria

Witness whether native rows themselves have the old timestamps, together with
exact original-request binding, fresh hashes and source identity limitations.
All `data_accepted`, `source_history_complete` and `consumer_released` remain
false. Full journal/current-event/grid/lifecycle/accepted-overlap audit,
compaction/index and actual reader/RAM checks remain independent requirements.

## 11. Stop / recovery

Any changed pin, live/unclean writer, path/inode drift, unsafe file, decode,
quantity, response-profile or resource violation stops immediately. Preserve
all evidence. No automatic retry, mask removal, row clipping, source repair,
cursor advancement, alternative ID or inferred historical listTime.

## 12. Capture evidence / handoff

Actual final journals report 116,131 pages / 34,622,248 rows, including the
qualified reused prefix; capture 3 itself added 112,182 pages / 33,507,192 rows.
All 1,553 planned tasks were reconciled from retained metadata: 797 requested
boundaries, 377 empty-unresolved, 232 unavailable for two exact IDs, 147
quarantined/skipped tasks for three symbols. These are NOT 1,553 accepted tasks.
The three symbols are not the old 70 daily exclusions and cannot be added as
73 distinct series. No accepted 38-day minutes were redownloaded.

All-start transport: 116,136 attempts / 3,105,300,617 response bytes, no pending
reservation/delivery. Recorded final charged CPU 10,793.597247 seconds;
read+decoded 62,530,609,265 B; all-output upper bound 23,210,143,881 B; temp
upper bound 134,217,728 B. These retain old debits, not unused retry authority.
Memory peak is UNKNOWN, not a fabricated measurement. Final process sampling
is not itself a settled full-acceptance admission certificate.

Original minute DB size 8,869,806,080 B and metrics DB 8,744,960 B were only
statted; no WAL/SHM/rollback sidecars observed. No original DB was opened or
hashed in this closeout. Exit 0 means clean finite capture, not full history.
DR3 remains running in FORWARD_RECONCILIATION, full acceptance false.
B0 remains historical `pass_with_accepted_waivers`. No raw or evidence removed.
