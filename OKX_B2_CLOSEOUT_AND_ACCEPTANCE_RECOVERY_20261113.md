# B2 closeout repair, retained-data evidence and next acceptance gate

## Actual work completed — 13 November 2026

This is source repair and bounded read-only metadata evidence, NOT a new
capture, repaired old receipt, A1 activation, publication or deadline extension.

The retained B2 container exited **1**, no OOM/restart, after all 248 file
commits. Its result constructor supplied `raw_deleted`, `consumer_released`
and `prior_budgets_reset` both through `ArchiveDownloads.summary()` and as
explicit keywords. The real summary reproduces Python's duplicate-keyword
`TypeError`. No runtime source/receipt/checkpoint was edited.

`tools/okx_overnight/b1_worker.py` now composes the transport summary once,
rejects any future field collision, preserves its safety flags/counters and
requires 248 references. The helper does NOT attest a process exit or grant
recovery/acceptance authority. This source is not deployed to old B2.

Normal `primus-build` regression: **59 PASS, zero failures/errors/skips,
1.228 test wall seconds**. Suites: completion, B1, B2, B2 handoff/waiter and
non-book transport. New tests use the real SQLite-backed transport summary,
reproduce the old failure, roundtrip the repaired receipt and reject field
collisions, changed safety flags or incomplete reference counts. Existing
handoff still rejects the actual nonzero B2 exit; that gate was not weakened.

### Exact retained identities

| Item | SHA256 / identity |
| --- | --- |
| B2 CID | `e529783773448a0fcdf739851d2951430ba7faac4c0d07dacb6a99bd577d290a` |
| B2 source ZIP | `e877c8b0dfd8b12695be9237b9945834b6cba83c7c8564ebefe4650cf0091c37` |
| B2 registration | `b14532239261c4fe518f0444be5b6e4494cf2c9f6f3ae414e743d345a81695e9` |
| Retained B2 failure | `f7c01e5ad3d3c96c8492d2ca1007fb327669467f056636e70c292dd24a34836f` |
| Exact 248 checkpoint | `41c6507ebc6a62571b06dac6bd97679b85d37072ca6e352bfba38bb21f4435a7` |
| Full-184 pilot | `3cc1d0e6e6d2dc49f9b666881d77ba3c34e505fb3663a6946b90c2a2bee3f30e` |
| Current manifest | `4210fd8c4291b134a312be7135e0501ee9fbf971c3e3692f687d47b1c2b641a8` |

B2's original charged totals stay **42,930.825247 CPU-s / 97,859,068,542
read bytes / 25,584,058,368 ALL-output bytes**. No refunds or reset.
The original N02 observer expired at its 21:54 VN admission cutoff; no A1
activation exists. Its original 22:00 VN hard deadline remains expired.

### Metadata-only reconciliation — not payload acceptance

Read and hash all 248 explicitly referenced `candidate.json` files, compare
their exact checkpoint hashes, inventory order, selected-row/part counts,
declared safety flags and sum of per-part row counts. Preserve reused183 and
new65 namespaces. PASS: **144,853,961 selected rows / 54,187 parts**;
zero conflicting revisions **declared in those pinned reports**.

Observed cost: 14,126,007 metadata bytes / 0.242860 process CPU-s; 0 payload
bytes read, 0 runtime writes. Command used CPU15s/AS256MiB/alarm30s bounds.
This verifies the report chain, NOT Parquet bytes, raw CRC, precision, coverage,
cross-file duplicates, missing source history or query performance.

| Source group | Files | Selected rows | Parts |
| --- | ---: | ---: | ---: |
| Trades SPOT BETH-ETH | 31 | 46,467 | 37 |
| Trades SPOT ETH-USDT | 31 | 8,779,833 | 4,539 |
| Trades SWAP ETH-USD | 31 | 4,165,974 | 2,166 |
| Trades SWAP ETH-USDT | 31 | 105,235,646 | 45,743 |
| Trades FUTURES ETH-USD | 31 | 449,976 | 249 |
| Trades OPTION ETH-USD | 31 | 351,991 | 198 |
| Candles FUTURES ETH-USD | 31 | 259,147 | 35 |
| Candles OPTION ETH-USD | 31 | 25,564,927 | 1,220 |

31 source archives per group include boundary buckets for the requested
30 UTC days; they are not 31 days of accepted consumer coverage.
Declared in the hash-verified reports: Parquet9,001,984,827B,
rawZIP830,971,614B, expanded9,319,009,795B, private ledgers12,121,341,952B.
These are referenced-object totals, NOT a fresh physical disk measurement,
unique-inode accounting or a claim that Parquet compresses better than ZIP.
No raw/ledger/partial was deleted or storage reclaimed.

## Next finite packet C — PROPOSED, NOT APPROVED / NOT INSTALLED

1. **Action/status:** obtain one explicit approval for the following finite
   offline closeout and two acceptance stages. The current request to continue
   does not silently renew N02's expired deadline or spend an unapproved V04
   quota. No launcher/unit/runtime namespace is installed by this document.
2. **Goal:** retain every completed byte, independently qualify B2's data after
   its report-construction failure, then measure native core5 venue data.
   Do not redownload or re-encode completed capture files.
3. **Scope/exclusions:** exact B2/S1 eight-group 30-day inventory; exact V03-R1
   core5 native 38-day window only. Offline/no-network. No capture retry,
   orderbook, new dates/symbols, raw deletion, public manifest/endpoint change,
   consumer install, updater, image build/pull, push/merge or other-project work.
4. **Inputs:** exact pins above and the original S1/T1 inventory. V03-R1 now
   actually exited0/noOOM/restart0 at23:03:05VN13Nov; bind registration
   `8138786634ffae5b047c20f73ceef862a87b1e9b84b9c5826187a5bd0878baec`,
   final result `fd428992c65ad43c0b3773259ada57f8a8e8741b476c8a78961ddc623d9bf572`,
   coverage `23efaddad77c17b729f51994e1007812645da1fe571469bb1c28a0ceb2dbaef7`
   and exact CID `b750268e61dd93fe62ac8af2c3746f354ad3e2a1e51136071a5448e97a8dafa0`.
   All273,600requested slots reported present; payload acceptance still pending.
   Revalidate these exact identities, never select mutable-latest inputs. Current
   source ZIP `36c60f6c08d13c1c62063504418c9397700d8f4ffbeaec48ad3a4bdaf8049f33`.
5. **Plan/guide:** [B2 handoff](OKX_B2_TO_A1_HANDOFF_20261113.md),
   [A1 exact checks and caps](OKX_S1_T1_ACCEPTANCE_BENCHMARK_PACKET_20261112.md),
   [V03-R1 evidence](OKX_V03R1_EXECUTION_20261113.md),
   [venue V04](OKX_OHLCV_METRICS_UNIVERSE_V1_20261113.md#v04) and
   unified OKX guide sections18/20/22/26/28/44.
6. **Deliverables/reuse:** reuse existing eight-group acceptance, exact codecs,
   snapshots, bounded DuckDB/chunk/cursor, source/index/pin checks. New additive
   closeout attestation in `phase_n_overnight/20261113-B2-closeout-v1` and A1
   candidate in `phase_h06_acceptance/20261113-A1-B2-v1`. Preserve old failure
   and exit1 permanently; never forge `n01-b2-result.json` or claim old exit0.
7. **Order:** finish the current V03-R1 without modification; require actual
   terminal state/free leases. Matching ordinary-slot offline source/image
   tests → one metadata-closeout worker → one A1 included eight-group pilot/fit
   → full A1 if it fits → one small V04 offline audit/benchmark. Serialize heavy
   work; no competing job stop or build-slot bypass. No automatic retry.
8. **Assertions:** F0 must verify the exact non-OOM TypeError248 identity,
   every retained metadata pin and original journal/accounting, then exit0
   itself. The explicit exception admits those retained candidates to A1,
   NOT to publication. A1 still rehashes raw/ledgers/Parquet and checks every
   source/precision/provenance/duplicate/revision/gap/reconciliation invariant.
   V04 verifies all five slot sets, native base/quote volumes, full hashes,
   schemas and bounded projection/resample/cursor equivalence. Fixtures alone
   cannot certify either dataset.
9. **Numerical envelope/deadline amendment proposed:**

   | Stage | CPU / RAM | Time / cumulative CPU | Read / temp / output |
   | --- | --- | --- | --- |
   | F0 additive metadata closeout |1CPU /1GiB|one10min /120CPU-s incl preparation|64MiB /0 /64MiB |
   | A1 existing numerical ceiling, new finite window |2CPU /4GiB|one3h /15,000CPU-s TOTAL|256GiB /64GiB /24GiB |
   | V04 core5 offline acceptance |1CPU /2GiB|one20min /600CPU-s incl preparation|8GiB /1GiB /256MiB |

   All swap0/restart=no/no-network/128PIDs; same existing pinned image,
   normal primus-build admission and shared aggregate3CPU/8GiB. F0 and V04
   caps are NEW independent quotas, never borrowed from capture/N02. A1's
   existing numerical caps do not increase: debit prior300CPU/512MiBread,
   old observer10CPU/55,106,497readB, plus at least120CPU/512MiBread new
   preparation; charge greater measured costs. No capture refunds. Carry all
   retained attempt output; F0/V04 output and costs stay in their own totals.
   Request ONLY this new execution window through **08:00 VN14Nov2026**;
   latest A1 admission05:00 VN, each stage must fit its own duration before
   that hard limit. Do not renew original N02/other N phase clocks in place.
   Fresh exact active-volume/policy/identity/boot/manifest/monitor guards,
   memory8GiB admission/4GiB run and305GiB volume/105GiB root/100k inode
   floors; A1 reserve its entire88GiB possible temp+output peak as well.
10. **Exit:** separate actual F0 attestation, A1 PASS/FAIL and V04 PASS/FAIL,
    resource/query/disk reports. Neither has publication authority. Only real
    acceptance allows presenting exact reader/index/manifest pins for release.
11. **Stop/retention:** any unexpected failure, pin/monitor/resource drift,
    unknown cost/reservation, busy lease or budget/fit failure stops safely;
    no automatic retry, counter reset, old-failure relabel, raw/partial deletion
    or endpoint bypass. Keep all raw, ledgers, checkpoints and failure evidence.
12. **Next decision:** explicit approval of packet C includes the narrow
    nonzero-B2 metadata-closeout exception and new finite time/resources above;
    it does NOT authorize publication or the remaining N03–N05 phases.
