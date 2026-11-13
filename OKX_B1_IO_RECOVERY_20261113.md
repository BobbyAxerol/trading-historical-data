# B1 IO stop, source repair and proposed ONE B2

## 1. Status / approval / requested action

B1 is TERMINAL_FAILED_RETAINED, not running or complete. Bobby authorized ONE
B1 only; it is consumed. Source-only repairs below are committed/tested, NOT
deployed. **B2 is PROPOSED_NOT_OWNER_APPROVED**. No new capture, clock, fixture
exception, manifest or updater is activated by this document.

Requested future approval: ONE new B2 worker, exact same65 remaining files,
with a mandatory full-file184 IO pilot first and conditional continuation in
that SAME worker only. Raise cumulative read cap64→128GiB and grant one4h
clock with hard08:00VN14Nov; all other total capture caps remain unchanged.
No extension of N02--N05's22:00VN13Nov deadline is requested or implied here.

## 2. Measurable objective

Hash/reuse exact183 committed files, complete original sealed184 under the
archive-scoped transaction, then only if pilot gates pass continue remaining
64. Exact248 AND actual exit0/noOOM/restart0 precede any A1 admission. Source
fixtures alone are not archive CRC/EOF, whole-period acceptance or release.

## 3. Scope / exclusions

Same original248 T1 inventory/eight groups/31buckets, full native details.
No old-prefix GET/conversion, new dates/symbols/orderbook, V03 retry, raw prune,
image build/pull, environment install, public endpoint/manifest mutation,
updater, push/merge, or other-project change. Old partials are not adopted.

## 4. Exact settled inputs / provenance

- Actual B1 CID:
  `1623d4176976ac06d612e088699fcd3ae46202900be5d43efcd91bc84e08ce8b`.
- Actual start18:37:52.860VN / finish18:57:37.396VN13Nov; exited1/noOOM/
  restart0. Reason `B1_ALL_READ_RESERVE`, completed183, not an API/schema stop.
- FailureSHA:
  `4111d15ac098cfe77937da0bfddf128b28bda01033e3124dbee8337464701dc6`.
- Frozen B1 ZIP unchanged:
  `189ba6e63bf79ffa13ad15c9c199e4776a5b45a7119a91df1f6e4a6d9fc256c2`.
- B1 checkpointSHA:
  `5028b32e5e47d6d5ba3a0a04db06e85d5958132721ff60a15d636bbbc563267f`.
- Original183 checkpoint remains:
  `274e51ac7b08fb7082c60625430a015c7149f8a44575f1a04d65d53a581301bb`.
- ALL183 prefix hash reviewSHA:
  `c0380fe6bca8f98c942727c8d228670dd6defebdf301fa35b28358ff47b25052`.
  It verified15637070455readB, not a whole248 source acceptance.
- Raw184 SHA:
  `656b081d50b87c26b99aa4c4989c5ca8abf8ce7f99e83023dba90ccc21004cf9`.
  50190210compressedB/528771268declared expandedB; recover without GET.
- Manifest remains
  `4210fd8c4291b134a312be7135e0501ee9fbf971c3e3692f687d47b1c2b641a8`.

Exact original catalogue/profile/qualification/policy/identity/boot pins remain
the ones in [B1§4](OKX_N01_BATCH_RESUME_PACKET_20261113.md#4-exact-prerequisites-và-inputs).
Before any future launch, revalidate settled journal/terminal evidence, source
ZIP, fresh volume guard/monitor and ALL five leases; never bind only a count.

## 5. Guide / plan traceability

[Implementation plan](implementation_plan.md#b1-io-stop--source-repair13nov2026),
[large-file optimization evidence](OKX_NONBOOK_CONVERTER_OPTIMIZATION_20261113.md#7-large-file-io-regression--explicit-archive-transaction-13nov2026),
[B1 execution](OKX_N01_B1_EXECUTION_20261113.md),
[existing A1 envelope](OKX_S1_T1_ACCEPTANCE_BENCHMARK_PACKET_20261112.md#9-separate-numerical-envelope--owner_approved-not_activated).
Unified physical layout, exact decimals, provenance, bounded row-group reader,
DuckDB/cursor and consumer release gates remain unchanged.

## 6. Deliverables / reuse / source readiness

Commit `24a4b81`: additive `ledger_commit_mode='archive_eof'` only; default
old mode intact. Same parser, schema, event key/digest, sequential duplicate/
revision semantics, limits and FULL synchronous durability. Bound SQLite cache
512MiB; keep shard fsync + exact EVERY-group readback + hash, but commit ledger
only after whole ZIP CRC/EOF and final raw rehash. No mmap/hidden read exemption.
Crash retains raw/shards; only final candidate can advance a file checkpoint.

A future approved B2 still needs a distinct frozen authority/launcher/namespace/
checkpoint and fresh matching-image fixtures. It MUST explicitly select the
new mode. Existing B1 registrations/CLI and frozen source are never edited or
reused. Final A1 handoff must explicitly bind the new successful generation;
deleting old failure or relabelling old N01 as exit0 is prohibited. Current old
N02 readiness correctly refuses the retained failed N01; source binding work
is still required before claiming an automatic B2→A1 handoff is ready.

## 7. Ordered execution AFTER approval

1. Fresh read-only terminal/journal/mount/monitor/scope review; settle ALL old
   costs, ordinary-slot matching host/existing-image fixtures; freeze new source.
2. Exclusive one-use B2 registration, same2CPU/2GiB/noSwap/128PIDs/restart=no,
   five leases. No restart of B1, R2 or V03 and no HEAD/source checkout binding.
3. Rehash/reuse exact183 ONCE inside the metered worker; recover sealed184.
4. Full184 pilot in new namespace: must reach original CRC/EOF/final raw hash,
   exact every-group readback/no conflicts, ledger transaction commit, candidate
   fsync and source proof. A small prefix cannot pass this gate.
5. Pilot subcaps:30wall minutes/1800CPU-s/8GiBread/4GiB all-output, INCLUDED
   in B2 totals, not another budget. Require process rchar for conversion no
   more than8× actual expanded bytes +256MiB; retain measured CPU/RAM/IO/disk.
   Do not claim cold-cache or device-wide measurements from process counters.
6. Pass/fit only: checkpoint184 and continue64 in SAME worker under remaining
   totals. Failure, fit refusal or cap stops once, retains evidence, no loop.
7. Only actual ordered248 and clean terminal permit separate A1. Respect its
   original global deadline; if no time remains, report, do not extend it.

## 8. Tests / acceptance / performance boundary

Final fresh ordinary-slot host fixtures:111PASS/zero skips/7.236s; enclosing
wall7.403291s, CPU7.196937s, process peak RSS204132KiB, rchar44572540B.
48batch/input/prefix/transaction tests +55V03 tests +8B1 authority tests.
Earlier focused47PASS/6.893s and55PASS/1.198s retained; no tests skipped or
assertions weakened. Includes A→B→A across shards, native product/zero bars,
rollback, no early ledger commit/candidate, no partial adoption, explicit
missing-quantity rejection and legitimate zero quantities.

This is SOURCE_ONLY, not fresh image compatibility, full184 benchmark,
complete248 or A1. The previous32,768-row sample's2.65MB SQLite fit32MiB cache;
it did not test real-file cache pressure. No long-history ETA is certified.

## 9. Proposed finite execution envelope — NOT ACTIVE

| Resource | Proposed absolute bound |
| --- | --- |
| Worker |2CPU /2GiB /zero swap /128PIDs /restart=no |
| New B2 clock |4h from activation, hard08:00VN14Nov, at least15min admission |
| Cumulative CPU |60000s unchanged; debit at least33400 before activation |
| Cumulative reads |128GiB NEW approval; debit at least65GiB before activation |
| All retained output |48GiB unchanged, every old/new partial/control/tmp/log |
| Network |600GET total/≤1rps,2GiB response,24REST unchanged |
| Prior network |192GET /687610927responseB /8REST, never reset |
| New preparation |included1000CPU-s/1GiBread minimum; charge greater actual |
| Per archive |same256MiB compressed/2GiB expanded/1GiB ledger/4GiB output |
| Floors |volume305GiB/local105GiB/100000inodes; RAM8GiB admission/4GiB running |

B1 final charge32398.434111CPU-s is rounded UP, not replaced by a fresh quota.
Debit old reads at full64GiB conservatively, then at least1GiB new preparation.
Prep includes this turn's111/47/55fixtures and diagnostic work; do not borrow
A1/R2/V03 or refund unused conservative allowances. Count logical versus
process-tree rchar by MAX, and output by unique-inode max(logical,allocated).
Actual fresh accounting greater than these minima must increase debits or stop.

## 10. Exit / downstream gates

Exact248 all EOF/CRC/exact readback/no conflict, pinned immutable183, actual
exit0/noOOM/restart0 and every total/pin/floor holds. Then A1 full-period
reconciliation/gaps/precision/native units/benchmark; only its PASS can permit
publication. No automatic longer updater or full2025/BTC/pre2025 extension.
This card alone does not complete N02--N05 or grant their expired clocks.

## 11. Stop / recovery / cleanup

Any unknown precision/source/unit, CRC/hash/revision, unsafe monitor/mount,
OOM/unclean exit, cap or accounting failure STOPS. Retain original and B1
partials, raw,183prefix and all failed proofs. Do not auto-retry B2, mask the
old failure, force a cursor, kill another lease holder or raise caps again.
No destructive cleanup is authorized; reclaimed0B. Cleanup follows trust gates
and a separately authorized retention action, not a desire to make disk delta
look smaller.

## 12. Actual disk / other-stream disposition / next decision

Post-terminal physical-root metadata measurement (no payload rehash):

- T1:19221692416allocatedB/19091475923logicalB,63078files.
- N controls/probes:37982208allocatedB/35336492logicalB,1171files.
- Retained combined19259674624B (~17.94GiB); ~0.66GiB above B1 admission
  baseline18552786944B. This is a root-footprint delta, not device IO or an
  exact host-wide free-space delta. Add bounded Docker logs/tmp to new admission.
- Real volume free1230611349504B (~1.12TiB); local free221309808640B
  (~206.1GiB), ample inodes. ACTIVE_BINDINGS_VERIFIED; no storage copy/prune.
- RAM MemAvailable21981280KiB; B1 process peak230440KiB, not an OOM stop.
- B0 remains `pass_with_accepted_waivers`; manifest and user environments intact.

R2 actually exited0 with669237 private daily/metrics/funding rows and explicit
listing-conflict quarantines. Not all-market acceptance/publication.

V03 is stopped0committed files,16GET/3036747responseB retained, not running.
Bounded diagnosis read only the710333B sealed ZIP and first4physical lines:
`BTC-USDT-SWAP-candlesticks-2023-07.csv`, ZIP SHA
`a8d6f2182a5449649f34d30499ea28e96418608d1f911c3c0add1a9e8180a4d3`.
First native row literally has `vol=22959, vol_ccy=None, vol_quote=None`.
It cannot satisfy the approved full native base/quote-volume contract by
setting zero or applying current contract value/close×volume. Commit `02cbec4`
adds explicit `V03_ARCHIVE_NATIVE_VOLUME_UNAVAILABLE:vol_ccy,vol_quote` rejection
at both archive audit/normalization entry points;55related fixtures PASS.
It does NOT make old quantities available, skip/accept that file, change
schema or authorize another V03 run. An alternate source/explicit historical
nullable-quantity policy would be a separate decision, not hidden fallback.

NEXT DECISION: approve or reject the exact proposed B2 in§§1/7/9. Until then
no capture retry, budget reset or automatic A1 is authorized.
