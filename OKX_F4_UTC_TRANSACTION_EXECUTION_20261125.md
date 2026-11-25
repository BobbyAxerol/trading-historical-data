# F4 UTC-TRANSACTION — execution evidence

Owner approved the complete [card](OKX_F4_UTC_TRANSACTION_COMPLETION_20261125.md)
with `Duyệt hết nhé` on25Nov2026. This execution record does not amend it.

## Fixed scope and accounting

One new append-only authority and sixth PREP hold:3800CPU-s/64GiB-read/
2GiB-output/20GET/max16MiB response. All five prior holds and consumed
renewals are retained, with no refunds. Ordinary UTC-day limits unchanged.
PREP ends26Nov00:00UTC; hard end remains29Nov07:05:08UTC.

One source candidate: native1202GiB →1211GiB, same ZIP and exact suite;
one finite matching, one ongoing matching, one CREATE/noSTART. Each start
requires actual predecessor PASS. Source/config commits are separate.
No retry, image build/pull, environment change, historical extension or raw
deletion. A failing actual gate stops with immutable evidence.

After fresh COMPLETE pricing/calendar/lifetime PASS: one renewal → admission
→ canary in the SAME PID/normal build slot. Only real canary PASS launches
the frozen idle waiter, which releases the slot while waiting for day gates
and NATURAL installed executions. Scheduled cycle, three-environment reader
and user ACL checks, CAS/publication, heartbeat/alert, six-unit installation
and actual observations still must PASS before F4 is called commissioned.

## Preparation observations

- New authority/controller regression:52PASS (before adding the waiter fixture).
- An initial host-suite invocation used system Python without pyarrow and
  failed:1528tests,232errors and1literal-legacy regression failure. It is NOT
  qualification. The legacy predicate was retained explicitly; no native
  start or market call was consumed. The full source-preparation debit
  includes this failed invocation, never refunded.
- Read-only runtime checks: old replacement root STOP retained; five old
  PREPs pending; shared pending0; stage9 absent; manifest remains
  `f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52`.
- Pure forecast using old qualified prices + conservative new phase model
  remains packable; it is not fresh qualification or permission to start.
- Full retained selectors plus UTC regressions using the EXISTING reader
  Python3.12/pyarrow environment: **1530 tests PASS,112.823s**. Own normal
  build scope was limited to1CPU/2GiB. No environment was installed/changed;
  no provider call or native container start was made by that host test.

Frozen hashes, actual native/matching results and commissioning state are
appended below only after observation; no future success is asserted here.

## Native120 freeze — not a PASS receipt

Activation PASS: one sixth PREP added; old rows unchanged; no market work.
Source commit `ca370e65812a2daa39d95ca4b47c87de4923453a`.
Frozen ZIP: `5bac18da428243b82658b495c647c9c7bbbe5931d4859ee8fbd0f9035dfba9f6`.
520 exact source members,1531 exact test IDs, retaining all1473 prior IDs.
IDs SHA256: `3ab7ab923eb78ef2ac675ce661b2290a29cfa17e75b98b44c3df810b57284860`.
Native120/2GiB config SHA256:
`693e8a2703b61db41af9d877407747170c2209409b6b7a736668fae622d726ff`.
Absolute hard end1795935908; no clock reset. This separate configuration
commit precedes the native start; qualification remains pending observation.

## Native120 observed PASS; native121 freeze

Native120 actual container
`2df6c1a7cf5ecdab6dcf6093b2f22ecc8f32288088df1200dc1ea7707d6bcddc`:
1531tests PASS,0errors/0failures/0skips,106.191975CPU-s,
107.179203060s wall,1522302442read/decodeB,312728KiB peak RSS.
Actual container exit0/noOOM/restart0; no provider/network or canonical mount.
This qualifies only the2GiB profile, not commissioning.

Native121/1GiB freeze retains the SAME520 members,1531IDs/hash and ZIP above.
Config SHA256: `6f8c1781f0a1637afb32cd8054214d0a7e590e72b10d4df20f165130ff703ff6`.
Freeze HEAD `ec22678bd9e3cedb654abce311177b383e9de71a`; all source member
bytes still match the original candidate. The only intervening commit was
the separate configuration record. No new source candidate or retry.

## Native121 observed PASS; matching underway

Native121 actual container
`fe6240d1d79766b20b9fc8d53707c5c8dd86147bb815788a910f8994eb302689`:
1531tests PASS,0errors/0failures/0skips,90.246398CPU-s,
90.853937683s wall,1522291136read/decodeB,314740KiB peak RSS.
Actual1GiB/noSwap/1CPU, exit0/noOOM/restart0, same ZIP and exact suite.

Before matching, actual terminal registry:23native/13matching/4CREATE/
40containers, below unchanged27/22/10/62 ceilings. The original91 links,
old stage9 renewal and all three consumed PREP renewal sets were rechecked
read-only: nine identified token sets including the unused new token;
current renewal links0. No history or counter was edited.

The single finite matching has started offline from the frozen ZIP.
Ongoing matching, CREATE/noSTART, fresh COMPLETE price, renewal, canary,
publication and installed updater observations remain conditional; no
commissioning result is asserted by this intermediate record.

## Finite matching terminal STOP —25Nov2026 10:54:42UTC

The single authorized finite matching is **STOP_RETAINED_NO_RETRY**.
Container `64a35bec30f9172ed0cbd8a15b164abbd731cce1d4cab855e63f3a333299465a`
actually exited1, PID0, noOOM, restart0. It ran offline with canonical
storage read-only. Parent observation took617.225332447s; the worker recorded
570.038707CPU-s/604.318996275s wall/4471025686read-decodeB and143576KiB
peak RSS. The forward CPU fence deliberately stops before the600CPU limit,
at570CPU (30CPU reserved for safe closeout), and caused the underlying
`F4_WORKER_CPU_READ_TEMP_OUTPUT_GROWTH_OR_TIME_STOP` QualificationError.
The parent then rejected the nonzero exit; its empty AssertionError is not
the root cause and is not a data-quality diagnosis.

### Root cause and responsibility

The new `f4utc_authority.authenticated_deadline()` calls full `authority()`
on every ledger guard. It did not reuse the bounded immutable-ancestry cache
already implemented in `f4replacement.authenticated_deadline()`. Observed
ledger checks:33758calls/474.286325802CPU-s, about83.2% of worker CPU.
The completed physical-SHA phase alone cost508.291750CPU-s for9752files/
1412234859referencedB. It checked every physical hash, but this is NOT full
matching PASS: later reader/placement/whole-pipeline steps were not completed.

This is an implementation performance defect introduced by the new adapter,
not an OOM, insufficient RAM, provider failure or proven payload corruption.
Both native test receipts remain genuine PASS for their exact ZIP; they
did not certify this real-density performance gate.

### Accounting and retained state

- Preserve the FULL finite posted upper:630CPU-s/17246978048readB/
  411041792outputB, not just measured usage; no refunds or retry rights.
- Actual retained lineage registry after terminal inspection:
  23native/14matching/4CREATE/41containers; no new ongoing/CREATE/market start.
- New PREP has0GET/0response; all six PREP financial holds remain pending
  and fully reserved. They are accounting holds, not running workers.
- Shared read-only status:pending0, active stop null, historical stop
  acknowledged; charged20GET/99432responseB/100000CPU-ms/22528wall-ms/
  67108864readB/33554432outputB, unchanged from before this card.
- Stage9 still absent. No renewal/canary/scheduled/CAS/publication, timer,
  updater, image build/pull, environment change, historical fetch or deletion.
- Manifest is still
  `f2f41597400a3d4a9d4ef5b9b239ad165d3857229e1910168750aad2ac68cf52`.
- This new execution root occupies4923392allocatedB (about4.70MiB), not
  the313991168B retained-lineage growth baseline reported by the worker.
  `/dev/sda` volume available1083623059456B at closeout (about1.084TB decimal).

### Immutable failure evidence

Physical root:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261115-F-v1/f4-utc-transaction-20261125-v1`.

| Relative evidence | SHA256 |
| --- | --- |
| `STOP.json` | `87f26489fda42240470e70d35f2a2ae6fb649b809fc75569992574c1a1de6985` |
| `action-finite-result.json` | `c8d6cc18539b034a814bc2411ca4dee9f8afb64bf51072fa2543fbdf5f9cb4f6` |
| `full-density-clock-corrected/finite/result.json` | `78792d9b41e4a370c03bf76d7099143ac63759e0939c4f6b2971cf9504cec455` |
| `full-density-clock-corrected/finite/terminal.json` | `2339f2b3996b74c6bb563261cbd109d8c20fd52c681975a7439000150150919d` |
| `full-density-clock-corrected/finite/inspect.json` | `3fc5078d89d95b7e664177e574cee2d9cf295525a3956262c8bf0c3a1fa78dc9` |

### Required successor, NOT activated

Do not hotpatch this frozen candidate, clear STOP, reuse an intent, relabel
the completed hash phase as full PASS or spend the unused downstream starts.
The approved card expressly stops on actual gate failure and forbids retry.

The narrow corrective design is to reuse the existing bounded ancestry-cache
pattern: re-read and hash ALL immutable witness rows on every call, pin the
new authority as well as its ancestors, deep-validate initially and at most
15s between validations, bind to the same DB connection/context, reject any
pin change or monotonic-clock reversal, and bound cached connections. Never
cache mutable lease/STOP/ACK/counters, waive a check or reduce the price margin.
Add tamper/clock/context/DB-isolation regressions and a guard-density fixture
before a new freeze; a small-fixture speed result is not real matching PASS.

A new candidate plus its two native profiles and finite/ongoing qualification
needs explicit corrective execution authority and fully priced cumulative
resources. The old card, receipts, holds, charges and fixed clocks stay intact.
No corrective source or runtime has been activated in this closeout. F4 and
the broader data goal remain incomplete; no completion claim is made.

## Owner-requested source fix —25Nov2026

Subsequent owner request: `bạn làm tiếp, fix lỗi đó đi nhé`.
Source/test fix committed separately as `2de8e99`. This is repository repair
and host-fixture verification only, not activation, renewed start rights,
new financial allocation or permission to bypass the retained STOP.

### Implemented change

`f4utc_authority.authenticated_deadline()` now uses its OWN bounded cache,
following the replacement adapter's existing witness-cache pattern:

- Every call first checks the explicit UTC context, then reads/verifies SHA256
  for the same six replacement-adapter witness rows PLUS this UTC authority.
  Those seven exact pins cannot change even within the15s cache interval.
- Full older ancestry validation runs initially and at each15s boundary.
  Its expensive policy/plan derivations are no longer repeated for every
  read-chunk guard. Older ancestry is not claimed to be rehashed every call;
  its deep-validation cadence is the existing15s contract.
- Re-read the seven records after successful deep validation. A change while
  validating refuses the result, rather than caching mismatched snapshots.
- Cache entries bind to the exact SQLite connection, maximum4 in LRU order;
  reject backward/nonfinite clocks, context drift, hash/pin changes, missing
  witnesses and failed/closed connections. A failed validation never refreshes
  the cache. No context impersonation or parent-cache reuse.
- Live `_meta` STOP/binding/policy/deadline/clock checks and worker
  lease/ACK/resource checks remain unchanged and are NOT cached. Pending
  holds and observed GET/response counters still use their original checks.
  No limit, margin, approved card, authority row or manifest pin changed.

### Actual verification

1. Initial focused run:24tests,23PASS/1ERROR because the older install fixture
   mocked out ancestry and lacked the now-required witness tables. Fixed the
   fixture to generate the complete seven-row chain, not by weakening source.
2. Related authority/controller/replacement/UTC-admission/plan modules:
   **68tests PASS**,0errors/0failures/0skips,1.494s.
3. Initial full-host launcher stopped at an assertion before tests: the old
   frozen list has1531executions but1427unique IDs. It historically contains
   repeated selectors. The launcher was corrected to retain the exact original
   multiplicities; no frozen config/list/receipt was edited or deduplicated.
4. EXISTING reader Python environment, normal Bobby `primus-build`, one-thread
   numeric libraries and bounded230/240CPU-s/300s host process:
   **1546test executions PASS**,0errors/0failures/0skips,
   111.346957584s wall/72.199286880CPU-s. This preserves every original1531
   execution and adds15new cache regression IDs. The new cases cover all
   seven pinned rows, bad/valid-rehashed tampering, missing records, TTL,
   context, backward/nonfinite clocks, cold/warm failures, validation-time
   mutation, connection isolation/LRU, live STOP/clock/policy/hold/counters.

Generated SQLite density benchmark, SAME fixture/process for before/after:

| Variant | Calls | CPU-s | Wall-s |
| --- | ---: | ---: | ---: |
| Old full `authority()` path |100|0.154534629|0.156240352|
| Fixed `authenticated_deadline()` path |33758|9.488508418|9.593697525|

CPU per call improved **5.497998x** on this fixture, with ONE deep validation
for33758calls and seven witness reads/hashes each call. Peak process RSS was
367524KiB across the host suite and benchmark. The fixture substitutes only
the older calendar predecessor with a generated pin, so its baseline omits
that real deeper ancestry cost. It is NOT a measurement of real retained
matching, a claim that474CPU-s becomes9.49CPU-s on production, a resource-price
discount or qualification for either native container profile.

### Retained boundary and next gate

No Docker container created/started, provider GET, authority/ledger write,
renewal, publication/CAS, timer/updater, environment install, image build/pull,
payload copy or raw/checkpoint deletion was performed by this repair.
The native120/121 source ZIPs and prior failure JSON hashes remain exactly
as recorded above. Runtime still has the OLD frozen candidate and terminal
STOP; the new source is not installed or hotpatched into it.

F4 remains blocked at real matching qualification, NOT at the source fix.
A separately authorized candidate/freeze and fresh native/finite/ongoing
qualification is still needed before any renewal/admission/canary. Preserve
all previous charges/holds/start counts/clocks; do not reuse the failed intent
or infer extra retry/GET rights from host-fixture PASS. No push/merge performed.
