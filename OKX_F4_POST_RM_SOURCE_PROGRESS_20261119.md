# F4 after RM — source correction only, not commissioned

Owner request: continue on19Nov2026. The closed RM PREP, native starts12/13,
read-only measurement and original costs remain consumed. No new market,
qualification container, timer, manifest or environment operation is granted
by this source change. A1 remains `BLOCKED_RETAINED`.

## Complete daily ranking across accepted rotations

`tools/okx_overnight/f4_daily_rotation.py` reuses `DailyMembership`, the original
`CycleReaders`/SDK physical row checks and the existing `TailIndex` transaction.
It does not introduce another storage layer, source, transport or row cache.

- Derive exactly ONE next ranking day from all SIX prior presets in the
  authenticated copied index. Reject divergent/missing presets, malformed
  previous-day boundaries and duplicate members; never adopt latest data.
- Check all eligible old series, target-day part references and coverage
  BEFORE old payload IO. An incomplete/unclosed day is explicit DEFERRED;
  existing memberships are retained. Ambiguous part/coverage is an error.
- Retain only target-day new cells after original source/overlap/typed-shard
  append gates. Read every other cell through the unchanged original SDK,
  pinned to this candidate's predecessor snapshot and index.
- Preserve Decimal quote-volume ranking, all six presets and original flags.
  No historical PIT/listing proof is invented. Insert all new records in the
  existing single SQLite transaction; original index/shards are not rewritten.
- Wire this only into bounded ongoing daily candidates. Finite full-six
  canary/scheduled behavior remains unchanged. Every rotating candidate must
  explicitly complete or defer the check before finish; failure retains it.

Validation:36 tiny stdlib/generated-SQLite tests PASS, zero skips, including
8 new rotation cases and the existing membership/index regressions. One
initial generated duplicate fixture hit its own SQLite UNIQUE constraint;
the corruption fixture was corrected before the36-test PASS. These tests
MODEL SDK/codec execution. They are NOT fresh native/real-data qualification,
publication, all-three-user checks or commissioning evidence.

Exact command:

```bash
PYTHONDONTWRITEBYTECODE=1 python3 -B -m unittest \
  tests.test_okx_f4_daily_rotation \
  tests.test_okx_finish_f4_membership \
  tests.test_okx_finish_f4_index
```

The744-test12/13 results still apply ONLY to their historical immutable ZIP,
not to this new functional source. No native14 or repeated measurement ran.
Read-only Docker check found no running `primus-hmd*` container before this
commit. No raw/canonical payload, manifest, environment or updater was changed.

## Daily scheduling capacity correction (source only)

The unchanged venue calendar is every30minutes (48 theoretical slots/day).
The former8 daily selections/slot allowed at most384 daily selections/day,
below the retained531-series scope. Even perfect, instant successful cycles
could not keep that scope at one daily selection per product.

Change only the source lane maximum8→16, keeping the same531 IDs, DAY
per-product cadence, accepted-only cursor and exact calendar. Derive the
physical-tail bound26 and native-window bound41 from the same lane constants,
including all four native features per metrics task. No profile, GET/day cap,
wall clock, deployed source or timer changes accompany this correction.

A generated48-slot regression visits all531 tasks without duplication within
one simulated day.768 is theoretical SELECTION capacity, NOT measured fetch
throughput, publication completion, a daily GET budget or a catch-up ETA.
Fresh qualification and complete mode/day costing must include16 daily tails
and the complete-day finalizer before any runtime activation. Historical
12/13 ZIP evidence and the18-tail/33-window measurement remain unaltered.

Combined source regression after this correction:109 tiny stdlib/model tests
PASS, zero skips,9.008seconds. This includes daily membership/index,48-slot
capacity, bounded selection, original finite plan, public-tail, candidate and
overlap/staging cases. No native codec or real payload claim is made.

## Next single owner decision — not activated

[F4-FINISH complete conditional card](OKX_F4_FINISH_TRANSACTION_PROPOSAL_20261119.md)
prices a new all-inclusive source/qualification/measurement/market/user/root/
installed-observation envelope. It explicitly proposes longer worker AND
whole-transaction wall ceilings instead of silently weakening full hash and
user checks. All fresh qualification and independent cost/day gates remain.
The closed RM is not resumed; no new container, runtime authority or ledger
reservation is created by this proposal.

Physical `df -B1` after the source commits: `/dev/vda1`188,514,881,536 bytes
free (~175.57GiB); market volume1,072,523,661,312 bytes free (~998.865GiB).
These are live filesystem free-space observations, NOT attribution of their
changes to this task. No runtime market data or temporary files were added;
generated fixture directories were removed by their normal context managers.
