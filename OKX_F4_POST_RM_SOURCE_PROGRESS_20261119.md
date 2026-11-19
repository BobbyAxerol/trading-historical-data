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
