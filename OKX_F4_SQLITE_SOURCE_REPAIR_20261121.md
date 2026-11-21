# F4 SQLite/ACK — user-directed source correction

Latest direct request authorizes fixing the failed fixture and continuing.
The previous one-shot and its FAILED/full debit stay immutable; no restart.
First planning 09:01:12 UTC 21 November; source-only hard end 09:31:12 UTC.

Finite ledger has only 109.633 CPU-seconds of original headroom. Reserve
at most 100 CPU-seconds, 1 GiB read, 16 MiB retained output/16 MiB scratch
for this source/diagnostic/regression/closeout correction, using ordinary
`primus-build`, 1 CPU/1 GiB, no container starts or provider requests.
No original/global/stage cap increase, old debit reset or packet retry.
The new metadata receipt is not a market or matching authority.

Sequence: pure generated diagnostic -> precise source fix -> generated
SQLite/ACK and existing finite/ongoing/union regressions -> commit/report.
Full native and real matching remain NOT_RUN, because their inclusive
budget does not fit the remaining original cap. Price/propose the complete
successor transparently; do not manufacture admission from fixture results.

## Implemented and verified

Corrected diagnostic uses the generated `kernel()` fixture function. Its pure
`probe()` needs only in-memory SQLite/generated registration; the old CLI now
requires its original pending lease and therefore cannot rerun the closed packet.
The new bounded source-only run reproduced SQLite callback exception masking
(`SQLITE_INTERRUPT`, code 9) and strict ACK false-future ordering. This proves
source defects, NOT the old actual matching's root cause.

One `checked_ack()` now reads the bounded atomic snapshot before sampling the
untruncated validation clock for finite/ongoing/bootstrap/authenticate/matching.
The existing validators still bind CID/pins/profile/work/certificate/source/plan
and reject truly future/stale ACK. No grace, cache, immutable-reader change or
guard cadence reduction. Original lease/revocation/CPU/read/growth fences remain.

Both original locator and new union output preserve the first SQLite progress
guard exception, interrupt permanently, and rethrow the original outside SQLite.
Interrupted output disables its callback before rollback; no exception-to-success
fallback. Safe reports retain only bounded SQLite numeric/name classification,
never exception text, SQL or locals.

119/119 generated regression tests PASS, 0 errors/failures/skips, 4.530s test
wall time; measured 2.447532285 CPU-s / 15,558,029 read bytes / 629,120 KiB peak
RSS. Normal `primus-build`, own 1 CPU/1 GiB profile. Includes actual generated
locator interruption and union rollback paths plus existing finite/ongoing/union
tests. This is source verification, NOT installed/native/full-density acceptance.
No original payload scan, native/matching/market start, GET or runtime deployment.
