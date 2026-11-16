# F4 trades bridge — source qualification, not commissioning

Bobby explicitly approved the three additive source/test files on16/11/2026.
PREP7 uses the original F4 ledger, **600 CPU-s /2 GiB read /16 MiB output**,
zero GET, fixed deadline16/11/2026 15:16:33 Asia/Saigon. All prior F4/F costs
remain charged. The earlier permission-blocked PREP6 row is not rewritten.

Implemented bridge uses ORIGINAL `HistoryJournal`, immutable per-page native
trade-ID requests, original first-response receipts and both finite/shared-day
ledgers. It recovers fsynced pending data before GET, preserves distinct IDs at
equal milliseconds and rejects rounding beyond the legacy exact profile.
Committed revisions restore a durable shared pause even after a cursor crash.
Fresh-cycle audit requires a STRICTLY older timestamp boundary witness;
equality-only, empty, page-capped and overlap journals are not acceptance.

## Actual tests

- All26 F4 stdlib modules: **295 PASS, zero failures/errors/skips**;
  14.996409s wall /7.427813s process CPU; native imports denied.
- Existing pinned offline image: **44 PASS, zero failures/errors/skips**,
  including six new native trades cases; 5.835575s test wall,
  6.617636s process CPU,162,404 KiB maximum RSS.
- Exact Arrow20.0.0/DuckDB1.5.5/pandas2.2.3; existing image only,1CPU/2GiB,
  networknone, read-only root/cap-drop/NNP, one source-ZIP-only read-only mount,
  actual exit0/noOOM/restart0. Normal `primus-build` slot used.
- ZIP94members, SHA256
  `6ededa2e4ca22842d7babf97bbe5c0323dc8a8a5a6085630b82de558e22a96d2`.

Evidence: private `phase_f_finish/20261115-F-v1/`
`f4-prep7-trades-approved-20261116/{stdlib-result.json,native/result.json}`.
These are generated fixtures, not actual-provider/public-overlap/user/CAS or
scheduled-canary certification. **F4 updater remains NOT commissioned; no timer
enabled.** Main still must compose all family bridges, qualify actual native
canaries and preserve dual accounting, overlap, user and publication gates.
