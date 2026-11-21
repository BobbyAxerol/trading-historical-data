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
