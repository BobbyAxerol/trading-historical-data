# V03-R1 — approved namespace amendment execution

## Authority

Bobby replied **“Duyệt hết nhé”** to the exact
[12-field namespace amendment](OKX_V03R_NAMESPACE_AMENDMENT_20261113.md),
preserved at commit `58d5353`. This additive record supersedes only the
historical PROPOSED status. It does not extend N02 or authorize B2 retry,
publication, updater, image build, raw deletion or environment modification.

Corrected deterministic source ZIP SHA256:
`36c60f6c08d13c1c62063504418c9397700d8f4ffbeaec48ad3a4bdaf8049f33`,
100 Python members/336,491 compressed bytes. Repacked in memory and reverified
before execution; old `d712db43...` ZIP and containment receipt unchanged.
All171N02 source-member pins still match; neither source has HEAD dependency.

## Scope and cumulative resources

SAME unused first capture: BTC/ETH/SOL/BNB/DOGE `-USDT-SWAP`, native1m,
half-open UTC05Oct–12Nov2026,54,720slots perID/273,600total. Whole native bars
with contract/base/quote volumes; no archive splice or lifecycle override.

2CPU/2GiB/noSwap/128PIDs/restart=no; ONE45min FROM first activation, hard
08:00VN14Nov/latest07:15 admission. Same cumulative1000GET<=1rps (16spent,
<=984new),7200CPU-s/4GiBresponse/12GiBALLoutput/16GiBread+decode. Debit241old
CPU+120spent preparation+>=60new preparation;old1,091,232,983readB+128MiBprior
prep+>=64MiBnewprep; greater actual measured costs charged. Retain all old
output and reserved logs inside totals. Never borrow N/R2 quota.

ONE finite0.25CPU/512MiB metadata queue; no leases while waiting. Priority
settled first, fresh normal-slot host/image regression verifies all reader
imports from the ZIP, then fresh pins/health/floors/five leases and capture.
Unknown reservations or started test/worker failure STOP, no automatic retry.

## Actual predecessor state —22:42VN13Nov

B2 progressed248/248, but exited1 at22:07:24VN on a final `TypeError`:
`n01-b2-failure.json` status `N01-B2_STOPPED_RETAINED_NO_IMPLICIT_RETRY`.
Actual noOOM/restart0, peakRSS739,184KiB. Logs show248file-commit messages;
that is retained checkpoint evidence, NOT clean-exit acceptance. Original
costs42,930.825247CPU-s/97,859,068,542readB/25,584,058,368ALLoutputB remain.
No restart, reconversion, acceptance scan or relabeling was performed.

N02 coordinator stopped21:54VN at its original admission cutoff. No N02
activation/A1 worker exists. These are terminal predecessors for independent
V03-R1 priority only, NOT N02/B2 PASS or authority to extend the night packet.

## Entry / evidence

Approved ONE-use entry (do not rerun after registration):

```bash
cd /srv/primus/src/historical-market-data
PRIMUS_HMD_OKX_V03R1_20261113_APPROVED=approved \
  OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 \
  /home/bobby/pool_alpha/.venv/bin/python -B \
  -m tools.run_okx_venue_v03r_20261113 \
  --install-approved --namespace-amendment-approved
```

Runtime: `/srv/primus/historical-market-data/state/okx_historical/phase_venue_compat/20261113-v03r1-v1`.
Unit: `primus-hmd-okx-venue-v03r1-20261113.service`.
Read queue/test/registration/container/heartbeat/progress/coverage/result JSON;
queue installation alone is not a test PASS, capture or endpoint publication.
Next actual receipts will be appended here. V04 offline acceptance/benchmark
still needs its separate numerical envelope after sizes and actual clean exit.
