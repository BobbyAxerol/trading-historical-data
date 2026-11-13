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
V04 offline acceptance/benchmark still needs its separate numerical envelope
after sizes and actual clean exit.

## Actual installation / matching regression / capture

- Approval documentation committed as `d84313e` without changing any frozen
  source. ONE successor queue installed22:44:24VN, exact approved source
  `36c60f6c...`; original queue remains stopped and byte-identical.
- Ordinary shared-slot **214host +214existing-image tests PASS**, zero skips.
  Host2.509testwall-s/2.982347CPU-s/28,469,797process-rcharB;
  image1.837testwall-s/3.372574CPU-s/27,233,595process-rcharB. Fixture asserts
  primus/public namespace/data_loader origins all come from the frozen ZIP.
  No image built/pulled, consumer wheel installed or test exception used.
- Actual first capture activated22:46:05VN; deadline23:31:05VN, not extended
  at Docker startup. Preparation debit190.299593CPU-s (including120prior),
  299,706,803readB (including128MiBprior), retained-output/log debit13,328,384B.
  CPU runtime allocation remains within7200TOTAL minus241old minus prep.
- Actual CID
  `b750268e61dd93fe62ac8af2c3746f354ad3e2a1e51136071a5448e97a8dafa0`;
  pinned image,2CPU/2GiB/noSwap/128PIDs/read-only/restart=no verified. At
  22:47:53VN actual running/noOOM/restart0. ProgressBTC104native pages;
  cumulative120GET (16old+104new), no unknown/pending reservation in sample.
- Sample heartbeat103pages:441.203459TOTALCPU-s/1,449,157,570chargedreadB/
  37,584,896ALLoutputB. This is live acquisition, NOT full coverage/acceptance.
  Raw/source→Parquet exact readback and SQLite cursor run before each commit.
- Manifest remains `4210fd8c...`; no dataset publication, raw deletion,
  consumer change or permanent updater. Freevolume1,140.184GiB/local199.144GiB
  measured, not a market-data-growth-only figure (shared host may change).

## B2 terminal diagnosis —source-only, no runtime repair

The final result constructor in `tools/okx_overnight/b1_worker.py` expands
`**ledger.summary()` and then supplies `raw_deleted`, `consumer_released`,
`prior_budgets_reset` explicitly again. The summary already contains all
three. Tiny stdlib reproduction raises exactly
`TypeError: dict() got multiple values for keyword argument 'raw_deleted'`.
This is a deterministic final-report constructor bug after the248commit
messages; not evidence of OOM or a failed archive download. It does NOT
replace full-period schema/hash/source/coverage acceptance or turn the old
nonzero exit into clean success. No B2 code, checkpoint, result or failure
receipt was modified, no conversion/download restarted, no A1 gate bypassed.

## First completed symbol —22:50:09VN

Small `mode=ro`/`query_only` SQLite page/window metadata snapshot (no raw or
Parquet scan during live writer) shows:

| Native series | Window status | Pages | Written rows | Revisions / unchanged |
| --- | --- | ---: | ---: | ---: |
| BTC-USDT-SWAP | REQUEST_BOUNDARY_REACHED |183|54,720|0 /0|
| ETH-USDT-SWAP | PAGE_COMMITTED_NOT_COMPLETE |48|14,400|0 /0|

BTC source bounds1791158400000–1794441540000 cover every requested aligned
minute count05Oct00:00–11Nov23:59UTC. Worker still owns final per-ID gap/
coverage reconciliation; this page snapshot is not separate V04 acceptance.
Next symbolsSOL/BNB/DOGE remain scheduled within the same one worker/quota,
not extra activations. Actual container still running/noOOM/restart0.
Heartbeat charged458.459891TOTALCPU-s/64,593,920ALLoutputB including old
debits/reserves. Original B2 and expired N02 stay untouched.

## Capture completed —23:03:05VN13Nov2026

Actual pinned container exited **0**, no OOM/restart, at
`2026-11-13T16:03:05.82422669Z`. No new capture or automatic retry started.
All five native perpetual IDs BTC/ETH/SOL/BNB/DOGE-USDT-SWAP reached the
requested boundary: **54,720 unique minute slots per ID /273,600 total**,
zero missing slots and empty gap intervals in each worker coverage report.
UTC bounds05Oct2026 00:00–11Nov2026 23:59 inclusive (38days, not full history).
Each ID used183pages;915newGET,931cumulative including the16old attempts.

- RegistrationSHA `8138786634ffae5b047c20f73ceef862a87b1e9b84b9c5826187a5bd0878baec`.
- CoverageSHA `23efaddad77c17b729f51994e1007812645da1fe571469bb1c28a0ceb2dbaef7`.
- ResultSHA `fd428992c65ad43c0b3773259ada57f8a8e8741b476c8a78961ddc623d9bf572`.
- Settled cumulative643.763535CPU-s/1,799,189,144read+decodedB/
  28,080,321responseB/192,544,768ALLoutputB, including old costs/debits.
  Budget pending=null/reserved0; every ceiling retained, no refund/reset.
- Physical `du -s -B1` on the real volume V03-R1 directory:179,412,992B
  (~171.1MiB). This differs from cumulative ALLoutput because that also
  includes old retained output/reserves. Physical free:volume1,224,108,253,184B
  (~1140.0GiB),vda1212,019,257,344B(~197.5GiB), measured after exit.
- All100local/frozen source pins still exact, no HEAD dependency. Manifest
  remains4210fd8c...; no wheel install, public endpoint or permanent updater.
  Capture result explicitly keeps full_history_verified=false and
  consumer_released=false. V04 independent payload/schema/query acceptance
  is still required; finite slot coverage is not that release gate.

Source-only B2 report constructor fix and59regressionPASS committed3d9a9e7;
all248candidate metadata hashes/counts reconcile, without claiming a repaired
old exit or full payload acceptance. [Next finite packetC](OKX_B2_CLOSEOUT_AND_ACCEPTANCE_RECOVERY_20261113.md)
is PROPOSED_ONLY because N02 expired and V04 has no numerical execution grant.
No raw/ledger/partial deleted: these remain acceptance inputs, not safe trash.
