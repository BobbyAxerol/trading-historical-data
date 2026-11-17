# F3R — approved recovery, 17 November 2026

Bobby's explicit “Duyệt hết nhé” approves the proposed new recovery window
and exact read pin, in addition to the previously approved +336 GiB read.
This amends the old card's expired clock and predecessor pin only. It does
not change or refund any historical reservation, failed receipt or checkpoint.

## Twelve-field execution card

1. Scope: F3 reference/causal ATM/held-leg/replay and reader qualification;
   F4/F5 may follow only on genuine predecessor PASS and their original caps.
2. New first prep: 17Nov04:07:13.319444 UTC. Fixed end 12:07:13.319444 UTC
   (19:07:13 Vietnam), within the approved absolute 19:30 Vietnam hard stop.
   Preparation and tests consume this same eight-hour window; no launch reset.
3. Read predecessor: exact SHA
   `9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1`.
   Authenticate genuine F2 receipts at039919a1… and prove the only later
   changes are updated_at and the explicitly retained Binance daily audit SHA.
4. Accounting: old F3 CPU4,445.555 s/read356.75 GiB/output3,397,386,240 bytes
   stay immutable. Cumulative F3 caps30,000 CPU-s/720 GiB read/16 GiB output.
   Whole-F read4,048 GiB; no added CPU or other stage allowance.
5. Inclusive future CPU: preparation500 + worker15,500 + finalization9,000
   + controller500 =25,500 s; residual original CPU25,554.445 s.
6. Inclusive future read:2 +224 +128 +0.5 =354.5 GiB. Temporary worker1 GiB;
   retained old generations count, no deletion to disguise growth.
7. One new data-worker start, no automatic retry. Preparation reserved before
   source edits. Append-only recovery ledger; old original DB read-only.
8. Profile: existing pinned image,1 CPU/2 GiB/no-network/no-swap, ordinary
   Bobby build slot, shared3 CPU/8 GiB. No image build/pull or host recapping.
9. Freeze functional source and execution config in separate commits. Fresh
   matching native regression including the eight Arrow24 codec tests must PASS.
10. Preserve both disjoint reference grids,30-day policy/held-leg oracle,
    native quantity/Decimal, bounded payload replay and whole-pipeline fit.
    Exact LIST child-label normalization only; no relaxation of data checks.
11. Clean native exit0/noOOM/restart0 → two real-user shadow probes → exact
    two-reader CAS preserving all other datasets → both post probes → HMD-only
    environment/pin qualification. Never claim environment completion early.
12. Hash/precision/schema/quality failure, OOM, unsafe mount, resource floor,
    quota or deadline → STOP_RETAINED. No A1 recovery, fetch, raw deletion,
    implicit repin, dependency-wide sync, Portal/QuantBT edits or push/merge.

Runtime authority and immutable accounting snapshot:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-F3R-v1`.
Authority SHA00c603f51aa39518390a20fae76c792feac40a6095309e55814b1a4a0b440d5b.

Related: `OKX_N3_F3_RECOVERY_REQUIRED_20261117.md`, original F packet and
`implementation_plan.md` H03/H04/H06/H07/H10. A1 remains BLOCKED_RETAINED;
this recovery does not certify full H07 factor vintages/executable coverage.
