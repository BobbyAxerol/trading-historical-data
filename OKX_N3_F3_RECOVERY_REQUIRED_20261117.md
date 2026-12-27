# N3 — actual release and F3 recovery decision, 17Nov2026 Vietnam

Recorded around01:45VN. Hard stop remains10:00VN17Nov =03:00UTC17Nov.
This document records results and an UNACTIVATED recommendation. It does not
increase the approved N3/original-F limits or authorize another worker.

## Actual outcome

| Stage | Actual state |
| --- | --- |
| F2 | Published; both users shadow/post queries, cursor and ACL PASS |
| F3 native preparation |180/180 PASS; existing environment not changed |
| F3 worker matching fixtures |139/139 PASS; then synthetic codec fixture failed |
| Codec correction |8/8 actual Arrow24 regression PASS, zero skips |
| F3 full-period/user/publication |Not executed; no F3 release |
| F4 commissioning / F5 ETH2025 |Not started; predecessor not qualified |
| A1 |BLOCKED_RETAINED; not restarted or published |

F2 canonical manifest SHA:
`039919a1356361afd2924b790bb93dab082014653f481d74dff6b5ee18ee6db4`.
CryptoOKX1m has12,623,268 rows in3,155 parts/five instruments, preserving
273,600 previous public rows. Different instrument start dates remain
explicit; SOL remains the prior38-day window. Not a full-source-history claim.

Actual F2 publication at18:11:33UTC16Nov =01:11:33VN17Nov. Receipt:
`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-N3-v1/finalize-1/completion.json`.
Receipt SHA539c83ac64ff4f0928e601ba42c8a5695a969d7d221ee224996572e4de62fd65.

## F3 failure is a reproducible fixture bug, not an OOM or market audit

Exact worker CID:
`53ab92caec83e09a9593dc8dbc7d157843e0c40442d76100b1ca3c695d07766d`.
Actual exited1/noOOM/restart0 at18:33:42UTC16Nov. Native original failure:
`H07_W1_ACTUAL_ARROW24_EXACT_ZSTD_ROUNDTRIP`. The outer controller reports
missing result.json because the native child failed before producing it;
the original native/supervisor receipts are preserved, not overwritten.

The default Parquet compliant LIST encoding renames Arrow list child `item`
to `element`. Exact table equality with metadata therefore fails even when
values/types/precision/metadata have not changed. The existing production
numeric table_digest already canonicalizes this label. See the official
[Arrow write_table documentation](https://arrow.apache.org/docs/python/generated/pyarrow.parquet.write_table.html).

Additive correction `tools/okx_overnight/f3_nested_codec.py` permits ONLY those
two LIST child labels. It still rejects metadata/unit, decimal last digit,
quantity, top-level name, struct child name and nullability drift. Native
8/8 regression PASS:0.713CPU-s,21,385,082rchar bytes,118,456KiB peakRSS.
This helper is NOT hotpatched into the failed/frozen worker. It needs a
separately frozen recovery context before any whole-period retry.

## Why no automatic retry

The existing controller settled its failed worker conservatively at the FULL
read/output reservation:352.5GiB read, not measured352.5GiB physical IO.
No user phase or market audit had run. This is an accounting constraint,
not disk exhaustion or evidence that the entire data set is corrupt.

Original F3 read cap384GiB, charged1.25GiB older prep/probes +2GiB N3prep
+352.5GiB failed-worker reserve +1GiB codec diagnostic =356.75GiB.
Remaining **27.25GiB**, insufficient for the unchanged whole-pipeline proof.
Old settlements remain immutable; no refund, latest pin, or hidden reset.
Failed worker fault is retained asUNCLASSIFIED_STOP; no retry is admitted
by silently relabelling that old row asHARNESS.

CPU charged4,445.555 of30,000CPU-s; remaining25,554.445CPU-s. The codec
diagnostic's250CPU/1GiB/16MiB debit includes its preparation/source/tests.
No pending F3 worker reservation remains. N3's separate8,000CPU/80GiB/6GiB
F2 correction is settled once; it is not available to borrow for F3.

## Unactivated recovery recommendation — one decision, not micro-grants

This is a proposal requiring new authority because the fixed read ceiling
and retry admission must change. No execution/configuration is activated.

1. Owner decision: additive F3 correction, same data/instruments/contracts;
   authenticate the original failure plus actual8-test reproduction as a
   HARNESS adjudication in a NEW record; never edit the old failed row.
2. Keep original F3 first clock18:29:52UTC16Nov and its02:29:52UTC17Nov phase
   end, bounded also by03:00UTC hard stop. No clock reset at new start.
3. Add **336GiB read allowance only**; F3 cumulative read ceiling720GiB and
   whole-F ceiling4,048GiB. Preserve every earlier debit and other stage cap.
   This is an allowance, not disk allocation or a claim it will all be read.
4. No additional CPU grant: prep<=500CPU, worker<=15,500CPU, finalization
   <=9,000CPU, controller<=500CPU =25,500CPU within25,554.445 remaining.
5. Private worker1CPU/2GiB/no-network, existing pinned image and offline
   codecs; all job families remain inside shared3CPU/8GiB. No image build.
6. Read prep2GiB +worker224GiB +final128GiB +control0.5GiB =354.5GiB;
   available after the proposed increase363.25GiB. Existing output/temp caps
   unchanged, all current retained state included; no source/raw deletion.
7. One new data-worker start, no automatic retry. Separately commit source
   and config; native codec and matching regression must PASS before launch.
8. Authenticate genuine F2 SHA039919a1…; no external/latest manifest adoption.
   Use same public pinned source/reference/book snapshots and original data.
9. Preserve all30day/reference/held-leg/replay/precision/hash/reader gates.
   Do not reduce proof to fit budget or claim full H07/executable coverage.
10. Worker clean exit0/noOOM/restart0 -> both users shadow -> exact two-reader
    CAS -> both post -> qualified HMD-code-only environment finalization.
11. Only after genuine F3 PASS may F4/F5 continue in their ORIGINAL remaining
    caps and this night's hard stop. They receive no new budget from this proposal.
12. OOM, hash/source/data-quality failure, unsafe mount, floor/quota/deadline,
    user/schema/precision mismatch -> STOP_RETAINED; no further start/repin.

## Host / background state

At18:41UTC:root available203,667,681,280bytes (~189.68GiB); volume available
1,090,961,014,784bytes (~1,016.04GiB). No new market payload was fetched by
N3. Its private codec/source/evidence allocation is about232MB; retained.

F3 worker and diagnostic units have stopped. No N3 heavy data worker is
running. The15 ordinary HMD Compose services remain running, unchanged.
Monitor statusPASS, operational B0pass_with_accepted_waivers at18:43UTC.
Nothing is being kept in a polling loop while pretending a worker is active.

Source commits:2135048(F3 context),6d8c7ff(config),2614306(codec correction),
5f972de(diagnostic config). Local commits only; no Git push/merge.
