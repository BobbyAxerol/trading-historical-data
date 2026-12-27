# F4 daily-universe incremental preparation —16 November 2026

## Disposition

**SOURCE / GENERATED FIXTURES PASS, NOT COMMISSIONING.**
Focused source commit: `9743e48`. This extends the independent source work
in [the preceding F4 report](OKX_F4_PREP3_SOURCE_RESULT_20261116.md), under
the unchanged [approved F packet](OKX_FINISH_F_APPROVED_PACKET_20261115.md).
No provider request, market-data worker, publication, environment install or
timer was started. Existing A1/F2/F3 artifacts and unrelated work are retained.

## Implemented path

`TailIndex(..., ranking_day_ms=D)` now derives eligibility from the complete
seven-column series projection of the pinned immutable prior daily index.
It does not accept a caller-selected ranking subset or current ticker list.

1. Preserve the original four-table index with its existing one-time backup;
   never rewrite or copy old market Parquet. Default mode still preserves old
   membership and explicitly reports that no membership extension occurred.
2. In membership mode, accept exactly **one new closed UTC daily bar per
   product**, at D. Reject a multi-day tail before metadata insertion. Future
   orchestration must request a one-day new tail, plus its original overlap;
   this is not a multi-day catch-up or lifecycle-discovery implementation.
3. Capture only the matching row after the existing source/projection,
   overlap, native-readback context and physical-shard hash path. Keep at most
   1,000 original series /2MiB immutable one-day metadata, not 1,000×300 bars.
4. Require every already released eligible USDT SPOT/SWAP daily series before
   computing **all six original presets**. Missing even a low-ranked series
   blocks the entire ranking. Delivery/non-USDT series are not silently
   converted into a USDT universe. No synthetic cells, zero/forward fill,
   historical listing proof or automatic quarantine removal is introduced.
5. Reuse original `daily_universe`: exact Decimal quote-volume ranking,
   stable native-ID ties, known-at-close checks and original quality flags.
   Ranking D becomes membership `[D+DAY,D+2×DAY)`; `proof_verified=0` and
   `strict_pit=False`. Late historical ingestion is NOT claimed as historical
   point-in-time publication. Empty presets remain explicitly described.
6. Check each occupied preset's prior frontier: latest effective day D,
   bounded unique instruments, end D+DAY, ranking D−DAY. Insert all new
   records in one transaction; guard failure rolls them all back. Never
   overwrite an old record or bridge a membership gap. Final immutable-index
   hash and the original source/user/release obligations remain mandatory.

Private helper success is not physical source authentication. The actual
candidate chain still owes original native/wire audits and public overlap;
the helper cannot turn supplied receipts into authority.

## Actual tests

- Final **253 stdlib tests /23 modules PASS**, zero errors/failures/skips,
  Python3.12.13. Native imports were denied; none occurred. Recorded9.514s
  wall /4.771s process CPU /43,096KiB peak RSS. Includes full-scope missing
  series, precision/ties, immutable capture, bounds, one-day-only append,
  malformed/duplicate frontier refusal and transaction rollback.
- Final **35 native fixtures PASS**, zero errors/failures/skips, existing
  image `sha256:3ebae59378b6808c001cc051eea7a90f8d63d81ae61338546bd25982dc307f45`;
  Arrow20.0.0 /DuckDB1.5.5 /pandas2.2.3. Recorded3.732s test wall /4.765s
  process CPU /162,580KiB peak RSS;6.394s whole fixture lifecycle.
- The new generated native chain proves source/wire → exact daily Parquet
  → immutable index → original SDK. It reads today's exact Arrow Decimal,
  verifies new NEXT-day membership separately (without inventing tomorrow's
  bar), reads the existing pandas matrix view and refuses strict PIT.
  Existing pandas numeric output is unchanged; it is not a Decimal proof.
- Native tests used the ordinary Bobby `primus-build` slot,1CPU/2GiB,
  no swap/network, read-only root and only a source-ZIP mount. No original
  runtime/market-data mount or image build/pull occurred.
- Two earlier generated-fixture failures are retained, not relabeled PASS:
  a new assertion compared pandas float directly to Decimal; a later tiny
  one-day fixture attempted a second cursor after reaching the request edge.
  Both fixtures were corrected without production transport/reader changes.
  All four disposable test containers actually exited with no OOM/restart.

## Accounting / evidence / cleanup

PREP4 token `1a0ce16d42853a8c020e89d821cf4af4d55640129e9c468cade05400f61bd218`:
600CPU-s /4GiBread /32MiBout /128MiBtemp reserved BEFORE work, including all
prep, agent, tests, failures, source review, docs and commits. This is inside
F4, not borrowed F2 authority. Preserve the full conservative reservation at
settlement; measured fixture CPU/RSS above is not total packet accounting.
The fixed prep deadline remains16Nov06:44:09UTC; original F deadline unchanged.

Evidence under physical runtime:
`state/okx_historical/phase_f_finish/20261115-F-v1/f4-prep4-daily-20261116/`.

| Evidence | SHA256 |
|---|---|
| `stdlib-final-result.json` | `be394a975e284c323d6bd807df9becfe3495e9baebf27a3950f42f2139642895` |
| `native-final-r1/result.json` | `7ce8fbac1a26772503235e7acc6d7f2b19e6bf4937b6460ca2ee588429d0a14e` |
| Final83-member source ZIP | `d3719f4293d4eda30c34e141c678cbca78e89a7e0cb9af1e801f5a27998650de` |

All source ZIPs, failed/final test logs, inspections and controller copy remain.
Only the four exact terminal fixture containers and its copied `/tmp`
controller were removed. They contained no market-data mount; no image,
raw/partial data, checkpoint or other project's resource was deleted.
Retained fixture metadata before final closeout was about1.40MiB allocated;
whole-host free-space fluctuations are not attributed to this small fixture.

## Actual remaining gates

At06:21UTC, F2 still exited1/noOOM/restart0; both F2/F3 units failed/MainPID0.
F3 has no actual worker; F4/F5 market-data workers remain0. There is no F2
background worker to wait for. The manifest remains exact `c11c2c061cb987a7d3d2c42e3f4f3018c7829eaf78241ebd0ead5d033f83174f`.
All210 F2 /218 F3 frozen source members were rechecked unchanged.

F2's original60,000CPU-s allocation is fully conservatively settled and its
historical fault is `UNCLASSIFIED_STOP`. Recovery needs explicit new execution/
accounting authority; do not refund, reclassify, borrow quota or restart F3.
See [the F2 terminal report](OKX_F2_CONTROLLER_STOP_20261116.md).

F4 still requires actual whole-job routing for qualified core observed-trades /
Nitro1D, finite/ongoing transport integration, a kernel-supervised controller,
actual source/reader/two-user/CAS proof and commissioning canary/scheduled
cycle. No timer is admitted by these source fixtures. F5 remains NOT_RUN until
applicable release/operations/capacity gates pass. B0 is unchanged:
`pass_with_accepted_waivers`; no gate is waived here.
