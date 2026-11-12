# T1 — exact precision repair and checkpoint-preserving recovery

## Current execution card

1. **Status:** owner APPROVED the ONE-r3 packet (formerly line104) on12Nov2026.
   Full matching regression **288PASS,zero skips16.406s**, normal shared slot;
   read-only terminal/journal/five-lock/mount/monitor preflightPASS.
   FINAL matching288PASS/zero skips15.796s; **ONE R3 RUNNING**18:30:37VN,
   absolute deadline20:00:37VN12Nov2026. Do not repeat this consumed launch.
2. **Goal:** retain the source quantity exactly and continue after the 87
   committed files, not redo successful downloads/conversion.
3. **Scope:** native non-book numeric profiles, mixed-profile acceptance,
   uninstalled additive reader, pinned complete-prefix review and fixtures.
   Existing manifest, published endpoints and both user environments unchanged.
4. **Inputs:** immutable r2 terminal receipts, 87 candidate pins, eight qualified
   pilot overlap proofs and the already captured failed BETH raw ZIP below.
5. **Guide:** [S1/T1 acceptance/reader card](OKX_S1_T1_ACCEPTANCE_READER_OPERATIONS_20261112.md),
   [continuation §§17–19](OKX_H06_H10_CONTINUATION_20261112.md),
   [H06/H07/H10 tracker](implementation_plan.md); unified OKX guide
   §§18,20,22,26,28.7–28.11. This is not a new historical scope/phase.
6. **Artifacts:** versioned numeric profile, conversion/acceptance/reader
   fixtures; `nonbook_precision_resume.py` supplies bounded review/continuation;
   `nonbook_r3.py` and the separate R3 launcher/worker enforce the approved
   single activation and durable90-minute amendment without rewriting R2.
7. **Order:** bounded source diagnosis → exact fixtures/normal-slot regression
   → focused commits → approved one-use recovery registration → verify
   all 87 complete files → remaining 161 → later full acceptance/benchmark.
8. **Tests:** preserve the exact offending lexeme, scale/overflow/nonfinite/
   float refusal, legacy defaults, Parquet round-trip, mixed-profile conflicts,
   dedupe, reader Decimal/DuckDB, hash/cap/refusal and failure retention.
9. **Resources:** normal `primus-build` for Arrow/DuckDB; stdlib-only tiny checks
   need no heavy slot. No consumed test exception is reused. r2 deadline
   18:00 VN on12November expired; its retry remains consumed. R3 gets exactly
   90minutes FROM actual activation, not from testing or this approval message.
10. **Exit:** one R3 after full matching tests and immediate fresh preflight;
    successful248private candidates are NOT a production release.
11. **Stop:** consumed/partial R3 registration, slot refusal, pin drift,
    precision/overflow, bad qualification, hash/path/cap/monitor/mount failure:
    retain raw, partials and receipts; no automatic next attempt/reset.
12. **Handoff:** execute the approved envelope below once after verification;
    full inventory acceptance, real query/RSS benchmark and publication remain
    later gates. No installation or manifest mutation in this continuation.

## Actual source diagnosis

- Failed archive: `BETH-ETH-trades-2026-10-24.zip`, 13,814 compressed bytes;
  one CSV member, 75,804 expanded bytes, 1,440 rows, ZIP CRC/EOF checked.
- Row 1,130, trade ID `5246631`, event Unix-ms `1792854152134`:
  native `size="0.0060349999999999996"` has 19 fractional digits.
  Native price scale is at most four; this is a quantity-scale refusal,
  **not OOM, transport failure, missing data or a price error**.
- Keep that exact source value. Its float-like appearance does not authorize
  changing it to `0.006035`, applying tick/lot rounding or reconstructing a fill.
- Raw SHA256:
  `9f88d61d046f0a4a6de575d2d1d5388ee4e09c307eb9fd4390674e106091c92a`.
- Actual source re-normalization: **all 1,440 rows PASS** with the explicit new
  profile, exact lexeme retained, CRC/EOF complete; zero GET/runtime writes.

## Explicit additive profile, not a global schema migration

- Legacy default remains `decimal128_rates24_prices18`, including existing
  released Q/reference readers, old candidates and immutable frozen ZIPs.
- New non-book profile is
  `decimal128_rates24_prices18_amounts24_v2`: quantity, volume, volume_ccy and
  volume_quote become **DECIMAL(38,24)**; price/OHLC remain (38,18), rates (38,24).
  Native units and raw lexical provenance remain unchanged.
- This retains 128-bit decimal width, rather than adding float columns or a
  second copy of all canonical history. See [Arrow's exact fixed-point type](https://arrow.apache.org/docs/python/generated/pyarrow.decimal128.html).
- Explicit tradeoff: amount fields have 14 integer digits and 24 fractional
  digits. A value at/above 1e14 or requiring >24 nonzero fractional digits fails
  closed. **No automatic rounding, inferred profile or Decimal256/float fallback.**
- Complete legacy receipts remain reusable without adding a field or rewriting
  any old payload. New receipts pin their numeric profile. Acceptance checks
  each input profile, then emits one explicit versioned snapshot profile.
  Mixed-input promotion revalidates every value, refusing large legacy amounts
  that would overflow the narrower integer range.
- Reader schema follows the hashed release descriptor; unknown profiles and
  mismatched Parquet metadata fail. The source export is not installed in either
  user's venv and is not newly declared in the manifest.

## Preserved checkpoint and accounting evidence

Metadata-only review: **87 receipt pins match**, **2,865,483 rows**, **1,529 parts**.
This is not yet the proposed full raw/ledger/part hash review. Listed input sizes:
17,299,181 raw bytes +263,933,952 private ledger bytes +183,880,112 Parquet bytes
+564,172 receipt bytes. No payload was deleted or moved.

| Immutable r2 evidence | SHA256 |
| --- | --- |
| registration | `35aa32b08887570b95de57a0598f8956681152437e3584f335d24489a98578f0` |
| checkpoint (87 files) | `52c0d1b0511bf0ac93ca2c75ac72ea1fb2da4de537a20cb4ec7118ac94331b3e` |
| failure | `6a0d0b48747580c484bcc8f6eb18d709624425027aaad3027f5133f6d3d85cbd` |
| eight-pilot qualification | `e53e5e0533c3f4162ffd39e4ef01db0a4245521a1dda6f2b6091be4addef53d6` |
| source ZIP | `841e740268b14148d565e87694a55ddd322727c6f1b33c27bc143d56bf7e99d0` |
| deadline amendment | `3da93e712a4595c474ed24eb9a1dd06cb01f99684fc70fd902a443833ef2736c` |

r2 container `d7f3903c…`: stopped, exit1, OOM=false, restarts0. Failure CPU
1020.558999 cumulative; approved conservative debit **1,021 CPU-s**, leaving
**3,979** of the original 5,000. Transport journal last observed: **96 GET /
34,090,219 charged response bytes / 8 REST reservations / 88 captured ZIPs**.
Remaining **504 GET / 16 REST reservations / 2,113,393,429 charged response
bytes**; reservations are not refunded. Refresh exact counters before admission.

Canonical manifest SHA remains
`185e9d173ff7c6d411f142ef39bcb108595dcdeef281bcf609d12e362c96064a`.

## ONE r3 envelope — OWNER APPROVED12Nov2026

The owner explicitly approved this entire envelope. A new exclusive registration,
source ZIP, amendment and container are permitted ONLY after matching regression.
Keep every prior registration/receipt/journal binding. Old r1/r2 launchers still
refuse another generation; the new R3 entry point is separate and one-use.

- ONE retry, **90 minutes from activation**, persisted as an absolute deadline;
  2 CPU / 2 GiB / no swap / 128 PIDs, same existing image, no build/pull.
- Same cumulative 5,000 CPU-s / 600 GET / 24 REST / 2 GiB responses / 12 GiB
  all-output caps, including all old partials/evidence; debit at least 1,021 CPU-s.
- Same five locks, single-heavy rule, fresh-monitor hold≤300s, original clock
  domain, manifest/policy/volume identity, ≥305 GiB volume/105 GiB local free
  and ≥100k inodes. Recheck all immediately before starting.
- Bounded complete-prefix review: ≤512 MiB read, fully charged once per actual
  read. Verify pinned 87 raw/ledger/part hashes and all eight pilot proof hashes;
  no CSV reparse or re-encoding of those files. Preserve the failed partial.
- Start at missing file 88, reuse its CAPTURED raw without GET, then continue
  only remaining inventory with the explicit new profile. Commit each file only
  after complete CRC/EOF + exact Parquet readback. No automatic next retry.
- No new scope/orderbook fetch, raw deletion, permanent updater, endpoint
  publication, environment installation or grant to later acceptance/publication.

## Verification log

### Actual ONE-r3 activation and first progress

- Activated **12Nov2026,18:30:37.196VN**, absolute deadline
  **20:00:37.196VN**. Detached container
  `492b0d2b356084f1bb2e3123e75411f418ce0c01b949bc8d522bf012806256a8`;
  restart=no,2CPU/2GiB/noSwap/128PIDs. Existing image reused,no build/pull.
- Final preactivation matching suite **288PASS,zero skips15.796s** through
  normal shared slot. HEAD `b4c13cf99fd8249caf94334cf6c2f510d6049166`,
  frozen/verified source clean (`dirty_source=false`); unrelated worktree changes
  not bundled. Source ZIP
  `4ebad161173f8722b1bac6361989a6dfab49e58f44d1eab8034b9b34df9de1cf`.
- R3registration SHA
  `35af64593864ba20b4c486256deb666422a9ffb2a45f0a99a3fc62b226070eaf`;
  amendment SHA
  `f2125ff62829f2eaca58a1694d705564e65f72dae4b86e70b7f072b9e53fb0ab`.
  Stored below the existing private T1root; no original receipt was overwritten.
- Worker verified ALL87complete raw/ledger/part pins and8pilot proofs ONCE,
  **466856983read bytes** (<512MiB). Reused87without GET/re-encoding.
- Failed file88 BETH24Oct: **1440rows,complete CRC/EOF/exact Parquet readback
  PASS** using amount24V2,original raw9f88d61d... . Transport total for that
  file remains **one archive attempt**: no new GET to repair the precision loss.
- Sample **18:31:28VN**: **98/248files,2881183rows,1542parts**, no reported
  duplicate/conflicting revision, no failure. Actual container running,
  OOM=false,restarts0; sampled memory133.3MiB/2GiB,CPU71.91% (not a peak).
  Total cumulativeCPU1057.376399s,all-output904485418bytes. These are partial
  progress values, NOT complete-inventory acceptance or a speed guarantee.
- Free disk at sample: volume1262508048384bytes (~1175.8GiB),local
  253601898496bytes (~236.2GiB),above305/105GiB floors. All raw/partials kept.
- Manifest remains185e9d17... . No publication,consumer environment install,
  permanent updater,scope expansion or new quota. Full248acceptance/real-query
  benchmark/publication remain later gates; background job left running.

### Matching-source preparation

- R3 full matching suite: **288PASS/zero skips16.406s**,29modules including new
  single-use/deadline/terminal/pins/old-journal/network-counter/frozen-import/
  normal-admission fixtures, plus Arrow/Parquet/DuckDB mixed-profile regression.
  Prior274-test suite alsoPASS16.444s once the shared slot became available.
- Fresh R3 read-only preflightPASS: exact stopped R2, all immutable evidence
  pins, ledger SHA `3b504d2aa57cc7d8f1bcff03d6723db023e554928cac72adb1df872e7130e653`,
  network96GET/34090219charged bytes/8REST/88captured. Metadata read763750bytes;
  no payload acceptance claimed from this lightweight check. No runtime writes.
- Launch command (Bobby,repository cwd; **operator must not repeat**):

  ```bash
  PRIMUS_HMD_T1_R3_20261112_APPROVED=approved \
    /home/bobby/pool_alpha/.venv/bin/python -B \
    -m tools.resume_okx_nonbook_t1_r3_20261112 --run-approved
  ```

- Launcher reruns full matching regression immediately before freezing source;
  test waits do not activate R3. A failed/partial registration forbids rerun.
  Status: `python -B -m tools.okx_nonbook_t1_status`; Docker state must separately
  prove liveness. Frozen worker continues even if checkout later receives commits.

### Earlier source-only evidence (superseded by the pass above)

- Focused local commits: `5b57bc8` exact profile/conversion/acceptance/reader;
  `c038b81` pinned87-file review/continuation primitives and six fixtures.
- Source and these commits have **not** been pushed, installed or activated.
- 13 tiny stdlib-only precision/contract/reuse fixtures PASS; latest matching
  run **3.163 seconds**, including charging both receipt re-reads.
- Actual failed source: all 1,440 rows exact-profile normalization PASS.
- Full matching Arrow/Parquet/DuckDB suite: **not completed**. Normal admission
  refused exit75; two 55-second queues and one 600-second queue timed out124,
  without a test result. Exact slot holder observed PID689401/python3, already
  active about17minutes with0.93CPU-s, not this queue; it was left untouched.
  No bypass, other-session termination or reuse of a consumed exception.
- Full-period acceptance/benchmark/publication: **not executed**.
