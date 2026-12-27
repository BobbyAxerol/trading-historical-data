# A1 equivalent digest preparation —15Nov2026

1. **Status/authority:** source-only optimization under Bobby's active ordered
   goal; no new runtime grant/worker/measurement admission. DR3 remains failed.
2. **Objective:** remove repeated serialization of fixed market fields while
   preserving EXACT original canonical JSON/SHA256, including all non-provenance
   fields and Decimal lexical/sign behavior. This is one A1 hot path, not full
   normalization/sort acceleration or proof of recoverable DR3 DB contents.
3. **Scope/non-goals:** new a1_prepared_digest.py and generated stdlib tests.
   No changes to any of the130live V06 closure members or the seven prefix
   semantic modules. No DB open/copy, payload/GET, runtime, manifest, wheel,
   environment, timer, raw deletion, source pin edit, push or merge.
4. **Prerequisites/inputs:** actual DR3 terminal and unchanged original inputs,
   current A1 exact_checker/market_digest/schema/provenance policy. Example
   rows in tests are generated, not market-source validation witnesses.
5. **Guide/reuse:** implementation_plan H06/H07 acceptance/H03 efficiency;
   existing market_digest, PROVENANCE and numeric field definitions. Exact
   source-row checking, physical hashes, prefix proof, reconciliation/coverage,
   resource/wall gates and actual user publication obligations stay unchanged.
6. **Deliverables:** PreparedMarketDigest retains one <=64KiB constant JSON
   template, no history/instrument cache. Dynamic fields encode every call;
   field/key/type/static drift uses the exact original implementation. Whole
   resulting stream is hashed, not a projection or replacement hash function.
7. **Order:** byte/hash equivalence fixtures → focused commit → separately
   admitted matching-codec whole-part comparison/measurement of all eight
   real families → qualify remaining FULL pipeline/cost/wall → only then wire
   into a newly frozen A1 context. No live monkeypatch or old retry.
8. **Actual fixtures:**9tests PASS/0skip; independent oracle over every schema
   field mutation, nullable/new fields, signed zero/24-digit amount, Unicode,
   escaped strings, provenance exclusion, nonfinite float failures,300changing
   rows and bounded/no mutable cache. No native codecs or original data.
9. **Preparation bounds/measurements:**1CPU affinity/512MiBAS/20CPU/40wall,
   network connects denied, no output payload. Whole test+generated benchmark
   0.447041wall/0.439625CPU seconds,27092KiB RSS. For3840generated rows per
   variant: reference0.095702/0.095427CPU-s versus prepared0.063510/0.062103;
   about1.5x ONLY this generated digest loop. Exact aggregate SHA256
   65da42458edd8c329c988a900fca8269ecbcc3aeb646be2501fba5c1bf5dba70.
   Do NOT apply this ratio to real normalization, full A1 or wall admission.
10. **Exit:** source prototype parity only. Actual whole-part/matching native
    parity/performance and final integration NOT_RUN. Current A1 pipeline and
    authenticated prefix remain unchanged; no new data acceptance certificate.
11. **Stop/recovery:** retain originals/failure/costs; first-row digest mismatch
    raises, unknown schema drifts to original serializer, never drops a field.
    Any future measured full-stage fit must include every remaining proof and
    original caps/clocks/costs; no refund, fabricated checkpoint or deadline.
12. **Handoff:** V06-R2 live audit remains independent, no hotpatch. Full S1/T1
    acceptance/reconciliation/benchmark, publication/users, H07 full-period,
    daily70 evidence, H10 commissioning and H09A remain incomplete. This module
    is NOT imported by a running/frozen worker or an activated new launcher.
