# M3-r1 — actual corrective qualification PASS, NOT full A1

## Authority and actual execution

Owner explicitly approved the exact one-start corrective packet in
[the twelve-field packet](OKX_A1_M3_R1_CORRECTIVE_PROPOSAL_20261115.md).
Preparation began15Nov06:31:01UTC, source commit `c587cfe`, separate immutable
config commit `8675e45`. No old generation/config/receipt was rewritten.

- Runtime `/srv/primus/historical-market-data/state/okx_historical/phase_h06_acceptance/20261115-A1-M3-r1-v1`.
- Unit `primus-hmd-okx-a1-m3-r1-20261115.service` used the ordinary
  `primus-build --wait` slot and existing maintenance/five input leases.
- Exactly ONE container start, no retry:
  `8fc9ad0ea7db66d2c7534eec181c9115d42a0b0a54c8b76f347333202b9abd84`.
- Actual worker15Nov06:35:20.566681UTC–06:38:22.889583UTC,182.323seconds.
  Settled Docker: exited/exit0/Pid0/noOOM/restart0. Controller:
  inactive/dead/MainPID0/Resultsuccess/ExecMainStatus0.
- Actual validated2CPU/4GiB/noSwap/128PIDs/networknone/read-only root,
  pinned existing image/no pull/build and read-only original inputs.

## Qualification results

1. Full matching native suite: **126 tests PASS,0errors,0failures,0skips**,
   wall21.503seconds/CPU16.670seconds; Arrow20.0.0/DuckDB1.5.5. It includes the
   corrected FUTURES dated-bar missing-minute fixture, original negative
   cases and new explicit-context/corrective authority regressions.
2. Only AFTER that gate passed, measured SAME original **eight WHOLE parts,
   77,089 source rows**. All original vs batched-original and
   batched-prepared comparisons passed: all canonical values, complete staging
   schema/values/digests/ingest ordinals and exact row counts. No clipped
   selector or fake original-prefix certificate.
3. Joint77,089-row private partial candidate passed **six real bounded
   queries**: dense/sparse ×5minutes/1hour/24hours. Dense cursor resume passed;
   sparse single-row cases do not exercise multi-page resume. No accepted
   manifest or public endpoint was fabricated for the benchmark.
4. Final worker status `M3_R1_COMBINED_EIGHT_PARTS_COMPLETE_NOT_ACCEPTANCE`;
   controller `M3_R1_COMPLETE_NOT_ACCEPTANCE`; both failure fields null.

## Actual measurements, not a full-history ETA

CPU-seconds below are whole-pipeline observations per original whole part,
excluding the additional parity-comparison and joint-query work:

| Group | Source rows | Reference CPU | Prepared CPU |
| --- | ---: | ---: | ---: |
| module1 FUTURES ETH-USD |1,946|0.863452|0.566688|
| module1 OPTION ETH-USD |1,937|1.356021|1.240250|
| module1 SPOT BETH-ETH |1,947|0.824950|0.614291|
| module1 SPOT ETH-USDT |1,943|0.736690|0.815507|
| module1 SWAP ETH-USD |1,940|0.696501|0.819050|
| module1 SWAP ETH-USDT |33,076|11.725068|8.866221|
| module2 FUTURES ETH-USD |1,917|1.086462|0.822644|
| module2 OPTION ETH-USD |32,383|17.314924|11.237034|
| Total |77,089|34.604067|24.981686|

Total measured prepared CPU is27.81% lower than reference, about1.385× on
these eight samples; wall36.585529→26.276251seconds. Two small groups are
slower, so this is NOT a uniform speedup. Batched-original total28.034258CPU.
These are NOT a substitute for genuine remaining-input/prefix/series-density
and all-stage full-A1 capacity estimates; do not divide CPU by2 to invent fit.
Exclusive normalization/staging/reconciliation/sort/write/readback stage
observations are retained in each variant's `stage_measurements`.

Dense queries wall1.445/1.500/1.682seconds; each compared1,024 exact rows and
used five cursor pages. Dense owned page peak255rows/248,840bytes; sparse
owned peak1row/1,083bytes. This owned-page size is NOT process RAM. Cache was
uncontrolled after audit, NOT a cold-cache benchmark; partial parts do NOT
represent complete24hour density. Joint all-part pipeline+query wall29.927s.

## Resource settlement and retained accounting

- Charged CPU **409.628020/600seconds**, including FULL120prep+120controller
  reserves. Worker observed tree169.545258CPU; controller observed2.654143CPU
  inside its reserve, not an additional allowance.
- Read+decoded charged **2,438,314,940/4,294,967,296bytes**.
- Process high-water RSS **460,384KiB**, about449.6MiB, within4GiB profile.
  Cgroup memory.peak was unavailable; no cgroup peak has been invented.
- Final post-completion whole-root allocation **107,020,288bytes**,612files:
  temp106,119,168bytes (<2GiB), non-temp output901,120bytes. Together about
  **102.06MiB additional retained runtime disk**; no raw/data was deleted.
- Keep FULL new600CPU/4GiBread/2GiBtemp/256MiBout debit for a successor,
  not merely observed usage. FULL oldM31200CPU and all earlier costs remain:
  prior76,444.365589 +600 =**77,044.365589CPU**; older read lower bound
 703,834,662,837bytes plus `UNKNOWN_RETAINED` tail remains recorded.
- Original master15Nov17:30:40UTC and original110,000CPU/256GiBnewread/
 128GiBtemp/24GiBout stay unchanged. No unused-cap refund or reset.
- Actual filesystem headroom at closeout: volume1,118,994,178,048bytes;
  root/vda1206,718,500,864bytes. These are instantaneous host readings, not
  disk attributable solely to this packet.

## Immutable evidence pins

| Artifact under runtime root | SHA256 |
| --- | --- |
| source.zip |30d26984ea3049a4bdc240c590e31c0f9396a1e49a169b096edd3fd9fffab347|
| control/registration.json |60b7ea60174ea8047f23367595b067f0c2838f553bc7834cf5739b0f2ca2ad68|
| control/worker-registration.json |611fe6fbed5ca09101bd91389d2d5152473befc919fb8f736454505d6e41760e|
| out/tests.json |ed8bafed19dba8829140c53e3f90ee2f90bdd38a6e47d11fd1c0458780b146c7|
| out/measurements.json |f053a2de7f67712bf71b8306c44c779a2046364f56567e742db32c31e792338a|
| out/additional-measurement.json |373a51b9103dd6f64ec766a4fc7fd53b4f32fe19f3c1487c0fad9c6177c24860|
| out/terminal.json |a909751839525c8c19a16219c7392de16bf4e8ae8bbce07ef2188e82a4f08a66|
| actual-terminal.json |e822070c8f5c41d50a2c8825eeda63fa91914c076f80aeabe0cc0f6c94b9aeba|
| completion.json |9b555eb25cb1485c9b4d21275a05161c6898576b5ffe8efd6648a659e41f5cd1|

All eight original M3 failure receipt pins and its ZIP were rechecked MATCH
after exit. Current manifest SHA remains
`754bb1421bd7b48b7f0c3a67a688ad4db94cba66fd06659f6296485108cf7284`.

## Handoff: next gate, not automatic full acceptance

Use this actual all-stage qualification to calculate genuine remaining fit
against the original authenticated prefix and finite master caps. A separately
frozen full-A1 successor is still needed; do not restart DR3/M2/M3/M3-r1.
Full S1/T1 acceptance precedes publication/user ACL checks, real incremental
commissioning and later bounded H09A history expansion. H07 full causal ATM/
held-leg and70daily quarantine disposition remain separate unresolved gates.

No GET/original reconciliation DB access/full A1/publication/environment
install/image build or pull/timer/deletion/push/merge occurred in M3-r1.
