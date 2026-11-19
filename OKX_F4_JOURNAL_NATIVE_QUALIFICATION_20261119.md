# F4 JOURNAL-RECOVERY — frozen native qualification

Approved authority: journal-recovery card `89c36ed`, exact proposal SHA256
`6d7541b26de0999d31db4e45bd7e261ba82b6a9691a1827cc7581dd68aeb115a`.
Source/config commits are separate. No native result is claimed by a freeze.

## Native40 — 2 GiB, frozen before start

- Source commit: `768a5808a2f8ad328f796e6466480b89a37d05ca`.
- 400 complete source members; retained903-execution multiset plus12 new
  regressions =915; zero skips required.
- ZIP SHA256: `7c5560a08d3a27ab0172c5839f7590732fd9a928fa873fa25510ef9f32598b00`.
- Config SHA256: `6b324ef00e41f19fe7c305f842006c0d832cab88495241c9daa69b138651f462`.
- Test-ID SHA256: `da215553d4d57fbb1e81c255e11581c41b80befe674e031d88448751998e690c`.

One native40/2GiB start only after system-Python metadata preflight, actual
normal slot, fixed clocks, active volume/health and immutable config gates.
Same source and inventory must subsequently qualify native41/1GiB. Each is
1CPU/offline/noSwap/RO/128PIDs,255CPU/600wall/2GiBread/128MiBtmpfs plus its
60CPU parent inside FULL PREP. No real provider or market-work reservation.
Actual receipts are below the dedicated `f4-journal-recovery-20261119-v1`
private root; do not substitute old native38/39 evidence for this source.

## Native40 pre-start withdrawal and corrective42 — 2 GiB

40 stopped before container/start-intent on the metadata-context allowlist.
Its ZIP/config stay immutable;0containers/0GET, no 40/41 retry. The approved
pre-market technical correction uses42/43, no additional authority or budget.

- Corrected source commit: `730f9b87c84ee5f9b41c27c17c611a512638cc91`.
- 400complete members,916executions, entire903prior multiset retained.
- ZIP SHA256: `f8fb0dc9ecf66843479340ef09d17d83542b551646dfa3ae283869d4ec3002cd`.
- Native42 config SHA256: `45b249144df709913ee3e345ed7903e82d2d72abc83db98c687874d5ea73c2cb`.
- Test-ID SHA256: `7e650880816442fb17a99e554d6d96933da985f331962c2c54b926f55afe4c8d`.

42must PASS before the identical ZIP/inventory can freeze43/1GiB. Same
per-start constraints and fixed PREP end; no further corrected source pair.

## Native43 — identical source, 1 GiB

42actual916/916 PASS/0skip,exit0/noOOM/restart0;72.068391CPU-s,1,429,419,476
read-decodeB,306,664KiBRSS. SystemPython3.10metadata9imports also PASS.

43freeze after42PASS and normal-slot wait (initial busy refusal75 started
nothing); source commit `4074c4d74382a56945a1c2f0cd44f40b87e3c694` changes
only the separate reviewed card relative to the functional source above.

- ZIP SHA256: `f8fb0dc9ecf66843479340ef09d17d83542b551646dfa3ae283869d4ec3002cd`.
- Native43 config SHA256: `eeb5b0f8ef5ada27f01d3b400db491b7ca0dcb14561ec05cb30d86ef6c0c00e2`.
- Test-ID SHA256: `7e650880816442fb17a99e554d6d96933da985f331962c2c54b926f55afe4c8d`.
- All400member hashes and916-test inventory exactly equal42, not rebuilt
  with omitted tests/source or a different qualification payload.

## Actual43 result — qualification PASS, not commissioning

Container `3a40c9ed1dc3975e33ebf241d720a5c30bd4a799187e3fa144509148bc0d2126`
actually PASS916/916, errors/failures/skips0, exit0/noOOM/restart0;
73.569430CPU-s/74.423179worker-wall-s,1,429,423,916read-decodeB,
308,232KiBRSS. Actual1CPU/1GiB/swap0/RO/netnone/128PIDs and exact-ZIP
systemPython3.10 metadata9imports PASS. Optional cgroup memory.peak remained
UNKNOWN/unavailable, not a fabricated peak. Together42/43 consumed two
actual new offline starts;40/41 never started and are not reusable rights.

The subsequent real stage6 canary FAILED before any provider request.
These native fixture results remain valid fixture evidence, but do not
certify the full finite planner's real-density resource fit or commission
the updater. See the separate journal-recovery execution record.
