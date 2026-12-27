# F3U approval recorded; fixed-clock preflight STOP —17November2026

## Authority accepted, not another data-worker failure

Owner replied **“Duyệt hết nhé”** to the twelve-field successor card at
`OKX_F3T_METADATA_STOP_AND_SUCCESSOR_PROPOSAL_20261117.md:109`.
This activates that scope and +354GiB read allowance, not an automatic clock
extension. Recorded at **07:25:28 UTC /14:25:28 VN**, with original phase-first
11:07:13 VN, worker-end17:07:13 VN and phase-end19:07:13 VN unchanged.

- F3 cumulative ceilings:30,000CPU-s/1,773GiB read/16GiB output;
  whole-F read ceiling5,101GiB. All old cost/UNKNOWN/failed-source receipts stay.
- ONE new data-worker permission; **0 consumed,1 remains**. No controller or
  data container registered/created/started, no hotpatch or data retry.
- Exact manifest remains
  `9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1`.
- Authority SHA
  `826e08c3a9f8820aa17dea56e4173ba7870a6e29b9838ed23783be5639062234`;
  historical SQL+side-receipt snapshot SHA
  `397739e840b26a448fbec439aa042ad63c0ff0920a92f71e84f243f963160330`.

## Completed source and read-only preflight

New additive helper `tools/okx_overnight/f3_prefix_cost.py`, source/test commit
**`2c6f7e0`**, does not modify any frozen worker. It computes all151 public
selection/held calls from the exact30 index sizes, keeps40GiB metadata
headroom plus unchanged2x uncertainty, and uses the larger of prefix-work and
bounded-population growth. Original payload hash/decode reservations remain.
This is a pure estimator, not source authentication or launch authority.

**10/10 tiny stdlib fixtures PASS, zero skips**, no native imports,0.063CPU-s,
about12.5MiB peak RSS. Full native qualification and a fresh late-selection
pilot have NOT run and are still mandatory before bulk work/publication.

The actual preflight separately authenticated the pinned public catalogue,
checked30 day-file sizes by stat without reading day bodies or payload, and
authenticated the previous actual native-pilot receipt. It found:

| Quantity | Current estimate / fixed allowance |
| --- | ---: |
| Day-index selection/held reads |20,812,140,433 bytes, about19.383GiB |
| Prefix work scale / old population scale |503 /360 |
| Remaining CPU including2x margin |11,237CPU-s |
| Whole worker CPU estimate / cap |11,509 /13,500CPU-s |
| Whole worker read estimate / cap |172,903,056,592 bytes /224GiB |
| Prior actual measured wall/CPU ratio |1.2926018756 |
| Estimated remaining worker wall |14,525s, about4h02m |
| Wall left at07:27:55UTC until fixed worker end |9,558s, about2h39m |
| Separate finalization wall reserve |6,300s |

CPU/read fit does NOT imply clock fit. Both worker and full phase clock checks
failed. This reuses a prior measured pilot as a conservative preliminary
screen, NOT a freshly qualified successor or guaranteed actual runtime.
Do not start a data worker merely to rediscover that failed time gate, shrink
uncertainty or silently renew the clock. The data-worker permission remains
unused, and the original data/60 checkpoints/Parquet are retained.

## Accounting / Git / public state

Conservatively charge the WHOLE approved preparation reservation250CPU-s/
1GiB read/32MiB output, including source, tests, preflight and documentation;
do not refund it because the data worker never started. Cumulative F3 after
this preparation is **6,557.870CPU-s /1,419.6875GiB read /
13,274,972,160 output-reservation bytes**, zero GET/response. These are
accounting debits, not actual disk growth. Old SQL was opened read-only only.

The standard build slot refused two attempted Git invocations with75 and did
not start a command. No heavy build/test bypassed that refusal. Inspection
confirmed ordinary `/usr/bin/git`, only inert `.sample` hooks, no configured
hook path/GPG hooks. The tiny source-only commit then ran normally; no hook
was disabled and no other job/session was stopped. At initial receipt capture
HEAD was93ad8e3 and the helper staged; preserve that receipt. The additive
source-commit disposition records final2c6f7e0 and the exact matching byte pins.

F2 remains public and unchanged. F3 full acceptance/publication is NOT complete;
F4/F5 not started; A1 remains BLOCKED_RETAINED. No GET, image build/pull,
manifest/environment/timer change, raw deletion, push or merge occurred.
Tiny fixture work used no persistent market-data copies to clean up.

## Proposed deadline-only amendment — NOT APPROVED / NOT ACTIVATED

Do NOT ask again for the already approved scope, read allowance or unused
worker start. The missing authority is **only the two absolute deadlines**:

1. On receipt of the owner's explicit deadline-amendment approval, record ONE
   amendment epoch; set worker absolute end to that epoch+8hours and phase
   absolute end to that epoch+10hours. Immediately freeze these exact UTC/VN
   timestamps. Waiting, tests, source corrections or launch cannot renew them.
2. Preserve ORIGINAL phase-first11:07:13 VN, every old debit/receipt and all
   approved cumulative ceilings. This enlarges the absolute end only; it is
   not a new quota window or reset of elapsed/accounted work.
3. Keep one unused worker start, no automatic retry,1CPU/2GiB/no-network/no-swap,
   at most6hours active native-worker time, same normal slot and host floors.
   Existing6300s finalization reserve and13,500CPU worker cap remain; full
   fresh native tests/late pilot/actual fit, both users, exact CAS/environment
   and every prior gate still apply. Failure retains evidence and stops.
4. Preparation already charged250CPU/1GiB stays charged. Any further finite
   fixture/source cost must fit unused headroom within the SAME approved
   cumulative ceilings; no historical reservation or cost is reset.
5. No new fetch, symbols/dates, image build, raw deletion, A1 recovery, external
   project change, auto-repin, push/merge or dependency-wide sync is added.

The approval-relative amendment is proposed so owner response time cannot
silently consume a newly promised fixed window again. It is not effective
until separately approved; there is no background continuation awaiting it.

## Immutable runtime evidence

`/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-F3U-v1`:

- `authority.json`, `predecessor-accounting.json`, `prep-reservation.json`;
- `preflight-result.json`, `source-tests.json`, `source-commit-disposition.json`;
- `prep-completion.json`: full debit, failed clock screen, zero starts and pins.
