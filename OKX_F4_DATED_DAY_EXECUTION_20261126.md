# F4 DATED-DAY source successor — actual execution journal

Owner approved the complete card `OKX_F4_DATED_DAY_SOURCE_COMPLETION_20261126.md`
with “Duyệt F4 DATED-DAY SOURCE COMPLETION đúng card”. The immutable card at
commit `2f9ffd7` retains its original proposal wording; this journal records
the later approval and actual execution, not a rewrite of the approved bytes.

## Current gate: source preparation, not commissioning

26 November 2026, 04:38 UTC: 40 generated/tiny regression tests PASS, zero
skips (dated policy/authority/handoff, legacy context and prefreeze tests).
No new native/container/market start or provider GET yet. Source qualification
must precede activating the new executable binding or the existing market chain.

The previous metadata waiter is actually terminal: failed/exit1/MainPID0,
restart0, end 26Nov00:00:30 UTC, cumulative 0.551372 CPU-seconds. Its error
is `F4SINGLE_CHAIN_INITIAL_HARD_FIT`: the idle parent lowered RLIMIT_CPU HARD
to30, which the unprivileged commissioning child cannot raise to its already
approved enforcement ceiling6000. This is not an expired market request,
provider error, busy slot or OOM. Keep its old intent/error/unit unchanged.

The successor has an explicit context, private root and `f4-stage-10` path;
native124 (2GiB) and125 (1GiB) are the ONLY permitted new native starts. The
financial WORKER token and original ZIP remain unchanged. An append-only join
must name ONE genuinely qualified executable ZIP before any worker admission.
Ordinary daily caps remain unchanged; the additive day witness is scoped to
the exact UTC dates and reverts on expiry or commissioning completion.

PREP cutoff remains fixed at26Nov11:00UTC (18:00Vietnam); whole hard end
29Nov07:05:08UTC (14:05:08Vietnam). All prior FULL costs, UNKNOWN and holds
remain charged. No image build/pull, payload copy/delete, manifest repin,
consumer installation, A1/F5 expansion, push or merge is authorized here.

## Pending gates

Reserve the single approved PREP with both-ledger additive authority; commit
source; freeze exact committed bytes and commit config pins separately; run
both native profiles followed by one finite/ongoing matching pair and one
CREATE/noSTART audit. Then fresh whole/global/day/lifetime/freshness admission
before the original unused renewal/canary/scheduled chain. A failure retains
evidence and stops; this card grants no runtime retries.
