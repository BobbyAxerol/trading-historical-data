# F3X — approved publication-only recovery

Owner approval: `Duyệt hết nhé`, for the complete F3X card in
`OKX_F3W_PUBLICATION_ONLY_EXECUTION_20261117.md:130`.

## Fixed authority and accounting

- Approval: 17 November 2026 21:54:45 Vietnam / 14:54:45 UTC.
- Hard end: 18 November 2026 01:54:45 Vietnam / 17 November 18:54:45 UTC;
  includes preparation and normal-slot queueing. No clock renewal.
- Independent runtime: `20261117-F3X-v1`; authority
  `e473536555b96b41d32cbbc888250bbdce4fd5e1b8d3c1686a11d937a74ce6ee`.
- Exact settled-W accounting snapshot
  `a8ca8d316e0db2e60934e4ca3fb4d91a1a39c7a5ca87201cdb26562c3c13bf6a`.
- New total 9,750 CPU-seconds, 129 GiB reads, 2 GiB + 40 MiB output;
  preparation 250 CPU-seconds, closeout 9,000 plus controller 500.
- Sequential real-user units 1 CPU/2 GiB, controller 0.25 CPU/256 MiB;
  no network/swap; normal Bobby build slot, aggregate 3 CPU/8 GiB.
- Only approved cumulative F3 amendments: reads 2,417 GiB and output 23 GiB;
  F3 CPU 35,000 and whole-F 316,000 CPU-seconds remain unchanged.
- Preserve every failed predecessor debit, settled SQL row and immutable pin.

## Correctness and implementation

Three host-only assertions now follow the existing confirmed-close contract:
`bar_open_ms = as_of_ms - 60000`, `event_ms = as_of_ms - 1`,
`known_ms = as_of_ms`. Availability remains the lag-zero confirmed-bar MODEL,
not observed publication. No loader, native data, accepted scope or causal
availability rule is changed.

Actual saved six reference witnesses, both disjoint reference intervals,
inside/outside held legs, midnight bootstrap and original cursor witnesses
are checked before public writes. Tiny source fixtures: **58 PASS, zero
skips**; this is preparation, not real-user execution evidence. The fresh
offline matching-source/profile/wheel unit remains mandatory.

Saved public candidate was reverified without writes: wheel
`f72ffa72b836796caf444edbac4e082558fccee9ade22b0c94bf1467edcb8a20`,
qualification `9cfaa8bc81e7219b2ebc265438c0e966893db732b028b9336c7b3a3be19bcee8`,
prepared JSON `cd5ce8a9c98ae1025df2757e140876ff93bc03c9a02b4b73ff0382641f19524b`,
proposed manifest `de00e259266aad585976da006b6cb4220c33f9378b75ed7fc02394d289739c86`.
Full native qualification is recomputed and compared byte-for-byte, and
the exact two-pointer projection is recomputed against original canonical
`9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1`.
Candidate payload is neither copied nor rebuilt.

## One-shot execution and stops

Fresh offline fixtures -> saved-candidate verification -> actual Bobby and
Thanhvuong shadow queries -> compare -> exact single-writer CAS -> actual
post queries -> exact four-file apply_patch plans -> three offline/no-deps
installs and default-site-package queries.

Zero data-worker starts, one closeout attempt, zero automatic retries.
On any failed gate, stop retained with evidence and full own failed debit.
No fetch/build/pull/raw deletion/A1 recovery/broad sync/timer/other-project
edit/push/merge. F4 and F5 remain separate. Existing B0 disposition remains
`pass_with_accepted_waivers`; this packet does not recertify B0 or all H07.

At source commit time: no new real-user unit, CAS or environment mutation
has run. Candidate presence on public disk does not mean publication.

## Actual execution — STOP RETAINED at 22:07:23 Vietnam

Functional commit `94895fc`; separate config commit `67a3c41`.
Exact source ZIP `3d253c7e05426ec7f53260f57dde680c115c570fbf3e652eeee9c9ff362fc6fb`
has 252 members. Fresh offline unit: **58/58 PASS, zero skips**, 0.942 CPU-s,
39,948 KiB peak RSS, all 25 qualified wheel code members authenticated.
The earlier tiny fixture run and this fresh unit are the SAME 58 tests,
not 116 distinct tests or native data re-acceptance.

| Gate | Actual result |
| --- | --- |
| Original native terminal/pins | PASS, exact CID exited 0/noOOM/restart 0, no new native worker |
| Saved wheel/qualification/projection | PASS, reused byte-for-byte, no payload copy |
| Actual Bobby shadow | PASS, 12.35 s wall, 9.25 CPU-s, 226,052 KiB peak RSS |
| Actual Thanhvuong shadow | PASS, 9.63 s wall, 9.25 CPU-s, 227,868 KiB peak RSS; native ACL denials PASS |
| Exact two-pointer CAS | DONE; canonical now `de00e259266aad585976da006b6cb4220c33f9378b75ed7fc02394d289739c86` |
| Actual Bobby post | PASS, 9.67 s wall, 9.53 CPU-s, 227,632 KiB peak RSS |
| Actual Thanhvuong post | PASS, 9.55 s wall, 9.47 CPU-s, 228,136 KiB peak RSS; native ACL denials PASS |
| Four exact HMD-only config patches | APPLIED and exact after-hashes verified |
| Three offline/no-deps installs | PASS: Bobby `.venv`, `.venv-hmd-reader`, Thanhvuong `.venv`, all rc13 |
| Non-HMD dependency metadata/RECORD | Unchanged: 259, 8 and 112 other distributions, respectively |
| Bobby offline uv lock check | FAILED, `F3_ENV_NATIVE_UV_LOCK_CHECK_OFFLINE_FAILED` |
| Thanhvuong lock check / three installed default queries | NOT STARTED after failed gate |

Four successful user queries returned identical reference/selection/replay
contents; each charged about 2.98 GB including its conservative decode
reserve. Cursor cancel/resume and changed-query rejection passed. These
were actual user/profile queries loading the qualified wheel directly;
they are NOT yet installed-default-reader qualification.

The lock subprocess captured stdout/stderr, then raised before persisting
either; the terminal log therefore proves nonzero uv exit, **not its exact
cause**. A read-only HOME/cache conflict is an inference from the unit
profile, not a verified diagnosis. No speculative fix or second lock run
was attempted. uv's cache behavior is described in the
[official cache documentation](https://docs.astral.sh/uv/concepts/cache/).

### Authoritative partial state and stop

Manifest publication and all three installations really occurred. The
aggregate failed completion conservatively says `consumer_released: false`
and `existing_environments_upgraded: false`; these flags mean the overall
qualification did not finish, NOT that the CAS/installations were undone.
Do not rollback, republish, reinstall or relabel this as a complete F3 PASS.
Manifest/data and the successful per-step receipts are retained unchanged.

Controller exited, MainPID 0; actual user phase `populated 0`, `oom 0`,
`oom_kill 0`. No retry/restart/native worker/GET/build/deletion or timer.
Both own SQL rows settled exactly once: PREP PASS, CLOSEOUT FAILED.
Full own failed debit retained: 9,750 CPU-s / 129 GiB read /
2 GiB + 40 MiB output. This is conservative accounting, not measured
physical disk growth or CPU use.

Cumulative F3: **27,949.234 CPU-s / 2,416 GiB reads /
24,156,045,312 output bytes**. Whole F: **237,262.809 CPU-s /
5,223,317,766,144 read bytes / 205,515,653,120 output bytes**.
All previous failed costs remain charged; none were reset/refunded.

Own measured metadata allocation before terminal audit: **13,217,792 bytes
(12.61 MiB)**, temporary allocation 0. No market payload was duplicated.
Observed free disk: root **175.00 GiB**, data volume **1,014.68 GiB**.
Terminal audit SHA256:
`c71dc0c02d2692a9002132d58bdf5c3848dc4a655b568deb511fd3f1306950f6`.

## Proposed F3Y — environment certification only; NOT approved/running

| Field | Finite successor proposal |
| --- | --- |
| 1 Objective | Diagnose the offline lock failure with retained stdout/stderr, fix ONLY its finite host/uv harness, then qualify both locks and all three installed default readers |
| 2 Inputs | Exact current manifest `de00e259…`, original V native PASS, saved W qualification/wheel and X four real-user passes/three install proofs; fresh immutable X accounting snapshot |
| 3 Source | New independent context/source plus separate config commit; freeze all X/W/V source and SQL; normal Bobby exclusive slot |
| 4 Preparation | At most one explicitly diagnostic lock subprocess per user, 40 CPU-s/120 s each, bounded retained output; it is diagnostic evidence, not a PASS or retry of X. Prepare exact least-writable-cache/interpreter/offline harness only after evidence; fresh matching fixtures before final gates |
| 5 Final attempts | ONE certification attempt, two actual lock checks and three installed queries; zero automatic retries, data-worker starts, reinstalls or CAS |
| 6 Resources | NEW total 1,200 CPU-s inclusive: 150 prep, 150 controller, 900 sequential user-phase; controller 0.25 CPU/256 MiB, user phase 1 CPU/2 GiB, no swap/network; shared 3 CPU/8 GiB |
| 7 IO | NEW 50 GiB read, 128 MiB output, 128 MiB private temp/cache maximum. Three query reservations 16 GiB each; all remaining prep/diagnostic/lock/controller reads share 2 GiB. No dependency/cache payload copying or full cache scans |
| 8 Cumulative amendment | F3 read cap ONLY 2,417 -> 2,466 GiB; CPU stays 35,000, output stays 23 GiB. Whole-F caps unchanged, retain every failed cost. Full new debit would bring F3 to 29,149.234 CPU-s / 2,466 GiB / 24,290,263,040 output bytes |
| 9 Clock | If separately approved: ONE recorded instant, at most 90 minutes including prep/queue, no later than original 18 November 07:05:29 Vietnam; no renewal |
| 10 Gates | Exact pins/profile/installed code/inventories -> diagnostic proof -> matching fixtures -> actual unchanged-config offline locks for both users -> three installed-default reference/ATM/held/cursor queries -> terminal/accounting/report |
| 11 Exclusions | No native rerun/GET/build/pull/publication/manifest change/reinstall/broad sync/raw deletion/timer/F4/F5/other-project change/push/merge; current four user configs and non-HMD graph remain unchanged |
| 12 Stops | Unexpected scope/config/pin/precision/dependency/profile drift, OOM or failed final gate: stop retained with bounded stderr and full own debit; no retry or hidden use of expired/settled quota |

This card is a proposal, not activation or permission to consume its quota.
