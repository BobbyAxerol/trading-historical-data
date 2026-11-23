# F4 ONGOING-LIFETIME FINAL — source fix; STOP before qualification

## Approval and unchanged authority

Owner approval: `Duyệt F4 ONGOING-LIFETIME FINAL đúng card`.
Approved card commit7441480, SHA256
8b149e52f4c64515c21efbd469898376e61bb8d5731a1ddcee00f02ef55cd8b9.
[Controlling card](OKX_F4_ONGOING_LIFETIME_FINAL_PROPOSAL_20261123.md).

The original first1795331851, PREP end23Nov15:00UTC/22:00VN and whole
end24Nov07:00UTC/14:00VN are unchanged. The one pending PREP remains
4c9e292d3e0be7bd398f8beb6e53a87d768b0050b2eed1b6a026dfa58c01a685,
5000CPU-s/96GiBread/4GiBout including old planning UNKNOWN. No new grant,
reservation, financial settlement, qualification amendment or clock was
written in this turn. This document is evidence, NOT runtime authority.

## Actual source correction and generated tests

Added generated tests FIRST with the real `f_finish_budget._meta`, not the
previous mock. Before the fix, the clean settled case failed at the finite
deadline and after it (three error subcases); the retained-stop assertion
also failed because the deadline check masked it. No runtime ledger was
used by this reproduction.

The narrow source correction now authenticates original authority, binding,
policy, nonbackdated clock and retained stop with `active=False` before
examining pending rows. A clean settled finite ledger is retained provenance,
not ongoing lifetime authority. If the one exact passive accounting hold is
pending, `_meta(active=True)` remains mandatory BEFORE independent original
hold/source/token/kind/caps/zero-counter/NULL-actual verification. Other
pending Work/PREP, unknown costs/states, stop and mismatched authority still
refuse. No reservation or clock is changed by this helper.

Functional source/test commit:9b600def5632894f036d2e5551fbfbf4114438fd.
This execution/accounting document is committed separately from source.

The root caller's existing installed acceptance/source/certificate/frontier,
original finite read transaction, root/manifest locks, independent PASS audit,
two-leaf limit, onceUTCday paid metadata work and full CAS are unchanged.
The earlier two fixture mocks now return the actual six-field meta shape;
all their previous execution IDs remain.

Actual command (tiny generated stdlib diagnostics, no heavy build or Docker):

```bash
PYTHONDONTWRITEBYTECODE=1 /usr/bin/python3 -B -m unittest \
  tests.test_okx_f4_ongoing_lifetime \
  tests.test_okx_f4hold_join \
  tests.test_okx_f4_daily_audit
```

Result: **33 tests PASS**, zero errors/failures/skips,0.697s unittest wall.
This includes7 new lifetime cases, real `_meta` before/at/after expiry,
binding/policy/backwards-clock/stop negatives, generated paid root handoff
after expiry without changing the finite ledger, and an expired pending
hold refusing before shared Work/CAS. Existing once/day and competing finite
writer tests are retained. Generated tests are NOT actual native, full-union,
three-user, installed service or market commissioning proof.

## Mandatory accounting STOP — not measured resource exhaustion

Card sections4/10/11 explicitly require proof that ALL remaining work fits
the SAME PREP before source freeze/start. If that proof cannot be made,
STOP without spending the replacement start pool; no extra PREP is implied.

Retained results provide measured CPU/read for four old native executions
and the HOLD finite measurement. Their known subtotal is587.811732CPU-s
and14920189947read/decodedB. This is only a SUBTOTAL, not total PREP usage
or proof that5000CPU/96GiB minus that subtotal is available.

Original activation-intent explicitly records planning as
`UNKNOWN_NOT_ZERO_INCLUDED_IN_FULL5000CPU96GiB4GiB_PREP`. The directory has
no disaggregated cumulative preparation read/decode meter. Scoped systemd
journal CPU-consumption lines can corroborate completed host build scopes,
but do not establish historical userspace read/decode counts for source
preparation, fixture/controller and planning work. Current file sizes,
physical disk allocation and Docker worker counters cannot reconstruct those
historical reads; cache hits can still be read/decode costs. No arbitrary
zero or invented allowance has been substituted for this UNKNOWN.

Consequently a complete old+remaining PREP FIT is **NOT PROVEN**. This is
not a claim that RAM/disk is full or that actual usage exceeded the cap.
It is an accounting-evidence gap in our earlier preparation. The card's
explicit STOP applies before freeze, immutable qualification append and any
new start. No partial CPU-only FIT is relabelled whole-resource FIT.

Native98/99 routing/freeze and the new qualification amendment remain
NOT_IMPLEMENTED/NOT_ACTIVATED at this stop. The source fix is committed for
preservation but is NOT a new qualified source ZIP. Earlier95ba1bf ZIP,
1278-ID inventory and actual96/97 PASS evidence remain immutable. Do not
execute the modified checkout under the old qualification.

Resuming execution requires an explicit accounting recovery decision:
retain all unresolved old debit, establish a defensible disjoint remaining
envelope and authenticate its authority before any new start. This report
does not manufacture that authority, reset the pending PREP or propose an
automatic financial enlargement. No further test/start retry occurred.

## Actual read-only closeout —23Nov2026 approximately08:49UTC

- Actual Docker92/94/96/97 and HOLD finite CIDefe0e619... are all
  exited0/PID0/noOOM/restart0, independently re-inspected this turn.
- Finite pending1 is ONLY the same PREP; actualNULL/GET0/response0;
  finite stopnull. Stage9 and native98/99 directories remain absent.
- Shared pending0, authenticated active stopnull. The historical
  `N04_WORK_CROSSED_UTC_DAY_ACCOUNTING_STOP` and its valid exact ACK are BOTH
  retained; raw historical stop was not mistaken for a new active stop.
  Growth highwater310841344B is unchanged.
- Exact ETH REST/archive/venue timers are actually not-found/inactive.
  No ongoing matching, CREATE, renewal, market, publication or updater start
  followed. Actual new provider GET0. No canonical manifest/data was changed.
- Current retained PREP directory allocation280084480B (~267.11MiB), including
  old scratch. This is allocated disk, not cumulative output or read usage.
  Snapshot free root147276238848B (~137.16GiB), volume1071102853120B
  (~997.54GiB). Host-wide free deltas are not attributed to this turn.
  No raw/checkpoint/scratch deletion or cleanup was performed.

No image/dependency/venv/kernel/schema/user/other-project change, fetch,
timer activation, push or merge. B0 remains`pass_with_accepted_waivers`.
