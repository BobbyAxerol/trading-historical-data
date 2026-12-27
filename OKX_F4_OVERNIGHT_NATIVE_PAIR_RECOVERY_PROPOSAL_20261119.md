# Overnight F4 fixture recovery — PROPOSED ONLY, no activation

## 1. Decision

ONE additional finite preparation700CPU-seconds/5GiBread/128MiB ALLoutput/
512MiBtemp; at most TWO offline starts6at1CPU/2GiB then7at1CPU/1GiB,
identical successor ZIP/full suite, no retry. This raises total offline
starts6→7 and explicitly reassigns unstarted6 to the2GiB profile. It is NOT
covered by the earlier exact total6 quota; owner confirmation is required.

## 2. Original evidence

Attempt5 ran674tests:673PASS/1ERROR/0skip,69.410560native CPU-seconds,
1,407,417,431native read/decode bytes,303,872KiB peak RSS. Actual exit1/
Pid0/noOOM/restart0. Exact result SHA
c6b45c32ddad35b279abf5685f7751e57d92dbebf8dbec6de31750ae21f3e507.
Frozen system3.10 metadata preflight PASS. Preserve original ZIP, config,
container/log/result; this is NOT a successful2GiB profile.

## 3. Cause and completed source correction

Agent omitted an existing ongoing-worker pacing fixture from pre-freeze
regression. That fixture constructed Cycle without cycle ID and used a
generic DB mock; the new durable same-cycle wire-wall meter requires both.
After actual clean terminal, fixture now uses explicit cycle/generated
SQLite with original last_get_ms; original sleep assertions remain.
155expanded stdlib tests PASS/0skip in2.200s. No production gate weakened.
Source correction/retained failure commit3840fb3. No corrected native run yet.

## 4. Inclusive accounting

Old1500PREP and corrective800PREP are FULL BLOCKED, not refunded or relabelled.
Original ledger pending0, F4market starts0, GET0. Current F4 charged13,610CPU,
137,774,497,792read bytes,13,291,749,376output bytes. Preserve all whole-F
costs/UNKNOWN and unchanged30,000CPU/512GiBread/16GiBout F4/316,000CPU whole-F.
Reserve distinct700 through original API only if every remaining cap fits.
No old authority/count/body/hash edits or new budget DB.

## 5. Complete price of the extra qualification group

Two retained native ceilings255CPU plus60parentCPU each =630CPU;70CPU
reserve includes prep/freezing/fixture/controller/closeout. Two2GiBread
ceilings leave1GiB prep/controller. Each600wall/128MiBtmpfs/no-network/
read-only root/noSwap/128PIDs, parent16MiB output. All preparation/errors
included; do not reserve another700 after a failure. Whole production's
14-term/2x-margin fit remains separate and mandatory, no sample-as-FIT.

## 6. Fixed time

Proposal preparation18Nov17:48:07UTC. Original production and corrective
first times/costs remain unchanged. Hard end19Nov03:00UTC /10:00Vietnam,
epoch1795057200. No new45minute clock, deadline renewal or work admitted
without full wall/finalization reserve. A busy slot counts against this end.

## 7. Source/config/authority

New additive authority must bind this approved card, original ledger/binding,
old BLOCKED800 record and actual failed5 proof; immutable total6 history
retained. Separate functional/config commits, explicit native6/7 pair,
actual frozen-ZIP system3.10 import+validation before each start, exact same
full test IDs/source in both profiles. No “latest green” or old PASS adoption.

## 8. Automatic gated continuation

After both PASS: complete whole/day fit including shared wall → original
finite canary → inclusive settlement → actual PID1 scheduled cycle → three
real environments pre/post exact CAS → heartbeat/Discord → independent root
audit/finite settlement → six approved unit files → actual ongoing observation.
No additional micro-approval for these already approved transitions.

## 9. Scope/pins

Same six released families, manifest1e1f71b932231335e4942bddb6c95373d3771d9ec2d0f2ce3b4132d57350bec9;
unchanged original GET/response/market count and shared-day policy. No A1/F5,
history expansion, auto-repin, environment install or endpoint semantic change.

## 10. Execution safety

Normal Bobby primus-build, shared3CPU/8GiB, one heavy job, existing leases/
fresh health/exact mount/floors/ACLs. No slot bypass or other-session signal.
No image build/pull, raw/evidence deletion, secret copy/display, other-project
change, Git push/merge or host-wide change. Preserve all inputs/checkpoints.

## 11. Stop conditions

Any test failure, skipped/unknown proof, insufficient cap/fit, OOM, drift,
quality/accounting error or deadline: STOP retained, settle full reserved
preparation; no eighth start or new reservation/retry. No production from
a failed profile and no automated renewal from the overnight instruction.

## 12. Status / actual disk snapshot

PROPOSED ONLY. No700 reservation, count7 or native6/7 is active. No job is
running/waiting in this failed group. Three updater timers not-found/inactive,
manifest unchanged. The prior new packet evidence occupies1,748,992allocated
bytes /1,719,575logical bytes across12unique files, not new market payload.
18Nov17:48UTC free: root190,699,634,688bytes; volume1,073,890,729,984bytes.
No cleanup performed: these small immutable receipts are still required.
