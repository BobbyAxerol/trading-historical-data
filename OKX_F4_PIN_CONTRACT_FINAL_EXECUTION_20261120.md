# F4 PIN-CONTRACT FINAL — actual execution

Owner explicitly approved `Duyệt F4 PIN-CONTRACT FINAL đúng card`.
Immutable card: commitac8de2355aa47b6eef705732a63eb8662de65979;
SHAf5e1c2327cb1ee5e61a5ea752f6264a89728bb7c47883dddb9dba7456a9759fc.
PREP hard end20Nov2026 07:44:34UTC /14:44:34VN, no reset. Pipeline hard
end22Nov03UTC /10VN; whole-F deadline and all preceding costs retained.

## Source repair and initial checks

Commit94271e4 repairs the exact five/six-pin arithmetic contract and adds
FULL six-pin same-source matching authentication at both control prepare and
runtime re-FIT. No arbitrary extras, matching-pin removal, old-PASS relabel,
scope/margin/phase change or market retry. Original bridge IO is extracted
unchanged into a helper so the actual full builder branch can be tested.

New11 regressions plus25 existing focused regressions: **36PASS**, zero
skip/failure/error,1.858s. Tests include real builder→six-pin FIT→strict JSON
persisted roundtrip→recompute, legacy five-pin builder, bad/missing pins,
host downgrade/source/matching mutation refusals, and runtime reauthentication
BEFORE arithmetic. They are generated/source tests, not actual commissioning.

Append-only authority/source handles approved PREP3500CPU/64GiBread/2GiBout,
whole CPU320000/read6742024912896B, finite read2497GiB, inclusive
74300CPU/1216GiB/52GiBout; keeps both FAILED old PREPs5100CPU/96GiBread/3GiBout.
Same stage7 token, native50/51 and optional correction52/53 only. Ordinary
source/config freezes, new matching receipts and full FIT remain required.

## Admission queue — no qualification start yet

First ordinary `primus-build` activation attempt returned75: **no job
started**. A normal `--wait` invocation is queued; it refuses activation if
fewer than2340s remain to fixed PREP end, rather than starting too late to
qualify. No launcher bypass or exception requested/used.

Read-only inspection at~07:00UTC: slot holder PID975621, Python in
`/home/bobby/portal-ai-native-integration`, elapsed~2min,0CPU-s at that
observation. Own waiting launcher PID986223. No other session stopped,
arguments/secrets/application data read, or other-project mutation.

At this checkpoint: authority/PREP not yet activated, no native/matching/
CREATE/stage7 start, provider request, CAS, timer or environment change by
this packet. The card is approved, but actual F4 remains incomplete.
