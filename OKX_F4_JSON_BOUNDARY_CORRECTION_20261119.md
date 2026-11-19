# F4 JSON-boundary correction — source verified, NOT commissioned

## Actual source result

19Nov2026, before the original 10:00 Vietnam cutoff: reviewed the real
producer → precise JSON reader → validator → stored result → root-reader
boundaries following the retained pre-create canary failure. The earlier
integer registration-deadline correction remains commit `f67713a`.

Two further defects were found and corrected without running a worker:

1. Actual host-terminal fractional CPU becomes `Decimal` under `strict_json`,
   while the terminal validator previously accepted only native int/float.
2. Actual three-environment fractional timing/cost fields have the same type
   mismatch. They also must remain JSON numbers, not Decimal-as-string after
   the second serialization into the proof read independently by root.

The new pure Python3.10-compatible adapter handles ONLY explicitly named
timing/cost fields. It accepts a Decimal only if its finite native float's
canonical decimal representation is identical; arbitrary precision is never
rounded. It rejects bool/string/nonfinite/overflow values. Original positive
cost/cap/cgroup/source/identity/codec gates and exception reasons stay intact.
Received proof dictionaries are not mutated. Market-price Decimals elsewhere
are not converted. No IO, grant, ledger edit or runtime action on import.

## Verification

- Expanded 21-module generated/stdlib selection: **203 PASS, zero skipped**,
  final repeat 2.629s under the existing reader Python3.12 environment.
  An initial development run failed four original exception-type assertions;
  implementation now preserves the original QualificationError/reason. The
  original assertions were not weakened or removed.
- Six new generated boundary fixtures also PASS on actual system Python3.10
  in 0.011s, including repeat serialization and all three user result shapes.
- Follow-up exact user-exception fixture confirms this module's original
  **plain ValueError**, unlike the host-cycle's QualificationError. An initial
  draft incorrectly expected QualificationError and failed four generated
  subcases; inspection of its original local `require` corrected that fixture,
  without changing production behavior. Expanded selection then204PASS/0skip
  in2.376s. A system3.10 rerun command with an erroneous `.py` module suffix
  failed loader lookup (no test executed); the corrected seven-case command
  then PASSed all7/zero skips on actual Python3.10 in0.013s, not relabelled
  as a successful first invocation.
- Added the fixture module to the future full frozen native inventory. A
  source-only static NEW-selector check resolved 308 members /509 IDs; this
  is a PARTIAL inventory diagnostic, not the full native test selection.
- No native start8, source freeze, market request, manifest change, consumer
  install, systemd installation or timer activation occurred. Native6/7's
  genuine 680/680 results certify their original ZIP ONLY, not these edits.

## Fresh read-only observations

The canonical manifest is now
`eef3603e2c922b7d156aeb672f09b922ab682d7ea40cee2f3a455fe93336b6c7`,
different from the approved `1e1f71b9…` pin. No manifest was written by this
correction. Structural comparison against the retained exact F3X manifest
`de00e259266aad585976da006b6cb4220c33f9378b75ed7fc02394d289739c86`
finds ONLY `binance_daily_matrix.audit_sha256` and top-level `updated_at`.
The independently retained earlier de00→1e1 reconciliation also reports ONLY
those fields; its SHA is
`3e546723bfd8b5c7dc39b2dce233159ef40ec22153ebfc76b6d01fc4605d59e0`.
Thus all OKX entries match transitively. Original 1e1 manifest bytes were not
recovered in this inspection; this is NOT an exact old-byte diff or authority
to auto-repin. Current audit SHA is
`e2d5b9198d765254e6f491fa4d694e9e681709ecde147aab6c48ea7a9089aec8`;
current updated_at is `2026-11-19T01:12:26+00:00`.

Actual Docker inventory: native1–7 are exited; no F4 market container is
running. All three scoped N2 updater timers are not-found/inactive/dead.
No canary/scheduled/publication/Discord/root commissioning completion exists.

Original finite ledger still has ONE pending F4 WORKER hold; shared ledger
has ONE pending work hold from UTC18Nov, not a running job. Native700 PREP
is PASS; full old1500/800 debits remain BLOCKED. Finite charged INCLUDING
PENDING:92,404.985CPU-s /1,418,654,266,656readB /76,286,001,152outputB /
2700 RESERVED GET /857,213,580 RESERVED responseB. Observed original GET and
response counters remain zero. Reserved traffic is not actual API traffic.

Late settlement with the original daily API will correctly retain the old
cross-UTC-day accounting STOP. Never backdate, delete/reset the row, create a
fresh budget DB or erase that stop to resume. A successor needs an explicit,
audited retained-stop recovery and newly priced admission.

Physical free bytes in this inspection: root189,676,855,296;
volume1,073,881,780,224. Changes elsewhere on the shared host are not attributed
to this work. Only small source/test/docs were added; no market payload,
image, raw data or retained evidence was deleted. These receipts still have
live audit references, so cleanup is not safe or useful here.

## Remaining gate

F4 is **NOT_COMMISSIONED**, no job from this packet is running or queued.
The seven native starts are consumed and the old fixed cutoff is 10:00
Vietnam19Nov. A complete successor must include old pending closeout, exact
read-pin authority, fresh matching qualification, BOTH finite cycles and a
genuine installed updater cycle, all costs/day headroom and a feasible fixed
deadline. This document grants no successor execution or quota increase.

The complete successor proposal, including the installed scheduled cycle and
its shared-day headroom, is [F4-R](OKX_F4_R_COMPLETE_RECOVERY_PROPOSAL_20261119.md).
It is NOT activated by this source-verification record.
