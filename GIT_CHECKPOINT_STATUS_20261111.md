# Local Git checkpoints — 11/11/2026

## Owner instruction and observed gap

Bobby requested focused incremental commits while the existing data jobs run.
Before this correction, HEAD was
`1e1c29735872a2a74537a8d94b20c114ed2d0ff9` (12/10/2026), on
`feat/option-ingestion`, ahead of its existing upstream by six commits.
The index was empty. Recent OKX source/tests/docs were still uncommitted;
they must not be described as an already committed or clean tagged release.
Earlier finite runtime packets explicitly excluded Git operations; the new
instruction supersedes that exclusion only for reviewed local commits.

The large dirty checkout includes earlier work and a pre-existing deletion of
`implementation.md`. Do not stage everything, restore that file, discard other
changes, or treat all remaining files as reviewed. No push/merge is performed
under this instruction.

## Active-job safety proof, 11/11/2026 11:03 UTC / 18:03 VN

- FULL30 ledger: RUNNING, attempt29, 51/60; final acceptance is still pending.
- Controller and conditional packet R waiter: active/running. Both current
  workers are running without Docker OOM flags: derivatives 2 CPU/4 GiB,
  RFQ/Nitro 1 CPU/1 GiB. No restart or resource change was performed.
- Active R queue SHA256:
  `8474aad4bba5a33292f45a27beb08236844495c683ec37c5df47e4f18dbf3051`.
  All 124 pinned files match. Its pins contain no `.git`/HEAD dependency and
  exclude the recovery helper, its test, this report and `AGENTS.md`.
- The waiter checks exact file hashes. The R publisher records current HEAD
  as provenance and explicitly records `dirty_source=True`; it does not
  require the old HEAD hash. The deployed converters use frozen source ZIPs,
  not a writable checkout bind. Committing does not change those bytes.
- Preserve all prior source/manifest/build identities; do not rewrite old
  receipts or auto-refresh any runtime pin after a commit.

## First independently reviewable units

1. Git workflow clarification and this correction/status record. Stage only
   the new workflow hunk in `AGENTS.md`, not its unrelated historical additions.
2. The already executed checkpoint50 recovery helper and its matching stdlib
   tests. It is a one-use recovery, not a general resume/retry command. Do not
   execute it again. Nine tests PASS on this source in 0.002 seconds.
3. RFQ/Nitro pilot and private reader work require separate dependency/scope
   review and matching tests before their own commits. The 13 new reader
   codec tests remain NOT_RUN: `primus-build` refused with exit75 because the
   shared build slot is busy. Do not bypass the resource launcher or call
   this a reader acceptance failure/success.

This is not a claim that the entire OKX working tree has been committed.
Commit hashes are reported from actual Git output after each commit, not
precomputed or embedded in their own commit contents.

## Productive next work while background jobs continue

1. Review and checkpoint earlier OKX source/tests/docs in dependency order;
   never modify the 124 pinned runtime files merely to tidy their contents.
2. When the shared build slot is free, run the private reader's 13 bounded
   codec/cursor/Decimal fixtures through `primus-build`. After PASS, perform
   bounded real read-only queries under the existing offline preparation scope.
3. Record RFQ/Nitro coverage, observed EOF versus request limits, availability
   assumptions, WS gaps, output size and actual query memory bounds. Prepare
   an additive public immutable index/release proposal; do not expose private
   state or publish/install a consumer wheel without its separate gate.
4. Existing FULL30 conversion continues unchanged. Packet R is already
   conditionally approved, but publication still requires settled 60/60,
   native acceptance, clean exit and all source/health/ACL/resource checks.

No new fetch, image build, raw retirement, QuantBT/Portal change, permanent
updater, budget reset or consumer environment edit is included. B0 remains
`pass_with_accepted_waivers`.
