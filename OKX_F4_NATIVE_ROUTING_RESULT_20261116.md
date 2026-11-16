# F4 native trades / Nitro daily routing —16 November 2026

## Disposition

**SOURCE / GENERATED FIXTURES PASS, NOT ACTUAL COMMISSIONING.**
Source commit `33f3bbe`. This continues the independent F4 work after
[daily-membership preparation](OKX_F4_DAILY_MEMBERSHIP_RESULT_20261116.md),
within the unchanged [owner-approved F packet](OKX_FINISH_F_APPROVED_PACKET_20261115.md).
No provider request, market-data worker, timer, manifest CAS, environment
installation, image build/pull, raw deletion, push or merge occurred.

## Implemented integration

- Immutable `NativePage` contains ONE exact native query and its original
  window/cursor. ETH-USDT, BETH-ETH and the two ETH swaps use the original
  `HistoryRequest('trades', ...)`: timestamp seek `type=2` once, then native
  trade-ID continuation `type=1`. IDs are never compared to timestamps or
  advanced with timestamp+1; different trades sharing a millisecond survive.
- Nitro daily uses only native `sprd-history-candles`, `bar=1Dutc`, limit100,
  aligned UTC boundaries and at most one overlap day plus one new day. No
  substitute 1m rollup, latest-candles route or synthetic quiet interval.
- Actual `VenueWire.native_pages` dispatch is opt-in and requires exact
  path/params equality. Default legacy N04 remains unchanged and rejects
  both these new requests. Plans are bounded and require a closed-window
  lag; native request validators/response fsync/backoff/replay are reused.
- Durable shared pause identities now include core `trades` and separate
  Nitro `candles_1Dutc`. All old key hashes remain unchanged. A daily pause
  cannot disappear on a new cycle/day or masquerade as a 1m pause.
- `native_page_wire()` binds the SAME request digest, original work token,
  exact qualified certificate series and original shared DailyLedger to
  the existing wire. It neither creates another daily pool nor spends an
  expired finite F lease. Finite canary still uses its existing dual meter.
- Mandatory request authentication must prove actual immutable published
  membership/frontier and the original journal's next cursor. It is checked
  again before GET/replay, not just at construction. A boolean green result
  is rejected. The constructed one-item dispatch `spreads` tuple is NOT
  independent released-membership proof; the authenticator owes that proof.
- Unknown transport retains its pending full request charge and never
  automatically refetches. HTTP429 persists cooldown in the same global
  ledger; a later request cannot bypass it. No permanent scheduler exists.

These private APIs do not change any public loader/schema. Trade event IDs,
signed Nitro prices, exact native amount strings and native spread-volume
units remain those of the original normalizers.

## Actual validation

- **267 stdlib fixtures /24 modules PASS**, zero failure/error/skip, no
  pandas/Arrow/DuckDB/NumPy imports. Recorded12.889s test wall,6.599s process
  CPU and629,120KiB reported process high-water RSS. This is fixture process
  telemetry, not a commissioning or whole-prep accounting certificate.
- Includes14 new tests: exact query/ID cursor, native same-ms keys, signed
  daily prices/units, closed windows, denied BTC/expiry/extra params, unchanged
  N04 rejection, immutable plans, distinct pause keys, finite dual debits,
  ongoing original-ledger replay, changed proof, unknown GET and shared429.
- **35 matching existing native fixtures PASS**, zero failure/error/skip.
  Recorded4.785s test wall /5.490s process CPU /162,392KiB RSS;6.434s lifecycle.
  Existing pinned image Arrow20.0.0 /DuckDB1.5.5 /pandas2.2.3, ordinary Bobby
  primus-build slot,1CPU/2GiB/noSwap/128PIDs/networknone/read-only root,
  only84-member source ZIP mounted, no market/runtime mount. Actual test
  container exit0/noOOM/restart0. This is legacy native regression coverage,
  NOT a claim of native qualification of a new complete trades updater.
- The first targeted run had47/48 pass: the new pause fixture moved its
  clock backward. Corrected to monotonic fixture time; original accounting
  was not weakened. Failed and final logs are retained separately.
- Read-only peer review confirmed that old N04 stage/CoreAudit still assume
  timestamp cursors and are unsuitable for trades; no bypass was added.

## Remaining execution gates

F4 still owes the real original trades/Nitro journal-to-source-audit-to-public
index bridge, bounded all-family orchestration, authenticated release/cursor
proof, actual host/container canary, real-user checks, heartbeat/alert and an
actual scheduled cycle. Native GET success is NOT coverage/EOF; a limit100
page may contain older rows, and a small trades window may require many ID
pages. Filter/qualify the original range and public overlap before any append.
No timer may be enabled from this report or generated fixture certificates.

F2 remains terminal exit1/noOOM/restart0 at16Nov05:18:33UTC; both F2/F3 units
are failed/MainPID0, not running/waiting. Its60,000CPU-s allowance is fully
conservatively settled; no restart is authorized. The separate
[F2-R proposal](OKX_F2_RECOVERY_ENVELOPE_PROPOSAL_20261116.md) remains
**NOT OWNER APPROVED**. F3 has no actual worker; F5 has not started.
All original210 F2 /218 F3 source members still match. Canonical manifest
remains `c11c2c061cb987a7d3d2c42e3f4f3018c7829eaf78241ebd0ead5d033f83174f`.

## Accounting / retained evidence / cleanup

PREP5 token `1d8d0aaa02c9a052954f7dfdc4d0de8750d1d0737c32ba79c2f512c38b43dd68`:
600CPU-s /2GiBread /16MiBout /128MiBtemp, zero GET, reserved BEFORE source,
agent review, tests, failure correction, docs, commit and cleanup. All of it
is conservatively charged INSIDE F4; no F0/F2 borrowing or cost refund.
Prep deadline16Nov07:19:07UTC; original F deadline unchanged.

Physical evidence directory:
`state/okx_historical/phase_f_finish/20261115-F-v1/f4-prep5-routes-20261116/`.
Retain all source ZIPs, reports, inspections, logs, authority, accounting and
controller copies. Cleanup targets only the exact terminal test container
`855a35f8873fa2b41d50e94dc44d3fd5b0188099e565650d22a2a2fa60b1435c`
and copied disposable `/tmp` scripts; no original payload/partial/checkpoint,
image or other project's resource may be deleted. Final closeout receipt
records the actual removal result, evidence hashes, stage totals and disk.

Closeout at16Nov06:46:45UTC: exact fixture container removed, all evidence
and controller copies retained; about0.50MiB allocated metadata, no market
payload added/removed. F4 conservative debit4,200/15,000CPU-s; whole F77,700/
180,000CPU-s; zero pending reservation and zero provider GET. Original F2/F0
allocations remain exhausted, not refunded by the light fixture telemetry.
Disk available about205.89GB on root and1.092TB on the market-data volume;
these are measured free bytes, not an attribution of all host disk changes.

| Final evidence | SHA256 |
|---|---|
| `stdlib-final-result.json` | `1f143f715a45a430f156c7d82ca566aa27e09acc0610f664f6cd6ccba862355e` |
| `native/result.json` | `25d4cb7ab672cf79af4c8f3ecd366300f6d038240feb67e6c2e9dbd3d0cf46f7` |
| Native84-member source ZIP | `e841ac6803a1dd5cc31fe7dc1af7fb4f1038eda341e939662eeb93341671bd7d` |
