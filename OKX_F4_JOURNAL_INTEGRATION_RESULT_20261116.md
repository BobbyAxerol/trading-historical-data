# F4 Session / native Nitro journal integration —16 November 2026

## Disposition

**PARTIAL SOURCE IMPLEMENTATION / GENERATED FIXTURES PASS; NOT COMMISSIONED.**
This is independent source preparation inside the unchanged
[approved F packet](OKX_FINISH_F_APPROVED_PACKET_20261115.md), not F2 recovery
authority. No provider GET, market-data worker, timer, manifest CAS, reader
installation, image build/pull, original payload deletion, push or merge.

Functional local commits:

- `26a9883`: Session freezes native window skeletons, authenticates each
  original journal cursor and keeps the same shared/finite ledgers.
- `ebbd16f`: bounded native Nitro UTC-daily Store capture/recovery and actual
  original-source/typed-part auditor; fixtures include the writer-lock guard.

## Implemented path and boundaries

`Session.wire(native_pages=..., native_authenticate=...)` accepts only original
window skeletons in the pinned `request-plan.json`. Future native trade IDs
are not fabricated before the first request: each continuation must retain
the frozen window and pass the journal callback. The plan is never rewritten
after GET. Old four-field plans remain supported; unknown fields, changed
windows, duplicate seeds and missing callbacks are rejected.

The new Nitro `Bridge` uses the ORIGINAL `IncrementalLiquidityStore`, native
`candle_rows`, fsynced `VenueWire`, dual `CommissionLedger`/shared `Registry`,
monotonic `IdBase` allocator and unchanged Parquet writer/schema/readback.
It processes at most two closed UTC days and three pages per frozen window:

1. Validate every native source row, including excluded older rows, before
   selecting the requested range. Keep signed spread prices and exact native
   volume units; never label spread volume ETH or synthesize daily candles.
2. Join the exact original body, request, first received timestamp and BOTH
   settled ledgers. Retain raw before atomically committing records/cursor.
3. Recover original retained responses without GET fallback or second debit.
   Committed requests are readable only in an internal retained-only context;
   an external direct committed re-fetch is denied. Context resets on failure.
4. Persist source revisions and shared series pauses, including a crash after
   the revision record but before pause publication. Require the original
   live physical writer lease before recovery or pause restoration.
5. Re-normalize original bodies; reconcile every Store value/provenance field,
   record ID and exact requested UTC grid. Native mode checks actual original
   part receipt bytes, file SHA/size, exact schema and every typed value using
   the original public-snapshot verifier, with bounded buffers.

Empty/page-cap results are unresolved, never EOF or accepted coverage. An old
exact duplicate keeps its older provenance and cannot acquire this capture's
receipt by assertion. `native=False` is a diagnostic, not native qualification.
The host still authenticates actual released spread membership and scope.

This bridge deliberately accepts finite `CommissionLedger` only. Actual
public-overlap/locator union, all-family orchestration, qualified releases,
real-user/host terminal gates, ongoing RequestLedger integration and scheduled
commissioning remain required. These source tests do not authorize a timer.

## Actual tests

- Final **285 stdlib fixtures /25 modules PASS**, zero errors/failures/skips;
  no Arrow/DuckDB/pandas/NumPy imports. Test wall13.645s/process CPU6.791s;
  reported process high-water RSS629,120KiB is fixture telemetry, not an actual
  full-preparation or commissioning memory certificate.
- Final **38 matching native fixtures PASS**, zero errors/failures/skips:
  35 existing regressions plus three new Nitro tests (original writer and all
  typed values; rehashed typed-value counterfeit rejected; actual fsynced
  part receipt required). Test wall5.603s/process CPU6.365s/RSS162,384KiB;
  fixture lifecycle8.505s.
- Original pinned image, Arrow20.0.0/DuckDB1.5.5/pandas2.2.3, ordinary Bobby
  primus-build slot;1CPU/2GiB/noSwap/128PIDs/no-network/read-only root. Only
  a91-member source ZIP was mounted, no market/runtime data. Actual test
  container exit0/noOOM/restart0.
- Earlier284/38 suites also passed. A subsequent review found the missing
  writer-lease check in revision-stop recovery; the one-line correction and
  specific regression were followed by the final matching285/38 suites.
  Preserve both source generations and reports, not just the last PASS.
- Initial host harness output-file creation was sandbox read-only, before
  test execution. It was rerun with reviewed access to the already reserved
  evidence directory; no new quota, market-data mount or slot bypass.

## Trades: explicitly NOT implemented

The delegated old read-only task twice refused creation of the trades bridge,
despite the source-preparation follow-up. The agent stopped; main did not
transfer the rejected patch to another tool/context. No trades module/test
was created and no trades bridge completion is claimed.

Required narrow paths are `tools/okx_overnight/f_finish_f4_trades.py`,
`tests/test_okx_finish_f4_trades.py` and optional
`tests/test_okx_finish_f4_trades_native.py`. Resolve this write-scope refusal
before attempting that implementation; do not bypass it.

Retained review findings, not implemented recovery:

- Original trades journal stops at `min(ts) <= start_ms`. Equality may stop
  inside multiple trades at the same included millisecond. Qualification must
  fail closed on equality; a separately frozen earlier fence/projection is a
  possible future solution, not an already applied runtime migration.
- Existing N04/CoreAudit reject trades or assume timestamp cursors and unique
  timestamps. Do not widen them or silently discard same-ms trades.
- Recover original pending raw/DB before GET; committed cursor authentication
  must be confined to retained-only audit. Persist revisions even if a crash
  happens after original cursor commit. Never round legacy numeric precision.

## Real F2–F5 state / next authority

Control-only check16Nov07:03:24UTC confirms F2 exit1/PID0/noOOM/restart0;
both original F2/F3 units failed/MainPID0. F3 data-worker starts remain0.
All210 F2/218 F3 original source hashes match. Manifest remains exact
`c11c2c061cb987a7d3d2c42e3f4f3018c7829eaf78241ebd0ead5d033f83174f`.
F4 has no commissioned timer; F5 has not started. A1 stays BLOCKED_RETAINED.

F2 original60,000CPU-s is exhausted and its historical UNCLASSIFIED_STOP
must remain. The [F2-R proposal](OKX_F2_RECOVERY_ENVELOPE_PROPOSAL_20261116.md)
still has NO owner approval. It requests an additional60,000CPU-s/768GiB
read/56GiB output, zero GET; original deadline and every old charge/gate stay.
This report neither approves nor activates it. F3–F5 cannot bypass the failed
release predecessor; source preparation is not a new execution envelope.

## Accounting, evidence and cleanup

PREP6 token `c1334e21b89b0ade45073fe7da15a4c8d600706b313b658ed3c79f08bf83d875`
reserved BEFORE all work:900CPU-s/4GiB read/32MiB output/128MiB temp, zero
GET. Inclusive prep deadline16Nov07:49:10UTC; original F deadline unchanged.
The whole reservation is conservatively charged, including denied source,
all agents/tests/corrections/docs/commits/cleanup. No refund or stage borrowing.
Disposition is BLOCKED/TRADES_SOURCE_WRITE_PERMISSION, not failed market-data
acceptance or a qualified commissioning receipt.

Physical evidence directory below the active runtime:
`state/okx_historical/phase_f_finish/20261115-F-v1/f4-prep6-journal-20261116/`.
Retain authority, control checks, both source ZIPs, stdout, inspect/results,
controller copies and accounting/closeout. Cleanup only the two exact exited
owned fixture containers and copied disposable PREP6 `/tmp` scripts. Never
delete original raw/partials/checkpoints/images or another project's resources.
Final closeout records actual hashes, allocation, removal and free disk.

Closeout16Nov07:12:27UTC: both verified exited fixture containers removed
(`0c638428fac34576b7ca4c0c1f17fc2eccbbe2b1ab515a11872beb286160f8f6`,
`1d4ce0e5a83cf1aec73f67ce0ffe853c28bfefc6b2afb77c55a4172eb0cef608`);
all five owned disposable PREP6 scripts removed from `/tmp` after retaining
their exact copies. No images or original market payload were removed.
Retained evidence before the final small closeout:868,112 logical bytes /
946,176 allocated bytes. Disk available:205,847,511,040 root bytes and
1,092,271,796,224 volume bytes; not an attribution of other host disk changes.

Whole F conservative charge78,600/180,000CPU-s,841,645,817,856 read bytes /
56,302,239,744 output bytes; F4 charge5,100/15,000CPU-s,15,837,691,904 read
bytes /167,772,160 output bytes. Zero pending reservations and zero provider
GET. No depleted F2/F0 quota was refunded or used by this preparation.

| Final evidence | SHA256 |
|---|---|
| `stdlib-qualified-result.json` | `cb691d97edad031fb7e0eb57faca238aa1aaf20dcbe4b261ae3e34af1b20b936` |
| `native-qualified/result.json` | `7988565a76d6b21858693907d11a463d8efbb9d002bd5320ee87a155abafd0e0` |
| Native91-member source ZIP | `d0fea7b509814f93241eb65ba74ad954bc0877ab777936f5faf24c6446a4b8e0` |
