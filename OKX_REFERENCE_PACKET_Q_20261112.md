# Packet Q — finite H06/H07 native reference qualification

Owner APPROVED a new independent600GET/15minute packet. Dates in this report
are Asia/Saigon unless marked UTC. Existing R/L/pilot budgets are not reset.

## Fixed scope and limits

- Priority1: ETH-USD INDEX confirmed1m, open timestamps
  `[2026-10-04T23:59:00Z,2026-11-04T00:00:00Z)`;43,201expected bars.
- Priority2: same native index,
  `[2024-12-31T23:59:00Z,2025-01-08T00:00:00Z)`;10,081expected bars.
- Each includes one past minute for causal start-of-window selection. Modeled
  known time is bar-open+60seconds+0ms, NOT observed publication or tick index.
- Remaining: ETH-USD-SWAP/ETH-USDT-SWAP realized settlements90days (one400row
  page each); ETH/USDT public borrow16pages each, then ETH-USDT/inverse/linear
  trades8pages each over a frozen recent1hour.592successful-page ceiling
  leaves8requests retry headroom;600aggregate is hard, not600per series.
- One existing image3ebae593...,1CPU/1GiB/swap0/128PIDs/64MiB tmpfs;
  900wall/240CPU-s,1.01s request spacing,128MiB charged response bytes,
  256MiB all persisted output.32MiB output reserved for finalization and a
  bounded page; max256KiB reserved BEFORE each GET, retained on transport
  failure. No source-code bind, image build/pull or dependency installation.
- UUIDd6f27697..., policy40da865d..., canonical506121fc... pinned; fresh
  passing monitor,305GiB volume/105GiB local and100kinode reserves throughout.
- Registration/source ZIP/ledger/checkpoints/results are private runtime only:
  `state/okx_historical/phase_reference_q/20261112-v1`.
- No orderbook/private request, BTC expansion, raw deletion, existing worker
  mutation, manifest publication, user environment or permanent updater.

## Execution

Run from `/srv/primus/src/historical-market-data` as Bobby:

```bash
/usr/bin/python3 -I -B tools/run_reference_packet_q_20261112.py --check
PRIMUS_HMD_REFERENCE_Q_20261112_APPROVED=approved \
  /usr/bin/python3 -I -B tools/run_reference_packet_q_20261112.py --run-approved
```

The launch is ONE-USE, background/no automatic restart. Existing directory
refuses a second execution, including bootstrap failure. Do not remove it to
force a retry. Inspect the named container and private `progress.json`:

```bash
sudo -n docker inspect --format '{{json .State}}' primus-hmd-reference-q-20261112-v1
sudo -n docker logs --tail 12 primus-hmd-reference-q-20261112-v1
```

Disk-before-cursor source pages, hashes and exact Decimal128/Zstd6 Parquet
readback reuse existing H06 modules. Each output part is one immutable API
page, not a whole-month pandas rewrite. Independent DuckDB1thread/128MB
checks numeric count/distinct/min/max/known-time. A bounded timeline of at
most53,282scalar references checks minute continuity and causal eligibility;
it never reads full-chain book payload into RAM. Fixture selection/held-leg
tests are not historical rule-vintage/held replay acceptance.

## Verification before launch

-49SOURCE regressions PASS, zero skips,1.132seconds, normal shared
  `/usr/local/bin/primus-build` slot (no exception/bypass).
-10newQ tests: exact plan/preroll, scope rejection, trade cursor seed,
  pre-I/O reservation, error debit, caps, exact numeric/causal evidence,
  missing/empty source and mutation rejection.
- Read-only preflight PASS; exact canonical/policy pins, active physical
  volume, healthy monitor and locally present image verified. No Q GET yet.

## Actual execution

**STOPPED_RETAINED** at00:35:10VN12Nov2026, exit1/noOOM; not complete.
Started00:30:01VN, container207100475d42..., source commit7174cf0 (dirty
checkout fact retained). Existing image used PyArrow20.0.0/DuckDB1.5.5;
no dependency install, new image, user environment or public manifest change.

The runner's second spacing check incorrectly rejected benign jitter: client
timestamp was captured BEFORE variable guard/fsync work, while its transport
check used a later timestamp. Request306 was rejected BEFORE GET. This is a
local throttle defect, not an OKX error, rate-limit response, OOM or bad data.

| Measured result | Value |
|---|---:|
| Actual GET / approved ceiling |305 /600|
| Received/charged response bytes |1,885,257 /134,217,728|
| Worker wall / CPU seconds |308.165 /17.433|
| Peak worker RSS |101,972KiB (~99.6MiB)|
| Persisted output bytes (final stat) |35,006,397 (~33.4MiB)|
| Durable source pages / rows |305 /30,500|
| Source timestamps UTC |2026-10-13T19:40:00Z–2026-11-03T23:59:00Z|
| Source timestamp duplicate / observed-minute gap |0 /0|
| Still missing from first requested interval |12,701minutes|
| Parquet parts / completed series |0 /0|

Read-only post-stop audit verified all305page SHA values, confirmed candles,
bar-close knowledge time and contiguous unique timestamps in the ACTUALLY
CAPTURED interval. It is NOT numeric Parquet acceptance or full30day coverage.
`result.json rows=0/histories=[]` counts completed numeric series, not lost
source rows: all30,500 remain in the checkpoint/source pages. Second index,
funding, borrow and trades were not reached. No raw deleted or old quota reset.

### Historical correction before the separately approved recovery

Transport now reserves durably, then waits on a single monotonic send clock
for at least1.01s between actual sends; variable guard/fsync cost no longer
causes a false abort. Exact numeric evidence also must match source counts.
51SOURCE regressions PASS/zero skips1.001s through normal primus-build,
including12Q cases and the variable-cost regression. Original frozen ZIP,
registration, failed receipt and stopped container are retained unchanged.
At that correction checkpoint, no additional GET, frozen-source replacement
or runtime resume had executed. The separate recovery below is now complete.

Immutable original evidence SHA256:

| File | SHA256 |
|---|---|
| registration.json |`120f431c2c7eb0d84426ef2989954c98b3110e11ef6087e7f6988afc69ba0abf`|
| source.zip |`b9def205e0891308ea41ff35ed33fe7bdce52d06eb55195e850d6093e07d340d`|
| result.json |`6e02b22b3a05dd8f99e3834c48dacd7345fbd4eec26e828be267a74b15279871`|
| network-ledger.json |`5127f1244fd9cd53b62509a9c7560b91e29fb7b4ea0c61c814b560d87fd33aa6`|
| source/checkpoint.json |`1431919648301c19b5325d08317a0ef254a047c714aea24a928be57b49c023d1`|

### Narrow recovery — EXECUTED; finite scope complete, not consumer released

Owner explicitly approved the590second checkpoint recovery. Exact one-use
runner (same Bobby checkout), after matching offline regression/preflight:

```bash
/usr/bin/python3 -I -B tools/resume_reference_packet_q_20261112.py --check
PRIMUS_HMD_Q_RESUME_R1_20261112_APPROVED=approved \
  /usr/bin/python3 -I -B tools/resume_reference_packet_q_20261112.py --run-approved
```

56SOURCE regressions PASS/zero skips1.064s through normal primus-build;
five new recovery cases cover prior debit/page allocation, incremental exact
readback/no rewrite, source mutation, retained unreceipted parts and empty
source. Original frozen inputs remain immutable. New work is private under
`phase_reference_q/20261112-v1/resume-r1`; all earlier output counts in quota.

One separately frozen recovery, rehash/adopt all305pages and continue from
the exact after cursor1791920400000 (13Oct19:40UTC), never fetch them again.
Keep total600GET/240CPU-s/128MiB responses/256MiB output/1CPU/1GiB; debit
306attempts conservatively (305GET+one pre-send stop),18CPU-s and310wall-s
before new work. Owner-approved new window at most590seconds from actual resume
replaces the expired original00:45:02VN execution deadline; this
renews an execution deadline, NOT request/CPU/byte/output budgets. At most
294remaining attempts,222CPU-s and the existing retained output all count.
Materialize existing pages first and checkpoint numeric parts incrementally,
so another capture stop cannot leave all completed raw pages unmaterialized.
Keep original sources/receipts, no cleanup/retry loop/publish/old-ledger edits.

#### Actual recovery result,12Nov2026 Asia/Saigon

Started00:49:54VN and exited00:55:06VN, containerbbf749ada138..., exit0,
noOOM/no restart. Frozen source commit1cfdfe5; registration also records the
dirty-checkout fact. The one-use recovery is consumed; do not repeat either
launcher. Status `FINITE_CAPTURE_COMPLETE_WITH_EXPLICIT_SCOPE_LIMITS` means
the approved finite plan finished, NOT fullest source history or publication.

All305old pages/30,500rows were hashed and materialized BEFORE new requests;
requests replayed0. Added287GET, all successful; actual lifetime GET592,
conservatively charged attempts593/600 including the original pre-send stop.
Minimum new transport spacing1.0100416seconds; no throttle failure/retry.

All following timestamps are UTC, inclusive first/last OBSERVED event times:

| Series | Rows | First–last UTC | Qualification |
|---|---:|---|---|
|ETH-USD index1m, released30day window+preroll|43,201|2026-10-04 23:59–2026-11-03 23:59|Exact requested boundary;0missing/0duplicate minutes|
|ETH-USD index1m, first2025week+preroll|10,081|2024-12-31 23:59–2025-01-07 23:59|Exact requested boundary;0missing/0duplicate minutes|
|ETH-USD-SWAP funding|270|2026-08-14 00:00–2026-11-11 16:00|Requested90days reached;consecutive8hour settlements|
|ETH-USDT-SWAP funding|270|2026-08-14 00:00–2026-11-11 16:00|Requested90days reached;consecutive8hour settlements|
|ETH borrowing|1,600|2026-09-06 02:00–2026-11-11 17:00|16page cap;hourly captured interval only,NOT EOF|
|USDT borrowing|1,600|2026-09-06 02:00–2026-11-11 17:00|16page cap;hourly captured interval only,NOT EOF|
|ETH-USDT trades|800|2026-11-11 17:26:08.291–17:29:56.872|8page cap;NOT full requested hour|
|ETH-USD-SWAP trades|800|2026-11-11 17:23:12.490–17:29:53.243|8page cap;NOT full requested hour|
|ETH-USDT-SWAP trades|800|2026-11-11 17:29:33.890–17:29:59.935|8page cap;NOT full requested hour|

59,422rows/592source pages/592numeric Parquet parts;12,090,924Parquet bytes.
Every page passed exact Arrow readback; independent DuckDB count/distinct
event-key/min/max matched each series. Both index audits also verified all
53,282 modeled known-times and complete minute coverage separately. Actual
reference causal-interval checks pass,25/1intervals respectively, not a full
historical option-universe/held-leg acceptance. Post-exit independent hashes
of ALL592source pages and592Parquet parts pass; original five receipt pins,
all305old page hashes/prefix, manifest and frozen pilot source unchanged.
Funding/borrow captured timestamps have only8hour/1hour increments respectively.

| Resource/accounting | Actual, including original conservative debit |
|---|---:|
|Recovery wall / recovery ceiling|311.245 /590seconds|
|Cumulative active wall|621.245 /900seconds|
|Recovery CPU / cumulative CPU|101.217 /119.217 of240seconds|
|Peak recovery RSS|203,412KiB (~198.6MiB),1GiB container cap|
|Response bytes total|3,964,628 /134,217,728|
|All retained output, unique-inode logical bytes|81,911,169 /268,435,456|
|Allocated bytes before / after|37,707,776 /88,985,600|
|Physical disk increase|51,277,824bytes (~48.9MiB)|

Recovery adds46,904,772logical bytes; old hardlinked source pages are counted
once, not copied/re-downloaded. Physical volume available1,259,530,670,080bytes
and local258,227,281,920bytes at final stat; mount guard ACTIVE_BINDINGS_VERIFIED,
fresh monitor PASS/no blocked checks. B0 remains `pass_with_accepted_waivers`.
Finite pilot r5 remains RUNNING/noOOM, unchanged. No image build, reader install,
raw deletion, new books or endpoint/manifest change. Exited Q releases its RAM;
original receipts/checkpoints/raw and stopped container identity are retained
as required evidence, not silently pruned.

Recovery evidence below `state/okx_historical/phase_reference_q/20261112-v1/resume-r1`:

| File | SHA256 |
|---|---|
|registration.json|`326b9008e5b1d855aaca4d515faf653146ff2821836da670ac16691249de7188`|
|source.zip|`b9c4d770bd258728099f52a928fca979a1d5c20c8e1280e1dec6ec99f9ab41a1`|
|result.json|`99d7a4b54f7250e94426a47be6ef17cc7617ff1e51d8166c5f42ebbdb618bc91`|
|network-ledger.json|`ac5c0bab631712f7771442396bc0335265eef71f361da83bc01d3b44523f762a`|
|completed-series.json|`b8abb760f2d644608744524b6a36ac8cb157282174bd6b3523b18634c0b467a1`|

Canonical remains `506121fc3aafbeed7ef75e67e05b0606c6d99a92061ee7267d585d1a7b57319f`.

After qualification, release design must preserve the two DISJOINT index
intervals; never imply continuous2025–2026 coverage. Existing core reader
expects one series profile per kind/identity, so a combined disjoint release
needs interval-aware qualification or explicitly scoped snapshots. Q alone
does not prove historical rule vintages, held-leg replay or automatic ATM.

Official schema checked against [OKX index history documentation](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-index-candlesticks-history):
bar-open milliseconds, six native fields including confirmation, backward
timestamp pagination. Close availability remains an explicitly labeled model.

## Failure and next gate

On failure retain original source/raw/checkpoint/ledger and spent counters;
no automatic retry, repin or quota reset. Empty response means unresolved
source, cap means bounded partial, never certified full history. A qualified
reference release/ATM reader still needs its exact publication, historical
rule and held-leg coverage checks. H09 books/permanent updater remain separate.
