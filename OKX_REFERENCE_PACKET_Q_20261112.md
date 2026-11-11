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

NOT_RUN at source preparation. Append actual container/receipt/source hashes,
request/response/output counts, ranges and explicit unresolved scope here.
Q output is a PRIVATE CANDIDATE, not an automatically published ATM endpoint.

## Failure and next gate

On failure retain original source/raw/checkpoint/ledger and spent counters;
no automatic retry, repin or quota reset. Empty response means unresolved
source, cap means bounded partial, never certified full history. A qualified
reference release/ATM reader still needs its exact publication, historical
rule and held-leg coverage checks. H09 books/permanent updater remain separate.
