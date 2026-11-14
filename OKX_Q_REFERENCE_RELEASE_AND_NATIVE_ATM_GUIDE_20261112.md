# QR — Q reference release, disjoint intervals and native ATM/held preflight

## Current rc12 limitation —14Nov2026

Native `select_asof` ATM/held preflight has an ACTUALLY CONFIRMED UTC-midnight
presence reset:06Oct00:00 returns0 despite392 past-known, unexpired, in-band
IDs; an otherwise inventory-coverable held ID is rejected. Do not treat this
preset as full-period H07 acceptance. This does not revoke the historical
reference release or the separate explicit-ID payload/quote APIs, which still
enforce their actual coverage/bootstrap/hash/freshness rules. No public wheel
or environment was changed. [Evidence, limitations and correction gate](OKX_H07_MIDNIGHT_PRESENCE_DEFECT_20261114.md).

Status: reference PUBLISHED10:30:44VN12Nov2026; actual Bobby/Thanhvuong
acceptance PASS. Receipt-only closeout10:35:11VN records the worker's retained
POST-ACCEPTANCE telemetry exit1 (kernel lacks memory.peak), not a data/ACL
failure. Earlier QR/r1 evidence and original worker result remain immutable.
The current canonical manifest is185e9d17...; original priorc4bb0461... retained.
This is a NEW offline release packet, not a reset/retry of consumed network Q.
The approved PRE-PUBLICATION baseline was `c4bb04619848eab6a2506388b66c012290fb83c7e1deec0015b4bb90500e504d`.
Compared with the earlier L projection/Q baseline, only Binance daily audit
and updated_at changed; all15dataset entries otherwise retain their identity.
Never change old Q registrations/pins or automatically follow a newer prior.

## 1. Original packet and architecture (CONSUMED; actual result in §5.3)

- One runner: `tools/release_okx_reference_20261112.py --check`, then
  `PRIMUS_HMD_REFERENCE_RELEASE_20261112_APPROVED=approved primus-build --
  /usr/bin/python3 -I -B tools/release_okx_reference_20261112.py --run-approved`.
- Normal shared slot is mandatory; refusal75 means no execution, not bypass.
- One private registration `phase_reference_release/20261112-QR-v1`; a consumed
  directory refuses repetition. Frozen source, tests, source HEAD/dirty fact,
  pinned offline backend and matching code-only rc10 wheel are retained.
- One transient `primus-hmd-reference-qr-20261112.service` under aggregate
  primus-build.slice,1CPU/1GiB/noSwap/128tasks, network-isolated,900wall/
  600aggregate CPU-seconds,256MiB metadata. No busy-slot exception.
- Existing physical volume UUID/policy,305GiB volume/105GiB local/100kinode
  reserves and fresh passing monitor throughout; existing manifest lock and
  single-heavy lock. No host/global service/other project change.
- Exact Q result99d7a4b5...,registration326b9008..., stopped exit0/noOOM
  containerbbf749ada138...;9series/59,422rows/592parts/12,090,924bytes.
  Rehash every source/numeric page and freshly compare ALL typed rows. Reuse
  same-volume Parquet inodes, no copying/re-encoding/raw deletion/fetch.
- Add ONLY `okx_core_history_v1`, retaining all15old entries/build/git fields.
  Immutable public bundle/qualification/wheel under
  `crypto/okx/core_history/version=v1/snapshot=20261112QRv1`; source pointers
  root-relative, never private state. CAS from exact prior after tests/shadow.
- Scope-native ATM metadata binds accepted R bundle30819a5c...; native R/L
  files/entries untouched. Actual Bobby/Thanhvuong read and read-only/private
  denial checks; no venv/kernel install or permanent updater.
- A failed step retains evidence, no automatic retry/repin/rollback. A
  post-publication failure is investigated, never replaced by an old manifest.

### 1.1 Separately approved bootstrap recovery

The original unit exited1 after182ms runtime/176ms CPU because Bobby cannot
read PID1's network namespace. No backend/wheel/install/shadow/audit/publication
artifact was created. Canonicalc4bb0461... and every old dataset stayed unchanged.
The correction compares the worker's own readable namespace with the HOST
namespace recorded by its launcher; PrivateNetwork=yes still enforces isolation.

Owner approved ONE new `20261112-QR-v1-r1` registration/unit suffix-r1. The
launcher checks frozen original source and its failed journal, writes a separate
bootstrap attestation (never edits old registration/source), conservatively
debits1CPU/1wall second, then freezes corrected source. Remaining limits are
899wall/599CPU-s, same1CPU/1GiB/noSwap/no-network; metadata256MiB counts BOTH
attempts and published metadata once per inode. No automatic third attempt.

The following r1 execution is now CONSUMED; do NOT repeat it. Historical
read-only preflight: `python3 -I -B tools/release_okx_reference_20261112.py
--check-recovery`. Approved execution via NORMAL shared slot only:

```bash
PRIMUS_HMD_REFERENCE_QR_R1_20261112_APPROVED=approved \
  /usr/local/bin/primus-build -- /usr/bin/python3 -I -B \
  tools/release_okx_reference_20261112.py --resume-approved
```

## 2. Reader and coverage contract

`OkxMarketHistory` keeps existing load/iter_batches signatures. Multiple
profiles of one identity/resolution are separately qualified half-open
intervals. The ENTIRE request is checked before yielding anything, including
multi-identity queries. Adjacent accepted intervals may join; overlaps,
revisions, unknown gaps and wrong resolution/role reject. No bounding
min/max profile pretending continuous2025–2026 coverage.

| Native ETH-USD1m interval, UTC | Rows | Meaning |
|---|---:|---|
|2024-12-31 23:59 inclusive →2025-01-08 00:00 exclusive|10,081|First2025week plus one past-minute preroll|
|2026-10-04 23:59 inclusive →2026-11-04 00:00 exclusive|43,201|Released30book days plus one past-minute preroll|

Both complete with0missing/0duplicate minutes. Funding90day windows complete;
borrow/trades expose only observed, explicitly page-capped scope, NOT EOF/full
requested history. Metadata contains requested/reached bounds and quality.
Existing Decimal128 rates24/prices18, Zstd6 page-level Parquet, hash checking,
row-group/time pruning, target_bytes and bounded eager load remain unchanged.

New `index_asof` reads only the last COMPLETED minute. Pin: confirmed close,
bar-open+60s+lag0 known time, MODELED not measured historical publication.
It refuses missing/stale/future reference; never fills from a daily/current
index. Default max age60001ms, explicit at query; no book cadence downsampling.

## 3. Native ATM discovery versus economic/quote-chain certification

New opt-in `HistoricalOptionChain.select_asof(...)` returns SMALL metadata,
not full-chain book states. It reads the accepted day/member index before any
payload, uses exact inclusive0.8S–1.2S, both C/P/all observed eligible expiries;
no hidden DTE/volume/top-N filter. Both immutable snapshot pins are returned.

This view uses native ID strike/right/nominal08UTC expiry and PAST archive
member presence, NOT current factor metadata backdated into history. It
does not invent listing time/complete venue universe, historical tick/contract
factor vintages, economic conversion, sequence continuity or fills. Native
profile/expiry basis is unchanged from R. The stricter default observed-chain
load without explicit IDs still fails closed without its dated-rule/surface
evidence; this release does NOT relabel that stricter route as complete.

Explicit held IDs remain in output outside the entry band (`held_pin=true`,
`entry_eligible=false`). With held IDs, supply an explicit half-open hold_end,
at most31days; verify every accepted day/member plus a real past bootstrap,
block missing/expired/gapped coverage, never silently drop or force-close.
This is QUALIFIED NATIVE REPLAY INVENTORY PREFLIGHT, not a certificate of
future fresh/executable quotes: payload hashes/bootstrap/quote age are still
checked by the actual existing quote/replay endpoint. No network during read.

Only one day dictionary is retained during selection/preflight. Explicit
replay now also retains only the selected member's group metadata per day,
not hundreds of unrelated members across the month. Actual payload reads
remain indexed/byte bounded; no second permanent ATM lake is created.

## 4. Consumer examples (PUBLISHED; exact rc10 required)

Install the checksum-verified published reader wheel into EACH user's OWN
environment as an explicit consumer action; this packet does not install it.
Keep `HISTORICAL_MARKET_DATA_ROOT=/srv/primus/historical-market-data/storage`.
Bobby and Thanhvuong use identical imports/API, not each other's venv/private
state. Restart an existing notebook kernel after an actual package upgrade.

```python
from data_loader import OkxMarketHistory, HistoricalOptionChain

market = OkxMarketHistory()
print(market.coverage(kind="index", identity="ETH-USD", bar="1m"))
reference = market.index_asof(
    instrument="ETH-USD", as_of="2026-11-01T00:01:00Z"
)

# Iterator keeps the whole 30-day query out of RAM.
for batch in market.iter_batches(
    kind="index", identities=["ETH-USD"], bar="1m",
    start_date="2026-10-05T00:00:00Z", end_date="2026-11-04T00:00:00Z",
    end_exclusive=True, check_val=True, target_bytes=65536,
):
    # Process this Arrow batch, then release it; don't collect all batches.
    print(batch.num_rows)

chain = HistoricalOptionChain()
request = dict(venue="OKX", underlying="ETH", settlement_scope="coin",
               as_of="2026-11-01T00:01:00Z")
selection = chain.select_asof(**request)
print(len(selection["instruments"]))  # All eligible metadata; not truncated.

# Example two explicitly chosen legs, not an implicit restriction on universe.
names = [next(r["instrument"] for r in selection["instruments"]
              if r["option_right"] == right) for right in ("C", "P")]
quotes = chain.load_asof(
    **request, quote_source="observed", max_quote_age_ms=60001,
    instruments=names, selection_policy="explicit_instruments",
)

# An actual strategy supplies its existing position IDs here.
preflight = chain.select_asof(
    **request, held_instruments=[names[0]], hold_end="2026-11-01T00:02:00Z"
)
print(preflight["held_coverage"])
```

Never request the gap between Jan2025 and Oct2026 as continuous history. Pin
`snapshot_id` for reference iterations and reference_snapshot_id/book_snapshot_id
for native selection if reproducibility requires exact release identities.
Use existing replay chunk/cursor for payload; no provider fallback or writes.

### 4.1 Exact public artifact and environment boundary

Wheel: `/srv/primus/historical-market-data/storage/crypto/okx/core_history/version=v1/snapshot=20261112QRv1/primus_historical_market_data-0.1.0rc10-py3-none-any.whl`

SHA256: `879e5fb3459a9c2d8ccd68fb2d093d847c98d88706628f707f2de9c21f186d19`.

Manifest185e9d17..., reference bundlefa3b8ad3..., native R30819a5c... remain
separately pinned. Neither Bobby nor Thanhvuong's installed environment was
upgraded. Existing older reader wheels do NOT gain select_asof simply because
the manifest was published. Each user selects this checksum-verified rc10 in
their OWN environment (and updates their own dependency/uv lock for a durable
upgrade; an old locked sync otherwise restores its old package). An already
imported notebook module requires restarting its kernel after upgrading.

For a non-installing one-process check, Bobby uses cwd`/home/bobby/pool_alpha`,
Thanhvuong uses cwd`/home/thanhvuong/pool_alpha`. Both run the SAME commands
with their OWN `.venv`; no sudo/root/shared private state required:

```bash
HMD_QR_WHEEL=/srv/primus/historical-market-data/storage/crypto/okx/core_history/version=v1/snapshot=20261112QRv1/primus_historical_market_data-0.1.0rc10-py3-none-any.whl
sha256sum "$HMD_QR_WHEEL"
# Continue only if the checksum equals the exact SHA256 printed above.
HISTORICAL_MARKET_DATA_ROOT=/srv/primus/historical-market-data/storage \
PYTHONPATH="$HMD_QR_WHEEL" \
  ./.venv/bin/python -B -c 'from data_loader import OkxMarketHistory; print(OkxMarketHistory().index_asof(instrument="ETH-USD", as_of="2026-11-01T00:01:00Z"))'
```

This process-scoped wheel import does not install/change a venv or uv lock.
Do not use Python `-I` in THIS PYTHONPATH example (isolated mode ignores it).
Normal installed usage remains `from data_loader import ...`, as above.

## 5. Acceptance and actual execution

Initial70SOURCE regressions PASS/zero skips1.656s via normal primus-build.
Final86SOURCE regressions PASS/zero skips1.735s through the same normal slot,
including native replay/cursor and lean member-metadata retention. A new pure
manifest test first caught an aliased-list fixture; assigning a new storage
contract list preserves old dataset entries even with shared Python objects.
No runtime launch/publication occurred before this correction and passing run.
Read-only preflight PASS, exact fresh prior/accepted Q/volume/health proved.
Actual Nov1 native metadata witness: index2251.41,428entry-eligible options,
290other observed eligible-lifecycle members; no book payload read for this count.
Bootstrap correction88SOURCE tests PASS/zero skips1.632s; recovery budget
regression89SOURCE PASS/zero skips1.630s. Recovery read-only preflight PASS,
same exact canonical pin. Matching installed regression, fresh all-row Q audit, shadow
queries, actual-user native selection/held/quotes/ACL and CAS evidence: PENDING.
That PENDING line is the historical initial-registration state; actual final
acceptance is recorded in§5.3 below, not an outstanding release blocker.

### 5.1 Actual r1 evidence — 09:04:44VN12Nov2026

Source commit2e92eae, separately frozen `20261112-QR-v1-r1`. Actual result:

- Offline rc10 wheel built ONCE,91,238bytes,
  SHA256`879e5fb3459a9c2d8ccd68fb2d093d847c98d88706628f707f2de9c21f186d19`.
  Private installed reader89tests PASS/zero failures/errors/skips1.573s.
  No user environment changed, no image built, no network calls.
- Audit`3e614daac03bd94f4dcb3ddcfb23f13fc94b0a6c36191c8dfa28b877dae0baff`:
  ALL592source/numeric hashes and exact59,422typed rows PASS.592same-volume
  Parquet hardlinks/12,090,924bytes reused,0new Parquet payload bytes.
- Shadow reference`466d6eb08cb624111623b270a308b5a89f900aeb3f3bcc061c613bdd7b1c0ba1`:
  both index intervals PASS,0missing/duplicates, gap rejection PASS;
  funding270each/borrow1600each/trades800each exact reader counts PASS.
  Query5.915s, process peakRSS119,812KiB (~117MiB),target64KiB/batch.
- Immutable candidate reference bundle
  `fa3b8ad3b99de98fbdeddaac7543848f72a504867daf6596875c5f19631aea3e`.
  Native selection/held/actual quote/user ACL/CAS are NOT accepted yet.
- STOP: EXDEV at FIRST R-metadata link from canonical storage bind mount
  to private state bind mount. Both physical aliases verified same inode/
  device2048; this is a mount-namespace link boundary, not corrupt data/OOM.
  No public destination created, no canonical change (15datasets,c4bb0461...).
- Failure receipt`adbeb9ae567799158eaa57da0ad7dd64de7bfd571a6b99af28570dd0c79dc118`;
  service18.339wall/16.455CPU-s. Conservatively charge19wall/17CPU plus
  original1wall/1CPU: TOTAL20wall/18CPU, remaining880wall/582CPU-s.
  All prior registrations/source/receipts stay immutable; no automatic retry.
- After stop: two alias/inode/no-overwrite/escape regression cases added;
 91SOURCE tests PASS/zero skips1.680s through normal primus-build. Physical
  hardlink correction is source-only, NOT a new deployed worker or wheel.
- Unique retained non-Parquet output across original+r1:8,971,914logical
  bytes/11,296,768allocated bytes at read-only check; volume free1172.87GiB.
  No raw was deleted. This is QR-only evidence/output, not total project size.

The subsequent one-use r2 finalization was explicitly APPROVED (now CONSUMED).
Proposed exact scope: reuse the pinned rc10 wheel/private install/shadow/full
audit; verify hashes/inodes again, fix ONLY worker physical aliases, qualify
native ATM/held plus real users and additive CAS. No rebuild/fetch/re-encode,
no reset/repin; remaining880wall/582CPU-s,1CPU/1GiB/no-network, total metadata
256MiB includes ALL attempts. Original/r1 launchers cannot be rerun.

### 5.2 Approved QR-r2 finalization

Pre-execution runner `tools/finalize_okx_reference_20261112.py --check` was
read-only; it now refuses the consumed job. The command below is execution
HISTORY, not permission to repeat it or clear its retained telemetry exit.
Final94SOURCE tests PASS/zero skips, normal shared slot. New frozen worker
checks the retained receipts and ALL reader module bytes against the exact
old rc10 wheel/private install; no new wheel/backend/install/conversion step.
Fresh592numeric hashes + original-Q inode identities bind the previous all-row
audit. Original/r1 logs/source/registrations are never overwritten. Only three
required native metadata documents are linked through verified same-inode
physical aliases. Shadow reference/native selection, user ACL/endpoint checks
and additive CAS follow; exact16dataset projection, old15entries preserved.

```bash
PRIMUS_HMD_QR_FINAL_R2_20261112_APPROVED=approved \
  /usr/local/bin/primus-build -- /usr/bin/python3 -I -B \
  tools/finalize_okx_reference_20261112.py --run-approved
```

Separate private job`phase_reference_release/20261112-QR-v1-r2`,unit
`primus-hmd-reference-qr-20261112-r2.service`;1CPU/1GiB/noSwap/128tasks/
PrivateNetwork,880wall/582CPU-s remaining; total old20wall/18CPU charged,
all three attempts' metadata256MiB cap, same health/policy/reserve/locks.
Normal shared-slot refusal75 cannot be bypassed. One registration only;
failure retains evidence and does NOT authorize another run or rollback.

Preflight also distinguishes the retained pretty receipt hash8ea58f08... from
the actual writer-serialized shadow manifest185e9d17... (one final newline,
decoded JSON IDENTICAL). CAS/authority checks pin the actual writer bytes;
neither old receipt nor manifest was rewritten during preflight. Approved
prior wasc4bb0461..., not a repin. A regression covers this distinction.

### 5.3 Final actual acceptance / telemetry closeout — 12Nov2026 VN

- Frozen r2 source HEAD31a4b13; current dirty-source fact is explicit. No new
  wheel/image/backend/install or payload conversion. Installed94tests PASS/
  zero skips1.828s. All592numeric hashes/inodes/12,090,924bytes reverified;
  prior exact59,422row audit retained. Numeric payload allocated anew: ZERO.
- Physical metadata links and shadow-native PASS. Actual publication
 10:30:44VN adds ONLY `okx_core_history_v1`; old15entries/build/git unchanged.
  Current manifest SHA256
  `185e9d173ff7c6d411f142ef39bcb108595dcdeef281bcf609d12e362c96064a`.
  Reference bundle SHA256
  `fa3b8ad3b99de98fbdeddaac7543848f72a504867daf6596875c5f19631aea3e`.
- Bobby and Thanhvuong BOTH PASS from the PUBLIC exact rc10 wheel:
  reference interval/as-of/gap guards;428native ATM ±20% entries at Nov1
 00:01UTC, index2251.41; held ETH-USD-261101-2800-C retained outside band,
  entry_eligible=false, inventory interval00:01–00:02UTC accepted. No quote
  freshness-through-hold or historical factor/fill certificate is claimed.
- Selection reads8,036,769bytes of DAY-INDEX metadata (this counter excludes
  initial bundle/qualification reads), ZERO book payload bytes. Two explicit
  observed C/P quotes load with source age guards:1950-C executable=true,
 1950-P executable=false. A returned non-executable quote is NOT tradable
  liquidity; never turn null/empty/invalid sides into zero or synthetic fills.
- Bobby query4.178s/peakRSS194,472KiB (~190MiB); Thanhvuong3.353s/
 193,756KiB (~189MiB), for THIS bounded selection+two-quote smoke, not a
  full-month replay benchmark. Thanhvuong read PASS, public write/private
  state access DENIED as designed. No consumer environment/kernel changed.
- The unit exited1 at10:30:53VN ONLY while constructing its final report,
  because this kernel does not expose cgroup memory.peak. Both endpoint
  receipts, last guards and CAS already PASS. Original pending-publication
  receipt/failure/registration/frozen source are RETAINED, not relabelled exit0.
  Mandatory1CPU/1GiB/noSwap enforcement was verified; aggregate peak RAM is
  UNKNOWN, not0 or an estimate. Process RSS above is separately measured.
- A receipt-only closeout (no worker restart/market query/CAS/ACL change)
  checked exact canonical/old receipts/frozen source/published592inode stats,
  both user proofs and module bytes; wrote ONCE at10:35:11VN:
  `state/okx_historical/phase_reference_release/20261112-QR-v1-r2/completion-attestation.json`,
  status`PUBLISHED_ACCEPTANCE_PASS_WITH_RETAINED_TELEMETRY_ERROR`.
  Receipt SHA256`7d1c2a20f6029f0b436dc14a6cf0ae6220ab220b8b38608fb306f31277b13567`.
  Source-only fix makes missing optional memory.peak return None; mandatory
  memory enforcement unchanged.95SOURCE regressions PASS/zero skips1.724s.
- R2 actual16.360wall/12.182CPU-s. Conservative combined charges plus
  receipt-only closeout:38wall/32CPU-s out of900wall/600CPU-s; NO reset.
  All attempts' retained non-Parquet metadata before final receipt:
24,908,815logical/27,725,824allocated bytes (<256MiB); excludes existing
  Parquet payload. At closeout volume free1171.33GiB/local free241.88GiB;
  those are host free-space observations, NOT disk delta attributed to QR
  (other already-approved background work can grow independently). No raw
  deletion, GET, user install or permanent updater.

QR's bounded reference/native-ID metadata release is accepted. This is NOT
full H06/H07 history, full dated-factor/executable auto-chain, permanent H10
updater, H09 archive expansion or raw-pruning authority. Borrow/trades remain
page-capped, not EOF; index intervals remain DISJOINT. All one-use QR launchers
are consumed and must not be repeated to clear the historical telemetry exit.

No new market-data quota, H09 lookback, raw retention change, consumer install,
permanent updater or QuantBT/Portal integration is granted. B0 remains recorded
`pass_with_accepted_waivers`; a successful QR does not complete full H06/H07.
