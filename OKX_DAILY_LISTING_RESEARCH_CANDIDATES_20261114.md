# Daily-series listing research candidates — 14 Nov 2026

## Status and scope

SOURCE_ONLY / RESEARCH_NOT_QUALIFIED. Four official pair-specific schedules
are leads, not an instrument-registry correction, unquarantine, historical
point-in-time proof or full-series acceptance. All 66 spot + 4 delivery masks stay.
DR3/V06 frozen workers and the publication successor remain unchanged.

## Independent sources and retained conflicts

| Series | Announced USDT spot activation | Retained conflict / rows |
| --- | --- | --- |
| [AAVE-USDT](https://www.okx.com/en-us/help/okx-completed-the-token-migration-from-lend-to-aave) |22Oct2020 06:00UTC /1603346400000|23Oct2020–28Jan2021 /98|
| [SOL-USDT](https://www.okx.com/en-us/help/solana-sol-now-available) |30Sep2020 10:00UTC /1601460000000|01Oct2020–28Jan2021 /120|
| [UNI-USDT](https://www.okx.com/en-us/help/uniswap-uni-now-available) |17Sep2020 02:30UTC /1600309800000|18Sep2020–28Jan2021 /133|
| [BETH-USDT](https://www.okx.com/en-us/help/beth-now-available) |23Dec2020 07:00UTC /1608706800000|24Dec2020–28Jan2021 /36|

These are explicit trading schedules, not deposit times. AAVE's LEND migration
does not authorize older-history relabelling/rescaling; SOL's USDT activation
differs from its BTC/ETH pairs. BETH means the announcement's OKX-issued Beacon
ETH, not another venue's similarly named token. 1INCH/AVAX conditional deposit
threshold announcements are deliberately absent from this exact-schedule list.

Retained metadata pins remain:

- Audit: `be6561cc85fbcd1bb3132015db5518f770e973cb9dbc217c698c17be01656d36`.
- Probe: `21adc016d0a6e97031c720bbf4695b36cee3fe49c0660f35f8e27e2217830ade`.

## Implementation and explicit gaps

`collectors/okx/venue_listing_research.py` only annotates the existing no-proof
resolution plans. It delegates retained70 pin/classification checks and every
mask/decision to `venue_quarantine_resolution`; no acceptance logic is copied.
Its candidate kind is intentionally outside the qualified planner's kinds.

The announced timestamp lives in `announced_listed_ms`. Actual `listed_ms`,
body `source_sha256`, native/canonical legal identity, validity interval and
exact observation/publication times are explicitly `None`/unqualified.
Calendar research date 14 Nov 2026 is not historical 2020 knowledge time. No
HTML/source body has been archived or hashed by this register.

## Next gate and stop conditions

Independently qualify immutable source bytes, slash-pair/native-ID mapping,
legal/product identity and the whole affected validity interval before using
the existing qualified-evidence planner. Never invent `valid_to_ms` or promote
a prose flag. Four dated futures still need actual contract/expiry proof.
Even review-ready evidence requires separately admitted versioned whole-series
reconciliation and full acceptance; keep all old vintages, rows and cursors.

## Verification and boundaries

`tests/test_okx_venue_listing_research.py` contains ten tiny stdlib synthetic
metadata tests, including real-planner rejection of incomplete/relabelled
candidates and preservation of all 70 masks. Synthetic retained-report hashes
are patched only inside the fixture; production pins remain unchanged.

Actual result: 31 tiny stdlib tests PASS (10 new + 21 existing resolution/source
audit tests), using `python3 -B -m unittest tests.test_okx_venue_listing_research
tests.test_okx_venue_quarantine_resolution tests.test_okx_venue_source_audit`.
A separate bounded read of only the two pinned metadata reports confirmed
all 70 original plans/decisions unchanged, four unqualified candidate annotations,
zero qualified evidence, zero accepted series and zero cursor advances.
DR3/V06 source ZIP hashes still match the pre-edit pins. No payload, DB,
network, runtime start, publication, cleanup or new budget is implemented.

## Retained response activity diagnostic — 14 November 2026

This is a read-only diagnostic of ten already captured public API responses,
not another capture, source correction, full-series audit or recovery grant.
It tests the hypothesis that the listing conflicts are just flat candles with
zero activity. It does not qualify native-ID/legal identity or a new listing
interval and cannot be supplied to the lifecycle planner as such evidence.

The exact retained probe report SHA above was checked again. Each of the ten
response files was bounded to 4 KiB, matched to that report's request ordinal
and exact SHA256, and decoded as a successful three-row response. A single
stdlib process had hard limits of one-CPU affinity, 128 MiB address space,
5 CPU seconds, 10 wall seconds and 64 KiB logical reads. Actual report plus
response reads: **23,165 bytes**. No Parquet, database, mutable journal or
original pending page was opened; network requests/runtime writes were zero.
Exact process CPU/RSS telemetry was not collected; the limits are not usage.

| Native series | Retained response ordinals | Before current listing | After current listing | Zero-volume rows |
| --- | --- | ---: | ---: | ---: |
| BTC-USDT |14|3|0|0|
| ETH-USDT |15|3|0|0|
| BTC-USD-261225 |16 /20|3|3|0|
| BTC-USD-270326 |17 /21|3|3|0|
| ETH-USD-261225 |18 /22|3|3|0|
| ETH-USD-270326 |19 /23|3|3|0|

All30 sampled rows have nonzero reported volume in at least one supplied
volume field; all18 pre-listing samples are included in that result. None of
the ten responses consists entirely of flat OHLC rows. This rules out the
proposed all-zero/flat explanation **for these samples only**. It proves
neither a first-ever listing nor the validity of every historical source row.
The existing probe had already checked exact requested windows/closed bars;
this diagnostic does not broaden its three-row sample into whole-series proof.

Observed source conflicts remain materially different:

- Two March2027 deliveries have181 conflicting pending-page days each,
 17Jan–16Jul2026; their retained current listTime is17Jul2026.
- Two December2026 deliveries have83 conflicting pending-page days each,
 17Jan–09Apr2026; their retained current listTime is10Apr2026.
- BTC/ETH spot samples are18–20Apr2020. The wider66-spot set was NOT sampled
  anew, and four other pair-specific research schedules still do not certify
  the full legal/native-ID validity interval.

The [official instrument documentation](https://www.okx.com/docs-v5/en/#public-data-rest-api-get-instruments)
still defines listing/continuous-trading time, not an independently preserved
historical identity archive. Its successful candle responses cannot themselves
correct conflicting instrument lifecycle metadata. Research also found
[a separate USD-margined launch](https://www.okx.com/en-us/help/okx-will-launch-eth-and-sol-usd-margined-expiry-futures);
that settlement family is NOT proof for these coin-margined native IDs.
Do not substitute it merely because the displayed expiry dates look similar.

Next evidence must reconcile the actual native contract and listing lifecycle
or supply an explicit, versioned provider correction. Do not discard the
conflicting rows, label them zero-volume placeholders, guess an older
listed_ms, map a different settlement family, or remove the whole-series mask.
All70 exclusions, original raw vintages and cursors are unchanged. No source
recovery, publisher, timer, user environment or live worker was changed.

## Exact spot-listing clusters and CRV counterexample —14Nov2026

A fresh bounded read reused the same pinned audit/probe and the existing
`plan_retained70` classifier, with no DB/Parquet access or market-data GET.
Combined metadata read88835bytes, measured0.105508processCPU seconds;
1CPU affinity/128MiBAS/5CPU-s/10wall-s were enforced before imports. This is
not a native execution/profile or full-series acceptance certificate.

| Retained SPOT listTime | Exact UTC timestamp | Series count |
| --- | --- | ---: |
|1611907686000|29Jan2021 08:08:06|65|
|1611285056000|22Jan2021 03:10:56|1:CRV-USDT|

Thus the66spot cases must NOT all be described as a single identical
29January timestamp. The common65-series exact-second cluster is an observed
metadata anomaly worth investigating, NOT proof of a migration correction.
A second bounded/pin-verified metadata read identifies the outlier CRV-USDT;
its retained conflict spans15Aug2020 through21Jan2021. Both metadata reads
remain separate observations, not a new API probe or recovered source history.

The official [CRV initial-listing announcement](https://www.okx.com/en-gb/help/curve-crv-global-initial-listing-on-okx)
specifies CRV/USDT spot activation14Aug2020 04:00UTC (`1597377600000`),
before its retained conflict starts. Its CRV/BTC and CRV/ETH schedules are an
hour later, so neither deposit time nor a different quote pair may substitute.
This is a fifth **documentary research lead only**; the four-record coded
candidate register is unchanged. No historical legal/native-ID validity,
source-body checksum or whole-series recovery qualification is asserted.

Two independently opened OKX sources constrain, but do not confirm, the
migration hypothesis:

- The [Unified-account migration notice](https://www.okx.com/en-gb/help/announcement-on-migration-to-unified-account),
  displayed as published2Sep2021, describes a February2021 launch and a planned
  V3 API removal5Jan2022. It does NOT state that65spot listTime values were
  reset29Jan2021, or provide per-pair identity/listing corrections.
- The [API-v5 explanation](https://www.okx.com/en-gb/learn/api-trading-explained-okex-api-v5-upgrade-capabilities-benefits)
  currently displays publication6Dec2022/update26Feb2025. Its prose refers
  to31March availability without an explicit year in that sentence. Do not
  turn a later article's publication date or ambiguous prose into a2021
  historical evidence timestamp or exact metadata-reset date.

The [2017 USDT-support notice](https://www.okx.com/en-gb/help/okx-announces-support-for-tether-usdt)
establishes an exchange-level announcement12Oct2017, but gives no exact
BTC/USDT or ETH/USDT activation schedule. It cannot qualify all66native IDs.
These current browser observations are not immutable original HTML archives
or historical point-in-time observations. All70 masks/cursors and accepted0
remain unchanged. Next source work should treat the65-case common cluster
and CRV's separate older-listing evidence independently, while retaining the
existing identity/validity/full-reconciliation gates. No current listTime is
overwritten, dates clipped, old candles relabelled or vendor correction invented.
