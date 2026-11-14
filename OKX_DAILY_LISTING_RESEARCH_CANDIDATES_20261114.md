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
