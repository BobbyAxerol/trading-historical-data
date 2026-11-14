# V06 — independent native OKX history capture, 14Nov2026

## Authority and finite execution card

1. **Status/action:** OWNER APPROVED. Exact owner reply: "Tôi duyệt để bạn
   tiếp tục ... Bạn duyệt V06 trong các giới hạn này ... làm các luồng song
   song". Original twelve-field proposal is immutable commit3020329,
   `OKX_OHLCV_METRICS_UNIVERSE_V1_20261113.md` §V06. This changes its proposed
   execution/quota/private-IO status only; historical receipts remain intact.
2. **Objective:** longest actually retrievable native1m, preserving native
   OHLC/base/quote quantities, plus recent native5m metrics. Independent of
   the retained248-file S1/T1 trades/candles acceptance A1.
3. **Scope/non-goals:** BTC/ETH/SOL/BNB/DOGE-USDT-SWAP, BTC/ETH-USDTspot;
   at most32 explicit BTC/ETH-USD dated IDs only when archived identity and
   expiry evidence qualify them. No invented contract IDs, continuous series,
   options/trades/book expansion, paid/private endpoints or synthetic metrics.
4. **Prerequisites:** committed immutable source ZIP and exact input hashes;
   active volume/UUID/policy/identity/boot, passing fresh monitor, retained
   qualified public coverage and own exclusive writer lease. A1 is untouched.
5. **Guide/reuse:** unified OKX guide §§8/9/22/26, venue supplement V06,
   `NativeMinuteJournal`, `VenueJournal`, `MinuteRequest`, existing pinned
   maintenance image. No image build/pull or environment installation.
6. **Deliverables:** durable transport reservations/raw/pending responses,
   exact typed Zstd Parquet, FULL-sync SQLite cursors/revisions, immutable
   task plan, per-ID source disposition and progress/heartbeat/resource report.
7. **Order:** focused finite fixtures → freeze → bounded one-page synthetic
   codec startup → recent native metrics/tail catch-up → historical UTC-month
   windows newest-first. Reuse accepted38days without re-fetch. Every real
   page exact-source normalized/read back before cursor commit. A source
   empty response is unresolved availability, never certified historical EOF.
8. **Tests:** focused stdlib fixtures plus bounded synthetic Arrow diagnostic
   within the capture container before first GET. These are not a heavy full
   regression, full-store acceptance or A1. Any heavy regression/benchmark
   remains under ordinary Bobby `primus-build`; busy75 is not permission to
   bypass it. Record exact tests/count/duration/skips rather than imply more.
9. **Approved envelope:** 0.5CPU/1GiB, swap0/128PIDs/restart=no;72h INCLUDING
   preparation/tests/waits/finalization;50000CPU-s,150000TOTALGET,
   16GiBresponses,512GiBread/decode,64GiBALLoutput,8GiBtemp. Candle requests
   <=4/s, metrics<=2/s with route limits and bounded429/5xx backoff. One new
   generation, max2capture starts including one allowlisted corrective retry,
   never reset the clock or charges. The launcher's fixed preparation start
   is conservatively06:20UTC14Nov, hard deadline06:20UTC17Nov2026. Reserve
   >=600CPU-s/256MiBread for preparation; debit larger measured costs.
   Packet-only private lightweight IO exception permits capture alongside A1
   without its heavy maintenance lease; parent3CPU/8GiB stays unchanged.
   Root free>=105GiB, volume>=305+72GiB, each>=100000inodes, healthy monitor.
10. **Exit:** report per-ID requested/observed coverage, unresolved gaps,
    revisions and cap/health outcomes. Requested2017 floor is NOT a listing
    or availability claim. Capture completion is NOT consumer publication.
11. **Stop/recovery:** stop own forward IO on quota/floor/health/identity/
    schema/precision drift, retain raw/pending/evidence/cursors. Unknown
    reservations remain charged. No stop/kill of another session or implicit
    new runtime authority. No publication, timers, raw deletion or venv edit.
12. **Handoff:** exact frozen hashes/IDs/window, actual tests, start/profile,
    GET/response/CPU/read/output/temp, coverage and before/after disk. State
    NOT_STARTED until an actual admitted capture is proven; waiting is not
    capture and no full-history certificate is inferred from exit0.

## Parallel lanes checked this round

- A1: existing `primus-hmd-okx-a1-full-20261114.service` remains active but
  waiting for the shared build slot as of06:42UTC; no new worker started.
  Preserve its frozen source, original36h clock and cumulative allowance.
- RFQ/Nitro: public immutable snapshot,5457parts/1361637rows; RFQ from
  10Jun2022, Nitro1m from23Jun2024, daily from25Apr2024 through Nov2026.
  ObservedL5 is only11Nov09:14–13:51UTC, not multiyear depth history. Public
  `HistoricalRfqExecutions`/`HistoricalNitroHistory` provide coverage/page/
  iter_batches. No active OKX/liquidity updater timers; publication does not
  mean H10 permanent incremental commissioning is complete. User venvs were
  not automatically upgraded. See the public consumer guide for exact ranges.
- Native venue: existing rc12 endpoints remain public and unchanged.70daily
  series remain quarantined; V06 does not certify or silently repair them.

## Actual execution

Preparation in progress. No new GET or capture has been claimed. Append
source/test/runtime receipts after they actually exist.
