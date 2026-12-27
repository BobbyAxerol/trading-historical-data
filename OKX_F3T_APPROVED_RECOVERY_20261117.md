# F3T owner-approved full-inventory recovery — 17 November 2026

Owner approved “Duyệt hết nhé” in response to the one-start/+354 GiB READ
successor in `OKX_F3S_FOOTER_STOP_AND_SUCCESSOR_PROPOSAL_20261117.md:101`.
This activates that exact card; no arbitrary retry, data waiver or repin.

## Unchanged boundaries

- Phase first **11:07:13.319444 VN**, fixed phase end **19:07:13.319444 VN**,
  worker end **17:07:13 VN**, all 17 November. Queue/prep never renew clocks.
- Canonical pin `9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1`.
- Cumulative F3 **30,000 CPU-seconds / 1,419 GiB read / 16 GiB output**;
  whole-F read ceiling 4,747 GiB. No CPU or F4/F5 quota increase.
- One data-worker start, 1 CPU/2 GiB/no-network/no-swap, existing pinned image,
  1 GiB temp; regular Bobby build slot/shared 3 CPU/8 GiB. No image build/pull.
- Worker/finalization/controller reservations 14,500/9,000/500 CPU-seconds,
  reads 224/128/0.5 GiB. Actual measured whole-pipeline fit required.
- Original F2, A1 retained stop, data, raw, users' dependency graph and all
  historical receipts preserved. No GET, deletion, broad sync, Portal/QuantBT
  change, push or merge. F4/F5 require actual F3 completion, not fixtures.

## Source and preparation evidence

- Initial source `04118c8`, config `753bd91`: first offline run 245/246 PASS,
  one fixture expected the wrong exception class on deliberately modified
  index. Reader correctly raised `BookReplayUnavailable`, not `OkxArchiveError`.
  ZERO data-worker starts. Full first prep debit retained: 250 CPU-s/1 GiB/
  32 MiB output; old FAILED row and old source/config/receipts not rewritten.
- Fix `0a3425d`, config `0898197`: exact index exception corrected. A bounded
  fixture-only correction uses unused CUMULATIVE headroom: 100 CPU-s/256 MiB
  read/8 MiB output, no CPU/read ceiling increase or data-worker retry. The
  new prep row is separate; old failed row remains fully charged.
- Fresh offline actual profile: **246/246 PASS, zero skips**, CPU 2.172s,
  rchar 28,715,008 bytes, peak RSS 139,216 KiB, wall 2.387s, unit exit 0.
  Full 100 CPU-s/256 MiB/8 MiB reservation still charged, not measured refund.
- New native test count **205**. Frozen source 288 members, SHA
  `c3620f5a3d996bc492914b3c2ca50be212846e037849a419a12552e8eeec920f`.
  Test fixtures certify neither real full-period acceptance nor publication.

## Complete fit, including failed prep

Historical F3 5,518.232 + initial prep 250 + corrected prep 100 + remaining
24,000 = **29,868.232 CPU-seconds**, below original 30,000 ceiling.
Read: 1,064.875 + 1 + 0.25 + 352.5 = **1,418.625 GiB**, below amended 1,419.
All old reservations, failed generations and separate diagnostic receipts
remain included. No old SQL row, debit, start or deadline is reset.

## Gated execution

1. Authenticate actual F2, every historical ledger/side receipt, exact current
   manifest, source/config commits, host floors and normal build slot.
2. One new F3T native worker: sealed admission handshake, fresh private code
   wheel, matching 205 native tests, reference and policy pilot, corrected
   full-file versus lean-member inventory, original SHA and decode measurement.
3. Full remaining fit must pass CPU/read AND measured pilot wall/CPU ratio,
   fixed worker end and 6,300-second finalization reserve. Otherwise retain stop.
4. Actual native 30-day/two-grid/causal ATM/held-leg/replay acceptance and clean
   terminal before both real users' shadow checks, exact two-reader CAS and
   both users' post checks. Quarantine masks and unrelated datasets unchanged.
5. Same pending reservation: own-user environment inspection creates exact
   HMD-only config plans. Agent applies those plans using apply_patch only
   after genuine gates; finalizer verifies hashes, performs three offline
   no-deps installs, two lock checks and three actual installed default-import
   query/ACL probes. No environment upgrade claim before these actual checks.
6. Settle the ORIGINAL worker/finalization reservation once after completion
   or retained failure; no new data start. F4/F5 follow only a genuine final
   release receipt and their remaining original gates/caps/deadline.

Runtime physical root: `phase_f_finish/20261117-F3T-v1` on the market-data
volume. Authority `9e356b2aa4ebdc19fe5f8bc54193d2734727f71163adf0651642f343684d6f21`;
prior SQL and side-receipt snapshot
`34b74b2aef8265ebd142e858eb5020bc1d5bb5588d6358534648fd9c2d961aef`.
