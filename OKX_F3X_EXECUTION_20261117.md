# F3X — approved publication-only recovery

Owner approval: `Duyệt hết nhé`, for the complete F3X card in
`OKX_F3W_PUBLICATION_ONLY_EXECUTION_20261117.md:130`.

## Fixed authority and accounting

- Approval: 17 November 2026 21:54:45 Vietnam / 14:54:45 UTC.
- Hard end: 18 November 2026 01:54:45 Vietnam / 17 November 18:54:45 UTC;
  includes preparation and normal-slot queueing. No clock renewal.
- Independent runtime: `20261117-F3X-v1`; authority
  `e473536555b96b41d32cbbc888250bbdce4fd5e1b8d3c1686a11d937a74ce6ee`.
- Exact settled-W accounting snapshot
  `a8ca8d316e0db2e60934e4ca3fb4d91a1a39c7a5ca87201cdb26562c3c13bf6a`.
- New total 9,750 CPU-seconds, 129 GiB reads, 2 GiB + 40 MiB output;
  preparation 250 CPU-seconds, closeout 9,000 plus controller 500.
- Sequential real-user units 1 CPU/2 GiB, controller 0.25 CPU/256 MiB;
  no network/swap; normal Bobby build slot, aggregate 3 CPU/8 GiB.
- Only approved cumulative F3 amendments: reads 2,417 GiB and output 23 GiB;
  F3 CPU 35,000 and whole-F 316,000 CPU-seconds remain unchanged.
- Preserve every failed predecessor debit, settled SQL row and immutable pin.

## Correctness and implementation

Three host-only assertions now follow the existing confirmed-close contract:
`bar_open_ms = as_of_ms - 60000`, `event_ms = as_of_ms - 1`,
`known_ms = as_of_ms`. Availability remains the lag-zero confirmed-bar MODEL,
not observed publication. No loader, native data, accepted scope or causal
availability rule is changed.

Actual saved six reference witnesses, both disjoint reference intervals,
inside/outside held legs, midnight bootstrap and original cursor witnesses
are checked before public writes. Tiny source fixtures: **58 PASS, zero
skips**; this is preparation, not real-user execution evidence. The fresh
offline matching-source/profile/wheel unit remains mandatory.

Saved public candidate was reverified without writes: wheel
`f72ffa72b836796caf444edbac4e082558fccee9ade22b0c94bf1467edcb8a20`,
qualification `9cfaa8bc81e7219b2ebc265438c0e966893db732b028b9336c7b3a3be19bcee8`,
prepared JSON `cd5ce8a9c98ae1025df2757e140876ff93bc03c9a02b4b73ff0382641f19524b`,
proposed manifest `de00e259266aad585976da006b6cb4220c33f9378b75ed7fc02394d289739c86`.
Full native qualification is recomputed and compared byte-for-byte, and
the exact two-pointer projection is recomputed against original canonical
`9933bdc780fab81acf99d5dfd0418552c92431267ad2ef0b17f0a888d89d31e1`.
Candidate payload is neither copied nor rebuilt.

## One-shot execution and stops

Fresh offline fixtures -> saved-candidate verification -> actual Bobby and
Thanhvuong shadow queries -> compare -> exact single-writer CAS -> actual
post queries -> exact four-file apply_patch plans -> three offline/no-deps
installs and default-site-package queries.

Zero data-worker starts, one closeout attempt, zero automatic retries.
On any failed gate, stop retained with evidence and full own failed debit.
No fetch/build/pull/raw deletion/A1 recovery/broad sync/timer/other-project
edit/push/merge. F4 and F5 remain separate. Existing B0 disposition remains
`pass_with_accepted_waivers`; this packet does not recertify B0 or all H07.

At source commit time: no new real-user unit, CAS or environment mutation
has run. Candidate presence on public disk does not mean publication.
